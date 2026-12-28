"""Orquestador Medallion ETL (Bronze -> Silver -> Gold) con Data Contracts e idempotencia.

Todas las consultas SQL estan estrictamente parametrizadas.
No se utilizan sentencias `assert` en codigo de produccion.
"""

from __future__ import annotations

import hashlib
import json
import math
import sqlite3
import time
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from src.data_generator import RawBatch
from src.medallion_db import connect_db, init_medallion_schema

ALLOWED_CHANNELS: frozenset[str] = frozenset(
    {"app_movil", "web", "cajero", "corresponsal", "pos"}
)
ALLOWED_CURRENCIES: frozenset[str] = frozenset({"COP"})
ALLOWED_TX_STATUSES: frozenset[str] = frozenset({"APPROVED", "DECLINED", "PENDING"})
ALLOWED_DISPUTE_STATUSES: frozenset[str] = frozenset(
    {"OPEN", "UNDER_REVIEW", "RESOLVED_REFUND", "REJECTED"}
)
MAX_AMOUNT_COP = 500_000_000.0
SLA_TARGET_MS = 5_000.0


@dataclass(frozen=True)
class ContractViolation:
    """Representa una violacion declarativa de un Data Contract."""

    rule: str
    reason: str


@dataclass(frozen=True)
class PipelineSummary:
    """Resumen consolidado y verificable de una corrida Medallion."""

    run_id: str
    db_path: str
    batches_processed: list[str]
    bronze_transactions: int
    bronze_disputes: int
    silver_transactions: int
    silver_disputes: int
    silver_quarantine: int
    tx_deduped_total: int
    disputes_deduped_total: int
    gold_daily_channel_rows: int
    gold_customer_360_rows: int
    gold_dispute_summary_rows: int
    silver_volume_cop: float
    gold_volume_cop: float
    reconciliation_diff_cop: float
    total_duration_ms: float
    all_sla_ok: bool


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _compute_row_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _parse_iso_timestamp(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or "T" not in text:
        return None
    normalized = text[:-1] + "+00:00" if text.endswith("Z") else text
    try:
        dt = datetime.fromisoformat(normalized)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_amount(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(num):
        return None
    return round(num, 2)


class DataContractValidator:
    """Validador declarativo de Data Contracts para entidades bancarias."""

    TX_REQUIRED_FIELDS: tuple[str, ...] = (
        "tx_id",
        "customer_id",
        "event_timestamp",
        "amount_cop",
        "currency",
        "channel",
        "merchant_category",
        "status",
    )

    DISPUTE_REQUIRED_FIELDS: tuple[str, ...] = (
        "dispute_id",
        "tx_id",
        "customer_id",
        "opened_at",
        "disputed_amount_cop",
        "currency",
        "reason",
        "resolution_status",
    )

    def validate_transaction(
        self, row: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, ContractViolation | None]:
        """Valida y canoniza una transaccion. Retorna (canonico, None) o (None, violacion)."""
        for field in self.TX_REQUIRED_FIELDS:
            val = row.get(field)
            if val is None or str(val).strip() == "":
                return None, ContractViolation(
                    rule=f"required_non_null.{field}",
                    reason=f"Campo obligatorio '{field}' nulo o vacio.",
                )

        currency = str(row["currency"]).strip().upper()
        if currency not in ALLOWED_CURRENCIES:
            return None, ContractViolation(
                rule="valid_currency",
                reason=f"Moneda no soportada '{currency}'; se requiere COP.",
            )

        channel = str(row["channel"]).strip().lower()
        if channel not in ALLOWED_CHANNELS:
            return None, ContractViolation(
                rule="allowed_channel",
                reason=f"Canal '{channel}' fuera del catalogo permitido.",
            )

        status = str(row["status"]).strip().upper()
        if status not in ALLOWED_TX_STATUSES:
            return None, ContractViolation(
                rule="allowed_status",
                reason=f"Estado de transaccion '{status}' no permitido.",
            )

        amount = _parse_amount(row["amount_cop"])
        if amount is None or amount <= 0.0:
            return None, ContractViolation(
                rule="positive_amount_cop",
                reason=f"Monto COP invalido o no positivo: {row['amount_cop']!r}.",
            )
        if amount >= MAX_AMOUNT_COP:
            return None, ContractViolation(
                rule="max_amount_cop_limit",
                reason=f"Monto COP {amount:,.2f} excede el limite de contrato ({MAX_AMOUNT_COP:,.0f}).",
            )

        canonical_ts = _parse_iso_timestamp(row["event_timestamp"])
        if canonical_ts is None:
            return None, ContractViolation(
                rule="valid_iso8601_timestamp",
                reason=f"Timestamp ISO-8601 invalido: {row['event_timestamp']!r}.",
            )

        return (
            {
                "tx_id": str(row["tx_id"]).strip().upper(),
                "customer_id": str(row["customer_id"]).strip().upper(),
                "event_timestamp": canonical_ts,
                "event_date": canonical_ts[:10],
                "amount_cop": amount,
                "currency": currency,
                "channel": channel,
                "merchant_category": str(row["merchant_category"]).strip().lower(),
                "status": status,
            },
            None,
        )

    def validate_dispute(
        self, row: dict[str, Any]
    ) -> tuple[dict[str, Any] | None, ContractViolation | None]:
        """Valida y canoniza una disputa bancaria."""
        for field in self.DISPUTE_REQUIRED_FIELDS:
            val = row.get(field)
            if val is None or str(val).strip() == "":
                return None, ContractViolation(
                    rule=f"required_non_null.{field}",
                    reason=f"Campo obligatorio '{field}' nulo o vacio.",
                )

        currency = str(row["currency"]).strip().upper()
        if currency not in ALLOWED_CURRENCIES:
            return None, ContractViolation(
                rule="valid_currency",
                reason=f"Moneda no soportada '{currency}'; se requiere COP.",
            )

        amount = _parse_amount(row["disputed_amount_cop"])
        if amount is None or amount <= 0.0:
            return None, ContractViolation(
                rule="positive_amount_cop",
                reason=f"Monto disputado invalido o no positivo: {row['disputed_amount_cop']!r}.",
            )
        if amount >= MAX_AMOUNT_COP:
            return None, ContractViolation(
                rule="max_amount_cop_limit",
                reason=f"Monto disputado {amount:,.2f} excede el limite permitido.",
            )

        canonical_ts = _parse_iso_timestamp(row["opened_at"])
        if canonical_ts is None:
            return None, ContractViolation(
                rule="valid_iso8601_timestamp",
                reason=f"Timestamp opened_at invalido: {row['opened_at']!r}.",
            )

        res_status = str(row["resolution_status"]).strip().upper()
        if res_status not in ALLOWED_DISPUTE_STATUSES:
            return None, ContractViolation(
                rule="allowed_dispute_status",
                reason=f"Estado de disputa '{res_status}' no permitido.",
            )

        return (
            {
                "dispute_id": str(row["dispute_id"]).strip().upper(),
                "tx_id": str(row["tx_id"]).strip().upper(),
                "customer_id": str(row["customer_id"]).strip().upper(),
                "opened_at": canonical_ts,
                "opened_date": canonical_ts[:10],
                "disputed_amount_cop": amount,
                "currency": currency,
                "reason": str(row["reason"]).strip().lower(),
                "resolution_status": res_status,
            },
            None,
        )


def _record_lineage(
    conn: sqlite3.Connection,
    run_id: str,
    batch_id: str,
    layer: str,
    entity_type: str,
    rows_in: int,
    rows_valid: int,
    rows_deduped: int,
    rows_quarantined: int,
    rows_out: int,
    duration_ms: float,
) -> None:
    sla_ok = 1 if duration_ms <= SLA_TARGET_MS else 0
    conn.execute(
        """
        INSERT INTO etl_lineage_runs (
            run_id, batch_id, layer, entity_type,
            rows_in, rows_valid, rows_deduped, rows_quarantined, rows_out,
            duration_ms, sla_target_ms, sla_ok, recorded_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            run_id,
            batch_id,
            layer,
            entity_type,
            rows_in,
            rows_valid,
            rows_deduped,
            rows_quarantined,
            rows_out,
            round(duration_ms, 3),
            SLA_TARGET_MS,
            sla_ok,
            _utc_now_iso(),
        ),
    )


def _ingest_bronze(
    conn: sqlite3.Connection,
    batch: RawBatch,
    run_id: str,
) -> None:
    now_iso = _utc_now_iso()

    # Bronze transactions
    t0 = time.perf_counter()
    tx_source = f"transactions_{batch.batch_id}.csv"
    tx_inserted = 0
    for row_num, row in enumerate(batch.transactions):
        row_hash = _compute_row_hash(row)
        payload = json.dumps(row, ensure_ascii=False, sort_keys=True)
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO bronze_transactions (
                batch_id, source_name, batch_row_num, ingested_at, row_hash,
                tx_id, customer_id, event_timestamp, amount_cop, currency,
                channel, merchant_category, status, raw_payload
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch.batch_id,
                tx_source,
                row_num,
                now_iso,
                row_hash,
                None if row.get("tx_id") is None else str(row.get("tx_id")),
                None if row.get("customer_id") is None else str(row.get("customer_id")),
                None if row.get("event_timestamp") is None else str(row.get("event_timestamp")),
                None if row.get("amount_cop") is None else str(row.get("amount_cop")),
                None if row.get("currency") is None else str(row.get("currency")),
                None if row.get("channel") is None else str(row.get("channel")),
                None if row.get("merchant_category") is None else str(row.get("merchant_category")),
                None if row.get("status") is None else str(row.get("status")),
                payload,
            ),
        )
        tx_inserted += cur.rowcount
    tx_ms = (time.perf_counter() - t0) * 1000.0
    _record_lineage(
        conn,
        run_id=run_id,
        batch_id=batch.batch_id,
        layer="bronze",
        entity_type="transactions",
        rows_in=len(batch.transactions),
        rows_valid=len(batch.transactions),
        rows_deduped=len(batch.transactions) - tx_inserted,
        rows_quarantined=0,
        rows_out=tx_inserted,
        duration_ms=tx_ms,
    )

    # Bronze disputes
    t1 = time.perf_counter()
    dsp_source = f"disputes_{batch.batch_id}.json"
    dsp_inserted = 0
    for row_num, row in enumerate(batch.disputes):
        row_hash = _compute_row_hash(row)
        payload = json.dumps(row, ensure_ascii=False, sort_keys=True)
        cur = conn.execute(
            """
            INSERT OR IGNORE INTO bronze_disputes (
                batch_id, source_name, batch_row_num, ingested_at, row_hash,
                dispute_id, tx_id, customer_id, opened_at, disputed_amount_cop,
                currency, reason, resolution_status, raw_payload
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                batch.batch_id,
                dsp_source,
                row_num,
                now_iso,
                row_hash,
                None if row.get("dispute_id") is None else str(row.get("dispute_id")),
                None if row.get("tx_id") is None else str(row.get("tx_id")),
                None if row.get("customer_id") is None else str(row.get("customer_id")),
                None if row.get("opened_at") is None else str(row.get("opened_at")),
                None if row.get("disputed_amount_cop") is None else str(row.get("disputed_amount_cop")),
                None if row.get("currency") is None else str(row.get("currency")),
                None if row.get("reason") is None else str(row.get("reason")),
                None if row.get("resolution_status") is None else str(row.get("resolution_status")),
                payload,
            ),
        )
        dsp_inserted += cur.rowcount
    dsp_ms = (time.perf_counter() - t1) * 1000.0
    _record_lineage(
        conn,
        run_id=run_id,
        batch_id=batch.batch_id,
        layer="bronze",
        entity_type="disputes",
        rows_in=len(batch.disputes),
        rows_valid=len(batch.disputes),
        rows_deduped=len(batch.disputes) - dsp_inserted,
        rows_quarantined=0,
        rows_out=dsp_inserted,
        duration_ms=dsp_ms,
    )


def _transform_silver(
    conn: sqlite3.Connection,
    batch_id: str,
    run_id: str,
    validator: DataContractValidator,
) -> tuple[int, int]:
    now_iso = _utc_now_iso()

    # Silver transactions
    t0 = time.perf_counter()
    bronze_tx_rows = conn.execute(
        """
        SELECT ingested_at, row_hash, raw_payload
        FROM bronze_transactions
        WHERE batch_id = ?
        ORDER BY batch_row_num ASC
        """,
        (batch_id,),
    ).fetchall()

    seen_tx_ids: set[str] = set()
    tx_valid = 0
    tx_deduped = 0
    tx_quarantined = 0

    for rec in bronze_tx_rows:
        payload = json.loads(str(rec["raw_payload"]))
        canonical, violation = validator.validate_transaction(payload)
        if violation is not None:
            tx_quarantined += 1
            conn.execute(
                """
                INSERT OR IGNORE INTO silver_quarantine (
                    batch_id, entity_type, record_key, contract_rule,
                    rejection_reason, raw_payload, row_hash, quarantined_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    "transactions",
                    None if payload.get("tx_id") is None else str(payload.get("tx_id")),
                    violation.rule,
                    violation.reason,
                    str(rec["raw_payload"]),
                    str(rec["row_hash"]),
                    now_iso,
                ),
            )
            continue

        if canonical is None:
            raise RuntimeError("Estado inconsistente en validacion de transaccion.")

        tx_id = canonical["tx_id"]
        if tx_id in seen_tx_ids:
            tx_deduped += 1
            continue
        seen_tx_ids.add(tx_id)
        tx_valid += 1

        conn.execute(
            """
            INSERT INTO silver_transactions (
                tx_id, customer_id, event_timestamp, event_date,
                amount_cop, currency, channel, merchant_category, status,
                batch_id, ingested_at, row_hash, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(tx_id) DO UPDATE SET
                customer_id = excluded.customer_id,
                event_timestamp = excluded.event_timestamp,
                event_date = excluded.event_date,
                amount_cop = excluded.amount_cop,
                currency = excluded.currency,
                channel = excluded.channel,
                merchant_category = excluded.merchant_category,
                status = excluded.status,
                batch_id = excluded.batch_id,
                row_hash = excluded.row_hash,
                updated_at = excluded.updated_at
            """,
            (
                canonical["tx_id"],
                canonical["customer_id"],
                canonical["event_timestamp"],
                canonical["event_date"],
                canonical["amount_cop"],
                canonical["currency"],
                canonical["channel"],
                canonical["merchant_category"],
                canonical["status"],
                batch_id,
                str(rec["ingested_at"]),
                str(rec["row_hash"]),
                now_iso,
            ),
        )

    tx_ms = (time.perf_counter() - t0) * 1000.0
    _record_lineage(
        conn,
        run_id=run_id,
        batch_id=batch_id,
        layer="silver",
        entity_type="transactions",
        rows_in=len(bronze_tx_rows),
        rows_valid=tx_valid,
        rows_deduped=tx_deduped,
        rows_quarantined=tx_quarantined,
        rows_out=tx_valid,
        duration_ms=tx_ms,
    )

    # Silver disputes
    t1 = time.perf_counter()
    bronze_dsp_rows = conn.execute(
        """
        SELECT ingested_at, row_hash, raw_payload
        FROM bronze_disputes
        WHERE batch_id = ?
        ORDER BY batch_row_num ASC
        """,
        (batch_id,),
    ).fetchall()

    seen_dsp_ids: set[str] = set()
    dsp_valid = 0
    dsp_deduped = 0
    dsp_quarantined = 0

    for rec in bronze_dsp_rows:
        payload = json.loads(str(rec["raw_payload"]))
        canonical, violation = validator.validate_dispute(payload)
        if violation is not None:
            dsp_quarantined += 1
            conn.execute(
                """
                INSERT OR IGNORE INTO silver_quarantine (
                    batch_id, entity_type, record_key, contract_rule,
                    rejection_reason, raw_payload, row_hash, quarantined_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    batch_id,
                    "disputes",
                    None if payload.get("dispute_id") is None else str(payload.get("dispute_id")),
                    violation.rule,
                    violation.reason,
                    str(rec["raw_payload"]),
                    str(rec["row_hash"]),
                    now_iso,
                ),
            )
            continue

        if canonical is None:
            raise RuntimeError("Estado inconsistente en validacion de disputa.")

        dsp_id = canonical["dispute_id"]
        if dsp_id in seen_dsp_ids:
            dsp_deduped += 1
            continue
        seen_dsp_ids.add(dsp_id)
        dsp_valid += 1

        conn.execute(
            """
            INSERT INTO silver_disputes (
                dispute_id, tx_id, customer_id, opened_at, opened_date,
                disputed_amount_cop, currency, reason, resolution_status,
                batch_id, ingested_at, row_hash, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(dispute_id) DO UPDATE SET
                tx_id = excluded.tx_id,
                customer_id = excluded.customer_id,
                opened_at = excluded.opened_at,
                opened_date = excluded.opened_date,
                disputed_amount_cop = excluded.disputed_amount_cop,
                currency = excluded.currency,
                reason = excluded.reason,
                resolution_status = excluded.resolution_status,
                batch_id = excluded.batch_id,
                row_hash = excluded.row_hash,
                updated_at = excluded.updated_at
            """,
            (
                canonical["dispute_id"],
                canonical["tx_id"],
                canonical["customer_id"],
                canonical["opened_at"],
                canonical["opened_date"],
                canonical["disputed_amount_cop"],
                canonical["currency"],
                canonical["reason"],
                canonical["resolution_status"],
                batch_id,
                str(rec["ingested_at"]),
                str(rec["row_hash"]),
                now_iso,
            ),
        )

    dsp_ms = (time.perf_counter() - t1) * 1000.0
    _record_lineage(
        conn,
        run_id=run_id,
        batch_id=batch_id,
        layer="silver",
        entity_type="disputes",
        rows_in=len(bronze_dsp_rows),
        rows_valid=dsp_valid,
        rows_deduped=dsp_deduped,
        rows_quarantined=dsp_quarantined,
        rows_out=dsp_valid,
        duration_ms=dsp_ms,
    )

    return tx_deduped, dsp_deduped


def _build_gold_marts(conn: sqlite3.Connection, run_id: str) -> None:
    t0 = time.perf_counter()

    # 1. KPIs diarios por canal
    conn.execute("DELETE FROM gold_daily_channel_kpis")
    conn.execute(
        """
        WITH tx_agg AS (
            SELECT
                event_date,
                channel,
                COUNT(*) AS total_transactions,
                SUM(CASE WHEN status = 'APPROVED' THEN 1 ELSE 0 END) AS approved_transactions,
                SUM(CASE WHEN status = 'DECLINED' THEN 1 ELSE 0 END) AS declined_transactions,
                SUM(CASE WHEN status = 'PENDING' THEN 1 ELSE 0 END) AS pending_transactions,
                ROUND(SUM(amount_cop), 2) AS total_volume_cop,
                ROUND(SUM(CASE WHEN status = 'APPROVED' THEN amount_cop ELSE 0 END), 2) AS approved_volume_cop,
                ROUND(AVG(amount_cop), 2) AS avg_ticket_cop
            FROM silver_transactions
            GROUP BY event_date, channel
        ),
        dsp_agg AS (
            SELECT
                t.event_date,
                t.channel,
                COUNT(d.dispute_id) AS dispute_count,
                ROUND(COALESCE(SUM(d.disputed_amount_cop), 0.0), 2) AS dispute_amount_cop
            FROM silver_disputes d
            INNER JOIN silver_transactions t ON t.tx_id = d.tx_id
            GROUP BY t.event_date, t.channel
        )
        INSERT INTO gold_daily_channel_kpis (
            event_date, channel,
            total_transactions, approved_transactions, declined_transactions, pending_transactions,
            total_volume_cop, approved_volume_cop, avg_ticket_cop, approval_rate_pct,
            dispute_count, dispute_amount_cop, dispute_rate_pct
        )
        SELECT
            tx.event_date,
            tx.channel,
            tx.total_transactions,
            tx.approved_transactions,
            tx.declined_transactions,
            tx.pending_transactions,
            tx.total_volume_cop,
            tx.approved_volume_cop,
            tx.avg_ticket_cop,
            ROUND(100.0 * tx.approved_transactions / tx.total_transactions, 2) AS approval_rate_pct,
            COALESCE(ds.dispute_count, 0) AS dispute_count,
            COALESCE(ds.dispute_amount_cop, 0.0) AS dispute_amount_cop,
            ROUND(100.0 * COALESCE(ds.dispute_count, 0) / tx.total_transactions, 2) AS dispute_rate_pct
        FROM tx_agg tx
        LEFT JOIN dsp_agg ds
            ON tx.event_date = ds.event_date AND tx.channel = ds.channel
        ORDER BY tx.event_date ASC, tx.channel ASC
        """
    )

    # 2. Vista Customer 360
    conn.execute("DELETE FROM gold_customer_360")
    conn.execute(
        """
        WITH customer_channel_rank AS (
            SELECT
                customer_id,
                channel,
                COUNT(*) AS ch_cnt,
                ROW_NUMBER() OVER (
                    PARTITION BY customer_id
                    ORDER BY COUNT(*) DESC, channel ASC
                ) AS rn
            FROM silver_transactions
            GROUP BY customer_id, channel
        ),
        customer_tx AS (
            SELECT
                customer_id,
                COUNT(*) AS total_transactions,
                SUM(CASE WHEN status = 'APPROVED' THEN 1 ELSE 0 END) AS approved_transactions,
                ROUND(SUM(amount_cop), 2) AS total_spend_cop,
                ROUND(AVG(amount_cop), 2) AS avg_ticket_cop,
                COUNT(DISTINCT channel) AS distinct_channels,
                MIN(event_date) AS first_tx_date,
                MAX(event_date) AS last_tx_date
            FROM silver_transactions
            GROUP BY customer_id
        ),
        customer_dsp AS (
            SELECT
                customer_id,
                COUNT(*) AS dispute_count,
                ROUND(SUM(disputed_amount_cop), 2) AS disputed_amount_cop
            FROM silver_disputes
            GROUP BY customer_id
        )
        INSERT INTO gold_customer_360 (
            customer_id, total_transactions, approved_transactions,
            total_spend_cop, avg_ticket_cop, distinct_channels, primary_channel,
            dispute_count, disputed_amount_cop, first_tx_date, last_tx_date, customer_segment
        )
        SELECT
            ct.customer_id,
            ct.total_transactions,
            ct.approved_transactions,
            ct.total_spend_cop,
            ct.avg_ticket_cop,
            ct.distinct_channels,
            cc.channel AS primary_channel,
            COALESCE(cd.dispute_count, 0) AS dispute_count,
            COALESCE(cd.disputed_amount_cop, 0.0) AS disputed_amount_cop,
            ct.first_tx_date,
            ct.last_tx_date,
            CASE
                WHEN ct.total_spend_cop >= 3500000 THEN 'VIP'
                WHEN ct.total_spend_cop >= 1800000 THEN 'Preferente'
                ELSE 'Masivo'
            END AS customer_segment
        FROM customer_tx ct
        INNER JOIN customer_channel_rank cc
            ON ct.customer_id = cc.customer_id AND cc.rn = 1
        LEFT JOIN customer_dsp cd
            ON ct.customer_id = cd.customer_id
        ORDER BY ct.total_spend_cop DESC
        """
    )

    # 3. Resumen de disputas
    conn.execute("DELETE FROM gold_dispute_summary")
    conn.execute(
        """
        INSERT INTO gold_dispute_summary (
            opened_date, reason, resolution_status,
            dispute_count, total_disputed_cop, avg_disputed_cop
        )
        SELECT
            opened_date,
            reason,
            resolution_status,
            COUNT(*) AS dispute_count,
            ROUND(SUM(disputed_amount_cop), 2) AS total_disputed_cop,
            ROUND(AVG(disputed_amount_cop), 2) AS avg_disputed_cop
        FROM silver_disputes
        GROUP BY opened_date, reason, resolution_status
        ORDER BY opened_date ASC, reason ASC, resolution_status ASC
        """
    )

    silver_in = int(conn.execute("SELECT COUNT(*) FROM silver_transactions").fetchone()[0]) + int(
        conn.execute("SELECT COUNT(*) FROM silver_disputes").fetchone()[0]
    )
    gold_out = (
        int(conn.execute("SELECT COUNT(*) FROM gold_daily_channel_kpis").fetchone()[0])
        + int(conn.execute("SELECT COUNT(*) FROM gold_customer_360").fetchone()[0])
        + int(conn.execute("SELECT COUNT(*) FROM gold_dispute_summary").fetchone()[0])
    )
    gold_ms = (time.perf_counter() - t0) * 1000.0
    _record_lineage(
        conn,
        run_id=run_id,
        batch_id="ALL_BATCHES",
        layer="gold",
        entity_type="analytical_marts",
        rows_in=silver_in,
        rows_valid=silver_in,
        rows_deduped=0,
        rows_quarantined=0,
        rows_out=gold_out,
        duration_ms=gold_ms,
    )


def run_medallion_pipeline(
    db_path: Path | str,
    batches: list[RawBatch],
) -> PipelineSummary:
    """Ejecuta el pipeline Bronze -> Silver -> Gold de forma transaccional e idempotente."""
    init_medallion_schema(db_path)
    validator = DataContractValidator()
    run_id = f"run_{uuid.uuid4().hex[:10]}"
    t_start = time.perf_counter()

    tx_deduped_total = 0
    dsp_deduped_total = 0

    conn = connect_db(db_path)
    try:
        for batch in batches:
            _ingest_bronze(conn, batch, run_id)
            tx_deduped, dsp_deduped = _transform_silver(conn, batch.batch_id, run_id, validator)
            tx_deduped_total += tx_deduped
            dsp_deduped_total += dsp_deduped

        _build_gold_marts(conn, run_id)
        conn.commit()

        bronze_tx = int(conn.execute("SELECT COUNT(*) FROM bronze_transactions").fetchone()[0])
        bronze_dsp = int(conn.execute("SELECT COUNT(*) FROM bronze_disputes").fetchone()[0])
        silver_tx = int(conn.execute("SELECT COUNT(*) FROM silver_transactions").fetchone()[0])
        silver_dsp = int(conn.execute("SELECT COUNT(*) FROM silver_disputes").fetchone()[0])
        silver_q = int(conn.execute("SELECT COUNT(*) FROM silver_quarantine").fetchone()[0])
        gold_kpis = int(conn.execute("SELECT COUNT(*) FROM gold_daily_channel_kpis").fetchone()[0])
        gold_c360 = int(conn.execute("SELECT COUNT(*) FROM gold_customer_360").fetchone()[0])
        gold_dsp = int(conn.execute("SELECT COUNT(*) FROM gold_dispute_summary").fetchone()[0])

        silver_vol = float(
            conn.execute("SELECT COALESCE(ROUND(SUM(amount_cop), 2), 0.0) FROM silver_transactions").fetchone()[0]
        )
        gold_vol = float(
            conn.execute("SELECT COALESCE(ROUND(SUM(total_volume_cop), 2), 0.0) FROM gold_daily_channel_kpis").fetchone()[0]
        )
        reconciliation_diff = round(abs(silver_vol - gold_vol), 2)

        sla_failures = int(
            conn.execute(
                "SELECT COUNT(*) FROM etl_lineage_runs WHERE run_id = ? AND sla_ok = 0",
                (run_id,),
            ).fetchone()[0]
        )
    finally:
        conn.close()

    total_ms = round((time.perf_counter() - t_start) * 1000.0, 3)

    return PipelineSummary(
        run_id=run_id,
        db_path=str(Path(db_path)),
        batches_processed=[b.batch_id for b in batches],
        bronze_transactions=bronze_tx,
        bronze_disputes=bronze_dsp,
        silver_transactions=silver_tx,
        silver_disputes=silver_dsp,
        silver_quarantine=silver_q,
        tx_deduped_total=tx_deduped_total,
        disputes_deduped_total=dsp_deduped_total,
        gold_daily_channel_rows=gold_kpis,
        gold_customer_360_rows=gold_c360,
        gold_dispute_summary_rows=gold_dsp,
        silver_volume_cop=silver_vol,
        gold_volume_cop=gold_vol,
        reconciliation_diff_cop=reconciliation_diff,
        total_duration_ms=total_ms,
        all_sla_ok=(sla_failures == 0),
    )


def fetch_analytics_payload(db_path: Path | str, summary: PipelineSummary) -> dict[str, Any]:
    """Extrae tablas agregadas desde SQLite para graficos, JSON y reporte HTML."""
    conn = connect_db(db_path)
    try:
        quarantine_rows = [
            dict(r)
            for r in conn.execute(
                """
                SELECT batch_id, contract_rule, COUNT(*) AS violation_count
                FROM silver_quarantine
                GROUP BY batch_id, contract_rule
                ORDER BY violation_count DESC, batch_id ASC
                """
            ).fetchall()
        ]
        channel_kpis = [
            dict(r)
            for r in conn.execute(
                """
                SELECT *
                FROM gold_daily_channel_kpis
                ORDER BY event_date ASC, total_volume_cop DESC
                """
            ).fetchall()
        ]
        channel_totals = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    channel,
                    SUM(total_transactions) AS total_transactions,
                    SUM(approved_transactions) AS approved_transactions,
                    ROUND(SUM(total_volume_cop), 2) AS total_volume_cop,
                    SUM(dispute_count) AS dispute_count,
                    ROUND(100.0 * SUM(approved_transactions) / SUM(total_transactions), 2) AS approval_rate_pct,
                    ROUND(100.0 * SUM(dispute_count) / SUM(total_transactions), 2) AS dispute_rate_pct
                FROM gold_daily_channel_kpis
                GROUP BY channel
                ORDER BY total_volume_cop DESC
                """
            ).fetchall()
        ]
        lineage_rows = [
            dict(r)
            for r in conn.execute(
                """
                SELECT batch_id, layer, entity_type, rows_in, rows_valid,
                       rows_deduped, rows_quarantined, rows_out, duration_ms, sla_ok
                FROM etl_lineage_runs
                WHERE run_id = ?
                ORDER BY rowid ASC
                """,
                (summary.run_id,),
            ).fetchall()
        ]
        segment_rows = [
            dict(r)
            for r in conn.execute(
                """
                SELECT
                    customer_segment,
                    COUNT(*) AS customers,
                    ROUND(SUM(total_spend_cop), 2) AS total_spend_cop,
                    ROUND(AVG(avg_ticket_cop), 2) AS avg_ticket_cop
                FROM gold_customer_360
                GROUP BY customer_segment
                ORDER BY total_spend_cop DESC
                """
            ).fetchall()
        ]
    finally:
        conn.close()

    return {
        "bank_name": "Banco Andino Digital",
        "currency": "COP",
        "summary": {
            "run_id": summary.run_id,
            "batches_processed": summary.batches_processed,
            "bronze_total_events": summary.bronze_transactions + summary.bronze_disputes,
            "bronze_transactions": summary.bronze_transactions,
            "bronze_disputes": summary.bronze_disputes,
            "silver_total_valid": summary.silver_transactions + summary.silver_disputes,
            "silver_transactions": summary.silver_transactions,
            "silver_disputes": summary.silver_disputes,
            "silver_quarantine": summary.silver_quarantine,
            "deduped_total": summary.tx_deduped_total + summary.disputes_deduped_total,
            "tx_deduped_total": summary.tx_deduped_total,
            "disputes_deduped_total": summary.disputes_deduped_total,
            "gold_daily_channel_rows": summary.gold_daily_channel_rows,
            "gold_customer_360_rows": summary.gold_customer_360_rows,
            "gold_dispute_summary_rows": summary.gold_dispute_summary_rows,
            "silver_volume_cop": summary.silver_volume_cop,
            "gold_volume_cop": summary.gold_volume_cop,
            "reconciliation_diff_cop": summary.reconciliation_diff_cop,
            "total_duration_ms": summary.total_duration_ms,
            "all_sla_ok": summary.all_sla_ok,
        },
        "quarantine_breakdown": quarantine_rows,
        "daily_channel_kpis": channel_kpis,
        "channel_totals": channel_totals,
        "customer_segments": segment_rows,
        "lineage_runs": lineage_rows,
    }

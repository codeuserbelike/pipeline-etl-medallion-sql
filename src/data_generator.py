"""Generador deterministico de lotes diarios sinteticos para Banco Andino Digital.

Produce 3 lotes incrementales (batch_2026_12_26, batch_2026_12_27, batch_2026_12_28)
con aproximadamente 6,000 eventos crudos (transacciones + disputas), incluyendo
duplicados exactos de reintento y violaciones realistas de Data Contracts.

Los datos son 100% sinteticos (sin PII real ni marcas comerciales reales).
"""

from __future__ import annotations

import csv
import json
import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

BATCH_DATES: tuple[tuple[str, str], ...] = (
    ("batch_2026_12_26", "2026-12-26"),
    ("batch_2026_12_27", "2026-12-27"),
    ("batch_2026_12_28", "2026-12-28"),
)

VALID_CHANNELS: tuple[str, ...] = (
    "app_movil",
    "web",
    "cajero",
    "corresponsal",
    "pos",
)

CHANNEL_WEIGHTS: tuple[float, ...] = (0.42, 0.24, 0.11, 0.08, 0.15)

MERCHANT_CATEGORIES: tuple[str, ...] = (
    "supermercado",
    "transporte",
    "servicios_publicos",
    "restaurantes",
    "comercio_electronico",
    "salud",
    "educacion",
    "transferencia_p2p",
)

STATUS_CHOICES: tuple[str, ...] = ("APPROVED", "DECLINED", "PENDING")
STATUS_WEIGHTS: tuple[float, ...] = (0.87, 0.09, 0.04)

DISPUTE_REASONS: tuple[str, ...] = (
    "cargo_no_reconocido",
    "cobro_duplicado",
    "monto_incorrecto",
    "servicio_no_prestado",
)

DISPUTE_STATUSES: tuple[str, ...] = ("OPEN", "UNDER_REVIEW", "RESOLVED_REFUND", "REJECTED")

CUSTOMER_POOL_SIZE = 420


@dataclass(frozen=True)
class RawBatch:
    """Contenedor en memoria de un lote incremental diario."""

    batch_id: str
    batch_date: str
    transactions: list[dict[str, Any]]
    disputes: list[dict[str, Any]]
    expected_counts: dict[str, int]


def _make_customer_id(rng: random.Random) -> str:
    idx = rng.randint(1, CUSTOMER_POOL_SIZE)
    return f"CLI-{idx:05d}"


def _make_iso_timestamp(base_date: str, rng: random.Random) -> str:
    base_dt = datetime.fromisoformat(f"{base_date}T00:00:00")
    seconds_offset = rng.randint(0, 86_399)
    ts = base_dt + timedelta(seconds=seconds_offset)
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def _sample_amount_cop(channel: str, rng: random.Random) -> float:
    base_scale = {
        "app_movil": (18_000, 680_000),
        "web": (35_000, 1_450_000),
        "cajero": (50_000, 900_000),
        "corresponsal": (20_000, 450_000),
        "pos": (12_000, 520_000),
    }
    low, high = base_scale[channel]
    raw_value = rng.lognormvariate(0.0, 0.65)
    scaled = low + (high - low) * min(raw_value / 3.5, 1.0)
    return round(scaled, 2)


def generate_synthetic_batches(seed: int = 42) -> list[RawBatch]:
    """Genera los 3 lotes incrementales de Banco Andino Digital de forma deterministica."""
    rng = random.Random(seed)
    batches: list[RawBatch] = []

    for batch_idx, (batch_id, batch_date) in enumerate(BATCH_DATES, start=1):
        clean_tx: list[dict[str, Any]] = []
        tx_prefix = batch_date.replace("-", "")

        # 1,680 transacciones limpias unicas por lote (5,040 en total)
        for i in range(1, 1681):
            channel = rng.choices(VALID_CHANNELS, weights=CHANNEL_WEIGHTS, k=1)[0]
            status = rng.choices(STATUS_CHOICES, weights=STATUS_WEIGHTS, k=1)[0]
            row = {
                "tx_id": f"TX-{tx_prefix}-{i:05d}",
                "customer_id": _make_customer_id(rng),
                "event_timestamp": _make_iso_timestamp(batch_date, rng),
                "amount_cop": _sample_amount_cop(channel, rng),
                "currency": "COP",
                "channel": channel,
                "merchant_category": rng.choice(MERCHANT_CATEGORIES),
                "status": status,
            }
            clean_tx.append(row)

        # 120 duplicados exactos de reintento por lote (360 en total)
        duplicate_tx = [dict(row) for row in rng.sample(clean_tx, 120)]

        # 100 violaciones de Data Contracts por lote (300 en total)
        dirty_tx: list[dict[str, Any]] = []
        violation_plan: list[tuple[str, int]] = [
            ("negative_or_zero_amount", 24),
            ("amount_exceeds_limit", 10),
            ("invalid_channel", 18),
            ("malformed_timestamp", 16),
            ("null_customer_id", 18),
            ("invalid_currency", 14),
        ]
        dirty_counter = 1
        for rule_tag, count in violation_plan:
            for _ in range(count):
                channel = rng.choices(VALID_CHANNELS, weights=CHANNEL_WEIGHTS, k=1)[0]
                row = {
                    "tx_id": f"TX-{tx_prefix}-ERR-{dirty_counter:04d}",
                    "customer_id": _make_customer_id(rng),
                    "event_timestamp": _make_iso_timestamp(batch_date, rng),
                    "amount_cop": _sample_amount_cop(channel, rng),
                    "currency": "COP",
                    "channel": channel,
                    "merchant_category": rng.choice(MERCHANT_CATEGORIES),
                    "status": "APPROVED",
                }
                if rule_tag == "negative_or_zero_amount":
                    row["amount_cop"] = rng.choice([0.0, -15_000.0, -245_800.50, -500.0])
                elif rule_tag == "amount_exceeds_limit":
                    row["amount_cop"] = round(rng.uniform(500_000_000.0, 950_000_000.0), 2)
                elif rule_tag == "invalid_channel":
                    row["channel"] = rng.choice(["kiosko_legacy", "telegram_bot", "fax_manual"])
                elif rule_tag == "malformed_timestamp":
                    row["event_timestamp"] = rng.choice(
                        [f"{batch_date[8:10]}/12/2026 99:99", "not-a-timestamp", "2026-13-45"]
                    )
                elif rule_tag == "null_customer_id":
                    row["customer_id"] = rng.choice([None, ""])
                elif rule_tag == "invalid_currency":
                    row["currency"] = rng.choice(["USD", "EUR", "MXN"])
                dirty_tx.append(row)
                dirty_counter += 1

        all_tx = clean_tx + duplicate_tx + dirty_tx
        rng.shuffle(all_tx)

        # Disputas asociadas a transacciones limpias del mismo lote (100 crudas por lote)
        sampled_for_dispute = rng.sample(clean_tx, 84)
        clean_disputes: list[dict[str, Any]] = []
        for j, tx in enumerate(sampled_for_dispute, start=1):
            tx_dt = datetime.fromisoformat(str(tx["event_timestamp"]).replace("Z", "+00:00"))
            opened_dt = tx_dt + timedelta(hours=rng.randint(1, 20))
            disputed_amt = round(float(tx["amount_cop"]) * rng.uniform(0.5, 1.0), 2)
            clean_disputes.append(
                {
                    "dispute_id": f"DSP-{tx_prefix}-{j:04d}",
                    "tx_id": tx["tx_id"],
                    "customer_id": tx["customer_id"],
                    "opened_at": opened_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "disputed_amount_cop": disputed_amt,
                    "currency": "COP",
                    "reason": rng.choice(DISPUTE_REASONS),
                    "resolution_status": rng.choice(DISPUTE_STATUSES),
                }
            )

        duplicate_disputes = [dict(row) for row in rng.sample(clean_disputes, 8)]

        dirty_disputes: list[dict[str, Any]] = []
        for k in range(1, 9):
            base_d = dict(clean_disputes[k - 1])
            base_d["dispute_id"] = f"DSP-{tx_prefix}-ERR-{k:03d}"
            if k <= 3:
                base_d["disputed_amount_cop"] = -45_000.0
            elif k <= 6:
                base_d["customer_id"] = None
            else:
                base_d["opened_at"] = "fecha-invalida"
            dirty_disputes.append(base_d)

        all_disputes = clean_disputes + duplicate_disputes + dirty_disputes
        rng.shuffle(all_disputes)

        batches.append(
            RawBatch(
                batch_id=batch_id,
                batch_date=batch_date,
                transactions=all_tx,
                disputes=all_disputes,
                expected_counts={
                    "batch_index": batch_idx,
                    "tx_raw": len(all_tx),
                    "tx_clean_unique": len(clean_tx),
                    "tx_duplicates": len(duplicate_tx),
                    "tx_dirty": len(dirty_tx),
                    "disputes_raw": len(all_disputes),
                    "disputes_clean_unique": len(clean_disputes),
                    "disputes_duplicates": len(duplicate_disputes),
                    "disputes_dirty": len(dirty_disputes),
                },
            )
        )

    return batches


def persist_raw_batches(batches: list[RawBatch], raw_root: Path) -> list[Path]:
    """Escribe cada lote a disco en formato CSV (transacciones) y JSON (disputas)."""
    written_files: list[Path] = []
    tx_fields = [
        "tx_id",
        "customer_id",
        "event_timestamp",
        "amount_cop",
        "currency",
        "channel",
        "merchant_category",
        "status",
    ]
    for batch in batches:
        batch_dir = raw_root / batch.batch_id
        batch_dir.mkdir(parents=True, exist_ok=True)

        tx_path = batch_dir / f"transactions_{batch.batch_id}.csv"
        with tx_path.open("w", encoding="utf-8", newline="") as fh:
            writer = csv.DictWriter(fh, fieldnames=tx_fields)
            writer.writeheader()
            for row in batch.transactions:
                writer.writerow(row)
        written_files.append(tx_path)

        dsp_path = batch_dir / f"disputes_{batch.batch_id}.json"
        with dsp_path.open("w", encoding="utf-8") as fh:
            json.dump(batch.disputes, fh, ensure_ascii=False, indent=2)
        written_files.append(dsp_path)

    return written_files

"""Suite de pruebas automatizadas para el Lakehouse Medallion (Bronze -> Silver -> Gold)."""

from __future__ import annotations

import ast
import json
import sqlite3
from pathlib import Path

import pytest

from main import main as cli_main
from src.data_generator import generate_synthetic_batches
from src.medallion_db import connect_db
from src.pipeline import (
    DataContractValidator,
    fetch_analytics_payload,
    run_medallion_pipeline,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def test_bronze_layer_is_immutable(tmp_path: Path) -> None:
    db_path = tmp_path / "lakehouse.db"
    batches = generate_synthetic_batches(seed=42)
    run_medallion_pipeline(db_path, batches[:1])

    conn = connect_db(db_path)
    try:
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("UPDATE bronze_transactions SET amount_cop = '1' WHERE bronze_id = 1")
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("DELETE FROM bronze_transactions WHERE bronze_id = 1")
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("UPDATE bronze_disputes SET reason = 'otro' WHERE bronze_id = 1")
        with pytest.raises(sqlite3.IntegrityError, match="immutable"):
            conn.execute("DELETE FROM bronze_disputes WHERE bronze_id = 1")
    finally:
        conn.close()


def test_data_contracts_catch_every_violation_type() -> None:
    validator = DataContractValidator()
    base_tx = {
        "tx_id": "TX-20261226-00001",
        "customer_id": "CLI-00001",
        "event_timestamp": "2026-12-26T10:15:00Z",
        "amount_cop": 120_000.0,
        "currency": "COP",
        "channel": "app_movil",
        "merchant_category": "supermercado",
        "status": "APPROVED",
    }

    ok_row, ok_violation = validator.validate_transaction(base_tx)
    assert ok_row is not None and ok_violation is None

    bad_cases = [
        ({**base_tx, "customer_id": None}, "required_non_null.customer_id"),
        ({**base_tx, "amount_cop": 0.0}, "positive_amount_cop"),
        ({**base_tx, "amount_cop": -15_000.0}, "positive_amount_cop"),
        ({**base_tx, "amount_cop": 600_000_000.0}, "max_amount_cop_limit"),
        ({**base_tx, "channel": "telegram_bot"}, "allowed_channel"),
        ({**base_tx, "event_timestamp": "not-a-timestamp"}, "valid_iso8601_timestamp"),
        ({**base_tx, "currency": "USD"}, "valid_currency"),
        ({**base_tx, "status": "UNKNOWN"}, "allowed_status"),
    ]
    for payload, expected_rule in bad_cases:
        canonical, violation = validator.validate_transaction(payload)
        assert canonical is None
        assert violation is not None
        assert violation.rule == expected_rule


def test_deduplication_and_quarantine_exact_counts(tmp_path: Path) -> None:
    db_path = tmp_path / "lakehouse.db"
    batches = generate_synthetic_batches(seed=42)
    summary = run_medallion_pipeline(db_path, batches)

    assert summary.bronze_transactions == 5_700
    assert summary.bronze_disputes == 300
    assert summary.silver_transactions == 5_040
    assert summary.silver_disputes == 252
    assert summary.tx_deduped_total == 360
    assert summary.disputes_deduped_total == 24
    assert summary.silver_quarantine == 324


def test_strict_idempotency_on_rerun(tmp_path: Path) -> None:
    db_path = tmp_path / "lakehouse.db"
    batches = generate_synthetic_batches(seed=42)

    first = run_medallion_pipeline(db_path, batches)
    second = run_medallion_pipeline(db_path, batches)

    assert second.bronze_transactions == first.bronze_transactions
    assert second.bronze_disputes == first.bronze_disputes
    assert second.silver_transactions == first.silver_transactions
    assert second.silver_disputes == first.silver_disputes
    assert second.silver_quarantine == first.silver_quarantine
    assert second.gold_daily_channel_rows == first.gold_daily_channel_rows
    assert second.gold_customer_360_rows == first.gold_customer_360_rows
    assert second.gold_dispute_summary_rows == first.gold_dispute_summary_rows
    assert second.gold_volume_cop == first.gold_volume_cop


def test_gold_reconciles_exactly_with_silver(tmp_path: Path) -> None:
    db_path = tmp_path / "lakehouse.db"
    batches = generate_synthetic_batches(seed=42)
    summary = run_medallion_pipeline(db_path, batches)

    assert summary.reconciliation_diff_cop == 0.0

    conn = connect_db(db_path)
    try:
        silver_tx_cnt = int(conn.execute("SELECT COUNT(*) FROM silver_transactions").fetchone()[0])
        gold_tx_cnt = int(
            conn.execute("SELECT SUM(total_transactions) FROM gold_daily_channel_kpis").fetchone()[0]
        )
        assert silver_tx_cnt == gold_tx_cnt

        silver_dsp_cnt = int(conn.execute("SELECT COUNT(*) FROM silver_disputes").fetchone()[0])
        gold_dsp_cnt = int(
            conn.execute("SELECT SUM(dispute_count) FROM gold_dispute_summary").fetchone()[0]
        )
        assert silver_dsp_cnt == gold_dsp_cnt
    finally:
        conn.close()


def test_lineage_audit_rows_recorded(tmp_path: Path) -> None:
    db_path = tmp_path / "lakehouse.db"
    batches = generate_synthetic_batches(seed=42)
    summary = run_medallion_pipeline(db_path, batches)
    payload = fetch_analytics_payload(db_path, summary)

    # 3 lotes * (2 bronze + 2 silver) + 1 gold = 13 registros de linaje por corrida
    assert len(payload["lineage_runs"]) == 13
    assert summary.all_sla_ok is True


def test_cli_outputs_and_html_escaping(tmp_path: Path) -> None:
    out_dir = tmp_path / "reports"
    img_dir = tmp_path / "img"
    rc = cli_main(
        ["--output-dir", str(out_dir), "--img-dir", str(img_dir), "--skip-charts"]
    )
    assert rc == 0

    json_path = out_dir / "resumen_medallion.json"
    html_path = out_dir / "reporte_medallion.html"
    assert json_path.exists()
    assert html_path.exists()

    data = json.loads(json_path.read_text(encoding="utf-8"))
    assert data["summary"]["bronze_total_events"] == 6_000
    assert data["summary"]["reconciliation_diff_cop"] == 0.0

    # Verifica escape HTML con un registro malicioso simulado
    from src.html_report import render_html_report

    xss_payload = dict(data)
    xss_payload["quarantine_breakdown"] = [
        {"batch_id": "b<script>alert(1)</script>", "contract_rule": "r\"'<>", "violation_count": 1}
    ]
    escaped_html = tmp_path / "escaped.html"
    render_html_report(xss_payload, escaped_html)
    text = escaped_html.read_text(encoding="utf-8")
    assert "<script>alert(1)</script>" not in text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in text


def test_no_assert_statements_in_production_code() -> None:
    py_files = list((PROJECT_ROOT / "src").glob("*.py")) + [PROJECT_ROOT / "main.py"]
    for file_path in py_files:
        tree = ast.parse(file_path.read_text(encoding="utf-8"), filename=str(file_path))
        asserts = [node.lineno for node in ast.walk(tree) if isinstance(node, ast.Assert)]
        assert not asserts, f"Se encontraron assert en {file_path}: lineas {asserts}"

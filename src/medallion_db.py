"""Esquema SQLite para arquitectura Medallion Lakehouse (Bronze -> Silver -> Gold).

Incluye:
- Capa Bronze inmutable (triggers BEFORE UPDATE / BEFORE DELETE que abortan cambios).
- Capa Silver deduplicada con cuarentena por violacion de Data Contracts.
- Capa Gold orientada a analitica (KPIs diarios por canal, Customer 360 y resumen de disputas).
- Tabla de auditoria/linaje (`etl_lineage_runs`).
"""

from __future__ import annotations

import sqlite3
from pathlib import Path

SCHEMA_SQL = """
PRAGMA foreign_keys = ON;

-- =====================================================================
-- CAPA BRONZE: Aterrizaje crudo e inmutable (append-only por lote)
-- =====================================================================
CREATE TABLE IF NOT EXISTS bronze_transactions (
    bronze_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id           TEXT NOT NULL,
    source_name        TEXT NOT NULL,
    batch_row_num      INTEGER NOT NULL,
    ingested_at        TEXT NOT NULL,
    row_hash           TEXT NOT NULL,
    tx_id              TEXT,
    customer_id        TEXT,
    event_timestamp    TEXT,
    amount_cop         TEXT,
    currency           TEXT,
    channel            TEXT,
    merchant_category  TEXT,
    status             TEXT,
    raw_payload        TEXT NOT NULL,
    UNIQUE(batch_id, source_name, batch_row_num)
);

CREATE TABLE IF NOT EXISTS bronze_disputes (
    bronze_id           INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id            TEXT NOT NULL,
    source_name         TEXT NOT NULL,
    batch_row_num       INTEGER NOT NULL,
    ingested_at         TEXT NOT NULL,
    row_hash            TEXT NOT NULL,
    dispute_id          TEXT,
    tx_id               TEXT,
    customer_id         TEXT,
    opened_at           TEXT,
    disputed_amount_cop TEXT,
    currency            TEXT,
    reason              TEXT,
    resolution_status   TEXT,
    raw_payload         TEXT NOT NULL,
    UNIQUE(batch_id, source_name, batch_row_num)
);

-- Triggers de inmutabilidad en capa Bronze
CREATE TRIGGER IF NOT EXISTS trg_bronze_tx_no_update
BEFORE UPDATE ON bronze_transactions
BEGIN
    SELECT RAISE(ABORT, 'Bronze layer is immutable: UPDATE not allowed on bronze_transactions');
END;

CREATE TRIGGER IF NOT EXISTS trg_bronze_tx_no_delete
BEFORE DELETE ON bronze_transactions
BEGIN
    SELECT RAISE(ABORT, 'Bronze layer is immutable: DELETE not allowed on bronze_transactions');
END;

CREATE TRIGGER IF NOT EXISTS trg_bronze_dsp_no_update
BEFORE UPDATE ON bronze_disputes
BEGIN
    SELECT RAISE(ABORT, 'Bronze layer is immutable: UPDATE not allowed on bronze_disputes');
END;

CREATE TRIGGER IF NOT EXISTS trg_bronze_dsp_no_delete
BEFORE DELETE ON bronze_disputes
BEGIN
    SELECT RAISE(ABORT, 'Bronze layer is immutable: DELETE not allowed on bronze_disputes');
END;

-- =====================================================================
-- CAPA SILVER: Datos limpios, deduplicados, canonicos + cuarentena
-- =====================================================================
CREATE TABLE IF NOT EXISTS silver_transactions (
    tx_id              TEXT PRIMARY KEY,
    customer_id        TEXT NOT NULL,
    event_timestamp    TEXT NOT NULL,
    event_date         TEXT NOT NULL,
    amount_cop         REAL NOT NULL CHECK (amount_cop > 0 AND amount_cop < 500000000),
    currency           TEXT NOT NULL CHECK (currency = 'COP'),
    channel            TEXT NOT NULL,
    merchant_category  TEXT NOT NULL,
    status             TEXT NOT NULL,
    batch_id           TEXT NOT NULL,
    ingested_at        TEXT NOT NULL,
    row_hash           TEXT NOT NULL,
    updated_at         TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver_disputes (
    dispute_id          TEXT PRIMARY KEY,
    tx_id               TEXT NOT NULL,
    customer_id         TEXT NOT NULL,
    opened_at           TEXT NOT NULL,
    opened_date         TEXT NOT NULL,
    disputed_amount_cop REAL NOT NULL CHECK (disputed_amount_cop > 0 AND disputed_amount_cop < 500000000),
    currency            TEXT NOT NULL CHECK (currency = 'COP'),
    reason              TEXT NOT NULL,
    resolution_status   TEXT NOT NULL,
    batch_id            TEXT NOT NULL,
    ingested_at         TEXT NOT NULL,
    row_hash            TEXT NOT NULL,
    updated_at          TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver_quarantine (
    quarantine_id     INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id          TEXT NOT NULL,
    entity_type       TEXT NOT NULL,
    record_key        TEXT,
    contract_rule     TEXT NOT NULL,
    rejection_reason  TEXT NOT NULL,
    raw_payload       TEXT NOT NULL,
    row_hash          TEXT NOT NULL,
    quarantined_at    TEXT NOT NULL,
    UNIQUE(batch_id, entity_type, row_hash, contract_rule)
);

-- =====================================================================
-- CAPA GOLD: Data marts analiticos listos para BI y reportes ejecutivos
-- =====================================================================
CREATE TABLE IF NOT EXISTS gold_daily_channel_kpis (
    event_date            TEXT NOT NULL,
    channel               TEXT NOT NULL,
    total_transactions    INTEGER NOT NULL,
    approved_transactions INTEGER NOT NULL,
    declined_transactions INTEGER NOT NULL,
    pending_transactions  INTEGER NOT NULL,
    total_volume_cop      REAL NOT NULL,
    approved_volume_cop   REAL NOT NULL,
    avg_ticket_cop        REAL NOT NULL,
    approval_rate_pct     REAL NOT NULL,
    dispute_count         INTEGER NOT NULL,
    dispute_amount_cop    REAL NOT NULL,
    dispute_rate_pct      REAL NOT NULL,
    PRIMARY KEY (event_date, channel)
);

CREATE TABLE IF NOT EXISTS gold_customer_360 (
    customer_id           TEXT PRIMARY KEY,
    total_transactions    INTEGER NOT NULL,
    approved_transactions INTEGER NOT NULL,
    total_spend_cop       REAL NOT NULL,
    avg_ticket_cop        REAL NOT NULL,
    distinct_channels     INTEGER NOT NULL,
    primary_channel       TEXT NOT NULL,
    dispute_count         INTEGER NOT NULL,
    disputed_amount_cop   REAL NOT NULL,
    first_tx_date         TEXT NOT NULL,
    last_tx_date          TEXT NOT NULL,
    customer_segment      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS gold_dispute_summary (
    opened_date         TEXT NOT NULL,
    reason              TEXT NOT NULL,
    resolution_status   TEXT NOT NULL,
    dispute_count       INTEGER NOT NULL,
    total_disputed_cop  REAL NOT NULL,
    avg_disputed_cop    REAL NOT NULL,
    PRIMARY KEY (opened_date, reason, resolution_status)
);

-- =====================================================================
-- AUDITORIA Y LINAJE DE EJECUCIONES ETL
-- =====================================================================
CREATE TABLE IF NOT EXISTS etl_lineage_runs (
    run_id            TEXT NOT NULL,
    batch_id          TEXT NOT NULL,
    layer             TEXT NOT NULL,
    entity_type       TEXT NOT NULL,
    rows_in           INTEGER NOT NULL,
    rows_valid        INTEGER NOT NULL,
    rows_deduped      INTEGER NOT NULL,
    rows_quarantined  INTEGER NOT NULL,
    rows_out          INTEGER NOT NULL,
    duration_ms       REAL NOT NULL,
    sla_target_ms     REAL NOT NULL,
    sla_ok            INTEGER NOT NULL,
    recorded_at       TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_silver_tx_date_channel
    ON silver_transactions(event_date, channel);

CREATE INDEX IF NOT EXISTS idx_silver_tx_customer
    ON silver_transactions(customer_id);

CREATE INDEX IF NOT EXISTS idx_silver_dsp_tx_id
    ON silver_disputes(tx_id);

CREATE INDEX IF NOT EXISTS idx_quarantine_batch_rule
    ON silver_quarantine(batch_id, contract_rule);
"""


def connect_db(db_path: Path | str) -> sqlite3.Connection:
    """Abre conexion SQLite con row_factory y claves foraneas activas."""
    resolved = Path(db_path)
    resolved.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(resolved))
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_medallion_schema(db_path: Path | str) -> None:
    """Inicializa de forma idempotente todas las tablas, indices y triggers."""
    conn = connect_db(db_path)
    try:
        conn.executescript(SCHEMA_SQL)
        conn.commit()
    finally:
        conn.close()

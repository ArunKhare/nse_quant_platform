"""Canonical option-stream Silver schema initialization for the Medallion owner.

This module is part of the installed application package. Runtime code must not
import schema initialization from the scripts/ directory.
"""

from __future__ import annotations

import duckdb

from nse_quant.data_platform.audit import AuditLedger

SILVER_DDL = """
CREATE SCHEMA IF NOT EXISTS silver;
CREATE TABLE IF NOT EXISTS silver.option_stream_observations (
    revision_id VARCHAR NOT NULL,
    source_ordinal BIGINT NOT NULL,
    bronze_snapshot_id VARCHAR NOT NULL,
    bronze_capture_event_id VARCHAR NOT NULL,
    bronze_envelope_hash VARCHAR NOT NULL,
    bronze_recording_fingerprint VARCHAR NOT NULL,
    bronze_source_label VARCHAR NOT NULL,
    ts TIMESTAMPTZ NOT NULL,
    underlying VARCHAR NOT NULL,
    expiry DATE,
    strike DOUBLE,
    option_type VARCHAR,
    tradingsymbol VARCHAR,
    instrument_token BIGINT,
    lot_size BIGINT,
    spot DOUBLE,
    ltp DOUBLE,
    bid DOUBLE,
    ask DOUBLE,
    volume BIGINT,
    oi BIGINT,
    iv DOUBLE,
    delta DOUBLE,
    gamma DOUBLE,
    vega DOUBLE,
    theta DOUBLE,
    quote_status VARCHAR,
    payload_json VARCHAR,
    quality_status VARCHAR NOT NULL,
    quality_reason VARCHAR,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (revision_id, source_ordinal)
);
CREATE TABLE IF NOT EXISTS silver.option_stream_revisions (
    revision_id VARCHAR PRIMARY KEY,
    bronze_snapshot_id VARCHAR NOT NULL,
    bronze_capture_event_id VARCHAR NOT NULL,
    bronze_envelope_hash VARCHAR NOT NULL,
    bronze_recording_fingerprint VARCHAR NOT NULL,
    bronze_source_label VARCHAR NOT NULL,
    context_sha256 VARCHAR NOT NULL,
    observation_count BIGINT NOT NULL,
    quarantined_count BIGINT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    job_id VARCHAR NOT NULL
);
CREATE TABLE IF NOT EXISTS silver.option_stream_attempts (
    revision_id VARCHAR PRIMARY KEY,
    job_id VARCHAR NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL
);
"""


def ensure_silver(conn: duckdb.DuckDBPyConnection) -> None:
    """Initialize the option-stream Silver schema in the owner connection."""
    AuditLedger(conn).initialize()
    conn.execute(SILVER_DDL)
    conn.execute("ALTER TABLE silver.option_stream_revisions ADD COLUMN IF NOT EXISTS job_id VARCHAR")

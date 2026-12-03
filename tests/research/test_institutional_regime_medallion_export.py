from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import duckdb

from scripts.export_institutional_regime_calibration_medallion import (
    _load_governed_option_surfaces,
)


def _option_silver() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute(
        """
        CREATE SCHEMA silver;
        CREATE TABLE silver.option_stream_observations (
            ts TIMESTAMPTZ,
            expiry DATE,
            option_type VARCHAR,
            iv DOUBLE,
            delta DOUBLE,
            revision_id VARCHAR,
            bronze_snapshot_id VARCHAR,
            recorded_at TIMESTAMPTZ,
            quality_status VARCHAR,
            underlying VARCHAR,
            source_ordinal INTEGER
        )
        """
    )
    return conn


def _insert_surface(
    conn: duckdb.DuckDBPyConnection,
    *,
    session: date,
    snapshot_id: str = "a" * 64,
) -> None:
    observed = datetime.combine(session, datetime.min.time(), tzinfo=UTC).replace(hour=10)
    recorded = observed + timedelta(seconds=1)
    for days, atm_iv, call25_iv, put25_iv in (
        (20, 0.20, 0.22, 0.24),
        (40, 0.22, 0.24, 0.26),
        (80, 0.25, 0.27, 0.29),
        (100, 0.27, 0.29, 0.31),
    ):
        expiry = session + timedelta(days=days)
        for option_type, iv, delta in (
            ("CE", atm_iv, 0.50),
            ("PE", atm_iv + 0.002, -0.50),
            ("CE", call25_iv, 0.25),
            ("PE", put25_iv, -0.25),
        ):
            conn.execute(
                """
                INSERT INTO silver.option_stream_observations
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'VALID', 'NIFTY', ?)
                """,
                [
                    observed, expiry, option_type, iv, delta,
                    f"{len(snapshot_id)}" * 64, snapshot_id, recorded,
                    len(conn.execute(
                        "SELECT * FROM silver.option_stream_observations"
                    ).fetchall()),
                ],
            )


def test_governed_option_surface_uses_latest_single_pinned_silver_snapshot() -> None:
    conn = _option_silver()
    session = date(2026, 11, 30)
    _insert_surface(conn, session=session)

    features, manifest = _load_governed_option_surfaces(
        conn,
        sessions={session},
        as_of=datetime(2026, 12, 1, tzinfo=UTC),
    )

    assert session in features
    assert features[session]["iv30_minus_iv90"] < 0
    assert features[session]["rr25"] < 0
    pin = manifest["session_snapshot_pins"][session.isoformat()]
    assert pin["snapshot_id"] == "a" * 64
    assert len(pin["silver_revision_ids"]) == 1
    assert manifest["sessions_with_complete_surface"] == 1


def test_governed_option_surface_rejects_same_clock_snapshot_conflict() -> None:
    conn = _option_silver()
    session = date(2026, 11, 30)
    _insert_surface(conn, session=session, snapshot_id="a" * 64)
    # A second independently pinned snapshot at the same latest timestamp is
    # ambiguous and must not be combined with the first snapshot.
    _insert_surface(conn, session=session, snapshot_id="b" * 64)

    features, manifest = _load_governed_option_surfaces(
        conn,
        sessions={session},
        as_of=datetime(2026, 12, 1, tzinfo=UTC),
    )

    assert session not in features
    assert manifest["rejection_reason_counts"] == {
        "same_clock_snapshot_conflict": 1
    }

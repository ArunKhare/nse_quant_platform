from __future__ import annotations

from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace

import duckdb

from nse_quant.data_platform.live_option_stream_bronze import (
    preserve_live_option_stream_snapshot,
)
from nse_quant.data_platform.option_stream_gold import (
    build_option_chain_features,
    initialize_option_chain_gold,
)
from scripts.migration.build_option_stream_silver import (
    build_silver_snapshot,
    ensure_silver,
    read_bronze_payload,
)

AT = datetime(2026, 11, 29, 10, 0, tzinfo=UTC)
REVISION = "b" * 40


def _settings(root: Path):
    return SimpleNamespace(
        medallion=SimpleNamespace(
            enabled=True,
            bronze=SimpleNamespace(
                enabled=True,
                root_path=root / "bronze",
                max_payload_bytes=262_144,
            ),
        )
    )


def _rows():
    base = {
        "ts": AT,
        "underlying": "NIFTY",
        "expiry": date(2026, 12, 3),
        "strike": 25_000.0,
        "tradingsymbol": "NIFTY26DEC25000",
        "lot_size": 75,
        "spot": 25_000.0,
        "bid": 99.0,
        "ask": 101.0,
        "volume": 100,
        "quote_status": "ready",
        "payload_json": "{}",
    }
    return [
        {
            **base,
            "option_type": "CE",
            "instrument_token": 101,
            "ltp": 100.0,
            "oi": 1_000,
            "iv": 0.20,
            "delta": 0.50,
            "gamma": 0.01,
            "vega": 2.0,
            "theta": -1.0,
        },
        {
            **base,
            "option_type": "PE",
            "instrument_token": 102,
            "ltp": 110.0,
            "oi": 2_000,
            "iv": 0.22,
            "delta": -0.50,
            "gamma": 0.01,
            "vega": 2.0,
            "theta": -1.0,
        },
    ]


def test_live_option_stream_flows_bronze_to_silver_to_gold(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    receipt = preserve_live_option_stream_snapshot(
        settings,
        underlying="NIFTY",
        snapshot_ts=AT,
        expiry=date(2026, 12, 3),
        run_id="capture-live-001",
        rows=_rows(),
        actor_id="kite_stream",
        code_revision=REVISION,
    )
    bronze_path = tmp_path / "bronze" / "option_stream" / "option_stream_bronze.duckdb"
    silver_path = tmp_path / "silver" / "option_stream_silver.duckdb"
    gold_path = tmp_path / "gold" / "option_stream_gold.duckdb"
    silver_path.parent.mkdir(parents=True)
    gold_path.parent.mkdir(parents=True)

    with duckdb.connect(str(bronze_path), read_only=True) as bronze:
        payload = read_bronze_payload(
            bronze,
            source_label=receipt["source_label"],
            snapshot_id=receipt["snapshot_id"],
            capture_event_id=receipt["capture_event_id"],
            envelope_hash=receipt["envelope_hash"],
            expected_recording_fingerprint=receipt["recording_fingerprint"],
        )
    with duckdb.connect(str(silver_path)) as silver:
        ensure_silver(silver)
        silver_receipt = build_silver_snapshot(
            None,
            silver,
            source_label=receipt["source_label"],
            snapshot_id=receipt["snapshot_id"],
            capture_event_id=receipt["capture_event_id"],
            envelope_hash=receipt["envelope_hash"],
            recording_fingerprint=receipt["recording_fingerprint"],
            actor_id="option_stream_medallion",
            code_revision=REVISION,
            payload=payload,
        )
        assert silver_receipt["status"] == "BUILT"
        assert silver_receipt["observation_count"] == 2
        assert silver.execute(
            "SELECT count(*) FROM silver.option_stream_observations WHERE revision_id=?",
            [silver_receipt["revision_id"]],
        ).fetchone()[0] == 2
        assert silver.execute(
            "SELECT DISTINCT expiry FROM silver.option_stream_observations WHERE revision_id=?",
            [silver_receipt["revision_id"]],
        ).fetchall() == [(date(2026, 12, 3),)]

        with duckdb.connect(str(gold_path)) as gold:
            initialize_option_chain_gold(gold)
            gold_receipt = build_option_chain_features(
                silver,
                gold,
                actor_id="option_stream_medallion",
                code_revision=REVISION,
            )
            assert gold_receipt["built"] == 1
            feature = gold.execute(
                """
                SELECT feature_context
                FROM gold.option_chain_feature_sets
                WHERE silver_revision_id=?
                """,
                [silver_receipt["revision_id"]],
            ).fetchone()
            assert feature is not None
            assert b'"pcr":2.0' in feature[0]
            assert b'"silver_audit_verified":true' in feature[0]
            assert b'"decision_eligibility_asserted":false' in feature[0]

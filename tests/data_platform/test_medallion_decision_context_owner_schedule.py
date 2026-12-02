"""Owner-scheduled six-family decision-context publication tests."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import duckdb

from nse_quant.data_platform import medallion_capture_consumer as consumer_module
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer


def _owner(tmp_path: Path) -> MedallionCaptureConsumer:
    return MedallionCaptureConsumer(
        journal_root=tmp_path / "journal",
        medallion_db=tmp_path / "medallion.duckdb",
        manifest_root=tmp_path / "manifests",
        actor="context-owner-test",
        code_revision="a" * 40,
        warmup_settings=SimpleNamespace(
            enabled=True,
            evaluation_interval_seconds=60,
            max_instruments_per_cycle=5,
            instruments=[SimpleNamespace(symbol="NIFTY", instrument_token=256265)],
            policies=[
                SimpleNamespace(
                    analytics_family="multi_timeframe_trend",
                    timeframe="15m",
                )
            ],
        ),
        trading_calendar=cast(Any, object()),
        native_surface_underlyings=("NIFTY",),
        kite_forward_provider=cast(Any, object()),
    )


def _schedule_store() -> duckdb.DuckDBPyConnection:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.spot_features_gold_schedule (
            symbol VARCHAR, instrument_token BIGINT, last_build_id VARCHAR, last_status VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.multi_timeframe_gold_schedule (
            symbol VARCHAR, instrument_token BIGINT, timeframe_key VARCHAR,
            last_build_id VARCHAR, last_status VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.har_rv_gold_schedule (
            symbol VARCHAR, instrument_token BIGINT, last_build_id VARCHAR, last_status VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.vrp_gold_schedule (
            underlying VARCHAR, last_build_id VARCHAR, last_status VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.institutional_regime_gold_schedule (
            underlying VARCHAR, last_build_id VARCHAR, last_status VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.option_chain_gold_schedule (
            underlying VARCHAR, feature_revision_id VARCHAR, last_status VARCHAR
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.decision_context_schedule (
            symbol VARCHAR PRIMARY KEY, last_attempt_at TIMESTAMPTZ NOT NULL,
            last_status VARCHAR NOT NULL, member_pins VARCHAR NOT NULL,
            last_bundle_id VARCHAR, last_error VARCHAR
        )
        """
    )
    conn.execute(
        "INSERT INTO medallion_audit.spot_features_gold_schedule VALUES (?,?,?,?)",
        ["NIFTY", 256265, "1" * 64, "PUBLISHED"],
    )
    conn.execute(
        "INSERT INTO medallion_audit.multi_timeframe_gold_schedule VALUES (?,?,?,?,?)",
        ["NIFTY", 256265, "15m", "2" * 64, "PUBLISHED"],
    )
    conn.execute(
        "INSERT INTO medallion_audit.har_rv_gold_schedule VALUES (?,?,?,?)",
        ["NIFTY", 256265, "3" * 64, "PUBLISHED"],
    )
    conn.execute(
        "INSERT INTO medallion_audit.vrp_gold_schedule VALUES (?,?,?)",
        ["NIFTY", "4" * 64, "PUBLISHED"],
    )
    conn.execute(
        "INSERT INTO medallion_audit.institutional_regime_gold_schedule VALUES (?,?,?)",
        ["NIFTY", "5" * 64, "PUBLISHED"],
    )
    conn.execute(
        "INSERT INTO medallion_audit.option_chain_gold_schedule VALUES (?,?,?)",
        ["NIFTY", "6" * 64, "PUBLISHED"],
    )
    return conn


def test_context_owner_publishes_exact_six_pins_once_and_skips_unchanged(
    tmp_path: Path, monkeypatch: Any
) -> None:
    owner = _owner(tmp_path)
    conn = _schedule_store()
    calls: list[dict[str, Any]] = []

    def publish(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {
            "status": "PUBLISHED",
            "bundle_id": "f" * 64,
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(consumer_module.medallion_decision_context, "publish", publish)
    now = datetime.now(UTC)
    try:
        first = owner._run_decision_context_cycle(conn, now=now)
        assert first[0]["status"] == "PUBLISHED"
        assert set(calls[0]["member_build_ids"]) == {
            "spot_features",
            "multi_timeframe",
            "har_rv",
            "vrp",
            "institutional_regime",
            "option_chain",
        }
        assert calls[0]["market_as_of"] == now
        assert calls[0]["knowledge_cutoff"] == now
        second = owner._run_decision_context_cycle(conn, now=now + timedelta(seconds=5))
        assert second[0]["status"] == "UNCHANGED_INPUTS"
        assert len(calls) == 1
        assert conn.execute(
            "SELECT last_status,last_bundle_id FROM medallion_audit.decision_context_schedule"
        ).fetchone() == ("PUBLISHED", "f" * 64)
    finally:
        conn.close()


def test_context_owner_blocks_incomplete_member_set_without_partial_publish(
    tmp_path: Path, monkeypatch: Any
) -> None:
    owner = _owner(tmp_path)
    conn = _schedule_store()
    conn.execute("DELETE FROM medallion_audit.option_chain_gold_schedule")
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        consumer_module.medallion_decision_context,
        "publish",
        lambda _conn, **kwargs: calls.append(kwargs),
    )
    try:
        result = owner._run_decision_context_cycle(conn)
        assert result[0]["status"] == "BLOCKED"
        assert result[0]["missing_member_families"] == ["option_chain"]
        assert calls == []
    finally:
        conn.close()


def test_option_chain_schedule_marks_same_time_distinct_revisions_ambiguous(
    tmp_path: Path,
) -> None:
    owner = _owner(tmp_path)
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA gold")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE gold.option_chain_feature_sets (
            feature_revision_id VARCHAR, silver_revision_id VARCHAR,
            feature_context BLOB, recorded_at TIMESTAMPTZ
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.option_chain_gold_schedule (
            underlying VARCHAR PRIMARY KEY, feature_revision_id VARCHAR,
            market_as_of TIMESTAMPTZ, recorded_at TIMESTAMPTZ,
            last_status VARCHAR, last_error VARCHAR
        )
        """
    )
    market = datetime.now(UTC) - timedelta(seconds=2)
    recorded = datetime.now(UTC)
    for index in (1, 2):
        document = {
            "feature": {
                "underlying": "NIFTY",
                "ts": market.isoformat(),
                "quality_status": "VALID",
            }
        }
        conn.execute(
            "INSERT INTO gold.option_chain_feature_sets VALUES (?,?,?,?)",
            [str(index) * 64, f"{index}" * 64, json.dumps(document).encode(), recorded],
        )
    try:
        result = owner._record_option_chain_feature_schedule(
            conn,
            silver_revision_ids=["1" * 64, "2" * 64],
        )
        assert result[0]["status"] == "AMBIGUOUS"
        assert conn.execute(
            "SELECT feature_revision_id,last_status FROM medallion_audit.option_chain_gold_schedule"
        ).fetchone() == (None, "AMBIGUOUS")
    finally:
        conn.close()


def test_option_chain_schedule_blocks_newer_nonvalid_feature_revision(
    tmp_path: Path,
) -> None:
    owner = _owner(tmp_path)
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA gold")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE gold.option_chain_feature_sets (
            feature_revision_id VARCHAR, silver_revision_id VARCHAR,
            feature_context BLOB, recorded_at TIMESTAMPTZ
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.option_chain_gold_schedule (
            underlying VARCHAR PRIMARY KEY, feature_revision_id VARCHAR,
            market_as_of TIMESTAMPTZ, recorded_at TIMESTAMPTZ,
            last_status VARCHAR, last_error VARCHAR
        )
        """
    )
    market = datetime.now(UTC) - timedelta(seconds=2)
    recorded = datetime.now(UTC)
    document = {
        "feature": {
            "underlying": "NIFTY",
            "ts": market.isoformat(),
            "quality_status": "QUARANTINED",
        }
    }
    conn.execute(
        "INSERT INTO gold.option_chain_feature_sets VALUES (?,?,?,?)",
        ["7" * 64, "8" * 64, json.dumps(document).encode(), recorded],
    )
    try:
        result = owner._record_option_chain_feature_schedule(
            conn,
            silver_revision_ids=["8" * 64],
        )
        assert result[0]["status"] == "BLOCKED"
        assert conn.execute(
            "SELECT feature_revision_id,last_status FROM medallion_audit.option_chain_gold_schedule"
        ).fetchone() == (None, "BLOCKED")
    finally:
        conn.close()

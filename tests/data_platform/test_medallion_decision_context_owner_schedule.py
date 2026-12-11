"""Owner-scheduled six-family decision-context publication tests."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import duckdb
import pytest

from nse_quant.core.settings import MedallionDecisionContextFreshnessSettings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import (
    medallion_capture_consumer as consumer_module,
)
from nse_quant.data_platform import (
    medallion_decision_context as context_module,
)
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer


def _owner(tmp_path: Path) -> MedallionCaptureConsumer:
    return MedallionCaptureConsumer(
        journal_root=tmp_path / "journal",
        medallion_db=tmp_path / "medallion.duckdb",
        manifest_root=tmp_path / "manifests",
        actor="context-owner-test",
        code_revision="a" * 40,
        warmup_settings=SimpleNamespace(
            enabled=False,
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
        decision_context_underlyings=("NIFTY",),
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
        """
        CREATE TABLE medallion_audit.instrument_processing_registry_schema_versions (
            version INTEGER PRIMARY KEY, definition VARCHAR NOT NULL
        )
        """
    )
    conn.execute(
        "INSERT INTO medallion_audit.instrument_processing_registry_schema_versions VALUES (1,?)",
        ["medallion-instrument-processing-registry@1"],
    )
    conn.execute(
        """
        CREATE TABLE medallion_audit.instrument_processing_registry (
            symbol VARCHAR, instrument_token BIGINT, source VARCHAR, origin_kind VARCHAR,
            last_seen_session_date DATE, last_seen_candle_ts TIMESTAMPTZ,
            last_seen_recorded_at TIMESTAMPTZ, active BOOLEAN,
            first_seen_at TIMESTAMPTZ, updated_at TIMESTAMPTZ,
            PRIMARY KEY(symbol,instrument_token)
        )
        """
    )
    conn.execute(
        "INSERT INTO medallion_audit.instrument_processing_registry VALUES (?,?,?,?,?,?,?,?,?,?)",
        ["NIFTY",256265,"kite_rest_historical","historical_import",
         datetime(2026,12,2).date(),datetime(2026,12,2,4,15,tzinfo=UTC),
         datetime(2026,12,2,10,0,tzinfo=UTC),True,
         datetime(2026,12,2,10,0,tzinfo=UTC),datetime(2026,12,2,10,0,tzinfo=UTC)],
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


def test_context_owner_publishes_exact_six_pins_without_native_surface_once_and_skips_unchanged(
    tmp_path: Path, monkeypatch: Any
) -> None:
    owner = _owner(tmp_path)
    owner.native_surface_underlyings = ()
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
        assert calls[0]["require_freshness_assessment"] is False
        second = owner._run_decision_context_cycle(conn, now=now + timedelta(seconds=5))
        assert second[0]["status"] == "UNCHANGED_INPUTS"
        assert len(calls) == 1
        assert conn.execute(
            "SELECT last_status,last_bundle_id FROM medallion_audit.decision_context_schedule"
        ).fetchone() == ("PUBLISHED", "f" * 64)
    finally:
        conn.close()


def test_owner_republishes_when_evidence_policy_snapshot_changes(
    tmp_path: Path, monkeypatch: Any
) -> None:
    owner = _owner(tmp_path)
    policy = {
        "strategy_id": "iron_condor_monitor",
        "strategy_config": {"strategy_type": "iron_condor", "enabled": True},
        "policy_id": "iron-condor-evidence-policy",
        "policy_version": "1",
        "family_roles": {
            family: "observation" for family in context_module.medallion_evidence_registry.FAMILY_DEFINITIONS
        },
    }
    owner.decision_context_evidence_policy = policy
    conn = _schedule_store()
    conn.execute("CREATE SCHEMA gold")
    conn.execute("CREATE TABLE gold.decision_context_bundles (bundle_id VARCHAR, payload BLOB)")
    old_bundle_id = "f" * 64
    conn.execute(
        "INSERT INTO gold.decision_context_bundles VALUES (?,?)",
        [old_bundle_id, json.dumps({"evidence": {"policy_snapshot_id": "0" * 64}}).encode()],
    )
    pins = {
        "spot_features": "1" * 64,
        "multi_timeframe": "2" * 64,
        "har_rv": "3" * 64,
        "vrp": "4" * 64,
        "institutional_regime": "5" * 64,
        "option_chain": "6" * 64,
    }
    pin_document = json.dumps(pins, sort_keys=True, separators=(",", ":"))
    now = datetime.now(UTC)
    conn.execute(
        "INSERT INTO medallion_audit.decision_context_schedule VALUES (?,?,?,?,?,?)",
        ["NIFTY", now - timedelta(minutes=2), "PUBLISHED", pin_document, old_bundle_id, None],
    )
    calls: list[dict[str, Any]] = []

    def publish(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {
            "status": "PUBLISHED",
            "bundle_id": "e" * 64,
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(consumer_module.medallion_decision_context, "publish", publish)
    try:
        result = owner._run_decision_context_cycle(conn, now=now)
        assert result[0]["status"] == "PUBLISHED"
        assert calls[0]["evidence_policy"] == policy
    finally:
        conn.close()


def test_context_owner_blocks_incomplete_member_set_without_partial_publish(tmp_path: Path, monkeypatch: Any) -> None:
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


def _insert_option_feature(
    conn: duckdb.DuckDBPyConnection,
    *,
    revision: str,
    silver_revision: str,
    market: datetime,
    expiry: str,
    quality: str = "VALID",
) -> None:
    document = {
        "feature": {
            "underlying": "NIFTY",
            "ts": market.isoformat(),
            "expiry": expiry,
            "quality_status": quality,
        }
    }
    conn.execute(
        "INSERT INTO gold.option_chain_feature_sets VALUES (?,?,?,?)",
        [revision, silver_revision, json.dumps(document).encode(), market + timedelta(seconds=1)],
    )


def test_option_chain_schedule_assembles_multiple_expiries_at_same_market_time(
    tmp_path: Path, monkeypatch: Any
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
    market = datetime.now(UTC) - timedelta(seconds=3)
    _insert_option_feature(conn, revision="1" * 64, silver_revision="a" * 64, market=market, expiry="2026-12-01")
    _insert_option_feature(conn, revision="2" * 64, silver_revision="b" * 64, market=market, expiry="2026-12-08")
    conn.execute(
        "INSERT INTO medallion_audit.option_chain_gold_schedule VALUES (?,?,?,?,?,?)",
        ["NIFTY", "1" * 64, market, market + timedelta(seconds=1), "PUBLISHED", None],
    )
    calls: list[dict[str, Any]] = []

    def cohort(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {
            "build_id": "c" * 64,
            "published_at": market + timedelta(seconds=2),
            "source_pins": {"source_feature_revision_ids": ["1" * 64, "2" * 64]},
        }

    monkeypatch.setattr(
        consumer_module.medallion_decision_context,
        "build_option_chain_cohort_member",
        cohort,
    )
    try:
        result = owner._record_option_chain_feature_schedule(
            conn,
            silver_revision_ids=["a" * 64, "b" * 64],
        )
        assert result[0]["status"] == "PUBLISHED"
        assert result[0]["cohort_id"] == "c" * 64
        assert result[0]["expiry_count"] == 2
        assert len(calls) == 1
        assert calls[0]["symbol"] == "NIFTY"
        assert calls[0]["market_as_of"] == market
        assert isinstance(calls[0]["knowledge_cutoff"], datetime)
        assert conn.execute(
            "SELECT feature_revision_id,last_status FROM medallion_audit.option_chain_gold_schedule"
        ).fetchone() == ("c" * 64, "PUBLISHED")
    finally:
        conn.close()



def test_option_chain_schedule_accepts_later_expiry_as_cohort_expansion(
    tmp_path: Path, monkeypatch: Any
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
    market = datetime.now(UTC) - timedelta(seconds=4)
    _insert_option_feature(conn, revision="1" * 64, silver_revision="a" * 64, market=market, expiry="2026-12-01")
    calls = 0

    def cohort(_conn: Any, **_kwargs: Any) -> dict[str, Any]:
        nonlocal calls
        calls += 1
        if calls == 1:
            return {
                "build_id": "c" * 64,
                "published_at": market + timedelta(seconds=2),
                "source_pins": {"source_feature_revision_ids": ["1" * 64]},
            }
        return {
            "build_id": "d" * 64,
            "published_at": market + timedelta(seconds=3),
            "source_pins": {"source_feature_revision_ids": ["1" * 64, "2" * 64]},
        }

    monkeypatch.setattr(
        consumer_module.medallion_decision_context,
        "build_option_chain_cohort_member",
        cohort,
    )
    try:
        first = owner._record_option_chain_feature_schedule(
            conn,
            silver_revision_ids=["a" * 64],
        )
        assert first[0]["status"] == "PUBLISHED"
        _insert_option_feature(
            conn,
            revision="2" * 64,
            silver_revision="b" * 64,
            market=market,
            expiry="2026-12-08",
        )
        second = owner._record_option_chain_feature_schedule(
            conn,
            silver_revision_ids=["b" * 64],
        )
        assert second[0]["status"] == "PUBLISHED"
        assert second[0]["cohort_id"] == "d" * 64
        assert conn.execute(
            "SELECT feature_revision_id,last_status,source_feature_revision_ids "
            "FROM medallion_audit.option_chain_gold_schedule"
        ).fetchone() == (
            "d" * 64,
            "PUBLISHED",
            json.dumps(["1" * 64, "2" * 64], separators=(",", ":")),
        )
    finally:
        conn.close()


def test_option_chain_schedule_marks_duplicate_revisions_within_expiry_ambiguous(
    tmp_path: Path, monkeypatch: Any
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
    _insert_option_feature(conn, revision="1" * 64, silver_revision="a" * 64, market=market, expiry="2026-12-08")
    _insert_option_feature(conn, revision="2" * 64, silver_revision="b" * 64, market=market, expiry="2026-12-08")
    monkeypatch.setattr(
        consumer_module.medallion_decision_context,
        "build_option_chain_cohort_member",
        lambda *_args, **_kwargs: (_ for _ in ()).throw(AssertionError("ambiguous expiry must not assemble")),
    )
    try:
        result = owner._record_option_chain_feature_schedule(
            conn,
            silver_revision_ids=["a" * 64, "b" * 64],
        )
        assert result[0]["status"] == "AMBIGUOUS"
        assert "WITHIN_EXPIRY" in result[0]["reason"]
        assert conn.execute(
            "SELECT feature_revision_id,last_status FROM medallion_audit.option_chain_gold_schedule"
        ).fetchone() == (None, "AMBIGUOUS")
    finally:
        conn.close()



def test_decision_context_rejects_cohort_rebuild_that_differs_from_scheduled_pin(
    tmp_path: Path, monkeypatch: Any
) -> None:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.option_chain_gold_schedule (
            underlying VARCHAR, feature_revision_id VARCHAR,
            market_as_of TIMESTAMPTZ, last_status VARCHAR
        )
        """
    )
    market = datetime.now(UTC) - timedelta(seconds=5)
    scheduled_id = "c" * 64
    conn.execute(
        "INSERT INTO medallion_audit.option_chain_gold_schedule VALUES (?,?,?,?)",
        ["NIFTY", scheduled_id, market, "PUBLISHED"],
    )

    def changed_cohort(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        assert kwargs["symbol"] == "NIFTY"
        assert kwargs["market_as_of"] == market
        return {"build_id": "d" * 64}

    monkeypatch.setattr(
        context_module,
        "build_option_chain_cohort_member",
        changed_cohort,
    )
    try:
        with pytest.raises(
            context_module.DecisionContextRejected,
            match="DECISION_CONTEXT_OPTION_CHAIN_COHORT_PIN_MISMATCH",
        ):
            context_module._option_chain_member(
                conn,
                feature_revision_id=scheduled_id,
                symbol="NIFTY",
                market_as_of=market,
                knowledge_cutoff=market + timedelta(minutes=1),
            )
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
    _insert_option_feature(
        conn,
        revision="7" * 64,
        silver_revision="8" * 64,
        market=market,
        expiry="2026-12-08",
        quality="QUARANTINED",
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


def _fresh_metadata(now: datetime, *, spot_age_seconds: int = 1) -> dict[str, dict[str, object]]:
    result: dict[str, dict[str, object]] = {}
    for index, family in enumerate(context_module.MEMBER_KEYS, start=1):
        member_market = now - timedelta(seconds=spot_age_seconds if family == "spot_features" else 1)
        member_knowledge = now - timedelta(seconds=1)
        result[family] = {
            "family": family,
            "build_id": str(index) * 64,
            "market_as_of": member_market.isoformat(),
            "knowledge_cutoff": member_knowledge.isoformat(),
            "published_at": (now - timedelta(milliseconds=500)).isoformat(),
            "timeframe_market_as_of": (
                {
                    "1m": member_market.isoformat(),
                    "15m": member_market.isoformat(),
                    "60m": member_market.isoformat(),
                }
                if family == "multi_timeframe"
                else {}
            ),
            "decision_eligibility_asserted": False,
        }
    return result


def _settings(mode: str = "observe") -> MedallionDecisionContextFreshnessSettings:
    return MedallionDecisionContextFreshnessSettings(mode=mode)


def test_owner_rechecks_freshness_and_policy_change_forces_republication(tmp_path: Any, monkeypatch: Any) -> None:
    owner = _owner(tmp_path)
    owner.trading_calendar = NSETradingCalendar()
    freshness_settings = _settings()
    owner.decision_context_freshness_settings = freshness_settings
    conn = _schedule_store()
    now = datetime(2026, 12, 2, 8, 0, tzinfo=UTC)
    publish_calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        consumer_module.medallion_decision_context,
        "verify_member",
        lambda _conn, **kwargs: _fresh_metadata(now)[kwargs["family"]],
    )

    def publish(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        publish_calls.append(kwargs)
        return {
            "status": "PUBLISHED",
            "bundle_id": str(len(publish_calls)) * 64,
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(
        consumer_module.medallion_decision_context,
        "publish",
        publish,
    )
    try:
        first = owner._run_decision_context_cycle(conn, now=now)
        assert first[0]["status"] == "PUBLISHED"
        assert first[0]["freshness"]["all_fresh"] is True
        second = owner._run_decision_context_cycle(conn, now=now + timedelta(seconds=5))
        assert second[0]["status"] == "UNCHANGED_INPUTS"
        assert len(publish_calls) == 1

        owner.decision_context_freshness_settings = freshness_settings.model_copy(update={"policy_version": "2"})
        third = owner._run_decision_context_cycle(conn, now=now + timedelta(seconds=10))
        assert third[0]["status"] == "PUBLISHED"
        assert len(publish_calls) == 2
        assert conn.execute("SELECT count(*) FROM medallion_audit.decision_context_freshness_audit").fetchone() == (3,)
    finally:
        conn.close()


def test_owner_enforce_mode_blocks_stale_member_without_publishing(tmp_path: Any, monkeypatch: Any) -> None:
    owner = _owner(tmp_path)
    owner.trading_calendar = NSETradingCalendar()
    owner.decision_context_freshness_settings = _settings("enforce")
    conn = _schedule_store()
    now = datetime(2026, 12, 2, 8, 0, tzinfo=UTC)
    publish_calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        consumer_module.medallion_decision_context,
        "verify_member",
        lambda _conn, **kwargs: _fresh_metadata(now, spot_age_seconds=181)[kwargs["family"]],
    )
    monkeypatch.setattr(
        consumer_module.medallion_decision_context,
        "publish",
        lambda _conn, **kwargs: publish_calls.append(kwargs),
    )
    try:
        result = owner._run_decision_context_cycle(conn, now=now)
        assert result[0]["status"] == "BLOCKED"
        assert "DECISION_CONTEXT_FRESHNESS_POLICY_BLOCKED" in result[0]["reason"]
        assert result[0]["freshness"]["families"]["spot_features"]["status"] == "STALE"
        assert publish_calls == []
        assert conn.execute(
            "SELECT outcome_status FROM medallion_audit.decision_context_freshness_audit"
        ).fetchone() == ("BLOCKED",)
    finally:
        conn.close()

def test_context_owner_requires_and_passes_freshness_assessment_when_enabled(
    tmp_path: Path, monkeypatch: Any
) -> None:
    owner = _owner(tmp_path)
    owner.decision_context_freshness_settings = SimpleNamespace(
        enabled=True,
        policy_id="owner-freshness-policy",
        policy_version="1",
    )
    conn = _schedule_store()
    assessments: list[dict[str, Any]] = []
    calls: list[dict[str, Any]] = []

    def evaluate(_policy: Any, **kwargs: Any) -> dict[str, Any]:
        pins = kwargs["member_pins"]
        assessment = {
            "policy_id": "owner-freshness-policy",
            "policy_version": "1",
            "policy": {"policy_id": "owner-freshness-policy", "policy_version": "1", "mode": "enforce"},
            "policy_sha256": "a" * 64,
            "mode": "enforce",
            "families": {
                family: {"build_id": pins[family], "status": "FRESH"}
                for family in context_module.MEMBER_KEYS
            },
            "all_fresh": True,
            "publication_allowed": True,
            "decision_eligibility_asserted": False,
        }
        assessments.append(assessment)
        return assessment

    def publish(_conn: Any, **kwargs: Any) -> dict[str, Any]:
        calls.append(kwargs)
        return {
            "status": "PUBLISHED",
            "bundle_id": "f" * 64,
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(consumer_module.medallion_decision_context, "verify_member", lambda *_args, **_kwargs: {})
    monkeypatch.setattr(consumer_module.medallion_freshness, "evaluate", evaluate)
    monkeypatch.setattr(consumer_module.medallion_decision_context, "publish", publish)
    try:
        result = owner._run_decision_context_cycle(conn, now=datetime.now(UTC))
        assert result[0]["status"] == "PUBLISHED"
        assert len(assessments) == 1
        assert calls[0]["require_freshness_assessment"] is True
        assert calls[0]["freshness_assessment"] == assessments[0]
    finally:
        conn.close()

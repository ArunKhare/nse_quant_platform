"""Atomic point-in-time decision-context publication tests."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta
from typing import Any

import duckdb
import pytest

from nse_quant.data_platform import medallion_decision_context as context
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.option_stream_gold import VERSION as OPTION_CHAIN_VERSION
from nse_quant.data_platform import research_gold_black76_store


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def test_option_chain_member_routes_exact_native_research_gold_artifact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA medallion_audit")
    conn.execute(
        """
        CREATE TABLE medallion_audit.research_gold_black76_schedule (
            underlying VARCHAR,
            source_snapshot_ts TIMESTAMPTZ,
            artifact_id VARCHAR,
            artifact_sha256 VARCHAR,
            status VARCHAR
        )
        """
    )
    source_snapshot = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
    artifact_id = "a" * 64
    artifact_sha256 = "b" * 64
    conn.execute(
        "INSERT INTO medallion_audit.research_gold_black76_schedule VALUES (?,?,?,?,?)",
        ["NIFTY", source_snapshot, artifact_id, artifact_sha256, "PUBLISHED"],
    )
    captured: dict[str, Any] = {}

    def native_reader(connection: Any, **kwargs: Any) -> dict[str, Any]:
        captured.update(kwargs)
        assert connection is conn
        return {"build_id": kwargs["artifact_id"], "native": True}

    monkeypatch.setattr(
        context,
        "_native_research_gold_option_chain_member",
        native_reader,
    )
    market = source_snapshot + timedelta(seconds=20)
    knowledge = market + timedelta(seconds=5)
    member = context._option_chain_member(
        conn,
        feature_revision_id=artifact_id,
        symbol="NIFTY",
        market_as_of=market,
        knowledge_cutoff=knowledge,
    )
    assert member == {"build_id": artifact_id, "native": True}
    assert captured == {
        "artifact_id": artifact_id,
        "expected_sha256": artifact_sha256,
        "source_snapshot_ts": source_snapshot,
        "symbol": "NIFTY",
        "market_as_of": market,
        "knowledge_cutoff": knowledge,
    }
    conn.close()


def test_option_chain_member_replays_native_gold_by_immutable_id_after_schedule_rotation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = duckdb.connect(":memory:")
    captured: dict[str, Any] = {}

    monkeypatch.setattr(
        context.research_gold_black76_store,
        "research_gold_black76_artifact_exists_owner",
        lambda connection, **kwargs: connection is conn and kwargs["artifact_id"] == "a" * 64,
    )

    def native_reader(connection: Any, **kwargs: Any) -> dict[str, Any]:
        captured.update(kwargs)
        assert connection is conn
        return {"build_id": kwargs["artifact_id"], "native": True}

    monkeypatch.setattr(context, "_native_research_gold_option_chain_member", native_reader)
    market = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
    member = context._option_chain_member(
        conn,
        feature_revision_id="a" * 64,
        symbol="NIFTY",
        market_as_of=market,
        knowledge_cutoff=market + timedelta(seconds=10),
    )
    assert member == {"build_id": "a" * 64, "native": True}
    assert captured == {
        "artifact_id": "a" * 64,
        "expected_sha256": None,
        "source_snapshot_ts": None,
        "symbol": "NIFTY",
        "market_as_of": market,
        "knowledge_cutoff": market + timedelta(seconds=10),
    }
    conn.close()


def test_native_option_chain_member_rejects_missing_exact_silver_snapshot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA silver")
    conn.execute(
        """
        CREATE TABLE silver.native_option_chain_snapshots (
            capture_event_id VARCHAR,
            envelope_hash VARCHAR,
            revision_id VARCHAR,
            payload_hash VARCHAR,
            recording_fingerprint VARCHAR,
            source_label VARCHAR,
            snapshot_ts TIMESTAMPTZ,
            underlying VARCHAR,
            expiry DATE,
            capture_session_id VARCHAR,
            job_id VARCHAR,
            publication_asserted BOOLEAN,
            decision_eligibility_asserted BOOLEAN,
            source_payload BLOB,
            recorded_at TIMESTAMPTZ
        )
        """
    )
    source_as_of = datetime(2026, 12, 3, 10, 0, tzinfo=UTC)
    valuation_as_of = source_as_of + timedelta(seconds=15)
    snapshot_pin = {
        "source_label": "kite_live_option_chain:fixture",
        "snapshot_id": "1" * 64,
        "capture_event_id": "2" * 64,
        "envelope_hash": "3" * 64,
        "recording_fingerprint": "4" * 64,
        "expiry": "2026-12-10",
        "silver_revision_id": "5" * 64,
        "silver_job_id": "silver-job",
        "instrument_tokens": [123],
    }
    source_artifact_id = "6" * 64
    source_artifact_sha256 = "7" * 64
    artifact_id = "8" * 64
    artifact_sha256 = "9" * 64
    analytics = {
        "version": "native-black76-contract-analytics@1",
        "decision_eligibility_asserted": False,
        "source_pins": {
            "underlying": "NIFTY",
            "source_as_of": source_as_of.isoformat(),
            "snapshots": [snapshot_pin],
        },
        "source_artifact_id": source_artifact_id,
        "source_artifact_sha256": source_artifact_sha256,
        "as_of": valuation_as_of.isoformat(),
        "kernel": "black76-test",
        "quality_status": "VALID",
        "source_quote_count": 1,
        "included_quote_count": 1,
        "excluded_quote_count": 0,
        "record_count": 1,
        "records": [
            {
                "instrument_token": 123,
                "underlying": "NIFTY",
                "quality_status": "VALID",
                "source_snapshot_pins": snapshot_pin,
                "source_time": source_as_of.isoformat(),
                "received_at": source_as_of.isoformat(),
            }
        ],
    }
    document = {
        "contract_analytics": analytics,
        "evidence_pins": {
            "source_artifact_id": source_artifact_id,
            "source_artifact_sha256": source_artifact_sha256,
            "snapshot_ts": valuation_as_of.isoformat(),
        },
        "policy": {"kernel": "black76-test"},
        "bundle": {"result": {}},
    }
    monkeypatch.setattr(
        context.research_gold_black76_store,
        "retrieve_research_gold_black76_owner",
        lambda *args, **kwargs: {
            "artifact": document,
            "available_at": valuation_as_of.isoformat(),
            "recorded_at": valuation_as_of + timedelta(seconds=1),
            "job_id": "gold-job",
        },
    )
    with pytest.raises(
        context.DecisionContextRejected,
        match="NATIVE_OPTION_CHAIN_SILVER_SNAPSHOT_MISSING",
    ):
        context._native_research_gold_option_chain_member(
            conn,
            artifact_id=artifact_id,
            expected_sha256=artifact_sha256,
            source_snapshot_ts=source_as_of,
            symbol="NIFTY",
            market_as_of=valuation_as_of,
            knowledge_cutoff=valuation_as_of + timedelta(seconds=2),
        )
    conn.close()


def test_clock_parses_aware_iso_strings_and_rejects_naive_values() -> None:
    parsed = context._clock("2026-12-02T07:45:51+05:30", "TEST_CLOCK")
    assert parsed == datetime(2026, 12, 2, 2, 15, 51, tzinfo=UTC)
    with pytest.raises(
        context.DecisionContextRejected,
        match="DECISION_CONTEXT_TEST_CLOCK_MUST_BE_AWARE",
    ):
        context._clock("2026-12-02T07:45:51", "TEST_CLOCK")


def _job(
    ledger: AuditLedger,
    command: str,
    scope: str,
    *,
    config_hash: str = "b" * 64,
) -> str:
    job_id = ledger.plan_job(
        command_name=command,
        actor_id="context-test",
        scope_ref=scope,
        code_revision="a" * 40,
        config_hash=config_hash,
    )
    with ledger.execution(job_id):
        pass
    return job_id


def _fixture(monkeypatch: pytest.MonkeyPatch) -> tuple[Any, dict[str, str], datetime, datetime]:
    conn = duckdb.connect(":memory:")
    ledger = AuditLedger(conn)
    ledger.initialize()
    conn.execute('CREATE SCHEMA IF NOT EXISTS "gold"')
    conn.execute(
        'CREATE TABLE "gold"."spot_feature_builds" (build_id VARCHAR, published_at TIMESTAMPTZ)'
    )
    conn.execute(
        'CREATE TABLE "gold"."multi_timeframe_builds" (build_id VARCHAR, published_at TIMESTAMPTZ)'
    )
    conn.execute(
        'CREATE TABLE "gold"."vrp_builds" (build_id VARCHAR, published_at TIMESTAMPTZ)'
    )
    conn.execute(
        """
        CREATE TABLE "gold"."option_chain_feature_sets" (
            feature_revision_id VARCHAR, silver_revision_id VARCHAR,
            feature_context BLOB, feature_context_sha256 VARCHAR, recorded_at TIMESTAMPTZ
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE "gold"."option_chain_feature_attempts" (
            feature_revision_id VARCHAR, job_id VARCHAR, recorded_at TIMESTAMPTZ
        )
        """
    )
    conn.execute(
        """
        CREATE TABLE "gold"."option_chain_feature_observations" (
            feature_revision_id VARCHAR, feature_ordinal BIGINT,
            feature_record BLOB, recorded_at TIMESTAMPTZ
        )
        """
    )

    market = datetime.now(UTC) - timedelta(minutes=10)
    commands = {
        "spot_features": context.MEMBER_COMMANDS["spot_features"],
        "multi_timeframe": context.MEMBER_COMMANDS["multi_timeframe"],
        "har_rv": context.MEMBER_COMMANDS["har_rv"],
        "vrp": context.MEMBER_COMMANDS["vrp"],
        "institutional_regime": context.MEMBER_COMMANDS["institutional_regime"],
    }
    job_ids = {
        "spot_features": _job(
            ledger,
            commands["spot_features"],
            f"NSE:NIFTY:{market.date().isoformat()}",
            config_hash="a" * 64,
        ),
        "multi_timeframe": _job(
            ledger,
            commands["multi_timeframe"],
            f"NSE:NIFTY:15m,60m:{market.isoformat()}",
            config_hash="c" * 64,
        ),
        "har_rv": _job(
            ledger,
            commands["har_rv"],
            f"NSE:NIFTY:{market.isoformat()}",
            config_hash="d" * 64,
        ),
        "vrp": _job(ledger, commands["vrp"], "NSE:NIFTY:vrp"),
        "institutional_regime": _job(
            ledger, commands["institutional_regime"], "NSE:NIFTY:regime"
        ),
    }

    silver_revision = "e" * 64
    silver_context = "f" * 64
    recording_fingerprint = "9" * 64
    bronze_pins = {
        "snapshot_id": "snapshot-1",
        "capture_event_id": "capture-1",
        "envelope_hash": "1" * 64,
        "recording_fingerprint": recording_fingerprint,
        "source_label": "kite_live_option_chain:test",
    }
    option_document = {
        "version": OPTION_CHAIN_VERSION,
        "silver_revision_id": silver_revision,
        "silver_context_sha256": silver_context,
        "silver_audit_job_id": "silver-audit-job",
        "silver_audit_verified": True,
        "bronze_pins": bronze_pins,
        "feature": {
            "version": OPTION_CHAIN_VERSION,
            "ts": market.isoformat(),
            "underlying": "NIFTY",
            "quality_status": "VALID",
            "decision_eligibility_asserted": False,
        },
    }
    option_raw = _canonical(option_document)
    option_id = _sha(
        _canonical(
            [OPTION_CHAIN_VERSION, silver_revision, silver_context, recording_fingerprint]
        )
    )
    option_job = _job(
        ledger,
        context.OPTION_CHAIN_COMMAND,
        f"sha256:{option_id}",
        config_hash=_sha(option_raw),
    )
    job_ids["option_chain"] = option_job
    knowledge = datetime.now(UTC)

    spot_id, multi_id, har_id, vrp_id, regime_id = (
        "1" * 64, "2" * 64, "3" * 64, "4" * 64, "5" * 64
    )
    spot = {
        "build_id": spot_id,
        "payload": {
            "version": "medallion-spot-features-gold@2",
            "instrument": "NSE:NIFTY",
            "instrument_token": 256265,
            "session_date": market.date().isoformat(),
            "features": {"close": 24000.0},
        },
        "payload_sha256": "6" * 64,
        "source_manifest_sha256": "a" * 64,
        "source_pins": [],
        "market_as_of": market,
        "as_of": knowledge - timedelta(seconds=2),
        "job_id": job_ids["spot_features"],
        "decision_eligibility_asserted": False,
    }
    multi = {
        "build_id": multi_id,
        "payload": {
            "version": "medallion-multi-timeframe-gold@1",
            "instrument": "NSE:NIFTY",
            "instrument_token": 256265,
            "timeframes": ["15m", "60m"],
        },
        "payload_sha256": "7" * 64,
        "source_manifest_sha256": "c" * 64,
        "source_pins": [],
        "market_as_of": market,
        "knowledge_cutoff": knowledge - timedelta(seconds=2),
        "job_id": job_ids["multi_timeframe"],
        "decision_eligibility_asserted": False,
    }
    har = {
        "build_id": har_id,
        "payload": {
            "version": "medallion-har-rv-gold@2",
            "instrument": "NSE:NIFTY",
            "instrument_token": 256265,
        },
        "payload_sha256": "8" * 64,
        "source_manifest_sha256": "d" * 64,
        "source_pins": [],
        "market_as_of": market,
        "as_of": knowledge - timedelta(seconds=2),
        "knowledge_cutoff": knowledge - timedelta(seconds=2),
        "published_at": knowledge - timedelta(seconds=1),
        "job_id": job_ids["har_rv"],
        "decision_eligibility_asserted": False,
    }
    vrp = {
        "build_id": vrp_id,
        "payload": {"version": "medallion-vrp-gold@1", "underlying": "NIFTY"},
        "payload_sha256": "9" * 64,
        "market_as_of": market,
        "as_of": knowledge - timedelta(seconds=2),
        "knowledge_cutoff": knowledge - timedelta(seconds=2),
        "iv30_observation_id": "iv30-observation",
        "iv30_surface_sha256": "b" * 64,
        "har_rv_build_id": har_id,
        "har_rv_payload_sha256": har["payload_sha256"],
        "job_id": job_ids["vrp"],
        "decision_eligibility_asserted": False,
    }
    regime = {
        "build_id": regime_id,
        "payload": {
            "version": "medallion-institutional-regime-gold@1",
            "underlying": "NIFTY",
            "market_as_of": market.isoformat(),
            "knowledge_cutoff": (knowledge - timedelta(seconds=2)).isoformat(),
            "source_manifest_sha256": "c" * 64,
            "source_pins": {
                "native_surface_recording": "1" * 64,
                "india_vix_history_file": "2" * 64,
                "daily_candle_manifest": "3" * 64,
                "rr25_history_manifest": "4" * 64,
            },
        },
        "payload_sha256": "a" * 64,
        "job_id": job_ids["institutional_regime"],
        "published_at": knowledge - timedelta(seconds=1),
        "decision_eligibility_asserted": False,
    }
    monkeypatch.setattr(context, "read_spot_features_gold", lambda _conn, *, build_id: spot)
    monkeypatch.setattr(context, "read_multi_timeframe_gold", lambda _conn, *, build_id: multi)
    monkeypatch.setattr(context, "read_har_rv_gold", lambda _conn, *, build_id: har)
    monkeypatch.setattr(context.medallion_vrp_gold, "read_vrp_gold", lambda _conn, *, build_id: vrp)
    monkeypatch.setattr(context.medallion_regime_gold, "read", lambda _conn, *, build_id: regime)

    conn.execute(
        'INSERT INTO "gold"."spot_feature_builds" VALUES (?,?)',
        [spot_id, knowledge - timedelta(seconds=1)],
    )
    conn.execute(
        'INSERT INTO "gold"."multi_timeframe_builds" VALUES (?,?)',
        [multi_id, knowledge - timedelta(seconds=1)],
    )
    conn.execute(
        'INSERT INTO "gold"."vrp_builds" VALUES (?,?)',
        [vrp_id, knowledge - timedelta(seconds=1)],
    )
    conn.execute(
        'INSERT INTO "gold"."option_chain_feature_sets" VALUES (?,?,?,?,?)',
        [option_id, silver_revision, option_raw, _sha(option_raw), knowledge - timedelta(seconds=3)],
    )
    conn.execute(
        'INSERT INTO "gold"."option_chain_feature_attempts" VALUES (?,?,?)',
        [option_id, option_job, knowledge - timedelta(seconds=2)],
    )
    conn.execute(
        'INSERT INTO "gold"."option_chain_feature_observations" VALUES (?,?,?,?)',
        [option_id, 0, option_raw, knowledge - timedelta(seconds=1)],
    )
    return conn, {
        "spot_features": spot_id,
        "multi_timeframe": multi_id,
        "har_rv": har_id,
        "vrp": vrp_id,
        "institutional_regime": regime_id,
        "option_chain": option_id,
    }, market, knowledge


def test_context_binds_immutable_evidence_policy_and_six_evaluation_pins(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, pins, market, knowledge = _fixture(monkeypatch)
    policy = {
        "strategy_id": "iron_condor_monitor",
        "strategy_config": {"strategy_type": "iron_condor", "enabled": True},
        "policy_id": "iron-condor-evidence-policy",
        "policy_version": "1",
        "family_roles": {family: "observation" for family in context.medallion_evidence_registry.FAMILY_DEFINITIONS},
    }
    try:
        receipt = context.publish(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            market_as_of=market,
            knowledge_cutoff=knowledge,
            feature_set_version="nse-decision-context-v1",
            member_build_ids=pins,
            evidence_policy=policy,
            actor_id="context-test",
            code_revision="a" * 40,
        )
        record = context.read(conn, bundle_id=receipt["bundle_id"])
        evidence = record["payload"]["evidence"]
        assert evidence["decision_eligibility_asserted"] is False
        assert set(evidence["evaluations"]) == set(context.MEMBER_KEYS)
        assert evidence["policy_snapshot"]["strategy_id"] == "iron_condor_monitor"
        assert evidence["policy_impact"]["strategy_config"] == policy["strategy_config"]
        assert evidence["policy_impact"]["decision_eligibility_asserted"] is False
        assert conn.execute('SELECT count(*) FROM "gold"."evidence_evaluations"').fetchone()[0] == 6
        replayed = context.replay(
            conn,
            bundle_id=receipt["bundle_id"],
            actor_id="context-test",
            code_revision="a" * 40,
        )
        assert replayed["status"] == "REPLAYED"
        assert replayed["bundle_id"] == receipt["bundle_id"]
    finally:
        conn.close()


def test_legacy_evidence_context_replay_does_not_add_policy_impact(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, pins, market, knowledge = _fixture(monkeypatch)
    policy = {
        "strategy_id": "iron_condor_monitor",
        "strategy_config": {"strategy_type": "iron_condor", "enabled": True},
        "policy_id": "iron-condor-evidence-policy",
        "policy_version": "1",
        "family_roles": {
            family: "observation"
            for family in context.medallion_evidence_registry.FAMILY_DEFINITIONS
        },
        "policy_impact_enabled": False,
    }
    try:
        receipt = context.publish(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            market_as_of=market,
            knowledge_cutoff=knowledge,
            feature_set_version="nse-decision-context-v1",
            member_build_ids=pins,
            evidence_policy=policy,
            actor_id="context-test",
            code_revision="a" * 40,
        )
        record = context.read(conn, bundle_id=receipt["bundle_id"])
        assert "policy_impact" not in record["payload"]["evidence"]
        replayed = context.replay(
            conn,
            bundle_id=receipt["bundle_id"],
            actor_id="context-test",
            code_revision="a" * 40,
        )
        assert replayed["status"] == "REPLAYED"
        assert replayed["bundle_id"] == receipt["bundle_id"]
    finally:
        conn.close()


def test_context_publication_is_atomic_immutable_and_exactly_retryable(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, pins, market, knowledge = _fixture(monkeypatch)
    try:
        receipt = context.publish(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            market_as_of=market,
            knowledge_cutoff=knowledge,
            feature_set_version="nse-decision-context-v1",
            member_build_ids=pins,
            actor_id="context-test",
            code_revision="a" * 40,
        )
        assert receipt["status"] == "PUBLISHED"
        assert receipt["decision_eligibility_asserted"] is False
        record = context.read(conn, bundle_id=receipt["bundle_id"])
        assert record["publication_asserted"] is True
        assert record["decision_eligibility_asserted"] is False
        assert set(record["members"]) == set(context.MEMBER_KEYS)
        assert context.read_head(conn, symbol="NIFTY")["bundle_id"] == receipt["bundle_id"]
        assert len(context.pending_outbox(conn)) == 1
        replayed = context.replay(
            conn,
            bundle_id=receipt["bundle_id"],
            actor_id="context-test",
            code_revision="a" * 40,
        )
        assert replayed["status"] == "REPLAYED"
        assert replayed["decision_eligibility_asserted"] is False

        retry = context.publish(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            market_as_of=market,
            knowledge_cutoff=knowledge,
            feature_set_version="nse-decision-context-v1",
            member_build_ids=pins,
            actor_id="context-test",
            code_revision="a" * 40,
        )
        assert retry["status"] == "ALREADY_PUBLISHED"
        assert retry["bundle_id"] == receipt["bundle_id"]
        assert conn.execute(
            'SELECT publication_seq FROM "gold"."decision_context_heads" WHERE symbol=?',
            ["NIFTY"],
        ).fetchone() == (1,)
        assert conn.execute(
            "SELECT count(*) FROM medallion_audit.decision_context_outbox"
        ).fetchone() == (1,)
    finally:
        conn.close()


def test_context_rejects_incomplete_exact_member_set() -> None:
    conn = duckdb.connect(":memory:")
    try:
        with pytest.raises(context.DecisionContextRejected, match="EXACT_MEMBER_PINS_REQUIRED"):
            context.publish(
                conn,
                symbol="NIFTY",
                instrument_token=256265,
                market_as_of=datetime.now(UTC),
                knowledge_cutoff=datetime.now(UTC),
                feature_set_version="nse-decision-context-v1",
                member_build_ids={"spot_features": "1" * 64},
                actor_id="context-test",
                code_revision="a" * 40,
            )
    finally:
        conn.close()


def test_context_rejects_future_member_market_data(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, pins, market, knowledge = _fixture(monkeypatch)
    try:
        original = context.read_spot_features_gold

        def future_spot(_conn: Any, *, build_id: str) -> dict[str, Any]:
            record = original(_conn, build_id=build_id)
            record["market_as_of"] = market + timedelta(seconds=1)
            return record

        monkeypatch.setattr(context, "read_spot_features_gold", future_spot)
        with pytest.raises(context.DecisionContextRejected, match="SPOT_FEATURES_OUTSIDE_CUTOFF"):
            context.publish(
                conn,
                symbol="NIFTY",
                instrument_token=256265,
                market_as_of=market,
                knowledge_cutoff=knowledge,
                feature_set_version="nse-decision-context-v1",
                member_build_ids=pins,
                actor_id="context-test",
                code_revision="a" * 40,
            )
    finally:
        conn.close()

def test_context_requires_freshness_assessment_when_governed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, pins, market, knowledge = _fixture(monkeypatch)
    try:
        with pytest.raises(
            context.DecisionContextRejected,
            match="DECISION_CONTEXT_FRESHNESS_ASSESSMENT_REQUIRED",
        ):
            context.publish(
                conn,
                symbol="NIFTY",
                instrument_token=256265,
                market_as_of=market,
                knowledge_cutoff=knowledge,
                feature_set_version="nse-decision-context-v1",
                member_build_ids=pins,
                require_freshness_assessment=True,
                actor_id="context-test",
                code_revision="a" * 40,
            )
        assert conn.execute(
            'SELECT count(*) FROM information_schema.tables '
            "WHERE table_schema='gold' AND table_name='decision_context_bundles'"
        ).fetchone() == (0,)
    finally:
        conn.close()


def test_context_persists_exact_validated_freshness_assessment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, pins, market, knowledge = _fixture(monkeypatch)
    policy = {"policy_id": "test-freshness", "policy_version": "1", "mode": "enforce"}
    policy_sha = _sha(_canonical(policy))
    assessment = {
        "policy_id": policy["policy_id"],
        "policy_version": policy["policy_version"],
        "policy": policy,
        "policy_sha256": policy_sha,
        "mode": "enforce",
        "families": {
            family: {"build_id": pins[family], "status": "FRESH"}
            for family in context.MEMBER_KEYS
        },
        "all_fresh": True,
        "publication_allowed": True,
        "decision_eligibility_asserted": False,
    }
    try:
        receipt = context.publish(
            conn,
            symbol="NIFTY",
            instrument_token=256265,
            market_as_of=market,
            knowledge_cutoff=knowledge,
            feature_set_version="nse-decision-context-v1",
            member_build_ids=pins,
            freshness_assessment=assessment,
            require_freshness_assessment=True,
            actor_id="context-test",
            code_revision="a" * 40,
        )
        record = context.read(conn, bundle_id=receipt["bundle_id"])
        assert record["payload"]["freshness_assessment"] == assessment
        assert record["decision_eligibility_asserted"] is False
    finally:
        conn.close()


def test_context_rejects_freshness_assessment_with_false_freshness_summary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, pins, market, knowledge = _fixture(monkeypatch)
    policy = {"policy_id": "test-freshness", "policy_version": "1", "mode": "enforce"}
    assessment = {
        "policy_id": policy["policy_id"],
        "policy_version": policy["policy_version"],
        "policy": policy,
        "policy_sha256": _sha(_canonical(policy)),
        "mode": "enforce",
        "families": {
            family: {"build_id": pins[family], "status": "FRESH"}
            for family in context.MEMBER_KEYS
        },
        "all_fresh": False,
        "publication_allowed": True,
        "decision_eligibility_asserted": False,
    }
    try:
        with pytest.raises(
            context.DecisionContextRejected,
            match="DECISION_CONTEXT_FRESHNESS_SUMMARY_MISMATCH",
        ):
            context.publish(
                conn,
                symbol="NIFTY",
                instrument_token=256265,
                market_as_of=market,
                knowledge_cutoff=knowledge,
                feature_set_version="nse-decision-context-v1",
                member_build_ids=pins,
                freshness_assessment=assessment,
                require_freshness_assessment=True,
                actor_id="context-test",
                code_revision="a" * 40,
            )
    finally:
        conn.close()


def test_context_rejects_legacy_enriched_option_stream_source(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    conn, pins, market, knowledge = _fixture(monkeypatch)
    try:
        raw_value = conn.execute(
            """
            SELECT feature_context
            FROM "gold"."option_chain_feature_sets"
            WHERE feature_revision_id=?
            """,
            [pins["option_chain"]],
        ).fetchone()[0]
        document = json.loads(bytes(raw_value))
        document["bronze_pins"]["source_label"] = "kite_live_option_stream:legacy"
        raw = _canonical(document)
        digest = _sha(raw)
        conn.execute(
            """
            UPDATE "gold"."option_chain_feature_sets"
            SET feature_context=?, feature_context_sha256=?
            WHERE feature_revision_id=?
            """,
            [raw, digest, pins["option_chain"]],
        )
        conn.execute(
            """
            UPDATE "gold"."option_chain_feature_observations"
            SET feature_record=?
            WHERE feature_revision_id=?
            """,
            [raw, pins["option_chain"]],
        )
        job_id = conn.execute(
            'SELECT job_id FROM "gold"."option_chain_feature_attempts" WHERE feature_revision_id=?',
            [pins["option_chain"]],
        ).fetchone()[0]
        conn.execute(
            "UPDATE medallion_audit.jobs SET config_hash=? WHERE job_id=?",
            [digest, job_id],
        )

        with pytest.raises(
            context.DecisionContextRejected,
            match="DECISION_CONTEXT_OPTION_CHAIN_CONTEXT_INVALID",
        ):
            context._option_chain_feature_member(
                conn,
                feature_revision_id=pins["option_chain"],
                symbol="NIFTY",
                market_as_of=market,
                knowledge_cutoff=knowledge,
            )
    finally:
        conn.close()

def test_native_black76_artifact_lookup_treats_uninitialized_gold_table_as_absent():
    conn = duckdb.connect(":memory:")
    conn.execute("CREATE SCHEMA gold")
    try:
        assert not research_gold_black76_store.research_gold_black76_artifact_exists_owner(
            conn,
            artifact_id="a" * 64,
        )
    finally:
        conn.close()

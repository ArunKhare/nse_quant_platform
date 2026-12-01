from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from nse_quant.analytics import constant_maturity_inputs as cm
from nse_quant.data_platform import (
    medallion_vrp_gold as vrp_gold,
    research_gold_black76,
    research_gold_black76_store,
)
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.research.har_realized_volatility import (
    HAR_RV_CALIBRATION_VERSION,
    HAR_RV_HORIZON_DAYS,
    HAR_RV_MEASURE,
    HAR_RV_METHOD,
    HAR_RV_VERSION,
)


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False, ensure_ascii=False).encode()


def _inputs(as_of: datetime) -> tuple[dict[str, object], str, dict[str, object], dict[str, object]]:
    surface_as_of = as_of - timedelta(seconds=30)
    source_time = surface_as_of - timedelta(seconds=10)
    iv_document: dict[str, object] = {
        "version": research_gold_black76.VERSION,
        "artifact_id": "a" * 64,
        "evidence_pins": {
            "source_artifact_id": "b" * 64,
            "source_artifact_sha256": "c" * 64,
            "calendar_sha256": "d" * 64,
            "forward_sha256": "e" * 64,
            "rate_sha256": "f" * 64,
            "snapshot_ts": surface_as_of.isoformat(),
        },
        "decision_eligibility_asserted": False,
    }
    iv_digest = _sha(research_gold_black76._canonical(iv_document))
    iv_result: dict[str, object] = {
        "underlying": "NIFTY",
        "version": cm.VERSION,
        "iv_source": "internal_cm",
        "mode": "observation",
        "decision_eligibility_asserted": False,
        "as_of": surface_as_of.isoformat(),
        "source_time": source_time.isoformat(),
        "received_at": (source_time + timedelta(seconds=2)).isoformat(),
        "iv30": {
            "days": 30,
            "iv": 0.30,
            "lower_expiry": (surface_as_of + timedelta(days=7)).isoformat(),
            "upper_expiry": (surface_as_of + timedelta(days=40)).isoformat(),
            "upper_weight": 0.70,
        },
        "calendar_reference_id": "1" * 64,
        "forward_reference_ids": ["2" * 64],
        "used_tokens": [12345, 12346],
    }
    har_payload: dict[str, object] = {
        "version": "medallion-har-rv-gold@2",
        "instrument": "NSE:NIFTY",
        "decision_eligibility_asserted": False,
        "as_of": (as_of - timedelta(seconds=5)).isoformat(),
        "market_as_of": (as_of - timedelta(days=1)).isoformat(),
        "knowledge_cutoff": (as_of - timedelta(seconds=5)).isoformat(),
        "har_rv_forecast": {
            "method": HAR_RV_METHOD,
            "version": HAR_RV_VERSION,
            "horizon_days": HAR_RV_HORIZON_DAYS,
            "forecast_annualized_volatility": 0.20,
            "diagnostic_only": True,
            "gate_eligible": False,
        },
        "calibration": {
            "version": HAR_RV_CALIBRATION_VERSION,
            "samples": 30,
            "gate_margin_eligible": True,
            "diagnostic_only": False,
            "absolute_error_p90": 0.01,
        },
    }
    har_record: dict[str, object] = {
        "build_id": "3" * 64,
        "payload": har_payload,
        "payload_sha256": "4" * 64,
        "source_manifest_sha256": "5" * 64,
        "as_of": datetime.fromisoformat(str(har_payload["as_of"])),
        "market_as_of": datetime.fromisoformat(str(har_payload["market_as_of"])),
        "knowledge_cutoff": datetime.fromisoformat(str(har_payload["knowledge_cutoff"])),
    }
    return iv_document, iv_digest, iv_result, har_record


def _patch_sources(monkeypatch, iv_result, har_record) -> None:
    monkeypatch.setattr(
        vrp_gold.research_gold_black76,
        "replay_research_gold_black76_bundle",
        lambda _document, expected_sha256: iv_result,
    )
    monkeypatch.setattr(
        vrp_gold.research_gold_black76_store,
        "_verify_audit",
        lambda *_args, **_kwargs: None,
    )
    monkeypatch.setattr(
        vrp_gold,
        "read_har_rv_gold",
        lambda _conn, build_id: har_record,
    )


def _seed_iv_table(conn, iv_document, iv_digest, as_of):
    conn.execute(
        """
        CREATE TABLE gold.research_black76_surface_artifacts (
            artifact_id VARCHAR, artifact_sha256 VARCHAR, payload BLOB,
            available_at TIMESTAMPTZ, recorded_at TIMESTAMPTZ, job_id VARCHAR
        )
        """
    )
    available = datetime.fromisoformat(iv_document["evidence_pins"]["snapshot_ts"])
    conn.execute(
        "INSERT INTO gold.research_black76_surface_artifacts VALUES (?, ?, ?, ?, ?, ?)",
        [
            iv_document["artifact_id"], iv_digest,
            research_gold_black76._canonical(iv_document), available,
            as_of - timedelta(seconds=1), "6" * 64,
        ],
    )


def test_native_vrp_gold_publishes_from_exact_internal_iv30_and_calibrated_har(monkeypatch) -> None:
    as_of = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    iv_document, iv_digest, iv_result, har_record = _inputs(as_of)
    _patch_sources(monkeypatch, iv_result, har_record)
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        _seed_iv_table(conn, iv_document, iv_digest, as_of)
        result = vrp_gold.publish_vrp_gold(
            conn,
            underlying="NIFTY",
            iv30_artifact_id=str(iv_document["artifact_id"]),
            iv30_expected_sha256=iv_digest,
            har_rv_build_id=str(har_record["build_id"]),
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            configured_minimum_vrp=0.0,
            actor_id="test-owner",
            code_revision="a" * 40,
        )
        assert result["status"] == "PUBLISHED"
        assert result["gate_available"] is True
        assert result["gate_passed"] is True
        assert result["variance_risk_premium"] == pytest.approx(0.05)
        assert result["effective_minimum_vrp"] == pytest.approx(0.01)
        assert result["decision_eligibility_asserted"] is False
        build_id = str(result["build_id"])
        stored = vrp_gold.read_vrp_gold(conn, build_id=build_id)
        assert stored["payload"]["iv30"]["source"] == "internal_cm"
        assert stored["payload"]["har_rv"]["calibration_samples"] == 30
        assert stored["payload"]["gate"]["passed"] is True
        replay = vrp_gold.replay_vrp_gold(
            conn, build_id=build_id, actor_id="test-owner", code_revision="a" * 40
        )
        assert replay["status"] == "REPLAYED"
        assert vrp_gold.publish_vrp_gold(
            conn,
            underlying="NIFTY",
            iv30_artifact_id=str(iv_document["artifact_id"]),
            iv30_expected_sha256=iv_digest,
            har_rv_build_id=str(har_record["build_id"]),
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            configured_minimum_vrp=0.0,
            actor_id="test-owner",
            code_revision="a" * 40,
        )["status"] == "ALREADY_PUBLISHED"
    finally:
        conn.close()


def test_native_vrp_gold_rejects_india_vix_or_non_internal_iv_source(monkeypatch) -> None:
    as_of = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    iv_document, iv_digest, iv_result, har_record = _inputs(as_of)
    iv_result["iv_source"] = "india_vix"
    _patch_sources(monkeypatch, iv_result, har_record)
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        _seed_iv_table(conn, iv_document, iv_digest, as_of)
        with pytest.raises(vrp_gold.VRPGoldRejected, match="SOURCE_OR_UNDERLYING"):
            vrp_gold.publish_vrp_gold(
                conn,
                underlying="NIFTY",
                iv30_artifact_id=str(iv_document["artifact_id"]),
                iv30_expected_sha256=iv_digest,
                har_rv_build_id=str(har_record["build_id"]),
                as_of=as_of,
                evaluated_at=as_of + timedelta(seconds=1),
                configured_minimum_vrp=0.0,
                actor_id="test-owner",
                code_revision="a" * 40,
            )
    finally:
        conn.close()


def test_native_vrp_gold_rejects_uncalibrated_har_forecast(monkeypatch) -> None:
    as_of = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    iv_document, iv_digest, iv_result, har_record = _inputs(as_of)
    har_record["payload"]["calibration"]["gate_margin_eligible"] = False
    _patch_sources(monkeypatch, iv_result, har_record)
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        _seed_iv_table(conn, iv_document, iv_digest, as_of)
        with pytest.raises(vrp_gold.VRPGoldRejected, match="CALIBRATION_NOT_ELIGIBLE"):
            vrp_gold.publish_vrp_gold(
                conn,
                underlying="NIFTY",
                iv30_artifact_id=str(iv_document["artifact_id"]),
                iv30_expected_sha256=iv_digest,
                har_rv_build_id=str(har_record["build_id"]),
                as_of=as_of,
                evaluated_at=as_of + timedelta(seconds=1),
                configured_minimum_vrp=0.0,
                actor_id="test-owner",
                code_revision="a" * 40,
            )
    finally:
        conn.close()


def test_native_vrp_gold_reader_rejects_payload_tampering(monkeypatch) -> None:
    as_of = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    iv_document, iv_digest, iv_result, har_record = _inputs(as_of)
    _patch_sources(monkeypatch, iv_result, har_record)
    conn = duckdb.connect(":memory:")
    try:
        AuditLedger(conn).initialize()
        _seed_iv_table(conn, iv_document, iv_digest, as_of)
        result = vrp_gold.publish_vrp_gold(
            conn,
            underlying="NIFTY",
            iv30_artifact_id=str(iv_document["artifact_id"]),
            iv30_expected_sha256=iv_digest,
            har_rv_build_id=str(har_record["build_id"]),
            as_of=as_of,
            evaluated_at=as_of + timedelta(seconds=1),
            configured_minimum_vrp=0.0,
            actor_id="test-owner",
            code_revision="a" * 40,
        )
        conn.execute(
            'UPDATE "gold"."vrp_builds" SET payload=? WHERE build_id=?',
            [b"{}", result["build_id"]],
        )
        with pytest.raises(vrp_gold.VRPGoldRejected, match="INTEGRITY_FAILURE"):
            vrp_gold.read_vrp_gold(conn, build_id=str(result["build_id"]))
    finally:
        conn.close()

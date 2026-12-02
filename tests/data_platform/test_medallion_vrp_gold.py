from __future__ import annotations

from datetime import UTC, datetime, timedelta

import duckdb
import pytest

from nse_quant.analytics import constant_maturity_inputs as cm
from nse_quant.data_platform import medallion_vrp_gold as vrp_gold
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.research.har_realized_volatility import (
    HAR_RV_CALIBRATION_VERSION,
    HAR_RV_HORIZON_DAYS,
    HAR_RV_METHOD,
    HAR_RV_VERSION,
)


def _payload_datetime(payload: dict[str, object], key: str) -> datetime:
    value = payload.get(key)
    assert isinstance(value, str)
    return datetime.fromisoformat(value)


def _inputs(as_of: datetime):
    surface_as_of = as_of - timedelta(seconds=30)
    source_time = surface_as_of - timedelta(seconds=10)
    recording = {"version": "native-s2-surface-recording@1"}
    iv_result = {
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
    har_payload = {
        "version": "medallion-har-rv-gold@2",
        "instrument": "NSE:NIFTY",
        "decision_eligibility_asserted": False,
        "as_of": (as_of - timedelta(seconds=5)).isoformat(),
        "market_as_of": (as_of - timedelta(days=1)).isoformat(),
        "knowledge_cutoff": (as_of - timedelta(seconds=5)).isoformat(),
        "evaluated_at": (as_of - timedelta(seconds=4)).isoformat(),
        "published_at": (as_of - timedelta(seconds=2)).isoformat(),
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
    har_record = {
        "build_id": "3" * 64,
        "payload": har_payload,
        "payload_sha256": "4" * 64,
        "source_manifest_sha256": "5" * 64,
        "as_of": _payload_datetime(har_payload, "as_of"),
        "market_as_of": _payload_datetime(har_payload, "market_as_of"),
        "knowledge_cutoff": _payload_datetime(har_payload, "knowledge_cutoff"),
        "evaluated_at": _payload_datetime(har_payload, "evaluated_at"),
        "published_at": _payload_datetime(har_payload, "published_at"),
    }
    return recording, iv_result, har_record


def _patch_sources(monkeypatch, recording, iv_result, har_record) -> None:
    monkeypatch.setattr(
        vrp_gold.native_surface_recording,
        "read_recording_metadata_owner",
        lambda _conn, observation_id, expected_sha256: (recording, "6" * 64),
    )
    monkeypatch.setattr(
        vrp_gold.native_surface_recording,
        "replay_medallion_owner",
        lambda _conn, observation_id, expected_sha256: iv_result,
    )
    monkeypatch.setattr(
        vrp_gold,
        "read_har_rv_gold",
        lambda _conn, build_id: har_record,
    )


def _initialize_test_conn(conn, as_of: datetime) -> None:
    AuditLedger(conn).initialize()
    conn.execute(
        "INSERT INTO medallion_audit.job_events VALUES (?, 3, 'SUCCEEDED', ?, NULL)",
        ["6" * 64, as_of - timedelta(seconds=20)],
    )


def _publish(
    conn,
    as_of: datetime,
    *,
    max_iv30_age_seconds: float = 300.0,
    max_daily_close_age_days: int = 5,
):
    return vrp_gold.publish_vrp_gold(
        conn,
        underlying="NIFTY",
        iv30_observation_id="a" * 64,
        iv30_surface_sha256="b" * 64,
        har_rv_build_id="3" * 64,
        as_of=as_of,
        evaluated_at=as_of + timedelta(seconds=1),
        configured_minimum_vrp=0.0,
        actor_id="test-owner",
        code_revision="a" * 40,
        max_iv30_age_seconds=max_iv30_age_seconds,
        max_daily_close_age_days=max_daily_close_age_days,
    )


def test_native_vrp_gold_publishes_from_exact_internal_iv30_and_calibrated_har(monkeypatch) -> None:
    as_of = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    recording, iv_result, har_record = _inputs(as_of)
    _patch_sources(monkeypatch, recording, iv_result, har_record)
    conn = duckdb.connect(":memory:")
    try:
        _initialize_test_conn(conn, as_of)
        result = _publish(
            conn, as_of, max_iv30_age_seconds=120.0, max_daily_close_age_days=3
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
        assert stored["payload"]["iv30"]["observation_id"] == "a" * 64
        assert stored["payload"]["har_rv"]["calibration_samples"] == 30
        assert stored["payload"]["gate"]["passed"] is True
        replay = vrp_gold.replay_vrp_gold(
            conn, build_id=build_id, actor_id="test-owner", code_revision="a" * 40
        )
        assert replay["status"] == "REPLAYED"
        assert _publish(
            conn, as_of, max_iv30_age_seconds=120.0, max_daily_close_age_days=3
        )["status"] == "ALREADY_PUBLISHED"
    finally:
        conn.close()


def test_native_vrp_gold_rejects_india_vix_or_non_internal_iv_source(monkeypatch) -> None:
    as_of = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    recording, iv_result, har_record = _inputs(as_of)
    iv_result["iv_source"] = "india_vix"
    _patch_sources(monkeypatch, recording, iv_result, har_record)
    conn = duckdb.connect(":memory:")
    try:
        _initialize_test_conn(conn, as_of)
        with pytest.raises(vrp_gold.VRPGoldRejected, match="INELIGIBLE"):
            _publish(conn, as_of)
    finally:
        conn.close()


def test_native_vrp_gold_rejects_uncalibrated_har_forecast(monkeypatch) -> None:
    as_of = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    recording, iv_result, har_record = _inputs(as_of)
    har_record["payload"]["calibration"]["gate_margin_eligible"] = False
    _patch_sources(monkeypatch, recording, iv_result, har_record)
    conn = duckdb.connect(":memory:")
    try:
        _initialize_test_conn(conn, as_of)
        with pytest.raises(vrp_gold.VRPGoldRejected, match="CALIBRATION_NOT_ELIGIBLE"):
            _publish(conn, as_of)
    finally:
        conn.close()


def test_native_vrp_gold_reader_rejects_payload_tampering(monkeypatch) -> None:
    as_of = datetime(2026, 12, 1, 10, 0, tzinfo=UTC)
    recording, iv_result, har_record = _inputs(as_of)
    _patch_sources(monkeypatch, recording, iv_result, har_record)
    conn = duckdb.connect(":memory:")
    try:
        _initialize_test_conn(conn, as_of)
        result = _publish(conn, as_of)
        conn.execute(
            'UPDATE "gold"."vrp_builds" SET payload=? WHERE build_id=?',
            [b"{}", result["build_id"]],
        )
        with pytest.raises(vrp_gold.VRPGoldRejected, match="INTEGRITY_FAILURE"):
            vrp_gold.read_vrp_gold(conn, build_id=str(result["build_id"]))
    finally:
        conn.close()

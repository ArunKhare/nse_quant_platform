from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import UTC, date, datetime, timedelta

import duckdb
import pytest

from nse_quant.data_platform.medallion_regime_gold import (
    InstitutionalRegimeGoldRejected,
    publish,
    read,
    replay,
)
from nse_quant.research.institutional_regime_v5 import DailyValue, PriceDiagnostics

CODE = "a" * 40


def sha(value: str) -> str:
    return hashlib.sha256(value.encode()).hexdigest()


def inputs() -> dict:
    sessions: list[date] = []
    day = date(2025, 1, 1)
    while len(sessions) < 120:
        if day.weekday() < 5:
            sessions.append(day)
        day += timedelta(days=1)
    previous = PriceDiagnostics(date(2026, 11, 19), 15, 0.1, 70, 85, 50, 0.7, 1, 1, 1)
    return {
        "as_of": datetime(2026, 11, 23, 5, tzinfo=UTC),
        "surface_time": datetime(2026, 11, 23, 5, tzinfo=UTC),
        "iv30": 0.23,
        "iv90": 0.25,
        "iv30_source": "internal_cm",
        "eod_iv_close": DailyValue(date(2026, 11, 20), 0.23, "india_vix_eod"),
        "eod_iv_history": tuple(DailyValue(d, 0.10 + i * 0.001, "india_vix_eod") for i, d in enumerate(sessions)),
        "rr25": -0.03,
        "rr25_source": "surface_rr25",
        "rr25_history": tuple(DailyValue(d, -0.05 + i * 0.0002, "surface_rr25") for i, d in enumerate(sessions)),
        "previous_close": previous,
        "latest_close": replace(previous, session=date(2026, 11, 20)),
    }


def publish_one(conn, values=None, pins=None):
    cutoff = datetime(2026, 11, 23, 5, tzinfo=UTC)
    return publish(
        conn,
        underlying="NIFTY",
        inputs=values or inputs(),
        source_pins=pins
        or {
            "native_surface_recording": sha("s"),
            "india_vix_history_file": sha("v"),
            "daily_candle_manifest": sha("d"),
            "rr25_history_manifest": sha("r"),
        },
        market_as_of=cutoff,
        knowledge_cutoff=cutoff - timedelta(seconds=1),
        evaluated_at=cutoff + timedelta(seconds=1),
        actor_id="test",
        code_revision=CODE,
    )


def test_publish_read_replay_and_exact_retry():
    conn = duckdb.connect(":memory:")
    first = publish_one(conn)
    assert first["status"] == "PUBLISHED" and first["available"] is True
    assert first["decision_eligibility_asserted"] is False
    assert read(conn, build_id=first["build_id"])["regime_label"] == "HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP"
    assert replay(conn, build_id=first["build_id"])["status"] == "REPLAYED"
    assert publish_one(conn)["status"] == "ALREADY_PUBLISHED"
    conn.close()


def test_unavailable_classifier_result_is_stored_without_eligibility():
    conn = duckdb.connect(":memory:")
    values = inputs()
    values["eod_iv_history"] = ()
    result = publish_one(conn, values)
    assert result["status"] == "PUBLISHED" and result["available"] is False
    assert read(conn, build_id=result["build_id"])["decision_eligibility_asserted"] is False
    conn.close()


def test_source_pin_set_and_point_in_time_order_fail_closed():
    conn = duckdb.connect(":memory:")
    cutoff = inputs()["as_of"]
    with pytest.raises(InstitutionalRegimeGoldRejected, match="REGIME_SOURCE_PINS_INVALID"):
        publish_one(conn, pins={"vix": sha("v")})
    with pytest.raises(InstitutionalRegimeGoldRejected, match="REGIME_POINT_IN_TIME_ORDER_INVALID"):
        publish(
            conn,
            underlying="NIFTY",
            inputs=inputs(),
            source_pins={
                "native_surface_recording": sha("s"),
                "india_vix_history_file": sha("v"),
                "daily_candle_manifest": sha("d"),
                "rr25_history_manifest": sha("r"),
            },
            market_as_of=cutoff,
            knowledge_cutoff=cutoff + timedelta(seconds=1),
            evaluated_at=cutoff,
            actor_id="test",
            code_revision=CODE,
        )
    conn.close()


def test_payload_tampering_is_rejected():
    conn = duckdb.connect(":memory:")
    result = publish_one(conn)
    conn.execute(
        'UPDATE "gold"."institutional_regime_builds" SET payload=? WHERE build_id=?', [b"{}", result["build_id"]]
    )
    with pytest.raises(InstitutionalRegimeGoldRejected, match="REGIME_GOLD_INTEGRITY_FAILURE"):
        read(conn, build_id=result["build_id"])
    conn.close()

"""Research Gold to canonical Black-76 surface adapter tests."""

from __future__ import annotations

import json
import threading
from datetime import UTC, datetime, timedelta
from typing import Any

import duckdb
import pytest

from nse_quant.analytics import constant_maturity_inputs as cm
from nse_quant.data_platform import research_gold_black76 as adapter
from nse_quant.data_platform import research_gold_black76_quack as quack
from nse_quant.data_platform import research_gold_black76_store as store
from nse_quant.data_platform.native_option_chain_snapshot import canonical
from nse_quant.market_data.quack_snapshot_boundary import RESEARCH_BLACK76_READ_SQL


def _evidence(at: datetime):
    calendar: dict[str, Any] = {"source": "fixture-calendar", "available_at": at, "closes": []}
    forwards = []
    rates = {}
    observations: list[dict[str, object]] = []
    for expiry_days in (25, 40, 80, 100):
        close = at + timedelta(days=expiry_days)
        calendar["closes"].append(close)
        close_text = close.isoformat()
        rates[close_text] = {
            "annual_rate": 0.05,
            "convention": "annual_continuously_compounded",
            "source": "fixture-rate",
            "available_at": at,
        }
        forwards.append(
            {
                "expiry_close": close_text,
                "kind": "matched_forward_observation",
                "evidence": {
                    "underlying": "NIFTY",
                    "forward": 22000.0,
                    "source": "fixture-forward",
                    "source_time": at,
                    "received_at": at,
                },
            }
        )
        for kind in ("CE", "PE"):
            for strike in (
                20000.0,
                20500.0,
                21000.0,
                21500.0,
                22000.0,
                22500.0,
                23000.0,
                23500.0,
                24000.0,
            ):
                premium = cm.black76_price(22000.0, strike, expiry_days / 365, 0.05, 0.25, kind)
                quote = {
                    "instrument": {
                        "tradingsymbol": f"NIFTY-{expiry_days}-{kind}-{strike}",
                        "instrument_token": len(observations) + 1,
                        "underlying": "NIFTY",
                        "expiry": close.date().isoformat(),
                        "strike": strike,
                        "option_type": kind,
                        "lot_size": 25,
                    },
                    "ltp": premium,
                    "bid": premium,
                    "ask": premium,
                    "volume": 100,
                    "oi": 1000,
                    "exchange_ts": at.isoformat(),
                    "trade_ts": None,
                    "received_at": at.isoformat(),
                }
                observations.append(
                    {
                        "instrument_token": quote["instrument"]["instrument_token"],
                        "underlying": "NIFTY",
                        "expiry": close.date().isoformat(),
                        "strike": strike,
                        "option_type": kind,
                        "bid": premium,
                        "ask": premium,
                        "ts": at.isoformat(),
                        "quality_status": "VALID",
                        "payload_json": json.dumps(quote, sort_keys=True, separators=(",", ":")),
                    }
                )
    return calendar, forwards, rates, observations


def _source_artifact(at: datetime, observations: list[dict[str, object]]) -> dict[str, Any]:
    grouped: dict[str, list[int]] = {}
    for observation in observations:
        instrument_token = observation["instrument_token"]
        if type(instrument_token) is not int:
            raise AssertionError("fixture instrument_token must be an integer")
        grouped.setdefault(str(observation["expiry"]), []).append(instrument_token)
    snapshots = []
    for index, (expiry, tokens) in enumerate(sorted(grouped.items()), start=1):
        snapshots.append(
            {
                "source_label": "kite_live_option_chain:fixture",
                "snapshot_id": f"{index:064x}",
                "capture_event_id": f"{index + 10:064x}",
                "envelope_hash": f"{index + 20:064x}",
                "recording_fingerprint": f"{index + 30:064x}",
                "expiry": expiry,
                "silver_revision_id": f"{index + 40:064x}",
                "silver_job_id": f"silver-job-{index}",
                "instrument_tokens": sorted(tokens),
            }
        )
    source_pins = {
        "version": "native-option-chain-snapshot@1",
        "underlying": "NIFTY",
        "source_as_of": at.isoformat(),
        "snapshots": snapshots,
    }
    artifact_id = adapter._sha(adapter._canonical([adapter.SOURCE_VERSION, source_pins]))
    return {
        "version": adapter.SOURCE_VERSION,
        "artifact_id": artifact_id,
        "available_at": at.isoformat(),
        "underlying": "NIFTY",
        "observations": observations,
        "source_pins": source_pins,
        "source_quote_count": sum(len(item["instrument_tokens"]) for item in snapshots),
        "included_quote_count": len(observations),
        "excluded_quote_count": sum(len(item["instrument_tokens"]) for item in snapshots) - len(observations),
        "decision_eligibility_asserted": False,
    }


def _wrapped(kind, data):
    raw = canonical({"kind": kind, "data": data})
    return raw, adapter._sha(raw)


def test_black76_contract_greeks_match_finite_difference_sensitivities():
    forward, strike, years, rate, volatility = 22000.0, 22100.0, 0.25, 0.05, 0.24
    greeks = cm.black76_greeks(forward, strike, years, rate, volatility, "CE")
    step_forward = 0.5
    gamma_fd = (
        cm.black76_price(forward + step_forward, strike, years, rate, volatility, "CE")
        - 2 * cm.black76_price(forward, strike, years, rate, volatility, "CE")
        + cm.black76_price(forward - step_forward, strike, years, rate, volatility, "CE")
    ) / (step_forward * step_forward)
    assert greeks["gamma"] == pytest.approx(gamma_fd, rel=1e-5)

    step_volatility = 1e-4
    vega_fd = (
        cm.black76_price(forward, strike, years, rate, volatility + step_volatility, "CE")
        - cm.black76_price(forward, strike, years, rate, volatility - step_volatility, "CE")
    ) / (2 * step_volatility) / 100
    assert greeks["vega_per_vol_point"] == pytest.approx(vega_fd, rel=1e-6)

    step_years = 1 / 365
    theta_fd = (
        cm.black76_price(forward, strike, years - step_years, rate, volatility, "CE")
        - cm.black76_price(forward, strike, years + step_years, rate, volatility, "CE")
    ) / 2
    assert greeks["theta_per_calendar_day"] == pytest.approx(theta_fd, rel=2e-5)


def test_build_and_replay_research_gold_black76_surface():
    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar, forwards, rates, observations = _evidence(at)
    source = _source_artifact(at, observations)
    source_sha = adapter._sha(adapter._canonical(source))
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    result = adapter.build_research_gold_black76_bundle(
        source,
        expected_source_sha256=source_sha,
        snapshot_ts=at,
        calendar_artifact=cal_raw,
        calendar_sha256=cal_sha,
        forward_artifact=fwd_raw,
        forward_sha256=fwd_sha,
        rate_artifact=rate_raw,
        rate_sha256=rate_sha,
        policy={
            "as_of": at.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        },
    )
    replay = adapter.replay_research_gold_black76_bundle(
        result,
        expected_sha256=adapter._sha(adapter._canonical(result)),
    )
    assert replay["iv30"]["iv"] == pytest.approx(0.25, abs=1e-6)
    assert replay["iv90"]["iv"] == pytest.approx(0.25, abs=1e-6)
    assert replay["rr25"] == pytest.approx(0.0, abs=1e-8)
    contract = result["contract_analytics"]
    assert contract["version"] == adapter.CONTRACT_ANALYTICS_VERSION
    assert contract["record_count"] == len(observations)
    assert contract["source_quote_count"] == len(observations)
    assert contract["included_quote_count"] == len(observations)
    assert contract["excluded_quote_count"] == 0
    assert contract["quality_status"] == "VALID"
    assert contract["source_artifact_id"] == source["artifact_id"]
    assert contract["source_pins"] == source["source_pins"]
    assert contract["decision_eligibility_asserted"] is False
    assert all(row["iv"] == pytest.approx(0.25, abs=1e-6) for row in contract["records"])
    assert all(row["quality_status"] == "VALID" for row in contract["records"])
    assert contract["records"][0]["vega_per_vol_point"] > 0
    assert contract["records"][0]["gamma"] > 0
    assert result["decision_eligibility_asserted"] is False


def test_native_contract_analytics_marks_incomplete_quote_coverage_partial():
    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar, forwards, rates, observations = _evidence(at)
    source = _source_artifact(at, observations)
    source["source_pins"]["snapshots"][0]["instrument_tokens"].append(999999)
    source["source_pins"]["snapshots"][0]["instrument_tokens"].sort()
    source["artifact_id"] = adapter._sha(
        adapter._canonical([adapter.SOURCE_VERSION, source["source_pins"]])
    )
    source["source_quote_count"] += 1
    source["excluded_quote_count"] += 1
    source_sha = adapter._sha(adapter._canonical(source))
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    candidate = adapter.build_research_gold_black76_bundle(
        source,
        expected_source_sha256=source_sha,
        snapshot_ts=at,
        calendar_artifact=cal_raw,
        calendar_sha256=cal_sha,
        forward_artifact=fwd_raw,
        forward_sha256=fwd_sha,
        rate_artifact=rate_raw,
        rate_sha256=rate_sha,
        policy={
            "as_of": at.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        },
    )
    analytics = candidate["contract_analytics"]
    assert analytics["quality_status"] == "PARTIAL"
    assert analytics["source_quote_count"] == len(observations) + 1
    assert analytics["included_quote_count"] == len(observations)
    assert analytics["excluded_quote_count"] == 1
    adapter.replay_research_gold_black76_bundle(
        candidate,
        expected_sha256=adapter._sha(adapter._canonical(candidate)),
    )


def test_research_gold_black76_replay_rejects_mutated_contract_greeks():
    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar, forwards, rates, observations = _evidence(at)
    source = _source_artifact(at, observations)
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    candidate = adapter.build_research_gold_black76_bundle(
        source,
        expected_source_sha256=adapter._sha(adapter._canonical(source)),
        snapshot_ts=at,
        calendar_artifact=cal_raw,
        calendar_sha256=cal_sha,
        forward_artifact=fwd_raw,
        forward_sha256=fwd_sha,
        rate_artifact=rate_raw,
        rate_sha256=rate_sha,
        policy={
            "as_of": at.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        },
    )
    mutated = json.loads(json.dumps(candidate))
    mutated["contract_analytics"]["records"][0]["gamma"] *= 2
    with pytest.raises(adapter.ResearchGoldBlack76Rejected, match="CONTRACT_ANALYTICS_REPLAY_MISMATCH"):
        adapter.replay_research_gold_black76_bundle(
            mutated,
            expected_sha256=adapter._sha(adapter._canonical(mutated)),
        )
    mutated_source = json.loads(json.dumps(candidate))
    mutated_source["contract_analytics"]["source_artifact_id"] = "c" * 64
    with pytest.raises(adapter.ResearchGoldBlack76Rejected, match="CONTRACT_ANALYTICS_SOURCE_PIN_MISMATCH"):
        adapter.replay_research_gold_black76_bundle(
            mutated_source,
            expected_sha256=adapter._sha(adapter._canonical(mutated_source)),
        )


def test_research_gold_black76_accepts_causal_source_snapshot_before_valuation_as_of():
    source_at = datetime(2026, 11, 24, 10, 0, tzinfo=UTC)
    valuation_at = source_at + timedelta(seconds=15)
    calendar, forwards, rates, observations = _evidence(source_at)
    source = _source_artifact(source_at, observations)
    source_sha = adapter._sha(adapter._canonical(source))
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    result = adapter.build_research_gold_black76_bundle(
        source,
        expected_source_sha256=source_sha,
        snapshot_ts=valuation_at,
        calendar_artifact=cal_raw,
        calendar_sha256=cal_sha,
        forward_artifact=fwd_raw,
        forward_sha256=fwd_sha,
        rate_artifact=rate_raw,
        rate_sha256=rate_sha,
        policy={
            "as_of": valuation_at.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        },
    )
    assert result["bundle"]["result"]["iv30"]["iv"] == pytest.approx(0.25, abs=1e-6)
    assert result["evidence_pins"]["snapshot_ts"] == valuation_at.isoformat()
    replayed = adapter.replay_research_gold_black76_bundle(
        result,
        expected_sha256=adapter._sha(adapter._canonical(result)),
    )
    assert replayed["iv30"]["iv"] == pytest.approx(0.25, abs=1e-6)
    assert result["decision_eligibility_asserted"] is False


def test_research_gold_black76_rejects_missing_original_quote_clock():
    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar, forwards, rates, observations = _evidence(at)
    quote = json.loads(observations[0]["payload_json"])
    quote["exchange_ts"] = None
    quote["trade_ts"] = None
    observations[0]["payload_json"] = json.dumps(quote, sort_keys=True, separators=(",", ":"))
    source = _source_artifact(at, observations)
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    with pytest.raises(adapter.ResearchGoldBlack76Rejected, match="ORIGINAL_OPTION_SOURCE_CLOCK_MISSING"):
        adapter.build_research_gold_black76_bundle(
            source,
            expected_source_sha256=adapter._sha(adapter._canonical(source)),
            snapshot_ts=at,
            calendar_artifact=cal_raw,
            calendar_sha256=cal_sha,
            forward_artifact=fwd_raw,
            forward_sha256=fwd_sha,
            rate_artifact=rate_raw,
            rate_sha256=rate_sha,
            policy={
                "as_of": at.isoformat(),
                "max_age_seconds": 300,
                "max_source_gap_seconds": 30,
                "kernel": cm.VERSION,
                "delta": cm.DELTA_CONVENTION,
            },
        )


def test_research_gold_black76_rejects_rehashed_bundle_mutation():
    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar, forwards, rates, observations = _evidence(at)
    source = _source_artifact(at, observations)
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    result = adapter.build_research_gold_black76_bundle(
        source,
        expected_source_sha256=adapter._sha(adapter._canonical(source)),
        snapshot_ts=at,
        calendar_artifact=cal_raw,
        calendar_sha256=cal_sha,
        forward_artifact=fwd_raw,
        forward_sha256=fwd_sha,
        rate_artifact=rate_raw,
        rate_sha256=rate_sha,
        policy={
            "as_of": at.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        },
    )
    mutated = dict(result)
    mutated["bundle"] = dict(result["bundle"])
    mutated["bundle"]["result"] = dict(result["bundle"]["result"], rr25=99.0)
    digest = adapter._sha(adapter._canonical(mutated))
    with pytest.raises(adapter.ResearchGoldBlack76Rejected):
        adapter.replay_research_gold_black76_bundle(mutated, expected_sha256=digest)


def test_research_gold_black76_store_publish_retrieve_and_exact_replay(tmp_path):
    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar, forwards, rates, observations = _evidence(at)
    source = _source_artifact(at, observations)
    source_sha = adapter._sha(adapter._canonical(source))
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    candidate = adapter.build_research_gold_black76_bundle(
        source,
        expected_source_sha256=source_sha,
        snapshot_ts=at,
        calendar_artifact=cal_raw,
        calendar_sha256=cal_sha,
        forward_artifact=fwd_raw,
        forward_sha256=fwd_sha,
        rate_artifact=rate_raw,
        rate_sha256=rate_sha,
        policy={
            "as_of": at.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        },
    )

    gold_path = tmp_path / "gold.duckdb"
    gold = duckdb.connect(str(gold_path))
    store.initialize_research_gold_black76_store(gold)
    receipt = store.publish_research_gold_black76(
        gold,
        candidate,
        source_artifact=source,
        expected_source_sha256=source_sha,
        actor_id="research-black76-tests",
        code_revision="b" * 40,
    )
    assert receipt["status"] == "PUBLISHED"
    retry = store.publish_research_gold_black76(
        gold,
        candidate,
        source_artifact=source,
        expected_source_sha256=source_sha,
        actor_id="research-black76-tests",
        code_revision="b" * 40,
    )
    assert retry["status"] == "EXACT_RETRY"
    owner_read = store.retrieve_research_gold_black76_owner(
        gold,
        artifact_id=receipt["artifact_id"],
        expected_sha256=receipt["artifact_sha256"],
        as_of=at,
    )
    assert owner_read["job_id"]
    assert owner_read["recorded_at"] is not None
    assert owner_read["artifact"]["contract_analytics"]["record_count"] == len(observations)
    by_id_read = store.retrieve_research_gold_black76_by_id_owner(
        gold,
        artifact_id=receipt["artifact_id"],
        as_of=at,
    )
    assert by_id_read["artifact_sha256"] == receipt["artifact_sha256"]
    gold.close()

    reader = duckdb.connect(str(gold_path), read_only=True)
    retrieved = store.retrieve_research_gold_black76(
        reader,
        artifact_id=receipt["artifact_id"],
        expected_sha256=receipt["artifact_sha256"],
        as_of=at,
    )
    assert retrieved["status"] == "AVAILABLE"
    serving_connection = duckdb.connect(":memory:")
    quack_publisher = quack.ResearchBlack76SnapshotPublisher(serving_connection)
    quack_publisher.initialize()
    quack_hash = quack_publisher.publish_from_gold(
        reader,
        artifact_id=receipt["artifact_id"],
        expected_sha256=receipt["artifact_sha256"],
        as_of=at,
    )
    assert quack_hash == receipt["artifact_sha256"]
    serving_connection.close()
    replay = store.replay_research_gold_black76(
        retrieved["artifact"],
        source_artifact=source,
        expected_source_sha256=source_sha,
        expected_sha256=receipt["artifact_sha256"],
    )
    assert replay["status"] == "REPLAYED"
    assert replay["decision_eligibility_asserted"] is False
    with pytest.raises(store.ResearchGoldBlack76StoreRejected):
        store.retrieve_research_gold_black76(
            reader,
            artifact_id=receipt["artifact_id"],
            expected_sha256=receipt["artifact_sha256"],
            as_of=at - timedelta(seconds=1),
        )
    reader.close()


def test_research_gold_black76_rejects_source_not_available_at_snapshot():
    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar, forwards, rates, observations = _evidence(at)
    source = _source_artifact(at + timedelta(seconds=1), observations)
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    with pytest.raises(
        adapter.ResearchGoldBlack76Rejected,
        match="RESEARCH_GOLD_SOURCE_NOT_AVAILABLE_AT_SNAPSHOT",
    ):
        adapter.build_research_gold_black76_bundle(
            source,
            expected_source_sha256=adapter._sha(adapter._canonical(source)),
            snapshot_ts=at,
            calendar_artifact=cal_raw,
            calendar_sha256=cal_sha,
            forward_artifact=fwd_raw,
            forward_sha256=fwd_sha,
            rate_artifact=rate_raw,
            rate_sha256=rate_sha,
            policy={
                "as_of": at.isoformat(),
                "max_age_seconds": 300,
                "max_source_gap_seconds": 30,
                "kernel": cm.VERSION,
                "delta": cm.DELTA_CONVENTION,
            },
        )


def _black76_receipt_for_quack():
    at = datetime(2026, 11, 24, tzinfo=UTC)
    calendar, forwards, rates, observations = _evidence(at)
    source = _source_artifact(at, observations)
    cal_raw, cal_sha = _wrapped("calendar", calendar)
    fwd_raw, fwd_sha = _wrapped("forward", forwards)
    rate_raw, rate_sha = _wrapped("rate", rates)
    artifact = adapter.build_research_gold_black76_bundle(
        source,
        expected_source_sha256=adapter._sha(adapter._canonical(source)),
        snapshot_ts=at,
        calendar_artifact=cal_raw,
        calendar_sha256=cal_sha,
        forward_artifact=fwd_raw,
        forward_sha256=fwd_sha,
        rate_artifact=rate_raw,
        rate_sha256=rate_sha,
        policy={
            "as_of": at.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        },
    )
    return {
        "status": "AVAILABLE",
        "artifact": artifact,
        "artifact_sha256": adapter._sha(adapter._canonical(artifact)),
        "available_at": at.isoformat(),
        "decision_eligibility_asserted": False,
    }


def test_research_black76_quack_publish_and_reader_revalidation():
    import duckdb

    receipt = _black76_receipt_for_quack()
    artifact, raw = quack.validate_research_black76_receipt(receipt)
    assert artifact["decision_eligibility_asserted"] is False
    assert artifact["contract_analytics"]["record_count"] > 0
    assert raw == adapter._canonical(receipt)
    connection = duckdb.connect(":memory:")
    publisher = quack.ResearchBlack76SnapshotPublisher(connection)
    publisher.initialize()
    published_hash = publisher.publish(receipt)
    assert published_hash == receipt["artifact_sha256"]
    rows = connection.execute(RESEARCH_BLACK76_READ_SQL).fetchall()
    assert len(rows) == 1
    assert rows[0][0] == raw.decode("utf-8")
    connection.close()


def test_research_black76_quack_rejects_mutated_artifact():
    receipt = _black76_receipt_for_quack()
    mutated = dict(receipt)
    mutated["artifact"] = dict(receipt["artifact"])
    mutated["artifact"]["bundle_sha256"] = "f" * 64
    with pytest.raises(ValueError):
        quack.validate_research_black76_receipt(mutated)


def test_research_black76_quack_failed_readback_rolls_back():
    import duckdb

    connection = duckdb.connect(":memory:")

    class FailingReadback:
        def __init__(self):
            self.fail = False

        def execute(self, sql, parameters=None):
            if self.fail and sql == RESEARCH_BLACK76_READ_SQL:
                raise RuntimeError("injected_black76_readback_failure")
            if parameters is None:
                return connection.execute(sql)
            return connection.execute(sql, parameters)

    proxy = FailingReadback()
    publisher = quack.ResearchBlack76SnapshotPublisher(proxy)
    publisher.initialize()
    original = _black76_receipt_for_quack()
    publisher.publish(original)
    before = connection.execute(RESEARCH_BLACK76_READ_SQL).fetchall()
    proxy.fail = True
    with pytest.raises(RuntimeError, match="injected_black76_readback_failure"):
        publisher.publish(_black76_receipt_for_quack())
    assert connection.execute(RESEARCH_BLACK76_READ_SQL).fetchall() == before
    connection.close()


def test_research_black76_quack_publisher_rejects_cross_thread_use():
    import duckdb

    connection = duckdb.connect(":memory:")
    publisher = quack.ResearchBlack76SnapshotPublisher(connection)
    failures = []

    def initialize():
        try:
            publisher.initialize()
        except BaseException as exc:
            failures.append(exc)

    worker = threading.Thread(target=initialize)
    worker.start()
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert len(failures) == 1
    assert "publisher_thread_mismatch" in str(failures[0])
    connection.close()

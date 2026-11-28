from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from nse_quant.core.models import ChainSnapshot, Instrument, OptionQuote, OptionType
from nse_quant.market_data.published_snapshot_provider import (
    PublishedMarketStateError,
    PublishedMarketStateProvider,
)


SOURCE_TS = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)


def _snapshot(expiry: date, token: int) -> ChainSnapshot:
    instrument = Instrument(
        tradingsymbol=f"NIFTY{expiry:%y%m%d}25000CE",
        instrument_token=token,
        underlying="NIFTY",
        expiry=expiry,
        strike=25_000.0,
        option_type=OptionType.CE,
        lot_size=75,
    )
    quote = OptionQuote(
        instrument=instrument,
        instrument_token=token,
        ltp=100.0,
        bid=99.0,
        ask=101.0,
        volume=100,
        oi=1_000,
        iv=0.20,
        delta=0.50,
        gamma=0.01,
        vega=2.0,
        theta=-1.0,
        received_at=SOURCE_TS,
    )
    return ChainSnapshot(
        run_id="capture-run",
        ts=SOURCE_TS,
        underlying="NIFTY",
        spot=25_000.0,
        expiry=expiry,
        quotes=[quote],
    )


def _payload() -> dict:
    near = date(2026, 12, 3)
    deferred = date(2026, 12, 10)
    return {
        "complete": True,
        "artifact_scope": "live_capture_observation",
        "source_ts": SOURCE_TS.isoformat(),
        "decision_eligibility_asserted": False,
        "capture": {
            "symbol": "NIFTY",
            "spot_instrument_token": 256265,
            "max_age_seconds": 30,
        },
        "option_features": {"underlying": "NIFTY", "ts": SOURCE_TS.isoformat()},
        "spot": {
            "latest_tick": {
                "instrument_token": 256265,
                "ltp": 25_000.0,
                "received_at": SOURCE_TS.isoformat(),
            },
            "latest_feature": {
                "symbol": "NIFTY",
                "ts": (SOURCE_TS - timedelta(seconds=1)).isoformat(),
                "refreshed_at": SOURCE_TS.isoformat(),
                "close": 25_000.0,
            },
        },
        "completeness": {
            "complete": True,
            "chain": {"complete": True, "expiry_count": 2, "quote_count": 2},
            "option_features": {"complete": True},
            "spot": {"complete": True},
        },
        "option_chain": [
            _snapshot(near, 101).model_dump(mode="json"),
            _snapshot(deferred, 102).model_dump(mode="json"),
        ],
    }


def test_provider_combines_all_expiries_into_one_chain_batch() -> None:
    provider = PublishedMarketStateProvider(required_expiries=2)

    provider.update(_payload())

    snapshots = provider.get_chain_snapshots()
    assert len(snapshots) == 1
    assert snapshots[0].underlying == "NIFTY"
    assert snapshots[0].ts == SOURCE_TS
    assert len({quote.instrument.expiry for quote in snapshots[0].quotes}) == 2
    assert provider.resolve_spot_instrument_token("NIFTY") == 256265


def test_provider_rejects_incomplete_capture_components() -> None:
    payload = _payload()
    payload["completeness"]["spot"]["complete"] = False
    provider = PublishedMarketStateProvider(required_expiries=2)

    with pytest.raises(PublishedMarketStateError, match="snapshot_component_incomplete:spot"):
        provider.update(payload)


def test_provider_rejects_snapshot_not_asserting_observation_scope() -> None:
    payload = _payload()
    payload["artifact_scope"] = "decision_eligible"
    provider = PublishedMarketStateProvider(required_expiries=2)

    with pytest.raises(PublishedMarketStateError, match="unsupported_market_state_artifact_scope"):
        provider.update(payload)


def test_provider_rejects_future_or_mismatched_chain_timestamp() -> None:
    payload = _payload()
    later = SOURCE_TS + timedelta(seconds=1)
    payload["option_chain"][0]["ts"] = later.isoformat()
    provider = PublishedMarketStateProvider(required_expiries=2)

    with pytest.raises(PublishedMarketStateError, match="snapshot_option_chain_timestamp_mismatch"):
        provider.update(payload)


def test_provider_rejects_duplicate_option_tokens_across_expiries() -> None:
    payload = _payload()
    payload["option_chain"][1]["quotes"][0]["instrument_token"] = 101
    payload["option_chain"][1]["quotes"][0]["instrument"]["instrument_token"] = 101
    provider = PublishedMarketStateProvider(required_expiries=2)

    with pytest.raises(PublishedMarketStateError, match="snapshot_option_chain_duplicate_instrument"):
        provider.update(payload)


def test_failed_update_preserves_last_valid_batch() -> None:
    provider = PublishedMarketStateProvider(required_expiries=2)
    provider.update(_payload())
    original_ts = provider.source_ts
    invalid = _payload()
    invalid["complete"] = False

    with pytest.raises(PublishedMarketStateError):
        provider.update(invalid)

    assert provider.source_ts == original_ts
    assert len(provider.get_chain_snapshots()[0].quotes) == 2


def test_provider_requires_loaded_snapshot_and_matching_symbol() -> None:
    provider = PublishedMarketStateProvider(required_expiries=2)

    with pytest.raises(PublishedMarketStateError, match="no_published_market_state_loaded"):
        provider.get_chain_snapshots()

    provider.update(_payload())
    with pytest.raises(PublishedMarketStateError, match="snapshot_symbol_mismatch"):
        provider.resolve_spot_instrument_token("BANKNIFTY")



def test_provider_rejects_source_watermark_regression() -> None:
    provider = PublishedMarketStateProvider(required_expiries=2)
    provider.update(_payload())
    earlier = SOURCE_TS - timedelta(seconds=1)
    invalid = _payload()
    invalid["source_ts"] = earlier.isoformat()

    with pytest.raises(PublishedMarketStateError, match="snapshot_source_watermark_regressed"):
        provider.update(invalid)

    assert provider.source_ts == SOURCE_TS



def test_provider_rejects_quote_and_instrument_token_mismatch() -> None:
    payload = _payload()
    payload["option_chain"][0]["quotes"][0]["instrument"]["instrument_token"] = 999
    provider = PublishedMarketStateProvider(required_expiries=2)

    with pytest.raises(PublishedMarketStateError, match="snapshot_option_quote_token_mismatch"):
        provider.update(payload)

from datetime import UTC, datetime, timedelta

from nse_quant.core.models import ChainSnapshot, Instrument, OptionQuote, OptionType
from nse_quant.strategy.gates import LiquidityGate


def _snapshot(instrument_factory, *, missing_depth=False, low_volume=False, missing_contract=False):
    expiry = datetime.now(UTC).date() + timedelta(days=30)
    specs = [
        (1, 22400.0, OptionType.PE),
        (2, 23000.0, OptionType.PE),
        (3, 23100.0, OptionType.CE),
        (4, 23700.0, OptionType.CE),
    ]
    quotes = []
    for token, strike, option_type in specs:
        if missing_contract and token == 4:
            continue
        instrument = instrument_factory(strike, option_type, token, expiry_override=expiry)
        quotes.append(
            OptionQuote(
                instrument_token=token,
                instrument=instrument,
                ltp=10.0,
                bid=None if missing_depth and token == 2 else 9.9,
                ask=None if missing_depth and token == 2 else 10.1,
                volume=100 if low_volume and token == 3 else 1000,
                oi=100000,
                received_at=datetime.now(UTC),
            )
        )
    return ChainSnapshot(
        underlying="NIFTY",
        ts=datetime.now(UTC),
        spot=23000.0,
        expiry=expiry,
        quotes=quotes,
    )


def _gate(test_settings):
    return LiquidityGate(
        settings=test_settings,
        risk_limits=test_settings.get_effective_risk_settings("iron_condor_monitor"),
    )


def _required_legs():
    return [("PE", 22400.0), ("PE", 23000.0), ("CE", 23100.0), ("CE", 23700.0)]


def test_liquidity_gate_checks_only_four_selected_condor_contracts(test_settings, instrument_factory):
    snapshot = _snapshot(instrument_factory)

    result = _gate(test_settings).evaluate(
        snapshot,
        [22400.0, 23000.0, 23100.0, 23700.0],
        required_legs=_required_legs(),
    )

    assert result.passed is True


def test_liquidity_gate_rejects_missing_bid_ask(test_settings, instrument_factory):
    snapshot = _snapshot(instrument_factory, missing_depth=True)

    result = _gate(test_settings).evaluate(
        snapshot,
        [22400.0, 23000.0, 23100.0, 23700.0],
        required_legs=_required_legs(),
    )

    assert result.passed is False
    assert any("missing_or_invalid_bid_ask" in failure for failure in result.details["failures"])


def test_liquidity_gate_rejects_low_volume(test_settings, instrument_factory):
    snapshot = _snapshot(instrument_factory, low_volume=True)

    result = _gate(test_settings).evaluate(
        snapshot,
        [22400.0, 23000.0, 23100.0, 23700.0],
        required_legs=_required_legs(),
    )

    assert result.passed is False
    assert any("low_volume" in failure for failure in result.details["failures"])


def test_liquidity_gate_rejects_missing_contract(test_settings, instrument_factory):
    snapshot = _snapshot(instrument_factory, missing_contract=True)

    result = _gate(test_settings).evaluate(
        snapshot,
        [22400.0, 23000.0, 23100.0, 23700.0],
        required_legs=_required_legs(),
    )

    assert result.passed is False
    assert any("CE:23700.0:missing" in failure for failure in result.details["failures"])

import pytest

from nse_quant.core.settings import Settings


def test_candle_intervals_expose_only_canonical_provider_inputs() -> None:
    settings = Settings()

    assert set(settings.market_data.kite.candle_intervals) == {"1m", "day"}
    assert settings.market_data.kite.candle_intervals["1m"].kite_interval == "minute"
    assert settings.market_data.kite.candle_intervals["day"].kite_interval == "day"


def test_empty_candle_intervals_are_rejected() -> None:
    with pytest.raises(ValueError, match="exactly 1m and day"):
        Settings.model_validate({"market_data": {"kite": {"candle_intervals": {}}}})


@pytest.mark.parametrize("interval", ["3m", "5m", "15m", "30m", "60m", "4h"])
def test_derived_intervals_cannot_be_configured_as_provider_inputs(interval: str) -> None:
    with pytest.raises(ValueError, match="derived intervals"):
        Settings.model_validate(
            {
                "market_data": {
                    "kite": {
                        "candle_intervals": {
                            "1m": {"kite_interval": "minute"},
                            "day": {"kite_interval": "day"},
                            interval: {"kite_interval": "unsupported"},
                        }
                    }
                }
            }
        )

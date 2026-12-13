from pathlib import Path

import pytest
from pydantic import ValidationError

from nse_quant.core.settings import MarketDataSettings, load_settings


def test_configured_market_universe_has_complete_provider_mappings() -> None:
    settings = load_settings(Path("config/settings.yaml")).market_data

    assert len(settings.index_symbols) == 15
    assert len(settings.equity) == 33
    assert set(settings.kite.instruments.index_instrument_symbols) == set(settings.index_symbols)
    assert set(settings.kite.instruments.equity_instrument_symbols) == set(settings.equity)
    assert settings.default_symbol in settings.index_symbols


def test_equity_universe_requires_one_provider_symbol_mapping_per_equity() -> None:
    with pytest.raises(ValidationError, match="equity_instrument_symbols"):
        MarketDataSettings(
            equity=["RELIANCE"],
            kite={"instruments": {"equity_instrument_symbols": {}}},
        )


def test_market_universe_rejects_duplicate_or_noncanonical_symbols() -> None:
    with pytest.raises(ValidationError, match="unique uppercase canonical symbols"):
        MarketDataSettings(index_symbols=["NIFTY", "NIFTY"])

    with pytest.raises(ValidationError, match="unique uppercase canonical symbols"):
        MarketDataSettings(equity=["reliance"])

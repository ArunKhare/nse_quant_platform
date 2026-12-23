from __future__ import annotations

from nse_quant.market_data.replay_provider import (
    ReplayMarketDataProvider,
)


def test_replay_provider_requires_snapshots():
    import pytest

    with pytest.raises(ValueError):
        ReplayMarketDataProvider([])

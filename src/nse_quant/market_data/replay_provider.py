"""In-memory replay provider for serialized option-chain snapshots."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from pathlib import Path

from nse_quant.core.models import ChainSnapshot

logger = logging.getLogger(__name__)


class ReplayExhaustedError(StopIteration):
    """Raised when a replay has no further snapshots."""


class ReplayMarketDataProvider:
    def __init__(
        self,
        snapshots: Sequence[ChainSnapshot],
        *,
        spot_instrument_tokens: Mapping[str, int] | None = None,
    ) -> None:
        copied_snapshots = list(snapshots)
        if not copied_snapshots:
            raise ValueError("ReplayMarketDataProvider requires snapshots")

        self._snapshots = copied_snapshots
        self._index = 0
        self._spot_instrument_tokens = dict(spot_instrument_tokens or {})

    def get_chain_snapshot(self) -> ChainSnapshot:
        if self._index >= len(self._snapshots):
            raise ReplayExhaustedError("Replay snapshots exhausted")

        snapshot = self._snapshots[self._index]
        self._index += 1
        return snapshot

    def resolve_spot_instrument_token(
        self,
        symbol: str,
    ) -> int:
        token = self._spot_instrument_tokens.get(symbol)
        if token is None:
            raise ValueError(f"No spot instrument token configured for replay symbol '{symbol}'")
        return token

    @property
    def remaining(self) -> int:
        return max(0, len(self._snapshots) - self._index)

    @classmethod
    def from_json(
        cls,
        path: str | Path,
        *,
        spot_instrument_tokens: Mapping[str, int] | None = None,
    ) -> ReplayMarketDataProvider:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("Replay JSON payload must be an object")

        raw_snapshots = payload.get("snapshots")
        if not isinstance(raw_snapshots, list):
            raise ValueError("Replay JSON payload must contain a 'snapshots' list")

        snapshots = [ChainSnapshot.model_validate(item) for item in raw_snapshots]

        underlying = payload.get("underlying")
        embedded_token = payload.get("spot_instrument_token")

        tokens = dict(spot_instrument_tokens or {})

        if isinstance(underlying, str) and underlying and embedded_token is not None:
            if isinstance(embedded_token, bool) or not isinstance(embedded_token, int) or embedded_token <= 0:
                raise ValueError("spot_instrument_token must be a positive integer")
            tokens.setdefault(underlying, embedded_token)

        logger.debug(
            "Loaded replay provider path=%s snapshots=%d tokens=%d",
            path,
            len(snapshots),
            len(tokens),
        )
        return cls(
            snapshots,
            spot_instrument_tokens=tokens,
        )

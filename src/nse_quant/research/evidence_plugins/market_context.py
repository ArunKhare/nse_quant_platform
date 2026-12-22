"""Point-in-time observational context from persisted index regimes."""

from __future__ import annotations

import logging
import time
from contextlib import nullcontext
from datetime import UTC, datetime
from typing import Any

from nse_quant.core.settings import MarketContextSettings
from nse_quant.research.evidence_plugins.base import (
    DecisionContext,
    EvidencePlugin,
)

logger = logging.getLogger(__name__)


class MarketContextPlugin(EvidencePlugin):
    name = "market_context"

    def __init__(
        self,
        *,
        store: Any,
        settings: MarketContextSettings,
    ) -> None:
        self._store = store
        self._settings = settings

    def build(self, context: DecisionContext) -> dict[str, Any]:
        started = time.perf_counter()
        as_of = self._utc(context.ts)
        symbols = tuple(dict.fromkeys(self._settings.symbols))
        rows_by_symbol: dict[str, tuple[Any, ...]] = {}

        if symbols:
            placeholders = ", ".join("?" for _ in symbols)
            query = (
                "SELECT symbol, ts, trend_regime, volatility_regime, iv_regime, "
                "regime, regime_vocabulary "
                "FROM market_regimes "
                f"WHERE symbol IN ({placeholders}) "
                "AND ts <= ? "
                "AND regime_vocabulary = 'legacy_daily_v0' "
                "QUALIFY ROW_NUMBER() OVER (PARTITION BY symbol ORDER BY ts DESC) = 1"
            )
            store_lock = getattr(self._store, "lock", None)
            with nullcontext() if store_lock is None else store_lock:
                rows = self._store.conn.execute(query, [*symbols, as_of]).fetchall()
            rows_by_symbol = {str(row[0]): row[1:] for row in rows}

        indices = {
            symbol: self._format_index_row(
                row=rows_by_symbol.get(symbol),
                as_of=as_of,
            )
            for symbol in symbols
        }

        available = any(result["available"] for result in indices.values())
        complete = bool(indices) and all(result["complete"] for result in indices.values())

        if complete:
            reason: str | None = None
        elif available:
            reason = "incomplete_context"
        else:
            reason = "no_context_observations"

        logger.debug(
            "Built market context symbol=%s indices=%d available=%s complete=%s reason=%s elapsed_ms=%.2f",
            context.symbol,
            len(symbols),
            available,
            complete,
            reason,
            (time.perf_counter() - started) * 1000.0,
        )

        return {
            "available": available,
            "complete": complete,
            "as_of": as_of.isoformat(),
            "symbol": context.symbol,
            "source": "market_regimes",
            "classifier_version": "persisted_index_context_v1",
            "max_age_seconds": self._settings.max_age_seconds,
            "context_indices": indices,
            "reason": reason,
        }

    def _format_index_row(
        self,
        *,
        row: tuple[Any, ...] | None,
        as_of: datetime,
    ) -> dict[str, Any]:
        if row is None:
            return {
                "available": False,
                "complete": False,
                "observation_ts": None,
                "age_seconds": None,
                "regime": None,
                "trend_regime": None,
                "volatility_regime": None,
                "iv_regime": None,
                "regime_vocabulary": None,
                "reason": "no_point_in_time_regime",
            }

        observation_ts = self._utc(row[0])
        age_seconds = (as_of - observation_ts).total_seconds()
        if age_seconds < 0:
            raise ValueError("Market context query returned a future observation")

        regime = row[4]
        usable_regime = isinstance(regime, str) and bool(regime.strip()) and regime.strip().upper() != "UNKNOWN"
        stale = age_seconds > self._settings.max_age_seconds

        if stale:
            reason: str | None = "stale_regime"
        elif not usable_regime:
            reason = "unknown_regime"
        else:
            reason = None

        return {
            "available": True,
            "complete": reason is None,
            "observation_ts": observation_ts.isoformat(),
            "age_seconds": age_seconds,
            "regime": regime,
            "trend_regime": row[1],
            "volatility_regime": row[2],
            "iv_regime": row[3],
            "regime_vocabulary": row[5],
            "reason": reason,
        }

    @staticmethod
    def _utc(value: Any) -> datetime:
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("Market context requires timezone-aware timestamps")
        return value.astimezone(UTC)

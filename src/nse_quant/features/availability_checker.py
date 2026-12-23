"""Evaluate whether sufficient point-in-time history exists."""

from __future__ import annotations

import logging
from collections.abc import Sequence
from contextlib import nullcontext
from datetime import datetime, timedelta
from typing import Any, cast

from nse_quant.features.availability import (
    CORE_1M_REQUIREMENTS,
    HTF_REQUIREMENTS,
    IV_REQUIREMENTS,
    FeatureAvailability,
    FeatureAvailabilityReport,
    FeatureRequirement,
)
from nse_quant.market_data.candle_resampler import latest_completed_candles

logger = logging.getLogger(__name__)

_INTERVAL_MINUTES: dict[str, int] = {
    "1m": 1,
    "5m": 5,
    "15m": 15,
    "30m": 30,
    "60m": 60,
}


class FeatureAvailabilityChecker:
    def __init__(self, store: Any) -> None:
        self._store = store

    def _lock(self) -> Any:
        store_lock = getattr(self._store, "lock", None)
        return nullcontext() if store_lock is None else store_lock

    def evaluate(
        self,
        symbol: str,
        instrument_token: int,
        as_of: datetime,
    ) -> FeatureAvailabilityReport:
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("availability_as_of_must_be_timezone_aware")

        observations: dict[str, int] = {}
        missing: list[str] = []
        reasons: list[str] = []

        core_counts = self._candle_counts(
            instrument_token=instrument_token,
            intervals=["1m"],
            as_of=as_of,
        )
        htf_counts = self._derived_higher_timeframe_counts(
            instrument_token=instrument_token,
            as_of=as_of,
        )

        observations.update(core_counts)
        observations.update(htf_counts)

        core_status = self._evaluate_requirements(
            CORE_1M_REQUIREMENTS,
            observations,
            missing,
            reasons,
        )

        htf_status = self._evaluate_requirements(
            HTF_REQUIREMENTS,
            observations,
            missing,
            reasons,
            zero_count_status=FeatureAvailability.WARMING_UP,
        )

        iv_counts = self._iv_counts(
            symbol=symbol,
            as_of=as_of,
        )
        observations.update(iv_counts)

        iv_status = self._evaluate_requirements(
            IV_REQUIREMENTS,
            observations,
            missing,
            reasons,
        )

        if core_status == FeatureAvailability.UNAVAILABLE:
            overall_status = FeatureAvailability.UNAVAILABLE
        elif htf_status != FeatureAvailability.READY or iv_status != FeatureAvailability.READY:
            overall_status = FeatureAvailability.WARMING_UP
        else:
            overall_status = FeatureAvailability.READY

        if overall_status != FeatureAvailability.READY:
            logger.debug(
                "Feature availability symbol=%s overall=%s core=%s htf=%s iv=%s missing=%s",
                symbol,
                overall_status.value,
                core_status.value,
                htf_status.value,
                iv_status.value,
                missing,
            )

        return FeatureAvailabilityReport(
            symbol=symbol,
            as_of=as_of,
            core_status=core_status,
            htf_status=htf_status,
            iv_status=iv_status,
            overall_status=overall_status,
            observations=observations,
            missing=missing,
            reasons=reasons,
        )

    def _candle_counts(
        self,
        *,
        instrument_token: int,
        intervals: Sequence[str],
        as_of: datetime,
    ) -> dict[str, int]:
        counts: dict[str, int] = {}

        with self._lock():
            for interval in intervals:
                minutes = _INTERVAL_MINUTES.get(interval)
                if minutes is None:
                    raise ValueError(f"Unsupported candle interval: {interval}")
                cutoff = as_of - timedelta(minutes=minutes)
                row = self._store.conn.execute(
                    """
                    SELECT COUNT(*)
                    FROM spot_candles
                    WHERE instrument_token = ?
                      AND interval = ?
                      AND ts <= ?
                    """,
                    [instrument_token, interval, cutoff],
                ).fetchone()
                counts[interval] = int(row[0]) if row is not None else 0

        return counts

    def _derived_higher_timeframe_counts(
        self,
        *,
        instrument_token: int,
        as_of: datetime,
    ) -> dict[str, int]:
        """Count completed higher-timeframe buckets derived from canonical 1m candles."""
        configured_limit = getattr(self._store, "history_limit", 6000)
        history_limit = (
            configured_limit
            if isinstance(configured_limit, int) and not isinstance(configured_limit, bool) and configured_limit > 0
            else 6000
        )
        _cutoff = as_of - timedelta(minutes=1)
        with self._lock():
            rows = self._store.conn.execute(
                """
                SELECT ts, open, high, low, close, volume
                FROM spot_candles
                WHERE instrument_token = ?
                  AND interval = '1m'
                  AND ts <= ?
                ORDER BY ts DESC
                LIMIT ?
                """,
                [instrument_token, as_of, history_limit],
            ).fetchall()

        candles = [
            {
                "date": row[0],
                "open": row[1],
                "high": row[2],
                "low": row[3],
                "close": row[4],
                "volume": row[5],
            }
            for row in reversed(rows)
        ]
        return {
            interval: len(
                latest_completed_candles(
                    candles,
                    interval_minutes=minutes,
                    limit=history_limit,
                )
            )
            for interval, minutes in (("15m", 15), ("60m", 60))
        }

    def _iv_counts(
        self,
        *,
        symbol: str,
        as_of: datetime,
    ) -> dict[str, int]:
        count_method = getattr(type(self._store), "count_option_iv_observations", None)
        if callable(count_method):
            iv_observations = int(count_method(self._store, symbol=symbol, as_of=as_of))
        else:
            logger.debug("Falling back to raw option_stream IV count symbol=%s", symbol)
            with self._lock():
                row = self._store.conn.execute(
                    """
                    SELECT COUNT(*)
                    FROM (
                        SELECT ts
                        FROM option_stream
                        WHERE underlying = ?
                          AND ts < ?
                          AND iv IS NOT NULL
                        GROUP BY ts
                    )
                    """,
                    [symbol, as_of],
                ).fetchone()
            iv_observations = int(row[0]) if row is not None else 0

        aligned_count = getattr(
            self._store,
            "count_aligned_iv_rv_observations",
            None,
        )
        if callable(aligned_count):
            iv_rv_aligned_observations = int(
                cast(
                    Any,
                    aligned_count(
                        symbol=symbol,
                        as_of=as_of,
                    ),
                )
            )
        else:
            iv_rv_aligned_observations = min(
                iv_observations,
                self._daily_spot_observation_count(
                    symbol=symbol,
                    as_of=as_of,
                ),
            )

        days_method = getattr(type(self._store), "count_option_iv_days", None)
        if callable(days_method):
            iv_days = int(days_method(self._store, symbol=symbol, as_of=as_of))
        else:
            with self._lock():
                iv_days_row = self._store.conn.execute(
                    """
                    SELECT COUNT(DISTINCT CAST(ts AS DATE))
                    FROM option_stream
                    WHERE underlying = ?
                      AND ts < ?
                      AND iv IS NOT NULL
                    """,
                    [symbol, as_of],
                ).fetchone()
            iv_days = int(iv_days_row[0]) if iv_days_row is not None else 0

        return {
            "iv_observations": iv_observations,
            "iv_days": iv_days,
            "iv_rv_aligned_observations": int(iv_rv_aligned_observations),
        }

    def _daily_spot_observation_count(
        self,
        *,
        symbol: str,
        as_of: datetime,
    ) -> int:
        with self._lock():
            row = self._store.conn.execute(
                """
                SELECT COUNT(*)
                FROM (
                    SELECT CAST(ts AS DATE) AS trading_date
                    FROM spot_candles
                    WHERE symbol = ?
                      AND interval = 'day'
                      AND ts < ?
                    GROUP BY trading_date
                )
                """,
                [symbol, as_of],
            ).fetchone()
        return int(row[0]) if row is not None else 0

    @staticmethod
    def _evaluate_requirements(
        requirements: Sequence[FeatureRequirement],
        observations: dict[str, int],
        missing: list[str],
        reasons: list[str],
        *,
        zero_count_status: FeatureAvailability = FeatureAvailability.UNAVAILABLE,
    ) -> FeatureAvailability:
        statuses: list[FeatureAvailability] = []

        for requirement in requirements:
            available = requirement.required_observations
            observation_key = (
                requirement.interval
                if requirement.source == "spot_candles" and requirement.interval is not None
                else requirement.feature
            )

            if requirement.feature == "iv_rank":
                count = observations.get("iv_observations", 0)
            elif requirement.feature == "iv_rv_spread":
                count = observations.get("iv_rv_aligned_observations", 0)
            else:
                count = observations.get(observation_key, 0)

            if count >= available:
                statuses.append(FeatureAvailability.READY)
                continue

            if count > 0:
                statuses.append(FeatureAvailability.WARMING_UP)
                reasons.append(f"{requirement.feature}: {count}/{available} observations")
            else:
                statuses.append(zero_count_status)
                if zero_count_status == FeatureAvailability.UNAVAILABLE:
                    missing.append(requirement.feature)
                reasons.append(f"{requirement.feature}: no observations; requires {available}")

        if FeatureAvailability.UNAVAILABLE in statuses:
            return FeatureAvailability.UNAVAILABLE

        if FeatureAvailability.WARMING_UP in statuses:
            return FeatureAvailability.WARMING_UP

        return FeatureAvailability.READY

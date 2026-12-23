"""Multi-timeframe feature engineering for NSE spot candles."""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, cast

import numpy as np
import pandas as pd

from nse_quant.core.constants import IST
from nse_quant.market_data.candle_resampler import resampled_candle_features
from nse_quant.persistence.duckdb_store import DuckDBStore

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class SpotFeatureBuilder:
    """Build lookahead-safe spot features from persisted candles."""

    store: DuckDBStore

    def build(
        self,
        symbol: str,
        from_ts: pd.Timestamp | None = None,
        to_ts: pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        minute = self._read_candles(symbol, "1m", from_ts, to_ts)
        if minute.empty:
            logger.debug("No completed 1m candles available symbol=%s", symbol)
            return pd.DataFrame()

        minute_history_from = pd.Timestamp(from_ts) - pd.Timedelta(days=14) if from_ts is not None else None
        minute_history = (
            self._read_candles(symbol, "1m", minute_history_from, to_ts) if minute_history_from is not None else minute
        )
        history_records: list[dict[str, Any]] = (
            cast(
                list[dict[str, Any]],
                minute_history[["ts", "open", "high", "low", "close", "volume"]]
                .rename(columns={"ts": "date"})
                .to_dict("records"),
            )
            if not minute_history.empty
            else []
        )

        features = self._build_minute_features(minute)
        features = self._join_higher_timeframe(
            features,
            history_records,
            prefix="15m",
            interval_minutes=15,
        )
        features = self._join_higher_timeframe(
            features,
            history_records,
            prefix="60m",
            interval_minutes=60,
        )
        return features

    def _read_candles(
        self,
        symbol: str,
        interval: str,
        from_ts: pd.Timestamp | None,
        to_ts: pd.Timestamp | None,
    ) -> pd.DataFrame:
        frame = self.store.read_spot_candles(
            symbol=symbol,
            interval=interval,
            from_ts=from_ts,
            to_ts=to_ts,
        )
        if frame.empty:
            return frame

        frame["ts"] = pd.to_datetime(frame["ts"], utc=True)
        cutoff = pd.to_datetime(to_ts, utc=True) if to_ts is not None else pd.Timestamp.now(tz="UTC")
        frame = frame.loc[frame["ts"] + pd.Timedelta(minutes=1) <= cutoff]
        return frame.sort_values("ts").reset_index(drop=True)

    def _build_minute_features(self, candles: pd.DataFrame) -> pd.DataFrame:
        frame = candles.copy()

        positive_close = frame["close"].where(frame["close"] > 0)
        frame["return_1m"] = np.log(positive_close / positive_close.shift(1))
        frame["rv_1m_30"] = frame["return_1m"].rolling(window=30, min_periods=30).std() * np.sqrt(252 * 375)
        frame["atr_1m_14"] = self._atr(frame, window=14)

        typical_price = (frame["high"] + frame["low"] + frame["close"]) / 3.0
        session_dates = frame["ts"].dt.tz_convert(IST).dt.date
        pv = (typical_price * frame["volume"]).groupby(session_dates).cumsum()
        cum_vol = frame["volume"].groupby(session_dates).cumsum().replace(0, np.nan)
        frame["vwap_1m"] = pv / cum_vol
        frame["vwap_distance_1m"] = frame["close"] / frame["vwap_1m"] - 1.0

        volume_mean = frame["volume"].rolling(window=30, min_periods=30).mean()
        volume_std = frame["volume"].rolling(window=30, min_periods=30).std()
        frame["volume_zscore_1m_30"] = (frame["volume"] - volume_mean) / volume_std.replace(0, np.nan)

        return frame[
            [
                "symbol",
                "ts",
                "close",
                "return_1m",
                "rv_1m_30",
                "atr_1m_14",
                "vwap_1m",
                "vwap_distance_1m",
                "volume_zscore_1m_30",
            ]
        ]

    def _join_higher_timeframe(
        self,
        features: pd.DataFrame,
        history_records: list[dict[str, Any]],
        *,
        prefix: str,
        interval_minutes: int,
    ) -> pd.DataFrame:
        if not history_records:
            features[f"trend_{prefix}"] = np.nan
            features[f"atr_{prefix}_14"] = np.nan
            features[f"range_position_{prefix}"] = np.nan
            return features

        resampled = resampled_candle_features(
            history_records,
            interval_minutes=interval_minutes,
            atr_window=14,
        )
        if not resampled:
            logger.debug("No completed %s resampled candles for feature join", prefix)
            features[f"trend_{prefix}"] = np.nan
            features[f"atr_{prefix}_14"] = np.nan
            features[f"range_position_{prefix}"] = np.nan
            return features

        higher_features = pd.DataFrame(
            [
                {
                    "available_ts": row.available_ts,
                    f"trend_{prefix}": row.trend,
                    f"atr_{prefix}_14": row.atr,
                    f"range_position_{prefix}": row.range_position,
                }
                for row in resampled
            ]
        )
        higher_features["available_ts"] = pd.to_datetime(
            higher_features["available_ts"],
            utc=True,
        )
        merged = pd.merge_asof(
            features,
            higher_features.sort_values("available_ts"),
            left_on="ts",
            right_on="available_ts",
            direction="backward",
        )
        return merged.drop(columns=["available_ts"])

    @staticmethod
    def _atr(frame: pd.DataFrame, window: int) -> pd.Series:
        previous_close = frame["close"].shift(1)
        true_range = pd.concat(
            [
                frame["high"] - frame["low"],
                (frame["high"] - previous_close).abs(),
                (frame["low"] - previous_close).abs(),
            ],
            axis=1,
        ).max(axis=1)
        return true_range.rolling(window=window, min_periods=window).mean()

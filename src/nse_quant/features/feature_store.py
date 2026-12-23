"""Persistent intraday feature store."""

from __future__ import annotations

import logging
from typing import Any

from nse_quant.core.models import IntradayShape, MarketFeatures
from nse_quant.data_platform.json_codec import dumps_str_legacy, loads

logger = logging.getLogger(__name__)

_INSERT_SQL = """
INSERT OR REPLACE INTO feature_snapshots (
    feature_id,
    ts,
    run_id,
    underlying,
    expiry,
    spot,
    atm_iv,
    iv_rank,
    iv_percentile,
    realized_vol,
    iv_rv_spread,
    pcr,
    total_call_oi,
    total_put_oi,
    max_pain,
    liquidity_score,
    intraday_shape,
    short_momentum,
    straddle_price,
    expected_move_pct,
    expected_move_points,
    diagnostics
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

_LEGACY_INSERT_SQL = """
INSERT OR REPLACE INTO feature_snapshots (
    feature_id,
    ts,
    run_id,
    underlying,
    expiry,
    spot,
    atm_iv,
    iv_rank,
    iv_percentile,
    realized_vol,
    iv_rv_spread,
    pcr,
    total_call_oi,
    total_put_oi,
    max_pain,
    liquidity_score,
    short_momentum,
    straddle_price,
    expected_move_pct,
    expected_move_points,
    diagnostics
) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
"""

_SELECT_COLUMNS = """
feature_id, ts, run_id, underlying, expiry, spot, atm_iv,
iv_rank, iv_percentile, realized_vol, iv_rv_spread, pcr,
total_call_oi, total_put_oi, max_pain, liquidity_score,
intraday_shape, short_momentum, straddle_price,
expected_move_pct, expected_move_points, diagnostics
"""

_LEGACY_SELECT_COLUMNS = """
feature_id, ts, run_id, underlying, expiry, spot, atm_iv,
iv_rank, iv_percentile, realized_vol, iv_rv_spread, pcr,
total_call_oi, total_put_oi, max_pain, liquidity_score,
NULL AS intraday_shape, short_momentum, straddle_price,
expected_move_pct, expected_move_points, diagnostics
"""


class FeatureStore:
    def __init__(self, conn: Any) -> None:
        self.conn = conn

    def _has_intraday_shape_column(self) -> bool:
        row = self.conn.execute(
            """
            SELECT 1
            FROM information_schema.columns
            WHERE table_name = 'feature_snapshots'
              AND column_name = 'intraday_shape'
            LIMIT 1
            """
        ).fetchone()
        return row is not None

    def save(self, run_id: str, features: MarketFeatures) -> str:
        feature_id = f"{features.underlying}:{features.expiry}:{features.ts.isoformat()}"
        if self._has_intraday_shape_column():
            values: list[Any] = [
                feature_id,
                features.ts,
                run_id,
                features.underlying,
                features.expiry,
                features.spot,
                features.atm_iv,
                features.iv_rank,
                features.iv_percentile,
                features.realized_vol,
                features.iv_rv_spread,
                features.pcr,
                features.total_call_oi,
                features.total_put_oi,
                features.max_pain,
                features.liquidity_score,
                features.intraday_shape.value,
                features.short_momentum,
                features.straddle_price,
                features.expected_move_pct,
                features.expected_move_points,
                dumps_str_legacy(features.diagnostics),
            ]
            self.conn.execute(_INSERT_SQL, values)
        else:
            values = [
                feature_id,
                features.ts,
                run_id,
                features.underlying,
                features.expiry,
                features.spot,
                features.atm_iv,
                features.iv_rank,
                features.iv_percentile,
                features.realized_vol,
                features.iv_rv_spread,
                features.pcr,
                features.total_call_oi,
                features.total_put_oi,
                features.max_pain,
                features.liquidity_score,
                features.short_momentum,
                features.straddle_price,
                features.expected_move_pct,
                features.expected_move_points,
                dumps_str_legacy(features.diagnostics),
            ]
            self.conn.execute(_LEGACY_INSERT_SQL, values)
        logger.debug("Saved feature snapshot feature_id=%s run_id=%s", feature_id, run_id)
        return feature_id

    def latest(self, underlying: str) -> MarketFeatures | None:
        select_columns = _SELECT_COLUMNS if self._has_intraday_shape_column() else _LEGACY_SELECT_COLUMNS
        row = self.conn.execute(
            f"""
            SELECT {select_columns}
            FROM feature_snapshots
            WHERE underlying = ?
            ORDER BY ts DESC
            LIMIT 1
            """,
            [underlying],
        ).fetchone()

        if row is None:
            logger.debug("No feature snapshots found underlying=%s", underlying)
            return None
        return self._from_row(row)

    def history(
        self,
        underlying: str,
        start_ts: Any | None = None,
        end_ts: Any | None = None,
    ) -> list[MarketFeatures]:
        select_columns = _SELECT_COLUMNS if self._has_intraday_shape_column() else _LEGACY_SELECT_COLUMNS
        rows = self.conn.execute(
            f"""
            SELECT {select_columns}
            FROM feature_snapshots
            WHERE underlying = ?
              AND (? IS NULL OR ts >= ?)
              AND (? IS NULL OR ts <= ?)
            ORDER BY ts
            """,
            [underlying, start_ts, start_ts, end_ts, end_ts],
        ).fetchall()

        return [self._from_row(row) for row in rows]

    @staticmethod
    def _from_row(row: tuple[Any, ...]) -> MarketFeatures:
        return MarketFeatures(
            ts=row[1],
            underlying=row[3],
            spot=float(row[5]),
            expiry=row[4],
            atm_iv=row[6],
            iv_rank=row[7],
            iv_percentile=row[8],
            realized_vol=row[9],
            iv_rv_spread=row[10],
            pcr=row[11],
            total_call_oi=int(row[12]) if row[12] is not None else None,
            total_put_oi=int(row[13]) if row[13] is not None else None,
            max_pain=row[14],
            liquidity_score=row[15],
            intraday_shape=IntradayShape(row[16] or "UNKNOWN"),
            short_momentum=row[17],
            straddle_price=row[18],
            expected_move_pct=row[19],
            expected_move_points=row[20],
            diagnostics=loads(row[21]) if row[21] else {},
        )

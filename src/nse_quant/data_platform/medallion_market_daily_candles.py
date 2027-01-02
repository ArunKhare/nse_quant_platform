"""Canonical provider-captured daily candle normalization into Medallion Silver."""

from __future__ import annotations

from typing import Any

from nse_quant.data_platform.medallion_market_candles import (
    _CandleDatasetSpec,
    initialize_candle_silver,
    normalize_candle_session,
)

VERSION = "medallion-market-candles-1d@1"
COMMAND = "medallion.normalize_historical_candles_1d@1"
SOURCE = "kite_rest_historical"
ORIGIN_KIND = "historical_import"
PAYLOAD_FORMAT = "kite_historical_candle_json@1"
MAX_ROWS = 100_000
MAX_PAYLOAD = 1_048_576


class HistoricalDailyCandleRejected(ValueError):
    """Provider daily candle source or Silver normalization was rejected."""


_SPEC_1D = _CandleDatasetSpec(
    version=VERSION,
    command=COMMAND,
    source=SOURCE,
    origin_kind=ORIGIN_KIND,
    payload_format=PAYLOAD_FORMAT,
    interval="day",
    max_rows=MAX_ROWS,
    max_payload=MAX_PAYLOAD,
    schema_table="market_candle_1d_schema_versions",
    data_table="market_candles_1d",
    contract_name="silver.market_candles_1d",
    owner="medallion_market_candles_1d",
    include_interval_in_obs_id=True,
    decision_key="decision_eligibility_asserted",
    error_cls=HistoricalDailyCandleRejected,
    err_prefix="MEDALLION_MARKET_CANDLE_1D_",
    field_err_prefix="HISTORICAL_DAILY_CANDLE_",
    err_interval="MEDALLION_MARKET_CANDLE_1D_INTERVAL_INVALID",
)


def initialize_market_candles_1d_silver(conn: Any) -> None:
    """Initialize the separately versioned provider daily-candle dataset."""
    initialize_candle_silver(conn, spec=_SPEC_1D)


def normalize_historical_daily_candle_session(
    conn: Any,
    *,
    capture_session_id: str,
    parent_job_id: str,
    actor_id: str,
    code_revision: str,
    allow_unified_fallback: bool = False,
) -> dict[str, object]:
    """Normalize a sealed Kite daily-candle session, preserving exact source pins."""
    return normalize_candle_session(
        conn,
        spec=_SPEC_1D,
        capture_session_id=capture_session_id,
        parent_job_id=parent_job_id,
        actor_id=actor_id,
        code_revision=code_revision,
        allow_unified_fallback=allow_unified_fallback,
    )

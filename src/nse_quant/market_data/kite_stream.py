"""Kite WebSocket capture owner for operational market data."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import logging
import os
import sys
import threading
import time
import uuid
from datetime import UTC, datetime, timedelta
from logging.handlers import RotatingFileHandler
from pathlib import Path
from typing import Any, Protocol

import duckdb
from kiteconnect import KiteTicker

from nse_quant.analytics.features import build_features
from nse_quant.analytics.option_analytics import enrich_quote
from nse_quant.core.constants import IST
from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.code_revision import resolve_code_revision
from nse_quant.data_platform.historical_candle_capture import (
    ProviderCandleCaptureSession,
    encode_historical_candle,
    iter_historical_candle_ranges,
)
from nse_quant.data_platform.json_codec import dumps_str, loads
from nse_quant.data_platform.live_native_option_chain_bronze import (
    build_live_native_option_chain_capture_records,
    preserve_live_native_option_chain_snapshots,
)
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, RawFrameJournalWorker
from nse_quant.integrations.kite_auth import get_authenticated_kite

from ..core.settings import get_settings
from ..core.trading_calendar import NSETradingCalendar
from ..features.feature_store import FeatureStore
from ..market_data.decision_event_transport import DecisionEventPublisher
from ..market_data.kite_provider import KiteMarketDataProvider
from ..market_data.kite_timestamps import normalize_kite_rest_timestamp
from ..market_data.market_state_history import publish_market_state_history
from ..market_data.market_state_publication import (
    atomic_write_json,
    publish_market_state_snapshot,
)
from ..market_data.minute_bar_aggregator import SpotMinuteBarAggregator
from ..market_data.normalizer import normalize_tick
from ..market_data.provider_registry import (
    HistoricalCandleProvider,
    LiveOptionChainProvider,
    MarketDataProviderRegistry,
    ProviderRequest,
    select_provider_for_requests,
)
from ..market_data.quack_snapshot_boundary import MarketStateSnapshotPublisher, serve
from ..ops.paper_loop_lock import OperationalProcessLock
from ..ops.redis_heartbeat import RedisProcessHeartbeatWorker
from ..persistence.store_factory import open_market_data_store

DEFAULT_STREAM_LOG_PATH = Path("logs/kite-stream.log")


def _configure_stream_logging(log_path: Path = DEFAULT_STREAM_LOG_PATH) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    stream_logger = logging.getLogger("nse_quant.kite_stream")
    stream_logger.setLevel(logging.INFO)
    stream_logger.propagate = False
    if not stream_logger.handlers:
        file_handler = RotatingFileHandler(log_path, maxBytes=10 * 1024 * 1024, backupCount=5, encoding="utf-8")
        file_handler.setFormatter(logging.Formatter("%(message)s"))
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(logging.Formatter("%(message)s"))
        stream_logger.addHandler(file_handler)
        stream_logger.addHandler(console_handler)
    return stream_logger


def _log_stream_event(
    log: logging.Logger,
    event: str,
    *,
    level: int = logging.INFO,
    run_id: str | None = None,
    **fields: Any,
) -> None:
    record: dict[str, Any] = {
        "timestamp": datetime.now(UTC).isoformat(),
        "level": logging.getLevelName(level),
        "event": event,
        "pid": os.getpid(),
    }
    if run_id is not None:
        record["run_id"] = run_id
    record.update(fields)
    log.log(level, dumps_str(record, default=str, non_str_keys=True))


class _CaptureIntakeSubmitter(Protocol):
    def submit_tick(
        self,
        tick: dict[str, Any],
        *,
        received_at: datetime,
        instrument_ref: str | None = None,
    ) -> bool: ...

    def mark_failed(self, reason: str) -> None: ...


class _CaptureObservationSubmitter(Protocol):
    def submit_observation(
        self,
        payload: bytes,
        *,
        payload_format: str,
        received_at: datetime,
        exchange_ts: datetime | None = None,
        instrument_ref: str | None = None,
    ) -> bool: ...

    def mark_failed(self, reason: str) -> None: ...


def _decision_event_payload(
    instrument_token: int,
    normalized_quote: dict[str, Any],
    *,
    primary_spot_token: int,
    option_tokens: set[int],
    underlying: str,
) -> dict[str, Any] | None:
    """Keep the existing PaperLoop event scope while broadening durable capture.

    Workstream A captures every configured spot and the selected future, but the
    decision-event channel remains limited to the primary spot and option chain
    until the deferred PaperLoop consumer workstream is explicitly validated.
    """
    if instrument_token == primary_spot_token:
        event_kind = "spot"
    elif instrument_token in option_tokens:
        event_kind = "option"
    else:
        return None
    return {**normalized_quote, "event_kind": event_kind, "underlying": underlying}


def _submit_capture_intake_ticks(
    worker: _CaptureIntakeSubmitter | None,
    ticks: list[dict[str, Any]],
    *,
    received_at: datetime,
    instrument_refs_by_token: dict[int, str],
) -> None:
    """Queue decoded ticks with their prevalidated canonical instrument identity."""
    if worker is None:
        return
    for raw_tick in ticks:
        token = raw_tick.get("instrument_token")
        instrument_ref = instrument_refs_by_token.get(token) if type(token) is int else None
        if instrument_ref is None:
            worker.mark_failed("UNMAPPED_KITE_SUBSCRIPTION_TOKEN")
            return
        if not worker.submit_tick(raw_tick, received_at=received_at, instrument_ref=instrument_ref):
            return


def _submit_capture_intake_native_option_chain(
    worker: _CaptureObservationSubmitter | None,
    *,
    snapshots: list[Any],
    run_id: str,
    ticks: dict[int, dict[str, Any]],
) -> int:
    """Queue exact native snapshot artifacts; journal I/O remains asynchronous."""
    if worker is None:
        return 0
    try:
        records = build_live_native_option_chain_capture_records(
            snapshots=snapshots,
            run_id=run_id,
            ticks=ticks,
        )
    except Exception as exc:  # noqa: BLE001
        worker.mark_failed(f"NATIVE_OPTION_CHAIN_ENCODE_FAILED:{type(exc).__name__}")
        return 0
    submitted = 0
    for payload, received_at, payload_format, instrument_ref in records:
        if not worker.submit_observation(
            payload,
            payload_format=payload_format,
            received_at=received_at,
            instrument_ref=instrument_ref,
        ):
            break
        submitted += 1
    return submitted


def _start_optional_redis_heartbeat(
    redis_url: str | None,
    *,
    run_id: str,
    ttl_seconds: int = 90,
    connect_timeout_seconds: float = 1.0,
    socket_timeout_seconds: float = 1.0,
    health_check_interval_seconds: int = 15,
    retry_initial_seconds: float = 1.0,
    retry_max_seconds: float = 30.0,
    worker_join_timeout_seconds: float = 3.0,
) -> RedisProcessHeartbeatWorker | None:
    """Start background telemetry without connecting to Redis on the capture thread."""
    try:
        return RedisProcessHeartbeatWorker.from_url(
            redis_url,
            role="kite_stream",
            run_id=run_id,
            ttl_seconds=ttl_seconds,
            connect_timeout_seconds=connect_timeout_seconds,
            socket_timeout_seconds=socket_timeout_seconds,
            health_check_interval_seconds=health_check_interval_seconds,
            retry_initial_seconds=retry_initial_seconds,
            retry_max_seconds=retry_max_seconds,
            worker_join_timeout_seconds=worker_join_timeout_seconds,
        )
    except Exception as exc:  # noqa: BLE001
        print(
            "Optional Redis heartbeat worker unavailable; Kite capture continues without telemetry:",
            type(exc).__name__,
        )
        return None


def _publish_optional_redis_heartbeat(
    heartbeat: RedisProcessHeartbeatWorker | None,
    status: str,
) -> RedisProcessHeartbeatWorker | None:
    """Queue liveness without waiting for Redis network I/O."""
    if heartbeat is None:
        return None
    try:
        heartbeat.publish(status)
        return heartbeat
    except Exception as exc:  # noqa: BLE001
        print(
            "Optional Redis heartbeat worker unavailable; Kite capture continues without telemetry:",
            type(exc).__name__,
        )
        with contextlib.suppress(Exception):
            heartbeat.close()
        return None


def _close_optional_redis_heartbeat(
    heartbeat: RedisProcessHeartbeatWorker | None,
    final_status: str,
) -> None:
    if heartbeat is None:
        return
    try:
        heartbeat.close(final_status=final_status)
    except Exception as exc:  # noqa: BLE001
        print("Optional Redis heartbeat worker shutdown failed:", type(exc).__name__)


def _stamp_snapshot_batch(snapshots: list[Any], captured_at: datetime) -> None:
    """Give every expiry in one capture cycle the same, cycle-specific timestamp."""
    for snapshot in snapshots:
        snapshot.ts = captured_at


def _refresh_snapshot_quotes(
    snapshot: Any,
    ticks: dict[int, dict[str, Any]],
    *,
    spot_token: int,
    now: datetime,
    rate: float,
) -> None:
    """Refresh a chain from the latest WebSocket marks before calculating IV/Greeks."""
    spot_tick = ticks.get(spot_token)
    if spot_tick is not None and spot_tick.get("ltp") is not None:
        snapshot.spot = float(spot_tick["ltp"])

    for quote in snapshot.quotes:
        tick = ticks.get(quote.instrument_token)
        if tick is not None:
            for field in ("ltp", "bid", "ask", "volume", "oi"):
                if field in tick:
                    setattr(quote, field, tick[field])

        # Never carry a previous cycle's analytics into a cycle whose current
        # price cannot support a fresh implied-volatility calculation.
        quote.iv = None
        quote.delta = None
        quote.gamma = None
        quote.vega = None
        quote.theta = None
        enrich_quote(
            quote=quote,
            spot=snapshot.spot,
            expiry=snapshot.expiry,
            now=now,
            rate=rate,
        )


def _summarize_chain_batch(snapshots: list[Any]) -> tuple[bool, int, int, dict[str, dict[str, int]]]:
    """Summarize chain completeness directly from the in-memory snapshot batch."""
    if not snapshots:
        return False, 0, 0, {}
    expiry_manifest: dict[str, dict[str, int]] = {}
    total_quotes = 0
    for snapshot in snapshots:
        quotes = snapshot.quotes
        quote_count = len(quotes)
        iv_count = sum(1 for quote in quotes if quote.iv is not None)
        greeks_count = sum(
            1
            for quote in quotes
            if quote.delta is not None
            and quote.gamma is not None
            and quote.vega is not None
            and quote.theta is not None
        )
        expiry_key = snapshot.expiry.isoformat()
        existing = expiry_manifest.get(expiry_key)
        if existing is None:
            expiry_manifest[expiry_key] = {
                "quote_count": quote_count,
                "iv_count": iv_count,
                "greeks_count": greeks_count,
            }
        else:
            existing["quote_count"] += quote_count
            existing["iv_count"] += iv_count
            existing["greeks_count"] += greeks_count
        total_quotes += quote_count
    complete = bool(expiry_manifest) and all(
        entry["quote_count"] > 0 and entry["iv_count"] > 0 and entry["greeks_count"] > 0
        for entry in expiry_manifest.values()
    )
    return complete, len(expiry_manifest), total_quotes, expiry_manifest


def _persist_option_feature_snapshot(
    *,
    store: Any,
    run_id: str,
    snapshots: list[Any],
    spot_token: int,
) -> str | None:
    """Persist the canonical option feature row beside its captured chain batch."""
    chain_complete, _, _, _ = _summarize_chain_batch(snapshots)
    if not chain_complete:
        return None
    combined_snapshot = snapshots[0].model_copy(
        update={
            "expiry": min(snapshot.expiry for snapshot in snapshots),
            "quotes": [quote for snapshot in snapshots for quote in snapshot.quotes],
        }
    )
    iv_history = store.latest_iv_history(
        combined_snapshot.underlying,
        as_of=combined_snapshot.ts,
    )
    spot_history = store.latest_spot_closes(
        instrument_token=spot_token,
        interval="1m",
        limit=60,
        as_of=combined_snapshot.ts,
    )
    features = build_features(
        combined_snapshot,
        iv_history=iv_history,
        close_history=spot_history,
        now=combined_snapshot.ts,
    )
    return FeatureStore(store.conn).save(run_id, features)


def atomic_write(
    path: Path,
    payload: dict[str, Any],
    retries: int = 3,
) -> None:
    """Compatibility wrapper for atomic JSON status publication."""
    atomic_write_json(path, payload, retries=retries)


def _build_capture_shutdown_diagnostic(
    *,
    session_id: str,
    recorded_at: datetime,
    stream_status: str,
    stream_exit_reason: str,
    stream_fault_code: str | None,
    stream_fault_occurred_at: str | None,
    connected_at_shutdown: bool,
    capture_intake: dict[str, Any],
) -> dict[str, Any]:
    """Build a versioned diagnostic without conflating stream and writer state."""
    return {
        "diagnostic_version": 1,
        "session_id": session_id,
        "recorded_at": recorded_at.astimezone(UTC).isoformat(),
        "stream": {
            "status": stream_status.upper(),
            "exit_reason": stream_exit_reason,
            "fault_code": stream_fault_code,
            "fault_occurred_at": stream_fault_occurred_at,
            "connected_at_shutdown": connected_at_shutdown,
        },
        "capture_intake": dict(capture_intake),
        "decision_eligibility_asserted": False,
    }


def _aware_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(UTC)


def _provider_candle_poll_window(
    now: datetime,
    calendar: NSETradingCalendar,
    *,
    close_grace_seconds: int = 60,
) -> tuple[datetime, datetime] | None:
    """Return a bounded completed-1m poll window only during a configured NSE session."""
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("provider_candle_poll_clock_must_be_timezone_aware")
    if close_grace_seconds < 0:
        raise ValueError("provider_candle_close_grace_must_be_non_negative")

    local_now = now.astimezone(IST)
    session = calendar.session_for_date(local_now.date(), include_special=True)
    if session is None:
        return None
    if local_now < session.opens_at or local_now > (session.closes_at + timedelta(seconds=close_grace_seconds)):
        return None

    poll_end = min(
        local_now.replace(second=0, microsecond=0) - timedelta(minutes=1),
        session.closes_at - timedelta(minutes=1),
    )
    if poll_end < session.opens_at:
        return None
    poll_start = max(session.opens_at, poll_end - timedelta(minutes=5))
    if poll_end <= poll_start:
        return None
    return poll_start, poll_end


def _provider_candle_empty_response_status(*, provider_rows_returned: int) -> str:
    """Distinguish an empty provider response from returned but unusable rows."""
    if provider_rows_returned < 0:
        raise ValueError("provider_candle_response_count_invalid")
    return "EMPTY_PROVIDER_RESPONSE" if provider_rows_returned == 0 else "NO_COMPLETED_CANDLES"


def _market_state_payload(
    *,
    store: Any,
    run_id: str,
    symbol: str,
    spot_token: int,
    snapshots: list[Any],
    ticks: dict[int, dict[str, Any]],
    connected: bool,
    source_ts: datetime,
    max_age_seconds: int,
) -> dict[str, Any]:
    feature_columns = (
        "symbol",
        "ts",
        "close",
        "return_1m",
        "rv_1m_30",
        "atr_1m_14",
        "vwap_1m",
        "vwap_distance_1m",
        "volume_zscore_1m_30",
        "trend_15m",
        "atr_15m_14",
        "range_position_15m",
        "trend_60m",
        "atr_60m_14",
        "range_position_60m",
        "refreshed_at",
    )
    feature_row = store.conn.execute(
        """
        SELECT symbol, ts, close, return_1m, rv_1m_30, atr_1m_14,
               vwap_1m, vwap_distance_1m, volume_zscore_1m_30,
               trend_15m, atr_15m_14, range_position_15m,
               trend_60m, atr_60m_14, range_position_60m, refreshed_at
        FROM spot_features
        WHERE symbol = ? AND ts <= ?
        ORDER BY ts DESC LIMIT 1
        """,
        [symbol, source_ts],
    ).fetchone()
    candle_row = store.conn.execute(
        """
        SELECT ts FROM spot_candles
        WHERE instrument_token = ? AND interval = '1m'
          AND ts + INTERVAL '1 minute' <= ?
        ORDER BY ts DESC LIMIT 1
        """,
        [spot_token, source_ts],
    ).fetchone()

    option_feature_columns = (
        "feature_id",
        "ts",
        "run_id",
        "underlying",
        "expiry",
        "spot",
        "atm_iv",
        "iv_rank",
        "iv_percentile",
        "realized_vol",
        "iv_rv_spread",
        "pcr",
        "total_call_oi",
        "total_put_oi",
        "max_pain",
        "liquidity_score",
        "intraday_shape",
        "short_momentum",
        "straddle_price",
        "expected_move_pct",
        "expected_move_points",
        "diagnostics",
    )
    option_feature_row = store.conn.execute(
        """
        SELECT feature_id, ts, run_id, underlying, expiry, spot, atm_iv,
               iv_rank, iv_percentile, realized_vol, iv_rv_spread, pcr,
               total_call_oi, total_put_oi, max_pain, liquidity_score,
               intraday_shape, short_momentum, straddle_price,
               expected_move_pct, expected_move_points, diagnostics
        FROM feature_snapshots
        WHERE underlying = ? AND run_id = ? AND ts = ?
        ORDER BY expiry LIMIT 1
        """,
        [symbol, run_id, source_ts],
    ).fetchone()

    spot_tick = ticks.get(spot_token)
    tick_ts = _aware_datetime(
        (spot_tick or {}).get("exchange_ts")
        or (spot_tick or {}).get("trade_ts")
        or (spot_tick or {}).get("received_at")
    )
    feature_ts = _aware_datetime(feature_row[1]) if feature_row else None
    feature_refreshed_at = _aware_datetime(feature_row[15]) if feature_row else None
    candle_ts = _aware_datetime(candle_row[0]) if candle_row else None
    tick_age = (source_ts - tick_ts).total_seconds() if tick_ts else None
    feature_age = (source_ts - feature_refreshed_at).total_seconds() if feature_refreshed_at else None
    feature_source_age = (source_ts - feature_ts).total_seconds() if feature_ts else None
    candle_age = (source_ts - candle_ts).total_seconds() if candle_ts else None
    chain_complete, expiry_count, quote_count, expiry_manifest = _summarize_chain_batch(snapshots)
    option_features_complete = option_feature_row is not None
    spot_complete = bool(
        spot_tick
        and spot_tick.get("ltp") is not None
        and tick_age is not None
        and 0 <= tick_age <= max_age_seconds
        and feature_row
        and feature_age is not None
        and 0 <= feature_age <= max_age_seconds
        and candle_age is not None
        and 0 <= candle_age <= max_age_seconds
    )
    completeness = {
        "complete": chain_complete and spot_complete and option_features_complete,
        "chain": {
            "complete": chain_complete,
            "expiry_count": expiry_count,
            "quote_count": quote_count,
            "expiry_manifest": expiry_manifest,
        },
        "option_features": {
            "complete": option_features_complete,
            "feature_ts": option_feature_row[1].isoformat() if option_feature_row else None,
            "expiry": option_feature_row[4].isoformat() if option_feature_row else None,
        },
        "spot": {
            "complete": spot_complete,
            "tick_available": spot_tick is not None,
            "tick_age_seconds": tick_age,
            "latest_candle_ts": candle_ts.isoformat() if candle_ts else None,
            "candle_age_seconds": candle_age,
            "latest_feature_ts": feature_ts.isoformat() if feature_ts else None,
            "feature_refreshed_at": (feature_refreshed_at.isoformat() if feature_refreshed_at else None),
            "feature_age_seconds": feature_age,
            "feature_source_age_seconds": feature_source_age,
        },
    }
    latest_features = dict(zip(feature_columns, feature_row, strict=True)) if feature_row else None
    return {
        "run_id": run_id,
        "source_ts": source_ts.isoformat(),
        "complete": completeness["complete"],
        "artifact_scope": "live_capture_observation",
        "option_features": (
            dict(zip(option_feature_columns, option_feature_row, strict=True)) if option_feature_row else None
        ),
        "decision_eligibility_asserted": False,
        "capture": {
            "connected": connected,
            "symbol": symbol,
            "spot_instrument_token": spot_token,
            "max_age_seconds": max_age_seconds,
        },
        "spot": {
            "latest_tick": spot_tick,
            "latest_feature": latest_features,
        },
        "option_chain": [snapshot.model_dump(mode="json") for snapshot in snapshots],
        "completeness": completeness,
        "provenance": {
            "spot_tick": "kite_websocket",
            "spot_candles": "kite_websocket_completed_1m_bars",
            "spot_features": "spot_candles_1m",
            "option_chain": "kite_rest_chain_with_websocket_quote_refresh",
        },
    }


def _open_operational_store(*, capture_only: bool) -> Any | None:
    """Keep the transitional store opt-in; capture-only must never create/open it."""
    if capture_only:
        return None
    return open_market_data_store(require_existing=True)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--warmup-from", default=None)
    parser.add_argument("--warmup-to", default=None)
    parser.add_argument("--daily-warmup-from", default=None)
    parser.add_argument("--daily-warmup-to", default=None)
    parser.add_argument("--candle-poll-seconds", type=int, default=None)
    parser.add_argument(
        "--capture-only",
        action="store_true",
        help="Capture provider observations to durable journals/Medallion without the transitional operational DB",
    )
    args = parser.parse_args()
    log = _configure_stream_logging()
    settings = get_settings()
    candle_poll_seconds = (
        settings.market_data.kite.candle_poll_seconds if args.candle_poll_seconds is None else args.candle_poll_seconds
    )
    if type(candle_poll_seconds) is not int or not 30 <= candle_poll_seconds <= 3600:
        raise ValueError("--candle-poll-seconds must be an integer from 30 to 3600")
    if args.capture_only and not (settings.medallion.enabled and settings.medallion.bronze.enabled):
        raise RuntimeError("CAPTURE_ONLY_REQUIRES_MEDALLION_BRONZE_ENABLED")
    data_root = Path(settings.medallion.root_path).expanduser().parent
    trading_calendar = NSETradingCalendar.from_settings(settings.trading_calendar)

    process_lock = OperationalProcessLock(
        data_root / "kite_stream.lock",
        role="kite_stream",
    )
    process_lock.acquire()
    try:
        kite = get_authenticated_kite()
        candidate = KiteMarketDataProvider(kite, underlying=settings.market_data.default_symbol)
        warmup_from = datetime.fromisoformat(args.warmup_from) if args.warmup_from else None
        warmup_to = datetime.fromisoformat(args.warmup_to) if args.warmup_to else None
        daily_warmup_from = datetime.fromisoformat(args.daily_warmup_from) if args.daily_warmup_from else None
        daily_warmup_to = datetime.fromisoformat(args.daily_warmup_to) if args.daily_warmup_to else None
        if (warmup_from is None) != (warmup_to is None):
            raise ValueError("--warmup-from and --warmup-to must be supplied together")
        if (daily_warmup_from is None) != (daily_warmup_to is None):
            raise ValueError("--daily-warmup-from and --daily-warmup-to must be supplied together")
        for label, start, end in (
            ("1m", warmup_from, warmup_to),
            ("daily", daily_warmup_from, daily_warmup_to),
        ):
            if start is not None and end is not None and (start.tzinfo is None or end.tzinfo is None or end <= start):
                raise ValueError(f"{label} warm-up range must be increasing and timezone-aware")
        if daily_warmup_from is None and warmup_to is not None:
            daily_warmup_to = warmup_to
            daily_warmup_from = daily_warmup_to - timedelta(days=900)
        warmup_requested = warmup_from is not None or daily_warmup_from is not None

        is_index = candidate.underlying in set(settings.market_data.index_symbols)
        asset_class = "index" if is_index else "equity"
        option_asset_class = "index_options" if is_index else "equity_options"
        required_capabilities = [
            ProviderRequest(asset_class, "spot_quote", "snapshot"),
            ProviderRequest(option_asset_class, "option_chain_snapshot", "snapshot"),
        ]
        required_capabilities.append(ProviderRequest(asset_class, "historical_ohlcv", "historical", "1m"))
        if daily_warmup_from is not None:
            required_capabilities.append(ProviderRequest(asset_class, "historical_ohlcv", "historical", "day"))
        registry = MarketDataProviderRegistry()
        registry.register(candidate)
        provider = select_provider_for_requests(registry, "kite", tuple(required_capabilities))
        if not isinstance(provider, LiveOptionChainProvider):
            raise TypeError("selected_provider_does_not_implement_live_option_chain_contract")

        if not isinstance(provider, HistoricalCandleProvider):
            raise TypeError("selected_provider_does_not_implement_historical_candle_contract")
        historical_provider: HistoricalCandleProvider = provider

        store = _open_operational_store(capture_only=args.capture_only)
    except BaseException:
        process_lock.release()
        raise
    ws: KiteTicker | None = None
    connected = threading.Event()
    aggregator = SpotMinuteBarAggregator()
    completed_spot_candles: list[dict[str, Any]] = []
    run_id = uuid.uuid4().hex
    decision_event_publisher: DecisionEventPublisher | None = None
    heartbeat: RedisProcessHeartbeatWorker | None = None
    stream_final_status = "failed"
    stream_exit_reason = "UNEXPECTED_EXIT"
    stream_fault: dict[str, str | None] = {"code": None, "occurred_at": None}
    stream_stopping = threading.Event()
    connected_at_shutdown = False
    status_path = data_root / "market_data" / "latest_stream.json"
    shutdown_diagnostic_root = data_root / "market_data" / "capture_shutdown"
    market_state_root = data_root / "market_state"
    medallion_capture_enabled = settings.medallion.enabled is True and settings.medallion.bronze.enabled is True
    medallion_code_revision: str | None = None
    native_medallion_status: dict[str, Any] = {
        "status": "PENDING" if medallion_capture_enabled else "DISABLED",
        "decision_eligibility_asserted": False,
    }
    if medallion_capture_enabled:
        try:
            medallion_code_revision = resolve_code_revision()
        except ValueError as exc:
            native_medallion_status = {
                "status": "UNAVAILABLE",
                "reason": str(exc),
                "decision_eligibility_asserted": False,
            }
            print(f"Native option-chain Bronze capture unavailable: {exc}")

    capture_intake_worker: RawFrameJournalWorker | None = None
    capture_audit_conn: duckdb.DuckDBPyConnection | None = None
    capture_audit_ledger: AuditLedger | None = None
    capture_audit_job_id: str | None = None
    capture_intake_session_dir: Path | None = None
    capture_intake_status: dict[str, Any] = {
        "status": (
            "DISABLED"
            if not medallion_capture_enabled
            else ("PENDING" if medallion_code_revision is not None else "UNAVAILABLE")
        ),
        "reason": native_medallion_status.get("reason"),
        "decision_eligibility_asserted": False,
    }

    if medallion_capture_enabled and medallion_code_revision is not None:
        try:
            journal_root = settings.medallion.bronze.root_path / "journals"
            journal_root.mkdir(parents=True, exist_ok=True)
            capture_max_session_bytes = 16 * 1024 * 1024 * 1024

            journal = RawFrameJournal(
                journal_root / run_id,
                run_id,
                max_session_bytes=capture_max_session_bytes,
            )

            capture_intake_session_dir = journal.directory
            capture_audit_conn = duckdb.connect(str(journal.directory / "audit.duckdb"))
            capture_audit_ledger = AuditLedger(capture_audit_conn)
            capture_audit_ledger.initialize()
            capture_audit_job_id = capture_audit_ledger.plan_job(
                command_name="capture.kite_source_observations@1",
                actor_id="kite_stream",
                scope_ref="sha256:" + hashlib.sha256(run_id.encode()).hexdigest(),
                code_revision=medallion_code_revision,
                config_hash=hashlib.sha256(
                    (
                        "capture.kite_source_observations@1;decoded_tick_json@1;"
                        "native-option-chain-snapshot@1;bounded_queue=8192;"
                        f"max_session_bytes={capture_max_session_bytes}"
                    ).encode()
                ).hexdigest(),
            )
            capture_audit_ledger.transition(capture_audit_job_id, JobState.RUNNING)
            capture_intake_worker = RawFrameJournalWorker(
                journal,
                audit_job_id=capture_audit_job_id,
            )
            capture_intake_status = {
                "status": "RUNNING",
                "session_id": run_id,
                "session_dir": str(journal.directory),
                "decision_eligibility_asserted": False,
            }
        except Exception as exc:  # noqa: BLE001
            capture_intake_status = {
                "status": "UNAVAILABLE",
                "reason": type(exc).__name__,
                "decision_eligibility_asserted": False,
            }
            if capture_audit_ledger is not None and capture_audit_job_id is not None:
                with contextlib.suppress(Exception):
                    capture_audit_ledger.transition(
                        capture_audit_job_id,
                        JobState.FAILED,
                        "INITIALIZATION_FAILED",
                    )
            if capture_audit_conn is not None:
                with contextlib.suppress(Exception):
                    capture_audit_conn.close()
                capture_audit_conn = None
            print(
                "Durable Medallion capture intake unavailable; operational capture remains separate:",
                type(exc).__name__,
            )

    historical_candle_capture: ProviderCandleCaptureSession | None = None
    historical_candle_capture_status: dict[str, Any] = {
        "status": "DISABLED" if not medallion_capture_enabled else "UNAVAILABLE",
        "decision_eligibility_asserted": False,
    }
    historical_daily_candle_capture: ProviderCandleCaptureSession | None = None
    historical_daily_candle_capture_status: dict[str, Any] = {
        "status": (
            "NOT_REQUESTED"
            if daily_warmup_from is None
            else ("PENDING" if medallion_capture_enabled else "UNAVAILABLE")
        ),
        "decision_eligibility_asserted": False,
    }
    last_provider_candle_ts: datetime | None = None
    provider_candle_payload_hashes: dict[datetime, str] = {}
    if medallion_capture_enabled and medallion_code_revision is not None:
        try:
            historical_candle_capture = ProviderCandleCaptureSession(
                journal_root=settings.medallion.bronze.root_path / "journals",
                session_id=f"{run_id}-historical-1m",
                actor_id="kite_stream",
                code_revision=medallion_code_revision,
            )
            historical_candle_capture_status = {
                "status": "RUNNING",
                "session_id": historical_candle_capture.session_id,
                "decision_eligibility_asserted": False,
            }
        except Exception as exc:  # noqa: BLE001
            historical_candle_capture_status = {
                "status": "UNAVAILABLE",
                "reason": type(exc).__name__,
                "decision_eligibility_asserted": False,
            }
            print("Provider 1m candle capture unavailable:", type(exc).__name__)

    if daily_warmup_from is not None and medallion_capture_enabled and medallion_code_revision is not None:
        try:
            historical_daily_candle_capture = ProviderCandleCaptureSession(
                journal_root=settings.medallion.bronze.root_path / "journals",
                session_id=f"{run_id}-historical-day",
                actor_id="kite_stream",
                code_revision=medallion_code_revision,
                interval="day",
            )
            historical_daily_candle_capture_status = {
                "status": "RUNNING",
                "session_id": historical_daily_candle_capture.session_id,
                "decision_eligibility_asserted": False,
            }
        except Exception as exc:  # noqa: BLE001
            historical_daily_candle_capture_status = {
                "status": "UNAVAILABLE",
                "reason": type(exc).__name__,
                "decision_eligibility_asserted": False,
            }
            print("Provider daily candle capture unavailable:", type(exc).__name__)

    pending_native_capture: tuple[datetime, list[Any], dict[int, dict[str, Any]]] | None = None
    native_journaled_count = 0
    next_native_capture = 0.0
    next_native_retry = 0.0
    quack_uri: str | None = None

    try:
        if settings.redis.enabled:
            redis_settings = settings.redis
            heartbeat = _start_optional_redis_heartbeat(
                settings.redis_url,
                run_id=run_id,
                ttl_seconds=redis_settings.heartbeat_ttl_seconds,
                connect_timeout_seconds=redis_settings.connect_timeout_seconds,
                socket_timeout_seconds=redis_settings.socket_timeout_seconds,
                health_check_interval_seconds=redis_settings.health_check_interval_seconds,
                retry_initial_seconds=redis_settings.retry_initial_seconds,
                retry_max_seconds=redis_settings.retry_max_seconds,
                worker_join_timeout_seconds=redis_settings.worker_join_timeout_seconds,
            )
        quack_publisher: MarketStateSnapshotPublisher | None = None
        if store is not None and settings.quack.enabled:
            quack_publisher = MarketStateSnapshotPublisher(store.conn)
            quack_publisher.initialize()
            quack_uri, _ = serve(
                store.conn,
                port=settings.quack.port,
                memory_limit=settings.quack.memory_limit,
                threads=settings.quack.threads,
                token=settings.quack.token,
                service="market_state_snapshot",
            )
            print("Authorized Quack market-state service enabled:", quack_uri)

        if settings.decision_event_transport.enabled:
            decision_event_publisher = DecisionEventPublisher(
                host=settings.decision_event_transport.host,
                port=settings.decision_event_transport.port,
                token=str(settings.decision_event_transport.token),
                session_id=run_id,
                maxsize=settings.decision_event_transport.max_queue_size,
            )

        snapshots = provider.get_chain_snapshots()
        if not snapshots:
            raise RuntimeError("Kite provider returned no option-chain snapshots")
        spot_token = provider.resolve_spot_instrument_token(provider.underlying)
        spot_tokens_by_symbol = candidate.resolve_configured_universe()
        spot_tokens = set(spot_tokens_by_symbol.values())
        if spot_tokens_by_symbol.get(provider.underlying) != spot_token:
            raise RuntimeError("KITE_PRIMARY_SPOT_TOKEN_NOT_IN_CONFIGURED_UNIVERSE")
        futures_by_symbol, futures_unsupported, futures_failures = candidate.resolve_configured_futures()
        if futures_failures:
            raise RuntimeError(f"KITE_CONFIGURED_FUTURES_RESOLUTION_FAILED:{futures_failures}")
        future_tokens = set(futures_by_symbol.values())
        if not future_tokens:
            raise RuntimeError("KITE_CONFIGURED_FUTURES_UNAVAILABLE_FOR_CANONICAL_UNIVERSE")
        option_token_rows = [quote.instrument_token for snapshot in snapshots for quote in snapshot.quotes]
        option_tokens = set(option_token_rows)
        if not option_tokens or len(option_tokens) != len(option_token_rows):
            raise RuntimeError("KITE_OPTION_SUBSCRIPTION_TOKENS_EMPTY_OR_DUPLICATED")
        if spot_tokens & future_tokens or spot_tokens & option_tokens or future_tokens & option_tokens:
            raise RuntimeError("KITE_SUBSCRIPTION_INSTRUMENT_TOKEN_COLLISION")
        tokens = sorted(option_tokens | spot_tokens | future_tokens)
        instrument_refs_by_token: dict[int, str] = {
            token: f"NSE:{symbol}:SPOT:{token}" for symbol, token in spot_tokens_by_symbol.items()
        }
        instrument_refs_by_token.update(
            {
                token: candidate.resolve_future_instrument_ref(symbol, token)
                for symbol, token in futures_by_symbol.items()
            }
        )
        for snapshot in snapshots:
            for option_quote in snapshot.quotes:
                instrument = option_quote.instrument
                instrument_refs_by_token[option_quote.instrument_token] = (
                    f"NFO:{instrument.underlying}:OPT:{instrument.expiry.isoformat()}:"
                    f"{format(instrument.strike, '.8g')}:{instrument.option_type.value}:"
                    f"{option_quote.instrument_token}"
                )
        if set(instrument_refs_by_token) != set(tokens) or len(instrument_refs_by_token) != len(tokens):
            raise RuntimeError("KITE_SUBSCRIPTION_INSTRUMENT_IDENTITY_COVERAGE_MISMATCH")
        if capture_intake_worker is not None:
            capture_intake_worker.set_instrument_manifest(instrument_refs_by_token)
        print(
            "Kite live subscription coverage:",
            {
                "canonical_spot_instruments": len(spot_tokens),
                "future_instruments": len(future_tokens),
                "future_symbols": sorted(futures_by_symbol),
                "future_capability_unsupported": futures_unsupported,
                "option_quote_instruments": len(option_tokens),
                "total_unique_tokens": len(tokens),
            },
        )
        state: dict[int, dict[str, Any]] = {}
        lock = threading.Lock()

        if historical_provider is not None and warmup_requested:
            warmup_ranges: dict[str, tuple[datetime, datetime]] = {}
            if warmup_from is not None and warmup_to is not None:
                warmup_ranges["1m"] = (warmup_from, warmup_to)
            if daily_warmup_from is not None and daily_warmup_to is not None:
                warmup_ranges["day"] = (daily_warmup_from, daily_warmup_to)
            last_historical_request_at: float | None = None
            for interval, (range_start, range_end) in warmup_ranges.items():
                max_chunk_days = (
                    settings.market_data.kite.historical_1m_chunk_days
                    if interval == "1m"
                    else settings.market_data.kite.historical_day_chunk_days
                )
                interval_fetched = 0
                interval_journaled = 0
                chunk_count = 0
                empty_chunks = 0
                chunks_without_completed_bars = 0
                first_interval_timestamp: datetime | None = None
                latest_interval_timestamp: datetime | None = None
                previous_chunk_boundary: tuple[datetime, str] | None = None
                for cursor, chunk_end in iter_historical_candle_ranges(
                    range_start,
                    range_end,
                    max_days=max_chunk_days,
                ):
                    chunk_count += 1
                    if last_historical_request_at is not None:
                        elapsed = time.monotonic() - last_historical_request_at
                        wait_seconds = settings.market_data.kite.historical_request_min_interval_seconds - elapsed
                        if wait_seconds > 0:
                            time.sleep(wait_seconds)
                    last_historical_request_at = time.monotonic()
                    candles = historical_provider.get_historical_candles(
                        symbol=provider.underlying,
                        interval=interval,
                        from_dt=cursor.astimezone(IST),
                        to_dt=chunk_end.astimezone(IST),
                    )
                    interval_fetched += len(candles)
                    if not candles:
                        empty_chunks += 1
                    completed_candles: list[dict[str, Any]] = []
                    completed_timestamps: list[datetime] = []
                    chunk_seen_timestamps: dict[datetime, str] = {}
                    now_utc = datetime.now(UTC)
                    completed_cutoff = (
                        datetime.now(IST).replace(second=0, microsecond=0) - timedelta(minutes=1)
                    ).astimezone(UTC)
                    hash_window_start = completed_cutoff - timedelta(minutes=10)
                    for item in candles:
                        candle_ts = normalize_kite_rest_timestamp(item.get("date"), field="date")
                        if candle_ts is None:
                            continue
                        if interval == "1m":
                            if candle_ts > completed_cutoff:
                                continue
                        else:
                            session = trading_calendar.session_for_date(
                                candle_ts.astimezone(IST).date(),
                                include_special=True,
                            )
                            if session is None or session.closes_at.astimezone(UTC) >= now_utc:
                                continue
                        payload, _, _ = encode_historical_candle(
                            item,
                            expected_symbol=provider.underlying,
                            expected_instrument_token=spot_token,
                            expected_interval=interval,
                        )
                        payload_hash = hashlib.sha256(payload).hexdigest()
                        previous_hash = chunk_seen_timestamps.get(candle_ts)
                        if (
                            previous_hash is None
                            and previous_chunk_boundary is not None
                            and candle_ts == previous_chunk_boundary[0]
                        ):
                            previous_hash = previous_chunk_boundary[1]
                        if previous_hash is not None:
                            if previous_hash != payload_hash:
                                raise ValueError("KITE_HISTORICAL_CANDLE_CHUNK_BOUNDARY_CONFLICT")
                            continue
                        chunk_seen_timestamps[candle_ts] = payload_hash
                        completed_candles.append(item)
                        completed_timestamps.append(candle_ts)
                        if interval == "1m" and candle_ts >= hash_window_start:
                            provider_candle_payload_hashes[candle_ts] = payload_hash
                    if completed_timestamps:
                        first_in_chunk = min(completed_timestamps)
                        latest_in_chunk = max(completed_timestamps)
                        if first_interval_timestamp is None or first_in_chunk < first_interval_timestamp:
                            first_interval_timestamp = first_in_chunk
                        if latest_interval_timestamp is None or latest_in_chunk > latest_interval_timestamp:
                            latest_interval_timestamp = latest_in_chunk
                    else:
                        chunks_without_completed_bars += 1
                    if chunk_seen_timestamps:
                        boundary_timestamp = max(chunk_seen_timestamps)
                        previous_chunk_boundary = (
                            boundary_timestamp,
                            chunk_seen_timestamps[boundary_timestamp],
                        )
                    capture_session = historical_candle_capture if interval == "1m" else historical_daily_candle_capture
                    if args.capture_only and capture_session is None:
                        raise RuntimeError(f"MEDALLION_{interval.upper()}_CANDLE_CAPTURE_UNAVAILABLE")
                    if completed_candles and capture_session is not None:
                        interval_journaled += capture_session.submit_candles(
                            completed_candles,
                            symbol=provider.underlying,
                            instrument_token=spot_token,
                        )
                    if store is not None and completed_candles:
                        persisted = store.write_spot_candles(
                            candles=completed_candles,
                            symbol=provider.underlying,
                            instrument_token=spot_token,
                            interval=interval,
                        )
                        print(
                            f"Warm-up {provider.underlying} {interval} "
                            f"{cursor.isoformat()} -> {chunk_end.isoformat()}: "
                            f"fetched={len(candles)} persisted={persisted}"
                        )
                if interval == "1m":
                    if latest_interval_timestamp is not None:
                        last_provider_candle_ts = latest_interval_timestamp
                    historical_candle_capture_status = {
                        "status": "JOURNALED" if interval_journaled else "NO_COMPLETED_CANDLES",
                        "interval": interval,
                        "requested_from": range_start.isoformat(),
                        "requested_to": range_end.isoformat(),
                        "chunks_requested": chunk_count,
                        "empty_chunks": empty_chunks,
                        "chunks_without_completed_bars": chunks_without_completed_bars,
                        "fetched": interval_fetched,
                        "warmup_journaled": interval_journaled,
                        "first_candle_at": (
                            first_interval_timestamp.isoformat() if first_interval_timestamp is not None else None
                        ),
                        "last_candle_at": (
                            latest_interval_timestamp.isoformat() if latest_interval_timestamp is not None else None
                        ),
                        "submitted": historical_candle_capture.submitted_count
                        if historical_candle_capture is not None
                        else 0,
                        "decision_eligibility_asserted": False,
                    }
                else:
                    historical_daily_candle_capture_status = {
                        "status": "JOURNALED" if interval_journaled else "NO_COMPLETED_CANDLES",
                        "interval": interval,
                        "requested_from": range_start.isoformat(),
                        "requested_to": range_end.isoformat(),
                        "chunks_requested": chunk_count,
                        "empty_chunks": empty_chunks,
                        "chunks_without_completed_bars": chunks_without_completed_bars,
                        "fetched": interval_fetched,
                        "warmup_journaled": interval_journaled,
                        "first_candle_at": (
                            first_interval_timestamp.isoformat() if first_interval_timestamp is not None else None
                        ),
                        "last_candle_at": (
                            latest_interval_timestamp.isoformat() if latest_interval_timestamp is not None else None
                        ),
                        "submitted": historical_daily_candle_capture.submitted_count
                        if historical_daily_candle_capture is not None
                        else 0,
                        "decision_eligibility_asserted": False,
                    }
                if store is None:
                    print(
                        f"Capture-only warm-up {provider.underlying} {interval}: "
                        f"fetched={interval_fetched} journaled={interval_journaled}"
                    )
            if store is not None:
                store.refresh_latest_spot_feature(
                    symbol=provider.underlying,
                    instrument_token=spot_token,
                    as_of=datetime.now(UTC),
                )

        ws = KiteTicker(
            settings.secrets.kite_api_key,
            kite.access_token,
            reconnect=True,
            reconnect_max_tries=settings.market_data.kite.websocket_reconnect_max_tries,
            reconnect_max_delay=settings.market_data.kite.websocket_reconnect_max_delay_seconds,
            connect_timeout=settings.market_data.kite.websocket_connect_timeout_seconds,
        )

        def on_connect(client, response):
            client.subscribe(tokens)
            client.set_mode(client.MODE_FULL, tokens)
            connected.set()

        def on_ticks(client, ticks):
            received_at = datetime.now(UTC)
            decision_events: list[tuple[int, dict[str, Any]]] = []
            _submit_capture_intake_ticks(
                capture_intake_worker,
                ticks,
                received_at=received_at,
                instrument_refs_by_token=instrument_refs_by_token,
            )
            with lock:
                for raw_tick in ticks:
                    token = int(raw_tick["instrument_token"])
                    quote = normalize_tick(raw_tick, received_at)
                    normalized_quote = quote.model_dump(mode="json")
                    state[token] = normalized_quote
                    if decision_event_publisher is not None:
                        decision_event_payload = _decision_event_payload(
                            token,
                            normalized_quote,
                            primary_spot_token=spot_token,
                            option_tokens=option_tokens,
                            underlying=provider.underlying,
                        )
                        if decision_event_payload is not None:
                            decision_events.append((token, decision_event_payload))
                    if token == spot_token:
                        completed_spot_candles.extend(
                            aggregator.update(
                                instrument_token=spot_token,
                                tick=quote.model_dump(mode="python"),
                            )
                        )

            if decision_event_publisher is not None:
                for instrument_token, normalized_quote in decision_events:
                    decision_event_publisher.publish(
                        instrument_token,
                        normalized_quote,
                        received_at=received_at,
                    )

        ws.on_connect = on_connect
        ws.on_ticks = on_ticks

        def on_stream_fault(event_code: str, *args: Any) -> None:
            with lock:
                if not stream_stopping.is_set() and stream_fault["code"] is None:
                    stream_fault["code"] = event_code
                    stream_fault["occurred_at"] = datetime.now(UTC).isoformat()
            connected.clear()
            _log_stream_event(
                log,
                "KITE_STREAM_FAULT",
                level=logging.WARNING,
                run_id=run_id,
                fault_code=event_code,
            )
            if decision_event_publisher is not None:
                decision_event_publisher.latch_fault("KITE_STREAM_DISCONNECTED")

        def on_stream_error(*args: Any) -> None:
            on_stream_fault("SDK_ERROR", *args)

        def on_stream_close(*args: Any) -> None:
            on_stream_fault("UNEXPECTED_DISCONNECT", *args)

        ws.on_error = on_stream_error
        ws.on_close = on_stream_close
        ws.connect(threaded=True)

        end = time.monotonic() + args.seconds
        next_publication = 0.0
        next_historical_candle_poll = 0.0
        last_logged_transport_fault: str | None = None
        while time.monotonic() < end:
            if decision_event_publisher is not None:
                current_fault = decision_event_publisher.fault
                if current_fault is not None and current_fault != last_logged_transport_fault:
                    _log_stream_event(
                        log,
                        "DECISION_EVENT_CHANNEL_DEGRADED",
                        level=logging.WARNING,
                        run_id=run_id,
                        fault=current_fault,
                    )
                    last_logged_transport_fault = current_fault
            time.sleep(1)
            heartbeat = _publish_optional_redis_heartbeat(heartbeat, "running")
            with lock:
                current = dict(state)
                completed = list(completed_spot_candles)
                completed_spot_candles.clear()

            if completed and store is not None:
                rows_written = store.write_spot_candles(
                    candles=completed,
                    symbol=provider.underlying,
                    instrument_token=spot_token,
                    interval="1m",
                )
                store.refresh_latest_spot_feature(
                    symbol=provider.underlying,
                    instrument_token=spot_token,
                    as_of=datetime.now(UTC),
                )
                print(f"Persisted completed 1m spot candles: {rows_written}")

            capture_ts = datetime.now(UTC)
            _stamp_snapshot_batch(snapshots, capture_ts)
            for snapshot in snapshots:
                _refresh_snapshot_quotes(
                    snapshot,
                    current,
                    spot_token=spot_token,
                    now=capture_ts,
                    rate=settings.analytics.risk_free_rate,
                )

            if store is not None:
                _persist_option_feature_snapshot(
                    store=store,
                    run_id=run_id,
                    snapshots=snapshots,
                    spot_token=spot_token,
                )

            monotonic_now = time.monotonic()
            if historical_candle_capture is not None and monotonic_now >= next_historical_candle_poll:
                poll_clock = datetime.now(IST)
                poll_window = _provider_candle_poll_window(
                    poll_clock,
                    trading_calendar,
                    close_grace_seconds=candle_poll_seconds,
                )
                if poll_window is None:
                    session = trading_calendar.session_for_date(
                        poll_clock.date(),
                        include_special=True,
                    )
                    inside_close_grace = bool(
                        session
                        and session.opens_at
                        <= poll_clock
                        <= (session.closes_at + timedelta(seconds=candle_poll_seconds))
                    )
                    historical_candle_capture_status = {
                        "status": (
                            "IDLE_WAITING_FOR_COMPLETED_CANDLE" if inside_close_grace else "IDLE_OUTSIDE_SESSION"
                        ),
                        "interval": "1m",
                        "submitted": historical_candle_capture.submitted_count,
                        "decision_eligibility_asserted": False,
                    }
                else:
                    poll_start, poll_end = poll_window
                    if last_provider_candle_ts is not None:
                        poll_start = max(
                            poll_start,
                            last_provider_candle_ts.astimezone(IST) - timedelta(minutes=5),
                        )
                    if poll_end > poll_start:
                        try:
                            fetched = historical_provider.get_historical_candles(
                                symbol=provider.underlying,
                                interval="1m",
                                from_dt=poll_start,
                                to_dt=poll_end,
                            )
                        except Exception as exc:  # noqa: BLE001
                            historical_candle_capture_status = {
                                "status": "DEGRADED",
                                "reason": type(exc).__name__,
                                "interval": "1m",
                                "requested_from": poll_start.isoformat(),
                                "requested_to": poll_end.isoformat(),
                                "submitted": historical_candle_capture.submitted_count,
                                "decision_eligibility_asserted": False,
                            }
                            print("Provider 1m candle poll will retry:", type(exc).__name__)
                        else:
                            try:
                                unseen: dict[datetime, dict[str, Any]] = {}
                                unseen_hashes: dict[datetime, str] = {}
                                for candle in fetched:
                                    candle_ts = normalize_kite_rest_timestamp(candle.get("date"), field="date")
                                    if candle_ts is None or candle_ts > poll_end.astimezone(UTC):
                                        continue
                                    payload, _, _ = encode_historical_candle(
                                        candle,
                                        expected_symbol=provider.underlying,
                                        expected_instrument_token=spot_token,
                                    )
                                    payload_hash = hashlib.sha256(payload).hexdigest()
                                    if provider_candle_payload_hashes.get(candle_ts) != payload_hash:
                                        unseen[candle_ts] = candle
                                        unseen_hashes[candle_ts] = payload_hash
                                ordered = [unseen[key] for key in sorted(unseen)]
                                if ordered:
                                    submitted = historical_candle_capture.submit_candles(
                                        ordered,
                                        symbol=provider.underlying,
                                        instrument_token=spot_token,
                                    )
                                    provider_candle_payload_hashes.update(unseen_hashes)
                                    hash_cutoff = poll_end.astimezone(UTC) - timedelta(minutes=10)
                                    provider_candle_payload_hashes = {
                                        timestamp: digest
                                        for timestamp, digest in provider_candle_payload_hashes.items()
                                        if timestamp >= hash_cutoff
                                    }
                                    latest_polled = max(unseen)
                                    last_provider_candle_ts = (
                                        latest_polled
                                        if last_provider_candle_ts is None
                                        else max(last_provider_candle_ts, latest_polled)
                                    )
                                    historical_candle_capture_status = {
                                        "status": "RUNNING",
                                        "interval": "1m",
                                        "requested_from": poll_start.isoformat(),
                                        "requested_to": poll_end.isoformat(),
                                        "last_candle_ts": last_provider_candle_ts.isoformat(),
                                        "submitted": historical_candle_capture.submitted_count,
                                        "decision_eligibility_asserted": False,
                                    }
                                    print(f"Journaled provider 1m candles: {submitted}")
                                else:
                                    historical_candle_capture_status = {
                                        "status": _provider_candle_empty_response_status(
                                            provider_rows_returned=len(fetched)
                                        ),
                                        "interval": "1m",
                                        "requested_from": poll_start.isoformat(),
                                        "requested_to": poll_end.isoformat(),
                                        "provider_rows_returned": len(fetched),
                                        "submitted": historical_candle_capture.submitted_count,
                                        "decision_eligibility_asserted": False,
                                    }
                            except Exception as exc:  # noqa: BLE001
                                historical_candle_capture_status = {
                                    "status": "FAILED",
                                    "reason": type(exc).__name__,
                                    "interval": "1m",
                                    "requested_from": poll_start.isoformat(),
                                    "requested_to": poll_end.isoformat(),
                                    "submitted": historical_candle_capture.submitted_count,
                                    "decision_eligibility_asserted": False,
                                }
                                print("Provider 1m candle journal failed:", type(exc).__name__)
                                historical_candle_capture.close(clean=False)
                                historical_candle_capture = None
                    else:
                        historical_candle_capture_status = {
                            "status": "IDLE_WAITING_FOR_COMPLETED_CANDLE",
                            "interval": "1m",
                            "requested_from": poll_start.isoformat(),
                            "requested_to": poll_end.isoformat(),
                            "submitted": historical_candle_capture.submitted_count,
                            "decision_eligibility_asserted": False,
                        }
                next_historical_candle_poll = monotonic_now + candle_poll_seconds
            if (
                medallion_capture_enabled
                and medallion_code_revision is not None
                and pending_native_capture is None
                and monotonic_now >= next_native_capture
            ):
                pending_native_capture = (
                    capture_ts,
                    [snapshot.model_copy(deep=True) for snapshot in snapshots],
                    {token: dict(tick) for token, tick in current.items()},
                )
                native_journaled_count = _submit_capture_intake_native_option_chain(
                    capture_intake_worker,
                    snapshots=pending_native_capture[1],
                    run_id=run_id,
                    ticks=pending_native_capture[2],
                )
                native_medallion_status = {
                    "status": "PENDING",
                    "source_ts": capture_ts.isoformat(),
                    "expiry_count": len(snapshots),
                    "journal_submitted_expiry_count": native_journaled_count,
                    "journal_submission_complete": native_journaled_count == len(snapshots),
                    "decision_eligibility_asserted": False,
                }
            if pending_native_capture is not None and monotonic_now >= next_native_retry:
                pending_ts, pending_snapshots, pending_ticks = pending_native_capture
                try:
                    native_receipts = preserve_live_native_option_chain_snapshots(
                        settings,
                        snapshots=pending_snapshots,
                        run_id=run_id,
                        ticks=pending_ticks,
                        actor_id="kite_stream",
                        code_revision=medallion_code_revision or "",
                    )
                    native_medallion_status = {
                        "status": "RECORDED",
                        "source_ts": pending_ts.isoformat(),
                        "recordings": native_receipts,
                        "journal_submitted_expiry_count": native_journaled_count,
                        "journal_submission_complete": native_journaled_count == len(pending_snapshots),
                        "decision_eligibility_asserted": False,
                    }
                    pending_native_capture = None
                    next_native_capture = monotonic_now + 30
                    next_native_retry = 0.0
                except (duckdb.IOException, OSError) as exc:
                    native_medallion_status = {
                        "status": "RETRY_PENDING",
                        "source_ts": pending_ts.isoformat(),
                        "reason": f"{type(exc).__name__}: {exc}",
                        "journal_submitted_expiry_count": native_journaled_count,
                        "journal_submission_complete": native_journaled_count == len(pending_snapshots),
                        "decision_eligibility_asserted": False,
                    }
                    next_native_retry = monotonic_now + 1.0
                    print(
                        "Native option-chain Bronze is temporarily unavailable; retaining this capture: "
                        f"{type(exc).__name__}: {exc}"
                    )
                except Exception as exc:
                    pending_native_capture = None
                    next_native_capture = monotonic_now + 30
                    native_medallion_status = {
                        "status": "REJECTED",
                        "source_ts": pending_ts.isoformat(),
                        "reason": f"{type(exc).__name__}: {exc}",
                        "journal_submitted_expiry_count": native_journaled_count,
                        "journal_submission_complete": native_journaled_count == len(pending_snapshots),
                        "decision_eligibility_asserted": False,
                    }
                    print(
                        "Native option-chain Bronze rejected this capture; operational capture continues: "
                        f"{type(exc).__name__}: {exc}"
                    )

            atomic_write(
                status_path,
                {
                    "run_id": run_id,
                    "updated_at": capture_ts.isoformat(),
                    "connected": connected.is_set(),
                    "ticks": len(current),
                    "expiries": len(snapshots),
                    "completed_spot_candles": len(completed),
                    "medallion_native_option_chain": native_medallion_status,
                    "provider_candles_1m": historical_candle_capture_status,
                    "provider_candles_1d": historical_daily_candle_capture_status,
                    "capture_intake": (
                        {
                            "status": "DEGRADED" if capture_intake_worker.failed else "RUNNING",
                            "session_id": run_id,
                            "session_dir": str(capture_intake_session_dir),
                            "submitted": capture_intake_worker.submitted_count,
                            "durable": capture_intake_worker.durable_count,
                            "pending": capture_intake_worker.pending_count,
                            "rejected": capture_intake_worker.rejected_count,
                            "last_error": capture_intake_worker.last_error,
                            "decision_eligibility_asserted": False,
                        }
                        if capture_intake_worker is not None
                        else capture_intake_status
                    ),
                },
            )

            if store is not None and time.monotonic() >= next_publication:
                try:
                    history_manifest = publish_market_state_history(
                        store,
                        market_state_root,
                        symbol=provider.underlying,
                        spot_instrument_token=spot_token,
                        near_expiry=min(snapshot.expiry for snapshot in snapshots),
                        source_ts=capture_ts,
                        settings=settings,
                    )
                    payload = _market_state_payload(
                        store=store,
                        run_id=run_id,
                        symbol=provider.underlying,
                        spot_token=spot_token,
                        snapshots=snapshots,
                        ticks=current,
                        connected=connected.is_set(),
                        source_ts=capture_ts,
                        max_age_seconds=int(settings.runtime.stale_seconds),
                    )
                    payload["history_manifest"] = history_manifest
                    payload["medallion"] = {
                        "native_option_chain": native_medallion_status,
                        "provider_candles_1m": historical_candle_capture_status,
                        "provider_candles_1d": historical_daily_candle_capture_status,
                        "capture_intake": (
                            {
                                "status": "DEGRADED" if capture_intake_worker.failed else "RUNNING",
                                "submitted": capture_intake_worker.submitted_count,
                                "durable": capture_intake_worker.durable_count,
                                "pending": capture_intake_worker.pending_count,
                                "rejected": capture_intake_worker.rejected_count,
                                "last_error": capture_intake_worker.last_error,
                            }
                            if capture_intake_worker is not None
                            else capture_intake_status
                        ),
                        "decision_eligibility_asserted": False,
                    }
                    published_path = publish_market_state_snapshot(
                        market_state_root,
                        payload,
                        published_at=datetime.now(UTC),
                    )
                    if quack_publisher is not None:
                        published_payload = loads(published_path.read_bytes())
                        quack_publisher.publish(
                            published_payload,
                            max_age_seconds=settings.quack.max_age_seconds,
                        )
                    next_publication = time.monotonic() + 15
                except Exception as exc:
                    next_publication = time.monotonic() + 15
                    print(
                        "Market-state file/Quack publication failed; paper-loop consumers must reject "
                        f"missing or mismatched service state: {type(exc).__name__}: {exc}"
                    )

        stream_final_status = "stopped" if connected.is_set() else "failed"
        stream_exit_reason = "DURATION_ELAPSED" if connected.is_set() else "DISCONNECTED"
    except KeyboardInterrupt:
        stream_final_status = "stopped"
        stream_exit_reason = "KEYBOARD_INTERRUPT"
    finally:
        connected_at_shutdown = connected.is_set()
        stream_stopping.set()
        try:
            if decision_event_publisher is not None:
                decision_event_publisher.close()
            if ws is not None:
                ws.close()
        finally:
            try:
                if historical_candle_capture is not None:
                    try:
                        candle_capture_clean = historical_candle_capture.close(clean=stream_final_status == "stopped")
                    except Exception as exc:  # noqa: BLE001
                        candle_capture_clean = False
                        print("Historical candle capture shutdown failed:", type(exc).__name__)
                    historical_candle_capture_status = {
                        **historical_candle_capture_status,
                        "status": "CLOSED" if candle_capture_clean else "FAILED",
                        "session_id": historical_candle_capture.session_id,
                        "submitted": historical_candle_capture.submitted_count,
                        "durable": historical_candle_capture.durable_count,
                        "last_error": historical_candle_capture.last_error,
                        "decision_eligibility_asserted": False,
                    }
                if historical_daily_candle_capture is not None:
                    try:
                        daily_capture_clean = historical_daily_candle_capture.close(
                            clean=stream_final_status == "stopped"
                        )
                    except Exception as exc:  # noqa: BLE001
                        daily_capture_clean = False
                        print("Historical daily candle capture shutdown failed:", type(exc).__name__)
                    historical_daily_candle_capture_status = {
                        **historical_daily_candle_capture_status,
                        "status": "CLOSED" if daily_capture_clean else "FAILED",
                        "session_id": historical_daily_candle_capture.session_id,
                        "submitted": historical_daily_candle_capture.submitted_count,
                        "durable": historical_daily_candle_capture.durable_count,
                        "last_error": historical_daily_candle_capture.last_error,
                        "decision_eligibility_asserted": False,
                    }
            finally:
                try:
                    intake_close_error: str | None = None
                    intake_clean = False
                    if capture_intake_worker is not None:
                        try:
                            intake_clean = capture_intake_worker.close(clean=stream_final_status == "stopped")
                        except Exception as exc:  # noqa: BLE001
                            intake_close_error = type(exc).__name__
                            intake_clean = False
                            print("Capture intake shutdown failed:", intake_close_error)
                        capture_intake_status = {
                            "status": "CLOSED" if intake_clean else "FAILED",
                            "session_id": run_id,
                            "session_dir": str(capture_intake_session_dir),
                            "submitted": capture_intake_worker.submitted_count,
                            "durable": capture_intake_worker.durable_count,
                            "pending": capture_intake_worker.pending_count,
                            "rejected": capture_intake_worker.rejected_count,
                            "last_error": capture_intake_worker.last_error,
                            "worker_failed": capture_intake_worker.failed,
                            "worker_closed": capture_intake_worker.closed,
                            "close_succeeded": intake_clean,
                            "close_error": intake_close_error,
                            "decision_eligibility_asserted": False,
                        }
                        if capture_audit_ledger is not None and capture_audit_job_id is not None:
                            try:
                                capture_audit_ledger.transition(
                                    capture_audit_job_id,
                                    JobState.SUCCEEDED if intake_clean else JobState.FAILED,
                                    None if intake_clean else "CAPTURE_INTAKE_FAILED",
                                )
                            except Exception as exc:  # noqa: BLE001
                                print("Capture intake audit finalization failed:", type(exc).__name__)
                    capture_intake_diagnostic = {
                        **capture_intake_status,
                        "submitted": (
                            capture_intake_worker.submitted_count if capture_intake_worker is not None else None
                        ),
                        "durable": (capture_intake_worker.durable_count if capture_intake_worker is not None else None),
                        "pending": (capture_intake_worker.pending_count if capture_intake_worker is not None else None),
                        "rejected": (
                            capture_intake_worker.rejected_count if capture_intake_worker is not None else None
                        ),
                        "last_error": (
                            capture_intake_worker.last_error
                            if capture_intake_worker is not None
                            else capture_intake_status.get("reason")
                        ),
                        "worker_failed": (capture_intake_worker.failed if capture_intake_worker is not None else None),
                        "worker_closed": (capture_intake_worker.closed if capture_intake_worker is not None else None),
                        "close_succeeded": intake_clean if capture_intake_worker is not None else None,
                        "close_error": intake_close_error,
                        "audit_job_id": capture_audit_job_id,
                    }
                    shutdown_diagnostic = _build_capture_shutdown_diagnostic(
                        session_id=run_id,
                        recorded_at=datetime.now(UTC),
                        stream_status=stream_final_status,
                        stream_exit_reason=stream_exit_reason,
                        stream_fault_code=stream_fault["code"],
                        stream_fault_occurred_at=stream_fault["occurred_at"],
                        connected_at_shutdown=connected_at_shutdown,
                        capture_intake=capture_intake_diagnostic,
                    )
                    try:
                        shutdown_diagnostic_root.mkdir(parents=True, exist_ok=True)
                        atomic_write(
                            shutdown_diagnostic_root / f"{run_id}.json",
                            shutdown_diagnostic,
                        )
                    except Exception as exc:  # noqa: BLE001
                        print("Capture shutdown diagnostic persistence failed:", type(exc).__name__)
                finally:
                    try:
                        if capture_audit_conn is not None:
                            capture_audit_conn.close()
                    finally:
                        try:
                            if store is not None and quack_uri is not None:
                                try:
                                    store.conn.execute("CALL quack_stop(?)", [quack_uri])
                                except Exception as exc:  # noqa: BLE001
                                    print(
                                        "Quack market-state service shutdown failed; closing the owner connection:",
                                        f"{type(exc).__name__}: {exc}",
                                    )
                        finally:
                            try:
                                if store is not None:
                                    store.close()
                            finally:
                                try:
                                    process_lock.release()
                                finally:
                                    _close_optional_redis_heartbeat(heartbeat, stream_final_status)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

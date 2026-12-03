"""Kite WebSocket capture owner for operational market data."""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import threading
import time
import uuid
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, Protocol

import duckdb
from kiteconnect import KiteTicker

from nse_quant.analytics.option_analytics import enrich_quote
from nse_quant.core.constants import IST
from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.historical_candle_capture import (
    ProviderCandleCaptureSession,
    encode_historical_candle,
)
from nse_quant.data_platform.live_native_option_chain_bronze import (
    build_live_native_option_chain_capture_records,
    preserve_live_native_option_chain_snapshots,
)
from nse_quant.data_platform.live_option_stream_bronze import (
    build_live_option_stream_capture_rows,
    preserve_live_option_stream_snapshots,
    resolve_code_revision,
)
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, RawFrameJournalWorker
from nse_quant.integrations.kite_auth import get_authenticated_kite

from ..core.settings import get_settings
from ..market_data.decision_event_transport import DecisionEventPublisher
from ..market_data.kite_provider import KiteMarketDataProvider
from ..market_data.kite_timestamps import normalize_kite_rest_timestamp
from ..market_data.market_state_publication import atomic_write_json
from ..market_data.normalizer import normalize_tick
from ..market_data.provider_registry import (
    HistoricalCandleProvider,
    LiveOptionChainProvider,
    MarketDataProviderRegistry,
    ProviderRequest,
    select_provider_for_requests,
)
from ..ops.paper_loop_lock import OperationalProcessLock
from ..ops.redis_heartbeat import RedisProcessHeartbeatWorker


class _CaptureIntakeSubmitter(Protocol):
    def submit_tick(self, tick: dict[str, Any], *, received_at: datetime) -> bool: ...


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


def _submit_capture_intake_ticks(
    worker: _CaptureIntakeSubmitter | None,
    ticks: list[dict[str, Any]],
    *,
    received_at: datetime,
) -> None:
    """Queue decoded provider ticks without performing journal I/O on the callback."""
    if worker is None:
        return
    for raw_tick in ticks:
        worker.submit_tick(raw_tick, received_at=received_at)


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
) -> RedisProcessHeartbeatWorker | None:
    """Start background telemetry without connecting to Redis on the capture thread."""
    try:
        return RedisProcessHeartbeatWorker.from_url(
            redis_url,
            role="kite_stream",
            run_id=run_id,
            ttl_seconds=ttl_seconds,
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


def atomic_write(def atomic_write(
    path: Path,
    payload: dict[str, Any],
    retries: int = 3,
) -> None:
    """Compatibility wrapper for atomic JSON status publication."""
    atomic_write_json(path, payload, retries=retries)


def _aware_datetime(value: Any) -> datetime | None:
    if value is None:
        return None
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(UTC)


def main() -> int:def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--seconds", type=int, default=120)
    parser.add_argument("--warmup-from", default=None)
    parser.add_argument("--warmup-to", default=None)
    parser.add_argument("--candle-poll-seconds", type=int, default=60)
    args = parser.parse_args()
    if args.candle_poll_seconds < 30:
        raise ValueError("--candle-poll-seconds must be at least 30")
    settings = get_settings()
    data_root = Path(settings.medallion.root_path).expanduser().parent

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
        if (warmup_from is None) != (warmup_to is None):
            raise ValueError("--warmup-from and --warmup-to must be supplied together")
        if (warmup_from is not None and warmup_to is not None) and (
            warmup_from.tzinfo is None or warmup_to.tzinfo is None or warmup_to <= warmup_from
        ):
            raise ValueError("warm-up range must be increasing and timezone-aware")

        is_index = candidate.underlying in set(settings.market_data.index_symbols)
        asset_class = "index" if is_index else "equity"
        option_asset_class = "index_options" if is_index else "equity_options"
        required_capabilities = [
            ProviderRequest(asset_class, "spot_quote", "snapshot"),
            ProviderRequest(option_asset_class, "option_chain_snapshot", "snapshot"),
        ]
        required_capabilities.append(
            ProviderRequest(asset_class, "historical_ohlcv", "historical", "1m")
        )
        if warmup_from is not None:
            required_capabilities.extend(
                ProviderRequest(asset_class, "historical_ohlcv", "historical", interval)
                for interval in settings.market_data.candle_intervals
                if interval != "1m"
            )
        registry = MarketDataProviderRegistry()
        registry.register(candidate)
        provider = select_provider_for_requests(registry, "kite", tuple(required_capabilities))
        if not isinstance(provider, LiveOptionChainProvider):
            raise TypeError("selected_provider_does_not_implement_live_option_chain_contract")

        if not isinstance(provider, HistoricalCandleProvider):
            raise TypeError("selected_provider_does_not_implement_historical_candle_contract")
        historical_provider: HistoricalCandleProvider = provider

    except BaseException:
        process_lock.release()
        raise
    ws: KiteTicker | None = None
    run_id = uuid.uuid4().hex
    decision_event_publisher: DecisionEventPublisher | None = None
    heartbeat: RedisProcessHeartbeatWorker | None = None
    stream_final_status = "failed"
    status_path = data_root / "market_data" / "latest_stream.json"
    medallion_capture_enabled = settings.medallion.enabled is True and settings.medallion.bronze.enabled is True
    medallion_code_revision: str | None = None
    medallion_status: dict[str, Any] = {
        "status": "PENDING" if medallion_capture_enabled else "DISABLED",
        "decision_eligibility_asserted": False,
    }
    native_medallion_status: dict[str, Any] = {
        "status": "PENDING" if medallion_capture_enabled else "DISABLED",
        "decision_eligibility_asserted": False,
    }
    if medallion_capture_enabled:
        try:
            medallion_code_revision = resolve_code_revision()
        except ValueError as exc:
            medallion_status = {
                "status": "UNAVAILABLE",
                "reason": str(exc),
                "decision_eligibility_asserted": False,
            }
            native_medallion_status = dict(medallion_status)
            print(f"Live option-stream Bronze capture unavailable: {exc}")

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
        "reason": medallion_status.get("reason"),
        "decision_eligibility_asserted": False,
    }
    if medallion_capture_enabled and medallion_code_revision is not None:
        try:
            journal_root = settings.medallion.bronze.root_path / "journals"
            journal_root.mkdir(parents=True, exist_ok=True)
            journal = RawFrameJournal(journal_root / run_id, run_id)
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
                    b"capture.kite_source_observations@1;decoded_tick_json@1;"
                    b"native-option-chain-snapshot@1;bounded_queue=8192"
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

    pending_bronze_capture: tuple[datetime, list[tuple[date, list[dict[str, Any]]]]] | None = None
    pending_native_capture: tuple[datetime, list[Any], dict[int, dict[str, Any]]] | None = None
    native_journaled_count = 0
    next_bronze_capture = 0.0
    next_bronze_retry = 0.0
    next_native_capture = 0.0
    next_native_retry = 0.0

    try:
        heartbeat = _start_optional_redis_heartbeat(
            settings.redis_url,
            run_id=run_id,
            ttl_seconds=90,
        )
        if settings.decision_event_transport.enabled:        if settings.decision_event_transport.enabled:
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
        tokens = sorted({quote.instrument_token for snapshot in snapshots for quote in snapshot.quotes} | {spot_token})
        state: dict[int, dict[str, Any]] = {}
        lock = threading.Lock()
        connected = threading.Event()

        if historical_provider is not None and warmup_from is not None and warmup_to is not None:
            for interval in settings.market_data.candle_intervals:
                if interval != "1m":
                    continue
                candles = historical_provider.get_historical_candles(
                    symbol=provider.underlying,
                    interval=interval,
                    from_dt=warmup_from,
                    to_dt=warmup_to,
                )
                if candles:
                    if interval == "1m" and historical_candle_capture is not None:
                        completed_cutoff = (
                            datetime.now(IST).replace(second=0, microsecond=0) - timedelta(minutes=1)
                        ).astimezone(UTC)
                        completed_candles: list[dict[str, Any]] = []
                        completed_timestamps: list[datetime] = []
                        hash_window_start = completed_cutoff - timedelta(minutes=10)
                        for item in candles:
                            candle_ts = normalize_kite_rest_timestamp(item.get("date"), field="date")
                            if candle_ts is None or candle_ts > completed_cutoff:
                                continue
                            completed_candles.append(item)
                            completed_timestamps.append(candle_ts)
                            if candle_ts >= hash_window_start:
                                payload, _, _ = encode_historical_candle(
                                    item,
                                    expected_symbol=provider.underlying,
                                    expected_instrument_token=spot_token,
                                )
                                provider_candle_payload_hashes[candle_ts] = hashlib.sha256(payload).hexdigest()
                        if completed_candles:
                            submitted = historical_candle_capture.submit_candles(
                                completed_candles,
                                symbol=provider.underlying,
                                instrument_token=spot_token,
                            )
                            last_provider_candle_ts = max(completed_timestamps)
                            historical_candle_capture_status["submitted"] = (
                                historical_candle_capture.submitted_count
                            )
                            print(f"Journaled completed provider 1m candles: {submitted}")

        ws = KiteTicker(
        ws = KiteTicker(
            settings.secrets.kite_api_key,
            kite.access_token,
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
            )
            with lock:
                for raw_tick in ticks:
                    token = int(raw_tick["instrument_token"])
                    quote = normalize_tick(raw_tick, received_at)
                    normalized_quote = quote.model_dump(mode="json")
                    state[token] = normalized_quote
                    if decision_event_publisher is not None:
                        decision_events.append((token, normalized_quote))
                    if token == spot_token:


            if decision_event_publisher is not None:

            if decision_event_publisher is not None:
                for instrument_token, normalized_quote in decision_events:
                    decision_event_publisher.publish(
                        instrument_token,
                        normalized_quote,
                        received_at=received_at,
                    )

        ws.on_connect = on_connect
        ws.on_ticks = on_ticks

        def on_stream_fault(*args: Any) -> None:
            connected.clear()
            if decision_event_publisher is not None:
                decision_event_publisher.latch_fault("KITE_STREAM_DISCONNECTED")

        ws.on_error = on_stream_fault
        ws.on_close = on_stream_fault
        ws.connect(threaded=True)

        end = time.monotonic() + args.seconds
            next_historical_candle_poll = 0.0
        while time.monotonic() < end:
            if decision_event_publisher is not None and decision_event_publisher.fault is not None:
                print("Decision event channel degraded; durable capture continues:", decision_event_publisher.fault)
            time.sleep(1)
            heartbeat = _publish_optional_redis_heartbeat(heartbeat, "running")
            with lock:
                current = dict(state)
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

            monotonic_now = time.monotonic()
            if (
                historical_candle_capture is not None
                and monotonic_now >= next_historical_candle_poll
            ):
                poll_end = datetime.now(IST).replace(second=0, microsecond=0) - timedelta(minutes=1)
                poll_start = poll_end - timedelta(minutes=5)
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
                            "submitted": historical_candle_capture.submitted_count,
                            "decision_eligibility_asserted": False,
                        }
                        print("Provider 1m candle poll will retry:", type(exc).__name__)
                    else:
                        historical_candle_capture_status = {
                            "status": "RUNNING",
                            "submitted": historical_candle_capture.submitted_count,
                            "decision_eligibility_asserted": False,
                        }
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
                                    "submitted": historical_candle_capture.submitted_count,
                                    "last_candle_ts": last_provider_candle_ts.isoformat(),
                                    "decision_eligibility_asserted": False,
                                }
                                print(f"Journaled provider 1m candles: {submitted}")
                        except Exception as exc:  # noqa: BLE001
                            historical_candle_capture_status = {
                                "status": "FAILED",
                                "reason": type(exc).__name__,
                                "submitted": historical_candle_capture.submitted_count,
                                "decision_eligibility_asserted": False,
                            }
                            print("Provider 1m candle journal failed:", type(exc).__name__)
                            historical_candle_capture.close(clean=False)
                            historical_candle_capture = None
                next_historical_candle_poll = monotonic_now + args.candle_poll_seconds
            if (
                medallion_capture_enabled
                and medallion_code_revision is not None
                and pending_bronze_capture is None
                and monotonic_now >= next_bronze_capture
            ):
                bronze_groups = build_live_option_stream_capture_rows(
                    snapshots=snapshots,
                    ticks=current,
                )
                if bronze_groups:
                    pending_bronze_capture = (capture_ts, bronze_groups)
                else:
                    medallion_status = {
                        "status": "NO_OPTION_STREAM_ROWS",
                        "source_ts": capture_ts.isoformat(),
                        "decision_eligibility_asserted": False,
                    }
                    next_bronze_capture = monotonic_now + 30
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

            if pending_bronze_capture is not None and monotonic_now >= next_bronze_retry:
                pending_ts, pending_groups = pending_bronze_capture
                try:
                    bronze_receipts = preserve_live_option_stream_snapshots(
                        settings,
                        underlying=provider.underlying,
                        snapshot_ts=pending_ts,
                        run_id=run_id,
                        snapshots=pending_groups,
                        actor_id="kite_stream",
                        code_revision=medallion_code_revision or "",
                    )
                    medallion_status = {
                        "status": "RECORDED",
                        "source_ts": pending_ts.isoformat(),
                        "recordings": bronze_receipts,
                        "decision_eligibility_asserted": False,
                    }
                    pending_bronze_capture = None
                    next_bronze_capture = monotonic_now + 30
                    next_bronze_retry = 0.0
                except (duckdb.IOException, OSError) as exc:
                    medallion_status = {
                        "status": "RETRY_PENDING",
                        "source_ts": pending_ts.isoformat(),
                        "reason": f"{type(exc).__name__}: {exc}",
                        "decision_eligibility_asserted": False,
                    }
                    next_bronze_retry = monotonic_now + 1.0
                    print(
                        "Live option-stream Bronze is temporarily unavailable; retaining this capture: "
                        f"{type(exc).__name__}: {exc}"
                    )
                except Exception as exc:
                    pending_bronze_capture = None
                    next_bronze_capture = monotonic_now + 30
                    medallion_status = {
                        "status": "REJECTED",
                        "source_ts": pending_ts.isoformat(),
                        "reason": f"{type(exc).__name__}: {exc}",
                        "decision_eligibility_asserted": False,
                    }
                    print(
                        "Live option-stream Bronze rejected this capture; the operational stream continues: "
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
                    "medallion_option_stream": medallion_status,
                    "medallion_native_option_chain": native_medallion_status,
                    "provider_candles_1m": historical_candle_capture_status,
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

        stream_final_status =        stream_final_status = "stopped" if connected.is_set() else "failed"
    except KeyboardInterrupt:
        stream_final_status = "stopped"
    finally:
        try:
            if decision_event_publisher is not None:
                decision_event_publisher.close()
            if ws is not None:
                ws.close()
        finally:
            try:
                if historical_candle_capture is not None:
                    try:
                        candle_capture_clean = historical_candle_capture.close(
                            clean=stream_final_status == "stopped"
                        )
                    except Exception as exc:  # noqa: BLE001
                        candle_capture_clean = False
                        print("Historical candle capture shutdown failed:", type(exc).__name__)
                    historical_candle_capture_status = {
                        "status": "CLOSED" if candle_capture_clean else "FAILED",
                        "session_id": historical_candle_capture.session_id,
                        "submitted": historical_candle_capture.submitted_count,
                        "durable": historical_candle_capture.durable_count,
                        "last_error": historical_candle_capture.last_error,
                        "decision_eligibility_asserted": False,
                    }
            finally:
                try:
                    if capture_intake_worker is not None:
                        try:
                            intake_clean = capture_intake_worker.close(
                                clean=stream_final_status == "stopped"
                            )
                        except Exception as exc:  # noqa: BLE001
                            intake_clean = False
                            print("Capture intake shutdown failed:", type(exc).__name__)
                        capture_intake_status = {
                            "status": "CLOSED" if intake_clean else "FAILED",
                            "session_id": run_id,
                            "session_dir": str(capture_intake_session_dir),
                            "submitted": capture_intake_worker.submitted_count,
                            "durable": capture_intake_worker.durable_count,
                            "pending": capture_intake_worker.pending_count,
                            "rejected": capture_intake_worker.rejected_count,
                            "last_error": capture_intake_worker.last_error,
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
                finally:
                    try:
                        if capture_audit_conn is not None:
                            capture_audit_conn.close()
                    finally:
                        process_lock.release()                        process_lock.release()
                                finally:
                                    _close_optional_redis_heartbeat(heartbeat, stream_final_status)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

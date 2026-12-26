"""Bounded, resumable historical candle acquisition into Bronze journals.

Provider calls run in this process's historical-only thread pool. The module
never opens the Medallion DuckDB file; the configured owner imports sealed
journals and remains the only DuckDB writer.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Sequence
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.code_revision import resolve_code_revision
from nse_quant.data_platform.historical_candle_capture import (
    ProviderCandleCaptureSession,
    iter_historical_candle_ranges,
)
from nse_quant.data_platform.json_codec import sha256_hex
from nse_quant.market_data.provider_registry import (
    HistoricalCandleProvider,
    MarketDataProviderRegistry,
    ProviderRequest,
    select_provider_for_requests,
)


@dataclass(frozen=True, slots=True)
class HistoricalPartition:
    provider_id: str
    symbol: str
    instrument_token: int
    interval: str
    start: datetime
    end: datetime

    @property
    def partition_id(self) -> str:
        identity = {
            "provider": self.provider_id,
            "symbol": self.symbol,
            "token": self.instrument_token,
            "interval": self.interval,
            "start": self.start.isoformat(),
            "end": self.end.isoformat(),
        }
        return sha256_hex(json.dumps(identity, sort_keys=True).encode())


def _write_checkpoint(path: Path, state: dict[str, object]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    content = json.dumps(state, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    with temporary.open("wb") as handle:
        handle.write(content)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)


def _partition_provider_call(
    partition: HistoricalPartition,
    provider: HistoricalCandleProvider,
    *,
    journal_root: Path,
    revision: str,
    max_candles: int,
    retries: int,
) -> dict[str, object]:
    last_error: str | None = None
    for attempt in range(retries + 1):
        session: ProviderCandleCaptureSession | None = None
        try:
            candles = provider.get_historical_candles(
                symbol=partition.symbol,
                interval=partition.interval,
                from_dt=partition.start,
                to_dt=partition.end - timedelta(microseconds=1),
            )
            if len(candles) > max_candles:
                raise ValueError("HISTORICAL_SEGMENT_CANDLE_BUDGET_EXCEEDED")
            timestamps: list[datetime] = []
            for candle in candles:
                if (
                    candle.get("symbol") != partition.symbol
                    or candle.get("instrument_token") != partition.instrument_token
                    or candle.get("interval") != partition.interval
                ):
                    raise ValueError("HISTORICAL_CANDLE_PROVIDER_IDENTITY_MISMATCH")
                stamp = candle.get("date")
                if not isinstance(stamp, datetime) or stamp.tzinfo is None:
                    raise ValueError("HISTORICAL_CANDLE_TIMESTAMP_REQUIRED")
                if not partition.start <= stamp < partition.end:
                    raise ValueError("HISTORICAL_CANDLE_OUTSIDE_PARTITION")
                timestamps.append(stamp)
            if len(set(timestamps)) != len(timestamps):
                raise ValueError("HISTORICAL_CANDLE_DUPLICATE_TIMESTAMP")
            ordered = sorted(candles, key=lambda item: item["date"])
            # The currently supported Bronze codec and Silver normalizer are Kite-specific.
            if partition.provider_id != "kite":
                raise RuntimeError("HISTORICAL_PROVIDER_BRONZE_CONTRACT_UNSUPPORTED")
            if ordered:
                session = ProviderCandleCaptureSession(
                    journal_root=journal_root,
                    session_id=f"historical-{partition.partition_id[:24]}-try{attempt + 1}",
                    actor_id="historical_acquisition_worker",
                    code_revision=revision,
                    interval=partition.interval,
                    acquisition_config={
                        "historical_request_min_interval_seconds": (
                            get_settings().market_data.kite.historical_request_min_interval_seconds
                        ),
                        "historical_1m_chunk_days": (get_settings().market_data.kite.historical_1m_chunk_days),
                        "historical_day_chunk_days": (get_settings().market_data.kite.historical_day_chunk_days),
                        "max_in_flight_requests": get_settings().market_data.acquisition.max_in_flight_requests,
                    },
                )
                session.submit_candles(
                    ordered,
                    symbol=partition.symbol,
                    instrument_token=partition.instrument_token,
                )
                if not session.close(clean=True):
                    raise RuntimeError("HISTORICAL_CANDLE_CAPTURE_NOT_DURABLE")
            return {
                "partition_id": partition.partition_id,
                "status": "EMPTY" if not ordered else "SEALED",
                "provider": partition.provider_id,
                "symbol": partition.symbol,
                "instrument_token": partition.instrument_token,
                "interval": partition.interval,
                "from": partition.start.isoformat(),
                "to_exclusive": partition.end.isoformat(),
                "records": len(ordered),
                "duplicate_count": 0,
                "gap_count": None,
                "session_id": session.session_id if session else None,
                "audit_job_id": session.job_id if session else None,
            }
        except Exception as exc:
            last_error = f"{type(exc).__name__}:{exc}"
            if session is not None and not session._closed:
                session.close(clean=False)
            if attempt < retries:
                time.sleep(min(2**attempt, 30))
    raise RuntimeError(f"HISTORICAL_PARTITION_FAILED:{partition.partition_id}:{last_error}")


def acquire_historical_candles(
    *,
    registry: MarketDataProviderRegistry,
    provider_ids: Sequence[str],
    symbols: Sequence[str],
    intervals: Sequence[str],
    start: datetime,
    end: datetime,
    checkpoint_path: Path | None = None,
) -> list[dict[str, object]]:
    """Acquire deterministic non-overlapping [start,end) segments, resumably.

    Provider adapters must be registered before invocation. Checkpoints record
    only sealed/empty partition completion; failed attempts remain auditable as
    unsealed journals and are retried with a unique attempt session ID.
    """
    settings = get_settings()
    policy = settings.market_data.historical
    if not policy.enabled:
        raise RuntimeError("HISTORICAL_ACQUISITION_DISABLED")
    if not start.tzinfo or not end.tzinfo or end <= start:
        raise ValueError("HISTORICAL_ACQUISITION_RANGE_INVALID")
    provider_names = tuple(sorted(set(provider_ids)))
    selected_symbols = tuple(sorted(set(symbol.strip().upper() for symbol in symbols)))
    selected_intervals = tuple(sorted(set(intervals)))
    if not provider_names or not selected_symbols or not selected_intervals:
        raise ValueError("HISTORICAL_ACQUISITION_SCOPE_REQUIRED")
    if any(interval not in {"1m", "day"} for interval in selected_intervals):
        raise ValueError("HISTORICAL_CANDLE_INTERVAL_UNSUPPORTED")
    journal_root = Path(settings.medallion.bronze.root_path) / "journals"
    checkpoint = checkpoint_path or journal_root.parent / "historical_acquisition" / "checkpoint.json"
    try:
        saved = json.loads(checkpoint.read_text(encoding="utf-8"))
    except FileNotFoundError:
        saved = {"version": 1, "completed": {}}
    if saved.get("version") != 1 or not isinstance(saved.get("completed"), dict):
        raise ValueError("HISTORICAL_CHECKPOINT_INVALID")
    completed: dict[str, object] = saved["completed"]
    providers: dict[str, HistoricalCandleProvider] = {}
    partitions: list[HistoricalPartition] = []
    asset_classes = {
        symbol: "index" if symbol in settings.market_data.index_symbols else "equity" for symbol in selected_symbols
    }
    for provider_id in provider_names:
        for symbol in selected_symbols:
            for interval in selected_intervals:
                selected = select_provider_for_requests(
                    registry,
                    provider_id,
                    (ProviderRequest(asset_classes[symbol], "historical_ohlcv", "historical", interval),),
                )
                if not isinstance(selected, HistoricalCandleProvider):
                    raise TypeError("selected_provider_does_not_implement_historical_candle_contract")
                providers[provider_id] = selected
                token = selected.resolve_spot_instrument_token(symbol)
                for left, right in iter_historical_candle_ranges(start, end, max_days=policy.partition_days):
                    partitions.append(HistoricalPartition(provider_id, symbol, token, interval, left, right))
    partitions.sort(key=lambda item: (item.provider_id, item.symbol, item.interval, item.start, item.end))
    pending = [item for item in partitions if item.partition_id not in completed]
    results: dict[str, dict[str, object]] = {key: value for key, value in completed.items() if isinstance(value, dict)}
    max_workers = policy.workers
    # Executor submissions include running and queued tasks; this caps its
    # otherwise unbounded internal work queue independently of worker count.
    in_flight_limit = min(policy.max_in_flight_segments, policy.queue_capacity)
    futures: dict[Future[dict[str, object]], HistoricalPartition] = {}
    with ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="historical-acquire") as executor:
        next_partition = 0
        while next_partition < len(pending) or futures:
            while next_partition < len(pending) and len(futures) < in_flight_limit:
                partition = pending[next_partition]
                futures[
                    executor.submit(
                        _partition_provider_call,
                        partition,
                        providers[partition.provider_id],
                        journal_root=journal_root,
                        revision=resolve_code_revision(),
                        max_candles=policy.max_candles_per_segment,
                        retries=policy.retries,
                    )
                ] = partition
                next_partition += 1
            future = next(iter(futures))
            partition = futures.pop(future)
            result = future.result()
            results[partition.partition_id] = result
            completed[partition.partition_id] = result
            _write_checkpoint(checkpoint, {"version": 1, "completed": completed})
    return [results[item.partition_id] for item in partitions]

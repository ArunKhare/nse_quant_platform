"""Low-latency receipt-confirmed decision-context cache for paper_loop.

The cache is populated only from the durable relay after paper_loop has
committed the inbox row and the matching receipt exists. It never opens
Medallion DuckDB and never grants decision or execution eligibility.
"""
from __future__ import annotations

import threading
import time
from collections import OrderedDict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from nse_quant.data_platform import medallion_decision_context_relay

_REQUIRED_FAMILIES = frozenset(
    {
        "spot_features",
        "multi_timeframe",
        "har_rv",
        "vrp",
        "institutional_regime",
        "option_chain",
    }
)


def _aware_clock(value: object) -> datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(UTC)


class MedallionDecisionContextCache:
    """O(1) decision-time reads over a refreshed receipt-confirmed context cache."""

    def __init__(
        self,
        *,
        relay_root: Path,
        max_age_seconds: float,
        read_limit: int = 1000,
        max_entries: int = 1000,
    ) -> None:
        if max_age_seconds <= 0:
            raise ValueError("decision_context_max_age_must_be_positive")
        if not 1 <= read_limit <= 1000:
            raise ValueError("decision_context_read_limit_invalid")
        if not 1 <= max_entries <= 10000:
            raise ValueError("decision_context_cache_capacity_invalid")
        self.relay_root = relay_root
        self.max_age_seconds = float(max_age_seconds)
        self.read_limit = read_limit
        self.max_entries = max_entries
        self._lock = threading.RLock()
        self._records: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._cache_evictions = 0
        self._last_refresh_at: datetime | None = None
        self._last_refresh_count = 0
        self._last_refresh_error: str | None = None

    def refresh(self, *, as_of: datetime | None = None) -> int:
        """Refresh from the durable relay; optional TTL pruning uses an explicit clock."""
        cutoff = None
        if as_of is not None:
            if as_of.tzinfo is None or as_of.utcoffset() is None:
                raise ValueError("decision_context_refresh_clock_must_be_timezone_aware")
            cutoff = as_of.astimezone(UTC)
        records = medallion_decision_context_relay.read_received_contexts(
            relay_root=self.relay_root,
            limit=self.read_limit,
        )
        latest: dict[str, dict[str, Any]] = {}
        for record in records:
            if not isinstance(record, dict):
                continue
            symbol = record.get("symbol")
            payload = record.get("payload")
            if not isinstance(symbol, str) or not symbol or not isinstance(payload, dict):
                continue
            members = payload.get("members")
            if (
                payload.get("symbol") != symbol
                or payload.get("publication_asserted") is not True
                or payload.get("decision_eligibility_asserted") is not False
                or record.get("decision_eligibility_asserted") is not False
                or not isinstance(members, dict)
                or set(members) != _REQUIRED_FAMILIES
            ):
                continue
            market_as_of = _aware_clock(payload.get("market_as_of"))
            knowledge_cutoff = _aware_clock(payload.get("knowledge_cutoff"))
            if market_as_of is None or knowledge_cutoff is None or market_as_of > knowledge_cutoff:
                continue
            current = latest.get(symbol)
            sequence = record.get("publication_seq")
            current_sequence = current.get("publication_seq", 0) if current else 0
            if type(sequence) is not int or sequence <= current_sequence:
                continue
            latest[symbol] = record
        with self._lock:
            ordered_latest = sorted(
                latest.items(),
                key=lambda item: _aware_clock(item[1].get("received_at"))
                or datetime.min.replace(tzinfo=UTC),
            )
            for symbol, record in ordered_latest:
                current = self._records.get(symbol)
                if current is None or record["publication_seq"] >= current.get("publication_seq", 0):
                    self._records[symbol] = record
                    self._records.move_to_end(symbol)
            if cutoff is not None:
                for symbol, record in tuple(self._records.items()):
                    payload = record.get("payload")
                    market_as_of = (
                        _aware_clock(payload.get("market_as_of"))
                        if isinstance(payload, dict)
                        else None
                    )
                    received_at = _aware_clock(record.get("received_at"))
                    if (
                        market_as_of is None
                        or received_at is None
                        or market_as_of > cutoff
                        or received_at > cutoff
                        or (cutoff - market_as_of).total_seconds() > self.max_age_seconds
                    ):
                        self._records.pop(symbol, None)
                        self._cache_evictions += 1
            refreshed_at = datetime.now(UTC)
            while len(self._records) > self.max_entries:
                self._records.popitem(last=False)
                self._cache_evictions += 1
            self._last_refresh_at = refreshed_at
            self._last_refresh_count = len(latest)
            self._last_refresh_error = None
        return len(latest)

    def get(self, symbol: str, as_of: datetime) -> dict[str, Any] | None:
        """Return the cached point-in-time context only when still fresh."""
        if as_of.tzinfo is None or as_of.utcoffset() is None:
            raise ValueError("decision_context_as_of_must_be_timezone_aware")
        cutoff = as_of.astimezone(UTC)
        with self._lock:
            record = self._records.get(symbol)
        if record is None:
            return None
        payload = record.get("payload")
        market_as_of = _aware_clock(payload.get("market_as_of")) if isinstance(payload, dict) else None
        knowledge_cutoff = _aware_clock(payload.get("knowledge_cutoff")) if isinstance(payload, dict) else None
        received_at = _aware_clock(record.get("received_at"))
        age = (cutoff - market_as_of).total_seconds() if market_as_of is not None else None
        if (
            market_as_of is None
            or knowledge_cutoff is None
            or received_at is None
            or market_as_of > cutoff
            or knowledge_cutoff > cutoff
            or received_at > cutoff
            or age is None
            or age < 0
            or age > self.max_age_seconds
        ):
            with self._lock:
                if self._records.get(symbol) is record:
                    self._records.pop(symbol, None)
                    self._cache_evictions += 1
            return None
        with self._lock:
            if self._records.get(symbol) is record:
                self._records.move_to_end(symbol)
        return record

    @property
    def has_refresh_error(self) -> bool:
        with self._lock:
            return self._last_refresh_error is not None

    def note_refresh_error(self, exc: Exception) -> None:
        """Expose the last relay/cache refresh failure without failing startup."""
        with self._lock:
            self._last_refresh_error = f"{type(exc).__name__}: {str(exc)[:240]}"

    def diagnostics(self) -> dict[str, Any]:
        with self._lock:
            return {
                "cached_symbols": sorted(self._records),
                "last_refresh_at": (
                    self._last_refresh_at.isoformat() if self._last_refresh_at is not None else None
                ),
                "last_refresh_count": self._last_refresh_count,
                "last_refresh_error": self._last_refresh_error,
                "cache_capacity": self.max_entries,
                "cache_evictions": self._cache_evictions,
                "read_mode": "in_memory",
                "decision_eligibility_granted": False,
            }


def warmup_decision_context(
    *,
    cache: MedallionDecisionContextCache,
    symbol: str,
    timeout_seconds: float,
    poll_seconds: float = 0.25,
) -> dict[str, Any] | None:
    """Wait boundedly for the background relay worker to populate the cache.

    This startup wait performs only in-memory lookups. Relay file reads,
    inbox writes, receipt writes and cache refreshes belong to the worker.
    """
    if timeout_seconds < 0 or poll_seconds <= 0:
        raise ValueError("decision_context_warmup_timing_invalid")
    deadline = time.monotonic() + timeout_seconds
    while True:
        record = cache.get(symbol, datetime.now(UTC))
        if record is not None:
            return record
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return None
        time.sleep(min(poll_seconds, remaining))

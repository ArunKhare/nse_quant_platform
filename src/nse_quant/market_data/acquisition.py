"""Provider-neutral request admission controls for synchronous acquisition adapters."""

from __future__ import annotations

import math
from collections.abc import Callable
from threading import BoundedSemaphore, Lock
from time import monotonic, sleep


def _validate_max_in_flight(max_in_flight_requests: int) -> int:
    if type(max_in_flight_requests) is not int or not 1 <= max_in_flight_requests <= 16:
        raise ValueError("max_in_flight_requests_must_be_an_integer_from_1_to_16")
    return max_in_flight_requests


def _validate_min_interval(min_interval_seconds: float) -> float:
    if (
        isinstance(min_interval_seconds, bool)
        or not isinstance(min_interval_seconds, (int, float))
        or not math.isfinite(min_interval_seconds)
        or not 0 <= min_interval_seconds <= 60
    ):
        raise ValueError("kite_historical_request_interval_must_be_between_0_and_60_seconds")
    return float(min_interval_seconds)


class ProviderRequestLimiter:
    """Bound simultaneous request/response operations across provider adapters in one process.

    This limiter does not implement retries, rate limits, timeouts, or streaming
    lifecycle policy. Those semantics remain with each provider adapter.
    """

    def __init__(self, max_in_flight_requests: int = 1) -> None:
        self.max_in_flight_requests = _validate_max_in_flight(max_in_flight_requests)
        self._semaphore = BoundedSemaphore(self.max_in_flight_requests)

    def __enter__(self) -> ProviderRequestLimiter:
        self._semaphore.acquire()
        return self

    def __exit__(self, exc_type: object, exc_value: object, traceback: object) -> None:
        self._semaphore.release()


_shared_limiter_lock = Lock()
_shared_limiter: ProviderRequestLimiter | None = None


def get_shared_provider_request_limiter(
    max_in_flight_requests: int = 1,
) -> ProviderRequestLimiter:
    """Return the process-wide limiter shared by all synchronous provider adapters."""
    requested = _validate_max_in_flight(max_in_flight_requests)
    global _shared_limiter
    with _shared_limiter_lock:
        if _shared_limiter is None:
            _shared_limiter = ProviderRequestLimiter(requested)
        elif _shared_limiter.max_in_flight_requests != requested:
            raise ValueError("provider_request_limiter_configuration_conflict")
        return _shared_limiter


class KiteHistoricalRequestPacer:
    """Serialize historical request starts at a configured minimum interval."""

    def __init__(
        self,
        min_interval_seconds: float,
        *,
        clock: Callable[[], float] = monotonic,
        sleeper: Callable[[float], None] = sleep,
    ) -> None:
        self.min_interval_seconds = _validate_min_interval(min_interval_seconds)
        self._clock = clock
        self._sleep = sleeper
        self._lock = Lock()
        self._next_allowed_at = 0.0

    def wait(self) -> None:
        """Wait until this request may start without violating the shared interval."""
        with self._lock:
            now = self._clock()
            delay = self._next_allowed_at - now
            if delay > 0:
                self._sleep(delay)
            self._next_allowed_at = self._clock() + self.min_interval_seconds


_shared_kite_pacer_lock = Lock()
_shared_kite_pacer: KiteHistoricalRequestPacer | None = None


def get_shared_kite_historical_request_pacer(
    min_interval_seconds: float = 0.34,
) -> KiteHistoricalRequestPacer:
    """Return the process-wide Kite historical-request pacer."""
    requested = _validate_min_interval(min_interval_seconds)
    global _shared_kite_pacer
    with _shared_kite_pacer_lock:
        if _shared_kite_pacer is None:
            _shared_kite_pacer = KiteHistoricalRequestPacer(requested)
        elif _shared_kite_pacer.min_interval_seconds != requested:
            raise ValueError("kite_historical_request_pacer_configuration_conflict")
        return _shared_kite_pacer

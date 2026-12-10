"""Provider-neutral request admission controls for synchronous acquisition adapters."""

from __future__ import annotations

from threading import BoundedSemaphore, Lock


class ProviderRequestLimiter:
    """Bound simultaneous request/response operations across provider adapters in one process.

    This limiter does not implement retries, rate limits, timeouts, or streaming
    lifecycle policy. Those semantics remain with each provider adapter.
    """

    def __init__(self, max_in_flight_requests: int = 1) -> None:
        if type(max_in_flight_requests) is not int or not 1 <= max_in_flight_requests <= 16:
            raise ValueError("max_in_flight_requests_must_be_an_integer_from_1_to_16")
        self.max_in_flight_requests = max_in_flight_requests
        self._semaphore = BoundedSemaphore(max_in_flight_requests)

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
    global _shared_limiter
    with _shared_limiter_lock:
        if _shared_limiter is None:
            _shared_limiter = ProviderRequestLimiter(max_in_flight_requests)
        elif _shared_limiter.max_in_flight_requests != max_in_flight_requests:
            raise ValueError("provider_request_limiter_configuration_conflict")
        return _shared_limiter

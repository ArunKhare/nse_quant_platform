"""Provider-neutral request admission controls for synchronous acquisition adapters."""

from __future__ import annotations

from threading import BoundedSemaphore


class ProviderRequestLimiter:
    """Bound simultaneous request/response operations for one provider process.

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

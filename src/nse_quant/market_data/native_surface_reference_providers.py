"""Explicit NSE expiry-calendar and Kite futures matched-forward providers.

The NSE adapter consumes an official NSE F&O contract-master payload supplied
by an explicit transport. The Kite adapter observes listed NFO futures quotes.
Neither provider is registered globally or selected implicitly.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from urllib.parse import urlparse
from urllib.request import Request, urlopen

from nse_quant.core.constants import IST
from nse_quant.core.settings import get_settings
from nse_quant.market_data.acquisition import (
    ProviderRequestLimiter,
    get_shared_provider_request_limiter,
)
from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp
from nse_quant.market_data.provider_registry import ProviderCapability, ProviderPayload

logger = logging.getLogger(__name__)

CALENDAR_DATASET = "expiry_calendar"
FORWARD_DATASET = "forward_observation"
NSE_PROVIDER_ID = "nse_fo_contract_master"
KITE_FORWARD_PROVIDER_ID = "kite_matched_futures_forward"
MAX_CONTRACT_MASTER_BYTES = 16_000_000
NSE_CONTRACT_MASTER_URL = "https://nsearchives.nseindia.in/content/fo/{filename}"
NSE_OFFICIAL_HOSTS = frozenset(
    {
        "nsearchives.nseindia.in",
        "www.nseindia.in",
        "nseindia.in",
        "nsearchives.nseindia.com",
        "www.nseindia.com",
        "nseindia.com",
    }
)

_MARKET_CLOSE = time(15, 30)
_KITE_QUOTE_BATCH_SIZE = 200


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _aware_utc(value: object, code: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(code)
    return value.astimezone(UTC)


def _expiry_close(value: date) -> datetime:
    return datetime.combine(value, _MARKET_CLOSE, tzinfo=IST)


def _parse_expiry(value: object) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        raise ValueError("KITE_FORWARD_EXPIRY_INVALID")
    try:
        return date.fromisoformat(value[:10])
    except ValueError as exc:
        raise ValueError("KITE_FORWARD_EXPIRY_INVALID") from exc


class NSEExpiryCalendarProvider:
    """NSE official F&O-MII contract-master source adapter.

    fetch_contract_master returns (exact compressed or plain file bytes,
    official release filename/identity, collector first-seen clock). The raw
    file bytes are retained unchanged in Bronze and decoded by the dedicated
    NSE Silver normalizer.
    """

    provider_id = NSE_PROVIDER_ID
    capabilities = (
        ProviderCapability(
            asset_classes=("reference",),
            datasets=(CALENDAR_DATASET,),
            acquisition_modes=("reference",),
        ),
    )

    def __init__(
        self,
        fetch_contract_master: Callable[[], tuple[bytes, str, datetime]],
        *,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._fetch_contract_master = fetch_contract_master
        self._clock = clock or (lambda: datetime.now(UTC))

    def fetch_reference_data(
        self,
        dataset: str,
        subject: str,
        from_dt: datetime,
        to_dt: datetime,
    ) -> tuple[ProviderPayload, ...]:
        if dataset != CALENDAR_DATASET or not subject or subject.strip() != subject:
            raise ValueError("NSE_EXPIRY_CALENDAR_REQUEST_MISMATCH")
        start = _aware_utc(from_dt, "NSE_EXPIRY_CALENDAR_AWARE_RANGE_REQUIRED")
        end = _aware_utc(to_dt, "NSE_EXPIRY_CALENDAR_AWARE_RANGE_REQUIRED")
        if start > end:
            raise ValueError("NSE_EXPIRY_CALENDAR_RANGE_INVALID")
        raw, release_id, first_seen = self._fetch_contract_master()
        first_seen = _aware_utc(first_seen, "NSE_CONTRACT_MASTER_FIRST_SEEN_INVALID")
        received_at = _aware_utc(self._clock(), "NSE_CONTRACT_MASTER_RECEIPT_INVALID")
        if (
            not isinstance(raw, bytes)
            or not 0 < len(raw) <= MAX_CONTRACT_MASTER_BYTES
            or not isinstance(release_id, str)
            or not release_id
            or release_id.strip() != release_id
            or ":" in release_id
            or len(release_id.encode()) > 48
            or first_seen > received_at
        ):
            raise ValueError("NSE_CONTRACT_MASTER_RELEASE_INVALID")
        digest = hashlib.sha256(raw).hexdigest()
        record_id = f"nsefo:{release_id}:{digest}"
        logger.debug(
            "Fetched NSE expiry calendar release_id=%s bytes=%d record_id=%s",
            release_id,
            len(raw),
            record_id,
        )
        return (ProviderPayload(record_id, raw, first_seen, received_at),)


def nse_contract_master_fetcher(
    session_day: date,
    *,
    clock: Callable[[], datetime] | None = None,
    opener: Callable[..., Any] = urlopen,
    timeout_seconds: int | None = None,
    request_limiter: ProviderRequestLimiter | None = None,
) -> Callable[[], tuple[bytes, str, datetime]]:
    """Build an exact-date downloader for NSE's official F&O-MII contract file.

    The file name follows NSE circular NSE/MSD/60315. The downloader does not
    fall back to a previous trade date: a missing exact-date file is a hard
    acquisition failure. first_seen_at is the collector's first successful
    observation clock, not an NSE publication timestamp.
    """
    if not isinstance(session_day, date) or isinstance(session_day, datetime):
        raise ValueError("NSE_CONTRACT_MASTER_SESSION_DATE_INVALID")
    if timeout_seconds is None or request_limiter is None:
        settings = get_settings()
        effective_timeout = (
            settings.market_data.reference.nse_http_timeout_seconds if timeout_seconds is None else timeout_seconds
        )
        limiter = (
            get_shared_provider_request_limiter(settings.market_data.acquisition.max_in_flight_requests)
            if request_limiter is None
            else request_limiter
        )
    else:
        effective_timeout = timeout_seconds
        limiter = request_limiter
    if type(effective_timeout) is not int or not 1 <= effective_timeout <= 120:
        raise ValueError("NSE_CONTRACT_MASTER_TIMEOUT_INVALID")
    observed_clock = clock or (lambda: datetime.now(UTC))
    filename = f"NSE_FO_contract_{session_day:%d%m%Y}.csv.gz"
    url = NSE_CONTRACT_MASTER_URL.format(filename=filename)

    def fetch() -> tuple[bytes, str, datetime]:
        request = Request(
            url,
            headers={
                "User-Agent": "Mozilla/5.0 (compatible; NSE-Quant-Decision-Platform/1.0)",
                "Accept": "application/gzip, application/octet-stream, */*",
                "Referer": "https://www.nseindia.com/all-reports-derivatives",
            },
        )
        with limiter, opener(request, timeout=effective_timeout) as response:
            final = urlparse(response.geturl())
            if final.scheme != "https" or final.hostname not in NSE_OFFICIAL_HOSTS:
                raise ValueError("NSE_CONTRACT_MASTER_REDIRECT_NOT_OFFICIAL")
            raw = response.read(MAX_CONTRACT_MASTER_BYTES + 1)
        if not raw or len(raw) > MAX_CONTRACT_MASTER_BYTES:
            raise ValueError("NSE_CONTRACT_MASTER_RESPONSE_BOUND")
        first_seen = _aware_utc(observed_clock(), "NSE_CONTRACT_MASTER_FIRST_SEEN_CLOCK_INVALID")
        logger.debug("Downloaded NSE contract master filename=%s bytes=%d", filename, len(raw))
        return raw, filename, first_seen

    return fetch


def build_nse_expiry_calendar_provider(
    session_day: date,
    *,
    clock: Callable[[], datetime] | None = None,
    opener: Callable[..., Any] = urlopen,
    timeout_seconds: int | None = None,
    request_limiter: ProviderRequestLimiter | None = None,
) -> NSEExpiryCalendarProvider:
    """Create an explicit NSE calendar provider for one exact NSE session date."""
    return NSEExpiryCalendarProvider(
        nse_contract_master_fetcher(
            session_day,
            clock=clock,
            opener=opener,
            timeout_seconds=timeout_seconds,
            request_limiter=request_limiter,
        ),
        clock=clock,
    )


class KiteMatchedFuturesForwardProvider:
    """Observed NFO futures LTP provider; no spot/parity-derived forward fallback."""

    provider_id = KITE_FORWARD_PROVIDER_ID
    capabilities = (
        ProviderCapability(
            asset_classes=("reference",),
            datasets=(FORWARD_DATASET,),
            acquisition_modes=("reference",),
        ),
    )

    def __init__(
        self,
        kite: Any,
        *,
        clock: Callable[[], datetime] | None = None,
        max_quote_age: timedelta | None = None,
        request_limiter: ProviderRequestLimiter | None = None,
    ) -> None:
        if max_quote_age is None or request_limiter is None:
            settings = get_settings()
            effective_max_quote_age = (
                timedelta(seconds=settings.market_data.reference.kite_forward_max_quote_age_seconds)
                if max_quote_age is None
                else max_quote_age
            )
            limiter = (
                get_shared_provider_request_limiter(settings.market_data.acquisition.max_in_flight_requests)
                if request_limiter is None
                else request_limiter
            )
        else:
            effective_max_quote_age = max_quote_age
            limiter = request_limiter
        if not isinstance(effective_max_quote_age, timedelta) or effective_max_quote_age <= timedelta(0):
            raise ValueError("KITE_FORWARD_MAX_QUOTE_AGE_INVALID")
        self._kite = kite
        self._clock = clock or (lambda: datetime.now(UTC))
        self._max_quote_age = effective_max_quote_age
        self._request_limiter = limiter

    def fetch_reference_data(
        self,
        dataset: str,
        subject: str,
        from_dt: datetime,
        to_dt: datetime,
    ) -> tuple[ProviderPayload, ...]:
        if dataset != FORWARD_DATASET or not subject or subject.strip() != subject:
            raise ValueError("KITE_FORWARD_REQUEST_MISMATCH")
        start = _aware_utc(from_dt, "KITE_FORWARD_AWARE_RANGE_REQUIRED")
        end = _aware_utc(to_dt, "KITE_FORWARD_AWARE_RANGE_REQUIRED")
        if start > end:
            raise ValueError("KITE_FORWARD_RANGE_INVALID")
        with self._request_limiter:
            instruments = self._kite.instruments("NFO")
        selected: list[tuple[date, str]] = []
        expiry_by_symbol: dict[str, date] = {}
        for row in instruments:
            if (
                not isinstance(row, dict)
                or row.get("exchange") != "NFO"
                or row.get("instrument_type") != "FUT"
                or row.get("name") != subject
            ):
                continue
            expiry = _parse_expiry(row.get("expiry"))
            expiry_close = _expiry_close(expiry)
            if start <= expiry_close.astimezone(UTC) <= end:
                tradingsymbol = row.get("tradingsymbol")
                if not isinstance(tradingsymbol, str) or not tradingsymbol:
                    raise ValueError("KITE_FORWARD_INSTRUMENT_IDENTITY_INVALID")
                existing_expiry = expiry_by_symbol.get(tradingsymbol)
                if existing_expiry is not None and existing_expiry != expiry:
                    raise ValueError("KITE_FORWARD_INSTRUMENT_IDENTITY_INVALID")
                expiry_by_symbol[tradingsymbol] = expiry
                selected.append((expiry, tradingsymbol))
        selected.sort()
        if not selected:
            raise ValueError("KITE_FORWARD_NO_MATCHED_FUTURES")
        keys = [f"NFO:{symbol}" for _, symbol in selected]
        output: list[ProviderPayload] = []
        for offset in range(0, len(keys), _KITE_QUOTE_BATCH_SIZE):
            batch_keys = keys[offset : offset + _KITE_QUOTE_BATCH_SIZE]
            with self._request_limiter:
                quotes = self._kite.quote(batch_keys)
            received_at = _aware_utc(self._clock(), "KITE_FORWARD_RECEIPT_CLOCK_INVALID")
            if not isinstance(quotes, dict):
                raise ValueError("KITE_FORWARD_QUOTE_MISSING")
            for key in batch_keys:
                quote = quotes.get(key)
                if not isinstance(quote, dict):
                    raise ValueError("KITE_FORWARD_QUOTE_MISSING")
                symbol = key.removeprefix("NFO:")
                expiry = expiry_by_symbol[symbol]
                last_trade = normalize_kite_rest_timestamp(quote.get("last_trade_time"), field="last_trade_time")
                if last_trade is None:
                    raise ValueError("KITE_FORWARD_LAST_TRADE_CLOCK_MISSING")
                source_time = _aware_utc(last_trade, "KITE_FORWARD_LAST_TRADE_CLOCK_INVALID")
                if source_time > received_at or received_at - source_time > self._max_quote_age:
                    raise ValueError("KITE_FORWARD_QUOTE_STALE")
                forward = quote.get("last_price")
                if (
                    isinstance(forward, bool)
                    or not isinstance(forward, (int, float))
                    or not math.isfinite(forward)
                    or forward <= 0
                ):
                    raise ValueError("KITE_FORWARD_PRICE_INVALID")
                expiry_close = _expiry_close(expiry)
                document = {
                    "expiry_close": expiry_close.isoformat(),
                    "underlying": subject,
                    "forward": float(forward),
                    "source": f"KITE_NFO_FUTURES:{symbol}",
                    "source_time": source_time.isoformat(),
                    "received_at": received_at.isoformat(),
                }
                payload = _canonical(document)
                record_id = hashlib.sha256(b"kite-matched-forward\x00" + key.encode() + b"\x00" + payload).hexdigest()
                output.append(ProviderPayload(record_id, payload, source_time, received_at))
        logger.debug(
            "Fetched Kite matched futures forwards subject=%s contracts=%d",
            subject,
            len(output),
        )
        return tuple(output)

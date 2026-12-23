"""RBI official press-release adapter for 91-day Treasury-bill auctions.

Discovery uses RBI's Government Securities Auction press-release archive.
The adapter cross-checks each cut-off result against the corresponding
auction notice; it does not infer auction date from a result-page publication
date or use RSS pubDate as a source-availability clock.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import re
from collections.abc import Callable
from datetime import UTC, date, datetime
from html.parser import HTMLParser
from urllib.parse import parse_qs, urljoin, urlparse
from urllib.request import Request, urlopen

from nse_quant.core.settings import get_settings
from nse_quant.data_platform.rbi_91day_tbill_proxy import DATASET
from nse_quant.market_data.acquisition import (
    ProviderRequestLimiter,
    get_shared_provider_request_limiter,
)
from nse_quant.market_data.provider_registry import ProviderCapability, ProviderPayload

logger = logging.getLogger(__name__)

ARCHIVE_URL = "https://www.rbi.org.in/scripts/FS_PressRelease.aspx?fn=2757"
MAX_HTTP_BYTES = 2_000_000
USER_AGENT = "NSE-Quant-Decision-Platform/1.0 (RBI public reference-data capture)"
_OFFICIAL_HOSTS = frozenset({"rbi.org.in", "www.rbi.org.in"})


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _aware_utc(value: object, code: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(code)
    return value.astimezone(UTC)


class _AnchorParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.links: list[tuple[str, str]] = []
        self._href: str | None = None
        self._text: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag.lower() == "a":
            self._href = dict(attrs).get("href")
            self._text = []

    def handle_data(self, data: str) -> None:
        if self._href is not None:
            self._text.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag.lower() == "a" and self._href is not None:
            self.links.append((self._href, " ".join(" ".join(self._text).split())))
            self._href = None
            self._text = []


class _TextParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.parts: list[str] = []

    def handle_data(self, data: str) -> None:
        self.parts.append(data)

    @property
    def text(self) -> str:
        return " ".join(" ".join(self.parts).split())


def _fetch(
    url: str,
    *,
    timeout_seconds: int,
    request_limiter: ProviderRequestLimiter,
) -> bytes:
    parsed = urlparse(url)
    if parsed.scheme != "https" or parsed.hostname not in _OFFICIAL_HOSTS:
        raise ValueError("RBI_TBILL_PROVIDER_URL_NOT_OFFICIAL")
    request = Request(url, headers={"User-Agent": USER_AGENT, "Accept": "text/html"})
    with request_limiter, urlopen(request, timeout=timeout_seconds) as response:
        final = urlparse(response.geturl())
        if final.scheme != "https" or final.hostname not in _OFFICIAL_HOSTS:
            raise ValueError("RBI_TBILL_PROVIDER_REDIRECT_NOT_OFFICIAL")
        raw = response.read(MAX_HTTP_BYTES + 1)
    if not raw or len(raw) > MAX_HTTP_BYTES:
        raise ValueError("RBI_TBILL_PROVIDER_RESPONSE_BOUND")
    return raw


def _text(raw: bytes) -> str:
    parser = _TextParser()
    parser.feed(raw.decode("utf-8", errors="strict"))
    return parser.text


def _date(value: str) -> date:
    for fmt in ("%b %d, %Y", "%B %d, %Y"):
        try:
            return datetime.strptime(value.strip(), fmt).date()
        except ValueError:
            continue
    raise ValueError("RBI_TBILL_PROVIDER_DATE_INVALID")


def _release_id(text: str) -> str:
    match = re.search(r"Press Release:\s*([0-9]{4}-[0-9]{4}/[0-9]+)", text, re.IGNORECASE)
    if match is None:
        raise ValueError("RBI_TBILL_PROVIDER_RELEASE_ID_MISSING")
    return match.group(1)


def _published_date(text: str) -> date:
    match = re.search(r"\bDate\s*:\s*([A-Za-z]+\s+\d{1,2},\s+\d{4})", text, re.IGNORECASE)
    if match is None:
        raise ValueError("RBI_TBILL_PROVIDER_PUBLICATION_DATE_MISSING")
    return _date(match.group(1))


def _result_fields(raw: bytes) -> tuple[date, str, float, float]:
    text = _text(raw)
    if "T-Bill Auction Result" not in text or "Cut-off" not in text:
        raise ValueError("RBI_TBILL_PROVIDER_RESULT_TITLE_MISMATCH")
    published = _published_date(text)
    release_id = _release_id(text)
    match = re.search(
        r"II\.\s*Cut-off Price.*?([0-9][0-9,]*\.\d+)\s*\(YTM:\s*([+-]?[0-9]+(?:\.\d+)?)\s*%\)",
        text,
        re.IGNORECASE,
    )
    if match is None:
        raise ValueError("RBI_TBILL_PROVIDER_91D_RESULT_FIELDS_MISSING")
    price = float(match.group(1).replace(",", ""))
    ytm = float(match.group(2))
    if price <= 0 or not (-100.0 < ytm <= 100.0):
        raise ValueError("RBI_TBILL_PROVIDER_RESULT_VALUE_INVALID")
    return published, release_id, price, ytm


def _notice_fields(raw: bytes) -> tuple[date, str]:
    text = _text(raw)
    if "Auction of 91-Day" not in text:
        raise ValueError("RBI_TBILL_PROVIDER_NOTICE_TITLE_MISMATCH")
    match = re.search(
        r"91-Day\s+[0-9,]+\s+([A-Za-z]+\s+\d{1,2},\s+\d{4})",
        text,
        re.IGNORECASE,
    )
    if match is None:
        raise ValueError("RBI_TBILL_PROVIDER_AUCTION_DATE_MISSING")
    return _date(match.group(1)), _release_id(text)


class RBI91DayTBillAuctionProvider:
    """Explicit reference-data provider backed by RBI's official press releases."""

    provider_id = "rbi_tbill_auction"
    capabilities = (
        ProviderCapability(
            asset_classes=("reference",),
            datasets=(DATASET,),
            acquisition_modes=("reference",),
        ),
    )

    def __init__(
        self,
        *,
        clock: Callable[[], datetime] | None = None,
        timeout_seconds: int | None = None,
        request_limiter: ProviderRequestLimiter | None = None,
    ) -> None:
        if timeout_seconds is None or request_limiter is None:
            settings = get_settings()
            effective_timeout = (
                settings.market_data.reference.rbi_http_timeout_seconds if timeout_seconds is None else timeout_seconds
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
            raise ValueError("RBI_TBILL_PROVIDER_TIMEOUT_INVALID")
        self._clock = clock or (lambda: datetime.now(UTC))
        self._timeout_seconds = effective_timeout
        self._request_limiter = limiter

    def fetch_reference_data(
        self,
        dataset: str,
        subject: str,
        from_dt: datetime,
        to_dt: datetime,
    ) -> tuple[ProviderPayload, ...]:
        if dataset != DATASET or subject != "INR":
            raise ValueError("RBI_TBILL_PROVIDER_REQUEST_MISMATCH")
        from_utc = _aware_utc(from_dt, "RBI_TBILL_PROVIDER_AWARE_RANGE_REQUIRED")
        to_utc = _aware_utc(to_dt, "RBI_TBILL_PROVIDER_AWARE_RANGE_REQUIRED")
        if from_utc > to_utc:
            raise ValueError("RBI_TBILL_PROVIDER_AWARE_RANGE_REQUIRED")

        archive = _fetch(
            ARCHIVE_URL,
            timeout_seconds=self._timeout_seconds,
            request_limiter=self._request_limiter,
        )
        parser = _AnchorParser()
        parser.feed(archive.decode("utf-8", errors="strict"))
        result_links: list[str] = []
        notice_links: list[str] = []
        for href, title in parser.links:
            lowered = title.lower()
            if "91-day" not in lowered or "182-day" not in lowered or "364-day" not in lowered:
                continue
            absolute = urljoin(ARCHIVE_URL, href)
            query = parse_qs(urlparse(absolute).query)
            if not query.get("prid"):
                continue
            if "t-bill auction result" in lowered and "cut-off" in lowered:
                result_links.append(absolute)
            elif "auction of" in lowered and "treasury bills" in lowered:
                notice_links.append(absolute)

        if not result_links or not notice_links:
            logger.debug("No matching RBI 91-day T-bill links found in archive")
            return ()

        notices: list[tuple[str, bytes, date, str]] = []
        for url in dict.fromkeys(notice_links):
            raw = _fetch(
                url,
                timeout_seconds=self._timeout_seconds,
                request_limiter=self._request_limiter,
            )
            auction_date, release_id = _notice_fields(raw)
            notices.append((url, raw, auction_date, release_id))

        from_date = from_utc.date()
        to_date = to_utc.date()
        result_candidates: list[tuple[date, str, bytes, str, float, float]] = []
        for result_url in dict.fromkeys(result_links):
            result_raw = _fetch(
                result_url,
                timeout_seconds=self._timeout_seconds,
                request_limiter=self._request_limiter,
            )
            published_date, release_id, cutoff_price, cutoff_ytm = _result_fields(result_raw)
            if from_date <= published_date <= to_date:
                result_candidates.append((published_date, result_url, result_raw, release_id, cutoff_price, cutoff_ytm))

        if not result_candidates:
            logger.debug(
                "No RBI 91-day T-bill results in range from_date=%s to_date=%s",
                from_date.isoformat(),
                to_date.isoformat(),
            )
            return ()
        latest_published_date = max(item[0] for item in result_candidates)
        latest_results = [item for item in result_candidates if item[0] == latest_published_date]
        if len(latest_results) != 1:
            raise ValueError("RBI_TBILL_PROVIDER_LATEST_RESULT_CONFLICTED")
        published_date, result_url, result_raw, release_id, price, ytm = latest_results[0]
        matching_notices = [item for item in notices if item[2] == published_date]
        if len(matching_notices) != 1:
            raise ValueError("RBI_TBILL_PROVIDER_AUCTION_NOTICE_MATCH_MISSING_OR_CONFLICTED")
        notice_url, notice_raw, auction_date, notice_release_id = matching_notices[0]

        received_at = _aware_utc(self._clock(), "RBI_TBILL_PROVIDER_CLOCK_MUST_BE_AWARE")
        first_seen_at = received_at
        raw_bundle = (
            b"RBI91D-RESULT\x00"
            + len(result_raw).to_bytes(8, "big")
            + result_raw
            + b"RBI91D-NOTICE\x00"
            + len(notice_raw).to_bytes(8, "big")
            + notice_raw
        )
        document = {
            "auction_date": auction_date.isoformat(),
            "tenor_days": 91,
            "cutoff_price": price,
            "cutoff_ytm_percent": ytm,
            "published_date": published_date.isoformat(),
            "first_seen_at": first_seen_at.isoformat(),
            "source_release_id": release_id,
            "source_url": result_url,
            "auction_notice_url": notice_url,
            "auction_notice_release_id": notice_release_id,
            "auction_notice_response_sha256": hashlib.sha256(notice_raw).hexdigest(),
            "source_response_base64": base64.b64encode(raw_bundle).decode("ascii"),
            "source_response_sha256": hashlib.sha256(raw_bundle).hexdigest(),
        }
        payload = _canonical(document)
        logger.debug(
            "Fetched RBI 91-day T-bill auction result release_id=%s published_date=%s price=%s ytm=%s",
            release_id,
            published_date.isoformat(),
            price,
            ytm,
        )
        return (
            ProviderPayload(
                source_record_id=f"rbi-91d-{release_id}",
                payload=payload,
                source_available_at=first_seen_at,
                received_at=received_at,
            ),
        )

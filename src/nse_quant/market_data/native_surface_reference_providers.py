"""Explicit NSE expiry-calendar and Kite futures matched-forward providers.

The NSE adapter consumes an official NSE F&O contract-master payload supplied
by an explicit transport. The Kite adapter observes listed NFO futures quotes.
Neither provider is registered globally or selected implicitly.
"""

from __future__ import annotations

import csv
import gzip
import hashlib
import io
import json
from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime, time, timedelta
from typing import Any
from zoneinfo import ZoneInfo

from nse_quant.market_data.kite_timestamps import normalize_kite_rest_timestamp
from nse_quant.market_data.provider_registry import ProviderCapability, ProviderPayload

IST = ZoneInfo("Asia/Kolkata")
CALENDAR_DATASET = "expiry_calendar"
FORWARD_DATASET = "forward_observation"
NSE_PROVIDER_ID = "nse_fo_contract_master"
KITE_FORWARD_PROVIDER_ID = "kite_matched_futures_forward"
MAX_CONTRACT_MASTER_BYTES = 100_000_000
MAX_FORWARD_AGE = timedelta(minutes=5)


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _aware_utc(value: datetime, code: str) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(code)
    return value.astimezone(UTC)


def _expiry_close(value: date) -> datetime:
    return datetime.combine(value, time(15, 30), tzinfo=IST)


def _parse_expiry(value: object) -> date:
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    if not isinstance(value, str):
        raise ValueError("NSE_CONTRACT_EXPIRY_INVALID")
    for fmt in ("%Y-%m-%d", "%d-%b-%Y", "%d-%B-%Y", "%d/%m/%Y"):
        try:
            return datetime.strptime(value.strip(), fmt).date()
        except ValueError:
            pass
    raise ValueError("NSE_CONTRACT_EXPIRY_INVALID")


def _csv_rows(raw: bytes) -> list[dict[str, str]]:
    if not isinstance(raw, bytes) or not 0 < len(raw) <= MAX_CONTRACT_MASTER_BYTES:
        raise ValueError("NSE_CONTRACT_MASTER_SIZE_INVALID")
    if raw[:2] == b"\x1f\x8b":
        try:
            with gzip.GzipFile(fileobj=io.BytesIO(raw)) as compressed:
                raw = compressed.read(MAX_CONTRACT_MASTER_BYTES + 1)
        except OSError as exc:
            raise ValueError("NSE_CONTRACT_MASTER_GZIP_INVALID") from exc
        if not raw or len(raw) > MAX_CONTRACT_MASTER_BYTES:
            raise ValueError("NSE_CONTRACT_MASTER_DECOMPRESSED_SIZE_INVALID")
    try:
        reader = csv.DictReader(io.StringIO(raw.decode("utf-8-sig"), newline=""))
        if not reader.fieldnames:
            raise ValueError("NSE_CONTRACT_MASTER_HEADER_MISSING")
        return [{str(key).strip(): str(value or "").strip() for key, value in row.items()} for row in reader]
    except UnicodeDecodeError as exc:
        raise ValueError("NSE_CONTRACT_MASTER_ENCODING_INVALID") from exc


def _column(row: Mapping[str, str], names: tuple[str, ...]) -> str:
    for name in names:
        value = row.get(name)
        if value:
            return value
    raise ValueError("NSE_CONTRACT_MASTER_REQUIRED_COLUMN_MISSING")


class NSEExpiryCalendarProvider:
    """NSE contract-master adapter; transport must supply official NSE file bytes.

    fetch_contract_master returns (raw_file_bytes, release_id, first_seen_at).
    The caller is responsible for downloading only the official NSE F&O-MII
    contract file and retaining the source URL/release identity in its transport
    audit. The provider does not scrape NSE pages or bypass NSE terms.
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
        start = _aware_utc(from_dt, "NSE_EXPIRY_CALENDAR_AWARE_RANGE_REQUIRED").date()
        end = _aware_utc(to_dt, "NSE_EXPIRY_CALENDAR_AWARE_RANGE_REQUIRED").date()
        if start > end:
            raise ValueError("NSE_EXPIRY_CALENDAR_RANGE_INVALID")
        raw, release_id, first_seen = self._fetch_contract_master()
        first_seen = _aware_utc(first_seen, "NSE_CONTRACT_MASTER_FIRST_SEEN_INVALID")
        received_at = _aware_utc(self._clock(), "NSE_CONTRACT_MASTER_RECEIPT_INVALID")
        if first_seen > received_at or not release_id or release_id.strip() != release_id:
            raise ValueError("NSE_CONTRACT_MASTER_RELEASE_INVALID")
        rows = _csv_rows(raw)
        expiries: set[date] = set()
        for row in rows:
            symbol = _column(row, ("SYMBOL", "Underlying", "TckrSymb", "UNDERLYING"))
            if symbol != subject:
                continue
            instrument = _column(row, ("INSTRUMENT", "Instrument", "FinInstrmTp", "INSTRUMENT_TYPE")).upper()
            if instrument not in {"FUTIDX", "FUTSTK", "OPTIDX", "OPTSTK", "FUT", "CE", "PE", "IDF", "STF", "IDO", "STO"}:
                continue
            expiry = _parse_expiry(_column(row, ("FinInstrmActlXpryDt", "EXPIRY_DT", "Expiry", "XpryDt", "EXPIRY")))
            if start <= expiry <= end:
                expiries.add(expiry)
        if not expiries:
            raise ValueError("NSE_EXPIRY_CALENDAR_NO_LISTED_CONTRACTS")
        closes = [_expiry_close(item).isoformat() for item in sorted(expiries)]
        document = {
            "source": f"NSE_FO_MII_CONTRACT_MASTER:{release_id}",
            "available_at": first_seen.isoformat(),
            "closes": closes,
        }
        payload = _canonical(document)
        record_id = hashlib.sha256(
            b"nse-expiry-calendar\x00" + release_id.encode() + b"\x00" + subject.encode() + b"\x00" + payload
        ).hexdigest()
        return (ProviderPayload(record_id, payload, first_seen, received_at),)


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
        max_quote_age: timedelta = MAX_FORWARD_AGE,
    ) -> None:
        if max_quote_age <= timedelta(0):
            raise ValueError("KITE_FORWARD_MAX_QUOTE_AGE_INVALID")
        self._kite = kite
        self._clock = clock or (lambda: datetime.now(UTC))
        self._max_quote_age = max_quote_age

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
        received_at = _aware_utc(self._clock(), "KITE_FORWARD_RECEIPT_CLOCK_INVALID")
        instruments = self._kite.instruments("NFO")
        selected: list[tuple[date, str]] = []
        for row in instruments:
            if row.get("exchange") != "NFO" or row.get("instrument_type") != "FUT" or row.get("name") != subject:
                continue
            expiry = _parse_expiry(row.get("expiry"))
            expiry_close = _expiry_close(expiry)
            if start <= expiry_close.astimezone(UTC) <= end:
                tradingsymbol = row.get("tradingsymbol")
                if not isinstance(tradingsymbol, str) or not tradingsymbol:
                    raise ValueError("KITE_FORWARD_INSTRUMENT_IDENTITY_INVALID")
                selected.append((expiry, tradingsymbol))
        selected.sort()
        if not selected:
            raise ValueError("KITE_FORWARD_NO_MATCHED_FUTURES")
        keys = [f"NFO:{symbol}" for _, symbol in selected]
        output: list[ProviderPayload] = []
        for offset in range(0, len(keys), 200):
            batch_keys = keys[offset : offset + 200]
            quotes = self._kite.quote(batch_keys)
            for key in batch_keys:
                quote = quotes.get(key)
                if not isinstance(quote, dict):
                    raise ValueError("KITE_FORWARD_QUOTE_MISSING")
                symbol = key.removeprefix("NFO:")
                expiry = next(item[0] for item in selected if item[1] == symbol)
                last_trade = normalize_kite_rest_timestamp(quote.get("last_trade_time"), field="last_trade_time")
                if last_trade is None:
                    raise ValueError("KITE_FORWARD_LAST_TRADE_CLOCK_MISSING")
                source_time = _aware_utc(last_trade, "KITE_FORWARD_LAST_TRADE_CLOCK_INVALID")
                if source_time > received_at or received_at - source_time > self._max_quote_age:
                    raise ValueError("KITE_FORWARD_QUOTE_STALE")
                forward = quote.get("last_price")
                if isinstance(forward, bool) or not isinstance(forward, (int, float)) or forward <= 0:
                    raise ValueError("KITE_FORWARD_PRICE_INVALID")
                document = {
                    "expiry_close": _expiry_close(expiry).isoformat(),
                    "underlying": subject,
                    "forward": float(forward),
                    "source": f"KITE_NFO_FUTURES:{symbol}",
                    "source_time": source_time.isoformat(),
                    "received_at": received_at.isoformat(),
                }
                payload = _canonical(document)
                record_id = hashlib.sha256(
                    b"kite-matched-forward\x00" + key.encode() + b"\x00" + payload
                ).hexdigest()
                output.append(ProviderPayload(record_id, payload, source_time, received_at))
        return tuple(output)

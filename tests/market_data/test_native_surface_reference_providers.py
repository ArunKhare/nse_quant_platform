from __future__ import annotations

import csv
import io
from datetime import UTC, date, datetime, timedelta

import pytest

from nse_quant.data_platform.native_surface_reference_normalizers import (
    MatchedForwardNormalizer,
    NSEExpiryCalendarNormalizer,
)
from nse_quant.market_data.acquisition import ProviderRequestLimiter
from nse_quant.market_data.native_surface_reference_providers import (
    KiteMatchedFuturesForwardProvider,
    NSEExpiryCalendarProvider,
    nse_contract_master_fetcher,
)


def _nse_contract_file() -> bytes:
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=["SYMBOL", "INSTRUMENT", "EXPIRY_DT"])
    writer.writeheader()
    writer.writerows(
        [
            {"SYMBOL": "NIFTY", "INSTRUMENT": "OPTIDX", "EXPIRY_DT": "2026-12-01"},
            {"SYMBOL": "NIFTY", "INSTRUMENT": "FUTIDX", "EXPIRY_DT": "2026-12-31"},
            {"SYMBOL": "BANKNIFTY", "INSTRUMENT": "OPTIDX", "EXPIRY_DT": "2026-12-08"},
            {"SYMBOL": "NIFTY", "INSTRUMENT": "EQ", "EXPIRY_DT": "2026-12-15"},
        ]
    )
    return stream.getvalue().encode()


def test_nse_expiry_calendar_provider_emits_normalizer_compatible_snapshot():
    first_seen = datetime(2026, 11, 30, 8, 0, tzinfo=UTC)
    received = datetime(2026, 11, 30, 8, 1, tzinfo=UTC)
    provider = NSEExpiryCalendarProvider(
        lambda: (_nse_contract_file(), "NSE_FO_contract_30112026.csv.gz", first_seen),
        clock=lambda: received,
    )

    payloads = provider.fetch_reference_data(
        "expiry_calendar",
        "NIFTY",
        datetime(2026, 11, 30, tzinfo=UTC),
        datetime(2027, 1, 1, tzinfo=UTC),
    )

    assert len(payloads) == 1
    payload = payloads[0]
    assert payload.source_available_at == first_seen
    assert payload.received_at == received
    normalized = NSEExpiryCalendarNormalizer().normalize(
        dataset="expiry_calendar",
        subject="NIFTY",
        records=(
            {
                "source_record_id": payload.source_record_id,
                "payload": payload.payload,
                "source_available_at": payload.source_available_at,
                "received_at": payload.received_at,
            },
        ),
    )
    assert normalized[0].status == "ACCEPTED"
    assert b"2026-12-01T10:00:00+00:00" in normalized[0].normalized_payload


def test_nse_calendar_normalizer_quarantines_empty_subject_coverage():
    provider = NSEExpiryCalendarProvider(
        lambda: (_nse_contract_file(), "release-1", datetime(2026, 11, 30, 8, tzinfo=UTC)),
        clock=lambda: datetime(2026, 11, 30, 8, 1, tzinfo=UTC),
    )
    payloads = provider.fetch_reference_data(
        "expiry_calendar",
        "FINNIFTY",
        datetime(2026, 11, 30, tzinfo=UTC),
        datetime(2027, 1, 1, tzinfo=UTC),
    )
    normalized = NSEExpiryCalendarNormalizer().normalize(
        dataset="expiry_calendar",
        subject="FINNIFTY",
        records=(
            {
                "source_record_id": payloads[0].source_record_id,
                "payload": payloads[0].payload,
                "source_available_at": payloads[0].source_available_at,
                "received_at": payloads[0].received_at,
            },
        ),
    )
    assert normalized[0].status == "QUARANTINED"
    assert normalized[0].reason_code == "NSE_EXPIRY_CALENDAR_COVERAGE_INVALID"


class _FakeKite:
    def __init__(self, instruments, quotes):
        self._instruments = instruments
        self._quotes = quotes
        self.requested = []

    def instruments(self, exchange):
        assert exchange == "NFO"
        return self._instruments

    def quote(self, keys):
        self.requested.extend(keys)
        return {key: self._quotes[key] for key in keys if key in self._quotes}


def test_kite_matched_forward_provider_emits_independent_future_observation():
    received = datetime(2026, 11, 30, 9, 20, tzinfo=UTC)
    trade_time = received - timedelta(seconds=20)
    kite = _FakeKite(
        [
            {
                "exchange": "NFO",
                "instrument_type": "FUT",
                "name": "NIFTY",
                "expiry": date(2026, 12, 1),
                "tradingsymbol": "NIFTY26DECFUT",
            },
            {
                "exchange": "NFO",
                "instrument_type": "CE",
                "name": "NIFTY",
                "expiry": date(2026, 12, 1),
                "tradingsymbol": "NIFTY26DEC25000CE",
            },
        ],
        {
            "NFO:NIFTY26DECFUT": {
                "last_price": 26125.5,
                "last_trade_time": trade_time,
            }
        },
    )
    def receipt_clock():
        assert kite.requested == ["NFO:NIFTY26DECFUT"]
        return received

    class CountingLimiter(ProviderRequestLimiter):
        def __init__(self):
            super().__init__(1)
            self.entries = 0

        def __enter__(self):
            self.entries += 1
            return super().__enter__()

    limiter = CountingLimiter()
    provider = KiteMatchedFuturesForwardProvider(
        kite, clock=receipt_clock, request_limiter=limiter
    )
    payloads = provider.fetch_reference_data(
        "forward_observation",
        "NIFTY",
        datetime(2026, 11, 30, tzinfo=UTC),
        datetime(2026, 12, 2, tzinfo=UTC),
    )

    assert len(payloads) == 1
    assert kite.requested == ["NFO:NIFTY26DECFUT"]
    assert limiter.entries == 2
    payload = payloads[0]
    normalized = MatchedForwardNormalizer().normalize(
        dataset="forward_observation",
        subject="NIFTY",
        records=(
            {
                "source_record_id": payload.source_record_id,
                "payload": payload.payload,
                "source_available_at": payload.source_available_at,
                "received_at": payload.received_at,
            },
        ),
    )
    assert normalized[0].status == "ACCEPTED"
    assert b'"forward":26125.5' in normalized[0].normalized_payload
    assert b'"kind":"matched_forward_observation"' in normalized[0].normalized_payload


def test_kite_matched_forward_rejects_stale_future_quote():
    received = datetime(2026, 11, 30, 9, 20, tzinfo=UTC)
    kite = _FakeKite(
        [
            {
                "exchange": "NFO",
                "instrument_type": "FUT",
                "name": "NIFTY",
                "expiry": date(2026, 12, 1),
                "tradingsymbol": "NIFTY26DECFUT",
            }
        ],
        {
            "NFO:NIFTY26DECFUT": {
                "last_price": 26125.5,
                "last_trade_time": received - timedelta(minutes=6),
            }
        },
    )
    provider = KiteMatchedFuturesForwardProvider(kite, clock=lambda: received)
    with pytest.raises(ValueError, match="QUOTE_STALE"):
        provider.fetch_reference_data(
            "forward_observation",
            "NIFTY",
            datetime(2026, 11, 30, tzinfo=UTC),
            datetime(2026, 12, 2, tzinfo=UTC),
        )


def test_nse_provider_accepts_current_udiff_contract_master_column_names():
    stream = io.StringIO()
    writer = csv.DictWriter(stream, fieldnames=["TckrSymb", "FinInstrmTp", "XpryDt"])
    writer.writeheader()
    writer.writerow({"TckrSymb": "NIFTY", "FinInstrmTp": "IDO", "XpryDt": "2026-12-01"})
    writer.writerow({"TckrSymb": "NIFTY", "FinInstrmTp": "IDF", "XpryDt": "2026-12-31"})
    first_seen = datetime(2026, 11, 30, 8, tzinfo=UTC)
    provider = NSEExpiryCalendarProvider(
        lambda: (stream.getvalue().encode(), "udiff-contract-master", first_seen),
        clock=lambda: first_seen + timedelta(minutes=1),
    )
    result = provider.fetch_reference_data(
        "expiry_calendar",
        "NIFTY",
        datetime(2026, 11, 30, tzinfo=UTC),
        datetime(2027, 1, 1, tzinfo=UTC),
    )
    assert len(result) == 1
    normalized = NSEExpiryCalendarNormalizer().normalize(
        dataset="expiry_calendar",
        subject="NIFTY",
        records=(
            {
                "source_record_id": result[0].source_record_id,
                "payload": result[0].payload,
                "source_available_at": result[0].source_available_at,
                "received_at": result[0].received_at,
            },
        ),
    )
    assert normalized[0].status == "ACCEPTED"
    assert b"2026-12-01T10:00:00+00:00" in normalized[0].normalized_payload



def test_nse_contract_master_fetcher_downloads_only_the_exact_session_file():
    first_seen = datetime(2026, 11, 30, 8, 2, tzinfo=UTC)
    requests = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def geturl(self):
            return "https://nsearchives.nseindia.com/content/fo/NSE_FO_contract_30112026.csv.gz"

        def read(self, limit):
            assert limit > 0
            return b"official-gzip-bytes"

    def opener(request, *, timeout):
        requests.append((request, timeout))
        return Response()

    fetch = nse_contract_master_fetcher(
        date(2026, 11, 30),
        clock=lambda: first_seen,
        opener=opener,
        timeout_seconds=11,
    )
    raw, release_id, seen_at = fetch()
    assert raw == b"official-gzip-bytes"
    assert release_id == "NSE_FO_contract_30112026.csv.gz"
    assert seen_at == first_seen
    assert requests[0][0].full_url.endswith("/NSE_FO_contract_30112026.csv.gz")
    assert requests[0][1] == 11


def test_nse_contract_master_fetcher_rejects_non_nse_redirect():
    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return None

        def geturl(self):
            return "https://attacker.example/contract.csv.gz"

        def read(self, _limit):
            return b"untrusted"

    fetch = nse_contract_master_fetcher(
        date(2026, 11, 30),
        clock=lambda: datetime(2026, 11, 30, 8, tzinfo=UTC),
        opener=lambda *_args, **_kwargs: Response(),
    )
    with pytest.raises(ValueError, match="REDIRECT_NOT_OFFICIAL"):
        fetch()

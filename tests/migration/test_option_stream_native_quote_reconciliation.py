from __future__ import annotations

import json
from typing import Any

from scripts.migration.reconcile_option_stream_native_quotes import compare_snapshot_documents


def _documents() -> tuple[dict[str, Any], dict[str, Any]]:
    tick_state = {
        "instrument_token": 101,
        "ltp": 102.0,
        "bid": 101.0,
        "ask": 103.0,
        "volume": 120,
        "oi": 1_200,
        "exchange_ts": "2026-12-11T10:00:00+00:00",
        "trade_ts": "2026-12-11T10:00:00+00:00",
        "received_at": "2026-12-11T10:00:00+00:00",
    }
    legacy = {
        "artifact_format": "live-option-stream-snapshot@2",
        "source_label": "kite_live_option_stream:session-001:2026-12-11T10:00:00+00:00:2026-12-17",
        "snapshot": {
            "underlying": "NIFTY",
            "trading_date": "2026-12-11",
            "snapshot_ts": "2026-12-11T10:00:00+00:00",
            "expiry": "2026-12-17",
            "spot": 25_000.0,
            "rows": [
                {
                    "ts": "2026-12-11T10:00:00+00:00",
                    "underlying": "NIFTY",
                    "expiry": "2026-12-17",
                    "strike": 25_000.0,
                    "option_type": "CE",
                    "tradingsymbol": "NIFTY26DEC25000CE",
                    "instrument_token": 101,
                    "lot_size": 75,
                    "spot": 25_000.0,
                    "ltp": 102.0,
                    "bid": 101.0,
                    "ask": 103.0,
                    "volume": 120,
                    "oi": 1_200,
                    "iv": 0.2,
                    "delta": 0.5,
                    "gamma": 0.01,
                    "vega": 2.0,
                    "theta": -1.0,
                    "quote_status": "ready",
                    "payload_json": json.dumps(tick_state),
                }
            ],
        },
    }
    native = {
        "source_label": "kite_live_option_chain:session-001:2026-12-11T10:00:00+00:00:2026-12-17",
        "snapshot": {
            "ts": "2026-12-11T10:00:00+00:00",
            "underlying": "NIFTY",
            "spot": 25_000.0,
            "expiry": "2026-12-17",
            "is_market_open": True,
            "quotes": [
                {
                    "instrument": {
                        "tradingsymbol": "NIFTY26DEC25000CE",
                        "instrument_token": 101,
                        "underlying": "NIFTY",
                        "expiry": "2026-12-17",
                        "strike": 25_000.0,
                        "option_type": "CE",
                        "lot_size": 75,
                    },
                    "ltp": 102.0,
                    "bid": 101.0,
                    "ask": 103.0,
                    "volume": 120,
                    "oi": 1_200,
                    "exchange_ts": "2026-12-11T10:00:00+00:00",
                    "trade_ts": "2026-12-11T10:00:00+00:00",
                    "received_at": "2026-12-11T10:00:00+00:00",
                }
            ],
        },
    }
    return legacy, native


def test_native_quote_reconciliation_accepts_shared_provider_fields() -> None:
    legacy, native = _documents()
    assert compare_snapshot_documents(legacy, native) == []


def test_native_quote_reconciliation_reports_quote_mark_and_identity_drift() -> None:
    legacy, native = _documents()
    native["snapshot"]["quotes"][0]["bid"] = 100.5
    native["snapshot"]["quotes"][0]["instrument"]["lot_size"] = 50

    mismatches = compare_snapshot_documents(legacy, native)

    assert {item["field"] for item in mismatches} == {
        "quotes[101].bid",
        "quotes[101].instrument.lot_size",
    }


def test_native_quote_reconciliation_ignores_legacy_derived_analytics() -> None:
    legacy, native = _documents()
    legacy["snapshot"]["rows"][0].update(
        {"iv": 0.99, "delta": -0.9, "gamma": 9.0, "vega": 8.0, "theta": 7.0}
    )

    assert compare_snapshot_documents(legacy, native) == []


def test_native_quote_reconciliation_rejects_unmatched_quote_tokens() -> None:
    legacy, native = _documents()
    native["snapshot"]["quotes"][0]["instrument"]["instrument_token"] = 202

    mismatches = compare_snapshot_documents(legacy, native)

    assert any(item.get("reason") == "MISSING_NATIVE_QUOTE" for item in mismatches)
    assert any(item.get("reason") == "NATIVE_ONLY_QUOTE" for item in mismatches)

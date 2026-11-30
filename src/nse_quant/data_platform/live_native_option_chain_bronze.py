"""Live native option-chain Bronze capture for exact IV30 evidence lineage.

This is deliberately separate from the enriched option_stream Bronze contract:
the native snapshot codec retains raw quote marks and source clocks without
mixing calculated IV/Greeks into the source evidence.
"""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore
from nse_quant.data_platform.native_iv30_store import NativeIV30StoreOwner
from nse_quant.data_platform.native_option_chain_snapshot import (
    VERSION as NATIVE_CODEC_VERSION,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    canonical,
    derive_records,
    make_snapshot,
    sha,
    snapshot_id,
)
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    SOURCE as NATIVE_BRONZE_SOURCE,
)
from nse_quant.data_platform.native_option_chain_snapshot_bronze import (
    preserve_option_chain_snapshot,
    read_recording_bytes,
    scope_id,
)


def _aware_iso(value: datetime | str | None) -> str | None:
    if value is None:
        return None
    parsed = value if isinstance(value, datetime) else datetime.fromisoformat(value)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("NATIVE_OPTION_QUOTE_TIMESTAMP_MUST_BE_AWARE")
    return parsed.astimezone(UTC).isoformat()


def _snapshot_document(snapshot: Any, ticks: dict[int, dict[str, Any]]) -> dict[str, Any]:
    if snapshot.ts.tzinfo is None or snapshot.ts.utcoffset() is None:
        raise ValueError("NATIVE_OPTION_SNAPSHOT_TIMESTAMP_MUST_BE_AWARE")
    quotes: list[dict[str, Any]] = []
    seen_tokens: set[int] = set()
    for quote in snapshot.quotes:
        instrument = quote.instrument
        if (
            quote.instrument_token != instrument.instrument_token
            or instrument.underlying != snapshot.underlying
            or instrument.expiry != snapshot.expiry
            or instrument.instrument_token in seen_tokens
        ):
            raise ValueError("NATIVE_OPTION_QUOTE_INSTRUMENT_IDENTITY_MISMATCH")
        seen_tokens.add(instrument.instrument_token)
        tick = ticks.get(instrument.instrument_token, {})
        quotes.append(
            {
                "instrument": {
                    "tradingsymbol": instrument.tradingsymbol,
                    "instrument_token": instrument.instrument_token,
                    "underlying": instrument.underlying,
                    "expiry": instrument.expiry.isoformat(),
                    "strike": float(instrument.strike),
                    "option_type": instrument.option_type.value,
                    "lot_size": instrument.lot_size,
                },
                "ltp": float(quote.ltp) if quote.ltp is not None else None,
                "bid": float(quote.bid) if quote.bid is not None else None,
                "ask": float(quote.ask) if quote.ask is not None else None,
                "volume": int(quote.volume) if quote.volume is not None else None,
                "oi": int(quote.oi) if quote.oi is not None else None,
                "exchange_ts": _aware_iso(tick.get("exchange_ts") or quote.exchange_ts),
                "trade_ts": _aware_iso(tick.get("trade_ts") or quote.trade_ts),
                "received_at": _aware_iso(tick.get("received_at") or quote.received_at),
            }
        )
    return {
        "ts": snapshot.ts.astimezone(UTC).isoformat(),
        "underlying": snapshot.underlying,
        "spot": float(snapshot.spot),
        "expiry": snapshot.expiry.isoformat(),
        "is_market_open": bool(snapshot.is_market_open),
        "quotes": quotes,
    }


def build_live_native_option_chain_capture_records(
    *,
    snapshots: list[Any],
    run_id: str,
    ticks: dict[int, dict[str, Any]],
) -> tuple[tuple[bytes, datetime, str, str], ...]:
    """Build immutable native snapshot payloads for the durable Kite intake.

    Each expiry remains a separate native-option-chain-snapshot@1 artifact.
    The exact codec bytes are passed unchanged to the capture journal; this
    helper performs no database I/O.
    """
    if not snapshots:
        raise ValueError("NATIVE_OPTION_CHAIN_SNAPSHOT_REQUIRED")
    if not run_id.strip():
        raise ValueError("NATIVE_OPTION_CHAIN_CAPTURE_IDENTITY_REQUIRED")
    records: list[tuple[bytes, datetime, str, str]] = []
    for snapshot in snapshots:
        if snapshot.ts.tzinfo is None or snapshot.ts.utcoffset() is None:
            raise ValueError("NATIVE_OPTION_SNAPSHOT_TIMESTAMP_MUST_BE_AWARE")
        source_label = (
            f"kite_live_option_chain:{run_id}:"
            f"{snapshot.ts.astimezone(UTC).isoformat()}:{snapshot.expiry.isoformat()}"
        )
        payload = make_snapshot(source_label, _snapshot_document(snapshot, ticks))
        records.append(
            (
                payload,
                snapshot.ts.astimezone(UTC),
                NATIVE_CODEC_VERSION,
                f"{snapshot.underlying}:{snapshot.expiry.isoformat()}",
            )
        )
    return tuple(records)


def preserve_live_native_option_chain_snapshots(
    settings: Any,
    *,
    snapshots: list[Any],
    run_id: str,
    ticks: dict[int, dict[str, Any]],
    actor_id: str,
    code_revision: str,
) -> list[dict[str, Any]]:
    """Persist one native live Bronze event per expiry with verified idempotent retry."""
    if not snapshots:
        raise ValueError("NATIVE_OPTION_CHAIN_SNAPSHOT_REQUIRED")
    if not run_id or not actor_id or re.fullmatch(r"[a-f0-9]{40}", code_revision) is None:
        raise ValueError("NATIVE_OPTION_CHAIN_CAPTURE_IDENTITY_REQUIRED")

    prepared: list[tuple[Any, str, bytes, str, str, BronzeEvent]] = []
    capture_records = build_live_native_option_chain_capture_records(
        snapshots=snapshots,
        run_id=run_id,
        ticks=ticks,
    )
    for snapshot, (payload, received_at, _payload_format, _instrument_ref) in zip(
        snapshots,
        capture_records,
        strict=True,
    ):
        source_label = (
            f"kite_live_option_chain:{run_id}:"
            f"{snapshot.ts.astimezone(UTC).isoformat()}:{snapshot.expiry.isoformat()}"
        )
        expected_id = snapshot_id(payload)
        scope = scope_id(source_label)
        event = BronzeEvent(
            NATIVE_BRONZE_SOURCE,
            scope,
            NATIVE_BRONZE_SOURCE,
            received_at,
            payload,
            NATIVE_CODEC_VERSION,
            "live_provider",
        )
        prepared.append((snapshot, source_label, payload, expected_id, scope, event))

    owner = NativeIV30StoreOwner(settings)
    receipts: list[dict[str, Any]] = []
    with owner.bronze_writer() as bronze:
        AuditLedger(bronze).initialize()
        store = BronzeEventStore(bronze)
        store.initialize()
        for snapshot, source_label, payload, expected_id, scope, event in prepared:
            existing = bronze.execute(
                "SELECT batch_fingerprint,job_id FROM bronze.ingest_batches WHERE batch_key=?",
                [scope],
            ).fetchone()
            if existing is not None:
                fingerprint, retained = read_recording_bytes(
                    bronze,
                    source_label=source_label,
                    snapshot_id=expected_id,
                    capture_event_id=event.capture_event_id,
                    envelope_hash=event.envelope_hash,
                )
                expected_batch_fingerprint = sha(
                    canonical(
                        {
                            "input_file_hash": expected_id,
                            "events": [(event.capture_event_id, event.envelope_hash)],
                        }
                    )
                )
                if expected_batch_fingerprint != existing[0] or retained != payload:
                    raise ValueError("NATIVE_LIVE_OPTION_CHAIN_FIRST_WRITE_CONFLICT")
                receipts.append(
                    {
                        "source_label": source_label,
                        "snapshot_id": expected_id,
                        "capture_event_id": event.capture_event_id,
                        "envelope_hash": event.envelope_hash,
                        "recording_fingerprint": fingerprint,
                        "job_id": existing[1],
                        "row_count": len(
                            derive_records(
                                retained,
                                snapshot_id=expected_id,
                                capture_event_id=event.capture_event_id,
                                envelope_hash=event.envelope_hash,
                            )
                        ),
                        "origin_kind": "live_provider",
                        "status": "ALREADY_RECORDED",
                        "decision_eligibility_asserted": False,
                    }
                )
                continue

            receipt = preserve_option_chain_snapshot(
                bronze,
                source_label=source_label,
                payload=payload,
                expected_snapshot_id=expected_id,
                imported_at=snapshot.ts.astimezone(UTC),
                actor_id=actor_id,
                code_revision=code_revision,
                origin_kind="live_provider",
            )
            if receipt["snapshot_id"] != expected_id:
                raise ValueError("NATIVE_LIVE_OPTION_CHAIN_SNAPSHOT_PIN_MISMATCH")
            receipts.append({**receipt, "status": "RECORDED"})
    return receipts

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from nse_quant.market_data.market_state_publication import (
    MarketStateSnapshotError,
    publish_market_state_snapshot,
    read_latest_market_state_snapshot,
)

AT = datetime(2026, 11, 28, 10, 0, tzinfo=UTC)


def payload(*, complete: bool = True) -> dict:
    return {
        "run_id": "capture-run-1",
        "source_ts": AT.isoformat(),
        "complete": complete,
        "decision_eligibility_asserted": False,
        "provenance": {"options": "kite_websocket", "spot": "kite_websocket"},
        "completeness": {"expiry_count": 2, "quote_count": 100},
    }


def test_publishes_immutable_version_and_advances_latest_pointer(tmp_path) -> None:
    first = publish_market_state_snapshot(tmp_path, payload(), published_at=AT)
    second = publish_market_state_snapshot(
        tmp_path,
        payload(),
        published_at=AT + timedelta(seconds=1),
    )

    assert first.exists()
    assert second.exists()
    assert first != second
    assert json.loads(first.read_text(encoding="utf-8"))["snapshot_id"] in first.name

    latest = read_latest_market_state_snapshot(
        tmp_path,
        max_age_seconds=30,
        now=AT + timedelta(seconds=2),
    )
    assert latest["snapshot_id"] in second.name
    assert latest["complete"] is True
    assert latest["decision_eligibility_asserted"] is False


def test_missing_latest_pointer_fails_closed(tmp_path) -> None:
    with pytest.raises(MarketStateSnapshotError, match="latest_snapshot_pointer_missing"):
        read_latest_market_state_snapshot(tmp_path, max_age_seconds=30, now=AT)


def test_stale_snapshot_fails_closed(tmp_path) -> None:
    publish_market_state_snapshot(tmp_path, payload(), published_at=AT)

    with pytest.raises(MarketStateSnapshotError, match="stale_market_state_snapshot"):
        read_latest_market_state_snapshot(
            tmp_path,
            max_age_seconds=30,
            now=AT + timedelta(seconds=31),
        )


def test_incomplete_snapshot_fails_closed(tmp_path) -> None:
    publish_market_state_snapshot(tmp_path, payload(complete=False), published_at=AT)

    with pytest.raises(MarketStateSnapshotError, match="incomplete_market_state_snapshot"):
        read_latest_market_state_snapshot(
            tmp_path,
            max_age_seconds=30,
            now=AT + timedelta(seconds=1),
        )


def test_publisher_rejects_decision_eligibility_assertion(tmp_path) -> None:
    invalid = payload()
    invalid["decision_eligibility_asserted"] = True

    with pytest.raises(MarketStateSnapshotError, match="decision_eligibility_must_remain_false"):
        publish_market_state_snapshot(tmp_path, invalid, published_at=AT)


def test_reader_rejects_pointer_path_escape(tmp_path) -> None:
    pointer = {
        "schema_version": "market_state_v1",
        "snapshot_id": "outside",
        "snapshot_path": "../outside.json",
        "published_at": AT.isoformat(),
        "complete": True,
    }
    (tmp_path / "latest.json").write_text(json.dumps(pointer), encoding="utf-8")

    with pytest.raises(MarketStateSnapshotError, match="snapshot_path_outside_root"):
        read_latest_market_state_snapshot(tmp_path, max_age_seconds=30, now=AT)


def test_old_source_timestamp_fails_even_if_snapshot_was_just_published(tmp_path) -> None:
    old_source = payload()
    old_source["source_ts"] = (AT - timedelta(seconds=31)).isoformat()
    publish_market_state_snapshot(tmp_path, old_source, published_at=AT)

    with pytest.raises(MarketStateSnapshotError, match="stale_market_state_snapshot"):
        read_latest_market_state_snapshot(
            tmp_path,
            max_age_seconds=30,
            now=AT + timedelta(seconds=1),
        )


def test_medallion_bronze_receipt_is_preserved_as_observational_metadata(tmp_path) -> None:
    source = payload()
    source["medallion"] = {
        "option_stream": {
            "status": "RECORDED",
            "source_label": "kite_live_option_stream:capture-run-1:2026-11-28T10:00:00+00:00",
            "snapshot_id": "a" * 64,
            "capture_event_id": "b" * 64,
            "envelope_hash": "c" * 64,
            "recording_fingerprint": "d" * 64,
            "decision_eligibility_asserted": False,
        },
        "native_option_chain": {
            "status": "RECORDED",
            "recordings": [
                {
                    "source_label": "kite_live_option_chain:capture-run-1:2026-11-28T10:00:00+00:00:2026-12-03",
                    "snapshot_id": "e" * 64,
                    "decision_eligibility_asserted": False,
                }
            ],
            "decision_eligibility_asserted": False,
        },
        "decision_eligibility_asserted": False,
    }
    published = publish_market_state_snapshot(tmp_path, source, published_at=AT)
    latest = read_latest_market_state_snapshot(
        tmp_path,
        max_age_seconds=30,
        now=AT + timedelta(seconds=1),
    )
    assert latest["medallion"] == source["medallion"]
    assert published.exists()



def test_reader_retries_transient_pointer_read_contention(tmp_path, monkeypatch) -> None:
    publish_market_state_snapshot(tmp_path, payload(), published_at=AT)
    original_read_text = Path.read_text
    failures_remaining = 2

    def transient_pointer_lock(path: Path, *args, **kwargs):
        nonlocal failures_remaining
        if path.name == "latest.json" and failures_remaining == 2:
            failures_remaining -= 1
            raise PermissionError("temporary pointer read contention")
        if path.name == "latest.json" and failures_remaining == 1:
            failures_remaining -= 1
            return "{"
        return original_read_text(path, *args, **kwargs)

    monkeypatch.setattr(Path, "read_text", transient_pointer_lock)

    latest = read_latest_market_state_snapshot(
        tmp_path,
        max_age_seconds=30,
        now=AT + timedelta(seconds=1),
    )

    assert latest["complete"] is True
    assert failures_remaining == 0


def test_reader_keeps_failing_closed_for_persistently_invalid_pointer(tmp_path) -> None:
    (tmp_path / "latest.json").write_text("{", encoding="utf-8")

    with pytest.raises(MarketStateSnapshotError, match="latest_snapshot_pointer_invalid"):
        read_latest_market_state_snapshot(tmp_path, max_age_seconds=30, now=AT)

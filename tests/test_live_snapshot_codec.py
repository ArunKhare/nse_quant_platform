import json
from datetime import UTC, date, datetime
from decimal import Decimal

from nse_quant.data_platform.json_codec import dumps_str_legacy
from nse_quant.ops.live_snapshot import read_live_snapshot, write_live_snapshot


def test_live_snapshot_preserves_legacy_default_str_bytes(tmp_path):
    target = tmp_path / "live_snapshot.json"
    payload = {
        "updated_at": datetime(2026, 12, 12, 14, 0, tzinfo=UTC),
        "session_date": date(2026, 12, 12),
        "decimal_value": Decimal("12.340"),
        "nested": {1: "integer-key"},
    }

    expected = json.dumps(payload, default=str, separators=(",", ":"))
    write_live_snapshot(payload, snapshot_path=target)

    assert target.read_text(encoding="utf-8") == expected


def test_live_snapshot_reads_existing_legacy_json(tmp_path):
    target = tmp_path / "live_snapshot.json"
    target.write_text(
        '{"updated_at":"2026-12-12 14:00:00+00:00","loop_status":"running"}',
        encoding="utf-8",
    )

    assert read_live_snapshot(snapshot_path=target) == {
        "updated_at": "2026-12-12 14:00:00+00:00",
        "loop_status": "running",
    }


def test_live_snapshot_returns_empty_object_for_malformed_json(tmp_path):
    target = tmp_path / "live_snapshot.json"
    target.write_text('{"loop_status":', encoding="utf-8")

    assert read_live_snapshot(snapshot_path=target) == {}


def test_live_snapshot_returns_empty_object_when_missing(tmp_path):
    assert read_live_snapshot(snapshot_path=tmp_path / "missing.json") == {}


def test_legacy_codec_preserves_pretty_default_str_datetime_format():
    payload = {"at": datetime(2026, 12, 12, 14, 0, tzinfo=UTC), "day": date(2026, 12, 12)}
    assert dumps_str_legacy(payload, indent=2) == json.dumps(payload, default=str, indent=2)

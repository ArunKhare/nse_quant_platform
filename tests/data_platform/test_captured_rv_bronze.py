from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform.captured_rv_bronze import (
    Rejected,
    initialize,
    preserve_snapshot_file,
)

REVISION = "d" * 40
SNAPSHOT_ID = "a" * 32
SOURCE_TS = "2026-12-04T10:00:00+00:00"
PUBLISHED_AT = "2026-12-04T10:00:02+00:00"


def _scalar(conn, query: str):
    row = conn.execute(query).fetchone()
    assert row is not None
    return row[0]


def _snapshot(*, spot_rv: float | None = 0.12, option_rv: float | None = 0.01) -> dict[str, object]:
    return {
        "schema_version": "market_state_v1",
        "snapshot_id": SNAPSHOT_ID,
        "run_id": "capture-run-001",
        "source_ts": SOURCE_TS,
        "published_at": PUBLISHED_AT,
        "decision_eligibility_asserted": False,
        "spot": {
            "latest_feature": {
                "rv_1m_30": spot_rv,
                "ts": SOURCE_TS,
                "refreshed_at": SOURCE_TS,
            }
        },
        "option_features": {
            "realized_vol": option_rv,
            "ts": SOURCE_TS,
        },
    }


def _write_snapshot(root: Path, document: dict[str, object]) -> Path:
    snapshots = root / "snapshots"
    snapshots.mkdir(parents=True, exist_ok=True)
    path = snapshots / f"{SNAPSHOT_ID}.json"
    path.write_text(json.dumps(document, separators=(",", ":")), encoding="utf-8")
    return path


def test_captured_rv_preserves_exact_snapshot_and_distinct_measurements(tmp_path: Path) -> None:
    root = tmp_path / "market_state"
    path = _write_snapshot(root, _snapshot())
    raw = path.read_bytes()
    conn = duckdb.connect(":memory:")
    try:
        initialize(conn)
        receipt = preserve_snapshot_file(
            conn,
            source_root=root / "snapshots",
            source_path=path,
            actor_id="migration_test",
            code_revision=REVISION,
        )
        assert receipt["status"] == "RECORDED"
        assert receipt["decision_eligibility_asserted"] is False
        assert receipt["measurement_count"] == 2
        assert receipt["present_measurements"] == 2

        event = conn.execute(
            """
            SELECT payload,payload_hash,payload_format,origin_kind
            FROM bronze.event_variants WHERE capture_event_id=?
            """,
            [receipt["capture_event_id"]],
        ).fetchone()
        assert event is not None
        assert bytes(event[0]) == raw
        assert event[1] == receipt["source_sha256"]
        assert event[2:] == ("market_state_v1", "legacy_snapshot")

        rows = conn.execute(
            """
            SELECT measurement_name,measurement_value,measurement_status,
                   measurement_ts,refreshed_at,method_id,methodology_status,
                   decision_eligibility_asserted
            FROM bronze.captured_rv_measurements
            WHERE snapshot_id=? ORDER BY measurement_name
            """,
            [SNAPSHOT_ID],
        ).fetchall()
        assert len(rows) == 2
        by_name = {row[0]: row for row in rows}
        spot = by_name.get("spot.latest_feature.rv_1m_30")
        option = by_name.get("option_features.realized_vol")
        assert spot is not None and option is not None
        assert spot[1] == pytest.approx(0.12)
        assert option[1] == pytest.approx(0.01)
        assert spot[2] == "PRESENT" and option[2] == "PRESENT"
        assert spot[3] == datetime.fromisoformat(SOURCE_TS)
        assert option[3] == datetime.fromisoformat(SOURCE_TS)
        assert spot[4] == datetime.fromisoformat(SOURCE_TS)
        assert option[4] is None
        assert spot[5].startswith("spot-rv-")
        assert option[5].startswith("option-rv-")
        assert option[6] == "IMPLEMENTATION_IDENTIFIED_SOURCE_REVISION_AND_WINDOW_UNPINNED"
        assert spot[7] is False and option[7] is False
        assert (
            _scalar(
                conn,
                "SELECT count(*) FROM information_schema.tables WHERE table_schema IN ('silver','gold')",
            )
            == 0
        )
    finally:
        conn.close()


def test_captured_rv_exact_retry_is_idempotent(tmp_path: Path) -> None:
    root = tmp_path / "market_state"
    path = _write_snapshot(root, _snapshot())
    conn = duckdb.connect(":memory:")
    try:
        initialize(conn)
        first = preserve_snapshot_file(
            conn,
            source_root=root / "snapshots",
            source_path=path,
            actor_id="migration_test",
            code_revision=REVISION,
        )
        second = preserve_snapshot_file(
            conn,
            source_root=root / "snapshots",
            source_path=path,
            actor_id="migration_test",
            code_revision=REVISION,
        )
        assert first["capture_event_id"] == second["capture_event_id"]
        assert second["status"] == "ALREADY_RECORDED"
        assert _scalar(conn, "SELECT count(*) FROM bronze.event_variants") == 1
        assert _scalar(conn, "SELECT count(*) FROM bronze.captured_rv_measurements") == 2
        assert _scalar(conn, "SELECT count(*) FROM medallion_audit.jobs") == 1
    finally:
        conn.close()


def test_captured_rv_retains_missing_measurement_as_missing_not_zero(tmp_path: Path) -> None:
    root = tmp_path / "market_state"
    path = _write_snapshot(root, _snapshot(spot_rv=None, option_rv=0.0))
    conn = duckdb.connect(":memory:")
    try:
        initialize(conn)
        preserve_snapshot_file(
            conn,
            source_root=root / "snapshots",
            source_path=path,
            actor_id="migration_test",
            code_revision=REVISION,
        )
        rows = conn.execute(
            """
            SELECT measurement_name,measurement_value,measurement_status,methodology_status
            FROM bronze.captured_rv_measurements WHERE snapshot_id=?
            """,
            [SNAPSHOT_ID],
        ).fetchall()
        values = {row[0]: row[1:] for row in rows}
        assert values["spot.latest_feature.rv_1m_30"] == (
            None,
            "MISSING",
            "IMPLEMENTATION_IDENTIFIED_SOURCE_REVISION_UNPINNED",
        )
        assert values["option_features.realized_vol"] == (
            0.0,
            "PRESENT",
            "IMPLEMENTATION_IDENTIFIED_SOURCE_REVISION_AND_WINDOW_UNPINNED",
        )
    finally:
        conn.close()


@pytest.mark.parametrize(
    ("mutate", "reason"),
    [
        (lambda d: d.update(decision_eligibility_asserted=True), "DECISION_ELIGIBILITY"),
        (lambda d: d.update(published_at="2026-12-04T09:59:59+00:00"), "PRECEDES_SOURCE"),
        (
            lambda d: d["spot"]["latest_feature"].update(ts="2026-12-04T10:00:03+00:00"),
            "AFTER_SOURCE",
        ),
        (
            lambda d: d["option_features"].update(realized_vol=float("nan")),
            "NONFINITE_SOURCE_JSON",
        ),
    ],
)
def test_captured_rv_rejects_invalid_source_contract(tmp_path: Path, mutate, reason: str) -> None:
    document = _snapshot()
    mutate(document)
    root = tmp_path / "market_state"
    path = _write_snapshot(root, document)
    conn = duckdb.connect(":memory:")
    try:
        initialize(conn)
        with pytest.raises(Rejected, match=reason):
            preserve_snapshot_file(
                conn,
                source_root=root / "snapshots",
                source_path=path,
                actor_id="migration_test",
                code_revision=REVISION,
            )
        assert _scalar(conn, "SELECT count(*) FROM bronze.event_variants") == 0
    finally:
        conn.close()

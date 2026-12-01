from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from nse_quant.data_platform import medallion_capture_consumer as consumer_module
from nse_quant.data_platform.medallion_capture_consumer import MedallionCaptureConsumer


def test_owner_manages_native_vrp_gold_with_exact_iv30_and_har_pins(
    tmp_path: Path, monkeypatch
) -> None:
    journal_root = tmp_path / "journals"
    journal_root.mkdir()
    root = tmp_path / "medallion"
    consumer = MedallionCaptureConsumer(
        journal_root=journal_root,
        medallion_db=root / "medallion.duckdb",
        manifest_root=root / "manifests" / "capture_ingestion",
        actor="medallion_store_owner",
        code_revision="c" * 40,
        poll_seconds=0.01,
    )
    calls: dict[str, object] = {}

    def publish(conn, **kwargs):
        calls["database_path"] = conn.execute(
            "SELECT path FROM duckdb_databases() WHERE database_name=current_database()"
        ).fetchone()[0]
        calls["readonly"] = conn.execute(
            "SELECT readonly FROM duckdb_databases() WHERE database_name=current_database()"
        ).fetchone()[0]
        calls["kwargs"] = kwargs
        return {
            "status": "PUBLISHED",
            "build_id": "a" * 64,
            "payload_sha256": "b" * 64,
            "gate_passed": False,
            "decision_eligibility_asserted": False,
        }

    monkeypatch.setattr(consumer_module, "publish_vrp_gold", publish)
    as_of = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    result = consumer.build_and_publish_native_vrp(
        underlying="NIFTY",
        iv30_observation_id="c" * 64,
        iv30_surface_sha256="d" * 64,
        har_rv_build_id="e" * 64,
        as_of=as_of,
        configured_minimum_vrp=0.0,
    )

    assert Path(str(calls["database_path"])).resolve() == consumer.medallion_db
    assert calls["readonly"] is False
    kwargs = calls["kwargs"]
    assert isinstance(kwargs, dict)
    assert kwargs["underlying"] == "NIFTY"
    assert kwargs["iv30_observation_id"] == "c" * 64
    assert kwargs["iv30_surface_sha256"] == "d" * 64
    assert kwargs["har_rv_build_id"] == "e" * 64
    assert kwargs["as_of"] == as_of
    assert result["owner_managed"] is True
    assert result["decision_eligibility_asserted"] is False

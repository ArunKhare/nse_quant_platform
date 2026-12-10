from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from scripts.migration import inventory_medallion_sources as inventory


def test_option_stream_silver_and_gold_resolve_to_unified_owner_db(monkeypatch) -> None:
    medallion_root = Path("data/medallion")
    bronze_root = medallion_root / "bronze"
    silver_root = medallion_root / "silver"
    gold_root = medallion_root / "gold"
    owner_db = medallion_root / "medallion.duckdb"
    settings = SimpleNamespace(
        storage=SimpleNamespace(db_path=Path("data/nse_quant.duckdb")),
        medallion=SimpleNamespace(
            root_path=medallion_root,
            bronze=SimpleNamespace(root_path=bronze_root),
            silver=SimpleNamespace(root_path=silver_root),
            gold=SimpleNamespace(root_path=gold_root),
        ),
    )

    monkeypatch.setattr(inventory, "get_settings", lambda: settings)
    monkeypatch.setattr(
        inventory.NativeIV30StorePaths,
        "from_settings",
        lambda _settings: None,
    )
    monkeypatch.setattr(
        inventory,
        "option_stream_bronze_path",
        lambda _settings: bronze_root / "option_stream" / "option_stream_bronze.duckdb",
    )
    monkeypatch.setattr(
        inventory,
        "operational_store_path",
        lambda store: Path("data/operational") / f"{store.value}.duckdb",
    )

    configured = dict(inventory.configured_database_specs())

    assert configured["option_stream_silver"] == owner_db
    assert configured["option_stream_gold"] == owner_db
    assert configured["black76_gold"] == owner_db
    assert configured["reference_data"] == owner_db
    assert configured["reference_data_silver_sidecar"] == (
        silver_root / "reference_data.duckdb"
    )
    assert configured["native_iv30_silver"] == owner_db
    assert configured["native_iv30_silver_sidecar"] == (
        silver_root / "native_iv30" / "surface_silver.duckdb"
    )
    assert configured["option_stream_gold"] != (
        gold_root / "option_stream" / "option_stream_gold.duckdb"
    )

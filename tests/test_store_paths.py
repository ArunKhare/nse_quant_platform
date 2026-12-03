from pathlib import Path

import pytest

from nse_quant.core.settings import load_settings
from nse_quant.persistence.store_factory import (
    open_decisions_store,
    open_market_data_store,
    open_paper_orders_store,
)
from nse_quant.persistence.store_paths import (
    OperationalStore,
    decisions_store_path,
    market_data_store_path,
    operational_store_path,
    paper_orders_store_path,
)


def test_store_paths_are_separate(tmp_path: Path) -> None:
    base = tmp_path / "legacy.duckdb"

    market = market_data_store_path(base_path=base)
    decisions = decisions_store_path(base_path=base)
    orders = paper_orders_store_path(base_path=base)

    assert market != decisions
    assert decisions != orders
    assert market != orders

    assert market.parent == base.parent / "operational"
    assert market.name == "market_data.duckdb"
    assert decisions.name == "decisions.duckdb"
    assert orders.name == "paper_orders.duckdb"


def test_named_store_path_resolution(tmp_path: Path) -> None:
    base = tmp_path / "legacy.duckdb"

    assert operational_store_path(OperationalStore.MARKET_DATA, base_path=base) == (
        base.parent / "operational" / "market_data.duckdb"
    )


def test_trading_data_root_controls_operational_store_paths(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = tmp_path / "runtime-data"
    monkeypatch.setenv("TRADING_DATA_ROOT", str(root))

    assert market_data_store_path() == root / "operational" / "market_data.duckdb"
    assert decisions_store_path() == root / "operational" / "decisions.duckdb"
    assert paper_orders_store_path() == root / "operational" / "paper_orders.duckdb"


def test_explicit_base_path_overrides_trading_data_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("TRADING_DATA_ROOT", str(tmp_path / "environment-root"))
    explicit = tmp_path / "isolated-test" / "legacy.duckdb"

    assert market_data_store_path(base_path=explicit) == (
        explicit.parent / "operational" / "market_data.duckdb"
    )


def test_store_factory_creates_separate_databases(tmp_path: Path) -> None:
    base = tmp_path / "legacy.duckdb"

    market = open_market_data_store(base_path=base)
    decisions = open_decisions_store(base_path=base)
    orders = open_paper_orders_store(base_path=base)

    try:
        assert market.path != decisions.path
        assert decisions.path != orders.path
        assert market.path.exists()
        assert decisions.path.exists()
        assert orders.path.exists()
    finally:
        market.close()
        decisions.close()
        orders.close()


def test_read_only_market_store_factory(tmp_path: Path) -> None:
    base = tmp_path / "legacy.duckdb"

    writer = open_market_data_store(base_path=base)
    try:
        pass
    finally:
        writer.close()

    reader = open_market_data_store(read_only=True, base_path=base)
    try:
        assert reader.conn is not None
    finally:
        reader.close()


def test_market_store_require_existing_does_not_create_absent_database(tmp_path: Path) -> None:
    base = tmp_path / "legacy.duckdb"
    market_path = market_data_store_path(base_path=base)

    with pytest.raises(FileNotFoundError, match="refusing to create it"):
        open_market_data_store(require_existing=True, base_path=base)

    assert not market_path.exists()
    assert not market_path.parent.exists()


def test_trading_data_root_rebases_storage_and_medallion_paths(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    root = tmp_path / "cloud-data"
    config = tmp_path / "settings.yaml"
    config.write_text(
        "storage:\n  db_path: legacy/custom.duckdb\n  parquet_dir: legacy/parquet\n"
        "medallion:\n  root_path: legacy/medallion\n"
        "  bronze:\n    root_path: legacy/bronze\n"
        "  silver:\n    root_path: legacy/silver\n"
        "  gold:\n    root_path: legacy/gold\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("TRADING_DATA_ROOT", str(root))

    settings = load_settings(config)

    assert settings.storage.db_path == Path("legacy/custom.duckdb")
    assert settings.storage.parquet_dir == root / "parquet"
    assert settings.medallion.root_path == root / "medallion"
    assert settings.medallion.bronze.root_path == root / "medallion" / "bronze"
    assert settings.medallion.silver.root_path == root / "medallion" / "silver"
    assert settings.medallion.gold.root_path == root / "medallion" / "gold"


def test_settings_keep_yaml_paths_without_trading_data_root(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("TRADING_DATA_ROOT", raising=False)
    config = tmp_path / "settings.yaml"
    config.write_text(
        "storage:\n  db_path: custom/state.duckdb\n  parquet_dir: custom/parquet\n",
        encoding="utf-8",
    )

    settings = load_settings(config)

    assert settings.storage.db_path == Path("custom/state.duckdb")
    assert settings.storage.parquet_dir == Path("custom/parquet")

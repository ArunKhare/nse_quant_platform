"""Owner lifecycle tests for the native IV30 evidence stores."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest

from nse_quant.data_platform.native_iv30_store import (
    NativeIV30StoreOwner,
    configured_native_iv30_provider,
)
from nse_quant.data_platform.native_surface_iv30_provider import NativeSurfaceIV30Provider

REVISION = "a" * 40


def _settings(root: Path) -> SimpleNamespace:
    return SimpleNamespace(
        medallion=SimpleNamespace(
            enabled=True,
            bronze=SimpleNamespace(enabled=True, root_path=root / "bronze"),
            silver=SimpleNamespace(enabled=True, root_path=root / "silver"),
        )
    )


def test_native_iv30_owner_initializes_distinct_restart_safe_stores(tmp_path: Path) -> None:
    owner = NativeIV30StoreOwner(_settings(tmp_path))
    paths = owner.initialize(actor_id="native-iv30-test", code_revision=REVISION)

    assert paths.bronze != paths.silver
    assert paths.bronze.is_file()
    assert paths.silver.is_file()

    with owner.bronze_reader() as bronze:
        assert bronze.execute("SELECT version FROM bronze.schema_versions").fetchall() == [(1,)]
        assert bronze.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_schema='silver'"
        ).fetchone() == (0,)

    with owner.silver_reader() as silver:
        assert silver.execute(
            "SELECT count(*) FROM information_schema.tables "
            "WHERE table_schema='silver' AND table_name='s2_surface_variants'"
        ).fetchone() == (1,)
        assert silver.execute(
            "SELECT count(*) FROM information_schema.tables WHERE table_schema='bronze'"
        ).fetchone() == (0,)

    # A fresh owner models process restart: no in-memory connection is reused.
    restarted = NativeIV30StoreOwner(_settings(tmp_path))
    with restarted.bronze_reader() as bronze:
        assert bronze.execute("SELECT version FROM bronze.schema_versions").fetchall() == [(1,)]
    with restarted.silver_reader() as silver:
        assert silver.execute("SELECT count(*) FROM silver.s2_surface_variants").fetchone() == (0,)


def test_native_iv30_owner_readers_are_read_only(tmp_path: Path) -> None:
    owner = NativeIV30StoreOwner(_settings(tmp_path))
    owner.initialize(actor_id="native-iv30-test", code_revision=REVISION)

    with owner.bronze_reader() as bronze:
        assert bronze.execute(
            "SELECT readonly FROM duckdb_databases() WHERE database_name=current_database()"
        ).fetchall() == [(True,)]

    with owner.silver_reader() as silver:
        assert silver.execute(
            "SELECT readonly FROM duckdb_databases() WHERE database_name=current_database()"
        ).fetchall() == [(True,)]


def test_native_iv30_owner_does_not_create_missing_store_for_reader(tmp_path: Path) -> None:
    owner = NativeIV30StoreOwner(_settings(tmp_path))
    with pytest.raises(duckdb.IOException), owner.bronze_reader():
        pass
    assert not owner.paths.bronze.exists()


@pytest.mark.parametrize(
    ("medallion_enabled", "bronze_enabled", "silver_enabled"),
    [(False, True, True), (True, False, True), (True, True, False)],
)
def test_native_iv30_owner_requires_enabled_medallion_layers(
    tmp_path: Path,
    medallion_enabled: bool,
    bronze_enabled: bool,
    silver_enabled: bool,
) -> None:
    settings = SimpleNamespace(
        medallion=SimpleNamespace(
            enabled=medallion_enabled,
            bronze=SimpleNamespace(enabled=bronze_enabled, root_path=tmp_path / "bronze"),
            silver=SimpleNamespace(enabled=silver_enabled, root_path=tmp_path / "silver"),
        )
    )
    with pytest.raises(ValueError, match="MUST_BE_ENABLED"):
        NativeIV30StoreOwner(settings)


def test_configured_provider_requires_an_exact_pin_pair(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    settings.native_iv30 = SimpleNamespace(observation_id=None, expected_sha256=None)
    assert configured_native_iv30_provider(settings) is None

    settings.native_iv30 = SimpleNamespace(
        observation_id="a" * 64,
        expected_sha256="b" * 64,
    )
    provider = configured_native_iv30_provider(settings)
    assert isinstance(provider, NativeSurfaceIV30Provider)
    assert not (tmp_path / "bronze" / "native_iv30" / "option_chain_bronze.duckdb").exists()
    assert not (tmp_path / "silver" / "native_iv30" / "surface_silver.duckdb").exists()

    settings.native_iv30 = SimpleNamespace(
        observation_id="a" * 64,
        expected_sha256=None,
    )
    with pytest.raises(ValueError, match="NATIVE_IV30_COMPLETE_CONFIGURED_PIN_REQUIRED"):
        configured_native_iv30_provider(settings)

"""Owned file-backed stores for the native option-surface IV30 path.

DuckDB connections are created and closed by this owner. Bronze and Silver
remain separate databases; writers are serialized per store in this process.
DuckDB's file lock remains the cross-process single-writer guard.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from threading import Lock
from typing import Any

import duckdb

from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEventStore
from nse_quant.data_platform.native_surface_iv30_provider import NativeSurfaceIV30Provider
from nse_quant.data_platform.native_surface_recording import initialize as initialize_surface


@dataclass(frozen=True)
class NativeIV30StorePaths:
    """Resolved, non-overlapping database paths for native IV30 evidence."""

    bronze: Path
    silver: Path

    @classmethod
    def from_settings(cls, settings: Any) -> NativeIV30StorePaths:
        medallion = getattr(settings, "medallion", None)
        if medallion is None or medallion.enabled is not True:
            raise ValueError("MEDALLION_STORAGE_MUST_BE_ENABLED")
        bronze_settings = medallion.bronze
        silver_settings = medallion.silver
        if bronze_settings.enabled is not True or silver_settings.enabled is not True:
            raise ValueError("NATIVE_IV30_BRONZE_AND_SILVER_MUST_BE_ENABLED")

        bronze_root = Path(bronze_settings.root_path).expanduser().resolve()
        silver_root = Path(silver_settings.root_path).expanduser().resolve()
        bronze = (bronze_root / "native_iv30" / "option_chain_bronze.duckdb").resolve()
        silver = (silver_root / "native_iv30" / "surface_silver.duckdb").resolve()
        if bronze == silver:
            raise ValueError("NATIVE_IV30_STORES_MUST_BE_SEPARATE")
        return cls(bronze=bronze, silver=silver)


class NativeIV30StoreOwner:
    """Single-process owner for the native IV30 Bronze and Silver databases.

    Call initialize explicitly during controlled startup. Writer and reader
    contexts own their DuckDB connection lifetime. A reader never initializes
    or creates a missing database. Do not share these connections with another
    owner or wrap them in an ambient transaction.
    """

    def __init__(self, settings: Any) -> None:
        self.paths = NativeIV30StorePaths.from_settings(settings)
        self._pid = os.getpid()
        self._bronze_lock = Lock()
        self._silver_lock = Lock()

    def _assert_process(self) -> None:
        if os.getpid() != self._pid:
            raise RuntimeError("NATIVE_IV30_STORE_OWNER_PROCESS_MISMATCH")

    @staticmethod
    def _validate_database_path(path: Path) -> None:
        if path.exists() and not path.is_file():
            raise ValueError("NATIVE_IV30_DATABASE_PATH_IS_NOT_A_FILE")

    @contextmanager
    def _connection(self, path: Path, lock: Lock, *, read_only: bool) -> Iterator[duckdb.DuckDBPyConnection]:
        self._assert_process()
        self._validate_database_path(path)
        lock.acquire()
        connection: duckdb.DuckDBPyConnection | None = None
        try:
            if not read_only:
                path.parent.mkdir(parents=True, exist_ok=True)
            connection = duckdb.connect(str(path), read_only=read_only)
            yield connection
        finally:
            try:
                if connection is not None:
                    connection.close()
            finally:
                lock.release()

    @contextmanager
    def bronze_writer(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Open the exclusive Bronze writer connection."""
        with self._connection(self.paths.bronze, self._bronze_lock, read_only=False) as conn:
            yield conn

    @contextmanager
    def silver_writer(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Open the exclusive Silver writer connection."""
        with self._connection(self.paths.silver, self._silver_lock, read_only=False) as conn:
            yield conn

    @contextmanager
    def bronze_reader(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Open a read-only Bronze connection; missing files remain missing."""
        with self._connection(self.paths.bronze, self._bronze_lock, read_only=True) as conn:
            yield conn

    @contextmanager
    def silver_reader(self) -> Iterator[duckdb.DuckDBPyConnection]:
        """Open a read-only Silver connection; missing files remain missing."""
        with self._connection(self.paths.silver, self._silver_lock, read_only=True) as conn:
            yield conn

    def initialize(self, *, actor_id: str, code_revision: str) -> NativeIV30StorePaths:
        """Idempotently initialize both dedicated stores; never migrate unknown schemas."""
        self._assert_process()
        self.paths.bronze.parent.mkdir(parents=True, exist_ok=True)
        self.paths.silver.parent.mkdir(parents=True, exist_ok=True)
        with self.bronze_writer() as bronze:
            AuditLedger(bronze).initialize()
            BronzeEventStore(bronze).initialize()
        with self.silver_writer() as silver:
            initialize_surface(silver, actor_id=actor_id, code_revision=code_revision)
        return self.paths

    def provider(self, *, observation_id: str, expected_sha256: str) -> NativeSurfaceIV30Provider:
        """Build an exact-pin provider using this owner's read-only factories."""
        return NativeSurfaceIV30Provider(
            bronze_reader=self.bronze_reader,
            silver_reader=self.silver_reader,
            observation_id=observation_id,
            expected_sha256=expected_sha256,
        )


def configured_native_iv30_provider(settings: Any) -> NativeSurfaceIV30Provider | None:
    """Build the exact-pin read-only provider; no configured pin means unavailable.

    The provider retains the owner through its bound connection factories.
    It never initializes stores or discovers a latest recording.
    """
    configured = getattr(settings, "native_iv30", None)
    observation_id = getattr(configured, "observation_id", None)
    expected_sha256 = getattr(configured, "expected_sha256", None)
    if observation_id is None and expected_sha256 is None:
        return None
    if not isinstance(observation_id, str) or not isinstance(expected_sha256, str):
        raise ValueError("NATIVE_IV30_COMPLETE_CONFIGURED_PIN_REQUIRED")
    owner = NativeIV30StoreOwner(settings)
    return owner.provider(
        observation_id=observation_id,
        expected_sha256=expected_sha256,
    )



def configured_medallion_native_iv30_provider(settings: Any) -> NativeSurfaceIV30Provider | None:
    """Create an exact-pin read-only provider over unified medallion.duckdb.

    The MedallionCaptureConsumer remains the only writer; this factory never
    initializes the database or discovers a latest recording.
    """
    configured = getattr(settings, "native_iv30", None)
    observation_id = getattr(configured, "observation_id", None)
    expected_sha256 = getattr(configured, "expected_sha256", None)
    if observation_id is None and expected_sha256 is None:
        return None
    if not isinstance(observation_id, str) or not isinstance(expected_sha256, str):
        raise ValueError("NATIVE_IV30_COMPLETE_CONFIGURED_PIN_REQUIRED")
    medallion = getattr(settings, "medallion", None)
    if medallion is None or medallion.enabled is not True:
        raise ValueError("MEDALLION_STORAGE_MUST_BE_ENABLED")
    path = (Path(medallion.root_path).expanduser().resolve() / "medallion.duckdb").resolve()

    @contextmanager
    def reader() -> Iterator[duckdb.DuckDBPyConnection]:
        if not path.is_file():
            raise FileNotFoundError("MEDALLION_DATABASE_NOT_INITIALIZED")
        with duckdb.connect(str(path), read_only=True) as conn:
            yield conn

    return NativeSurfaceIV30Provider(
        medallion_reader=reader,
        observation_id=observation_id,
        expected_sha256=expected_sha256,
    )

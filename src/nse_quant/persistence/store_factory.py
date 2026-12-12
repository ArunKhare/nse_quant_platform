"""Factory for process-owned DuckDB stores.

Use this factory instead of constructing DuckDBStore directly in entry-point
scripts. It makes the writer/reader ownership boundary explicit.

Rules:
- kite_stream owns MARKET_DATA.
- paper_loop owns DECISIONS and PAPER_ORDERS.
- Readers of a store they do not own must use read_only=True.
"""

from __future__ import annotations

from pathlib import Path

from nse_quant.core.settings import get_settings
from nse_quant.persistence.duckdb_store import DuckDBStore
from nse_quant.persistence.operational_schema import StoreSchemaRole
from nse_quant.persistence.store_paths import (
    OperationalStore,
    decisions_store_path,
    market_data_store_path,
    operational_store_path,
    paper_orders_store_path,
)


def open_market_data_store(
    *,
    read_only: bool = False,
    require_existing: bool = False,
    base_path: Path | None = None,
) -> DuckDBStore:
    """Open the transitional market-data store.

    `require_existing=True` prevents an owner from silently creating this
    transitional database when it is absent. It is intended for the Kite
    compatibility path while capture-only migration is incomplete.
    """
    path = market_data_store_path(base_path=base_path)
    if require_existing and not path.is_file():
        raise FileNotFoundError(
            f"Transitional market-data store is absent; refusing to create it: {path}"
        )
    return DuckDBStore(
        path=path,
        read_only=read_only,
        schema_role=StoreSchemaRole.MARKET_DATA,
        memory_limit=get_settings().medallion.resources.live.market_data_memory_limit,
    )


def open_decisions_store(*, read_only: bool = False, base_path: Path | None = None) -> DuckDBStore:
    """Open the decision-store owned by paper_loop."""
    return DuckDBStore(
        path=decisions_store_path(base_path=base_path),
        read_only=read_only,
        schema_role=StoreSchemaRole.DECISIONS,
    )


def open_paper_orders_store(*, read_only: bool = False, base_path: Path | None = None) -> DuckDBStore:
    """Open the paper-order store owned by paper_loop."""
    return DuckDBStore(
        path=paper_orders_store_path(base_path=base_path),
        read_only=read_only,
        schema_role=StoreSchemaRole.PAPER_ORDERS,
    )


def open_operational_store(
    store: OperationalStore,
    *,
    read_only: bool = False,
    base_path: Path | None = None,
) -> DuckDBStore:
    """Open a named operational store using the canonical ownership contract."""
    roles = {
        OperationalStore.MARKET_DATA: StoreSchemaRole.MARKET_DATA,
        OperationalStore.DECISIONS: StoreSchemaRole.DECISIONS,
        OperationalStore.PAPER_ORDERS: StoreSchemaRole.PAPER_ORDERS,
    }
    return DuckDBStore(
        path=operational_store_path(store, base_path=base_path),
        read_only=read_only,
        schema_role=roles[store],
    )

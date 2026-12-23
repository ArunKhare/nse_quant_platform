"""Operational DuckDB store-path ownership contract.

The platform separates independent write domains so that kite_stream and
paper_loop can run concurrently in separate terminals.

- market_data.duckdb: written by kite_stream
- decisions.duckdb: written by paper_loop
- paper_orders.duckdb: written by paper_loop

Readers must open a store they do not own in read-only mode. All operational
stores are rooted beneath TRADING_DATA_ROOT when it is configured.
"""

from __future__ import annotations

import os
from enum import StrEnum
from pathlib import Path

from nse_quant.core.settings import get_settings


class OperationalStore(StrEnum):
    """Named operational DuckDB stores."""

    MARKET_DATA = "market_data"
    DECISIONS = "decisions"
    PAPER_ORDERS = "paper_orders"


def operational_store_path(store: OperationalStore, *, base_path: Path | None = None) -> Path:
    """Resolve a named operational store beneath the configured data root.

    An explicit base_path is a test/migration override and takes
    precedence over the process environment. Otherwise TRADING_DATA_ROOT
    is authoritative. The legacy configured database parent remains the
    compatibility fallback until all callers use named stores.
    """
    if base_path is not None:
        data_root = Path(base_path).expanduser().parent
    else:
        configured_root = (os.environ.get("TRADING_DATA_ROOT") or "").strip()
        if configured_root:
            data_root = Path(configured_root).expanduser()
        else:
            data_root = Path(get_settings().storage.db_path).expanduser().parent

    return data_root / "operational" / f"{store.value}.duckdb"


def market_data_store_path(*, base_path: Path | None = None) -> Path:
    return operational_store_path(OperationalStore.MARKET_DATA, base_path=base_path)


def decisions_store_path(*, base_path: Path | None = None) -> Path:
    return operational_store_path(OperationalStore.DECISIONS, base_path=base_path)


def paper_orders_store_path(*, base_path: Path | None = None) -> Path:
    return operational_store_path(OperationalStore.PAPER_ORDERS, base_path=base_path)

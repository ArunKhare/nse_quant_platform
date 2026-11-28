"""Contract tests for isolated operational DuckDB schemas."""

from __future__ import annotations

import duckdb
import pytest

from nse_quant.persistence.operational_schema import StoreSchemaRole
from nse_quant.persistence.store_factory import (
    open_decisions_store,
    open_market_data_store,
    open_operational_store,
    open_paper_orders_store,
)
from nse_quant.persistence.store_paths import OperationalStore


def _tables(store) -> set[str]:
    rows = store.conn.execute(
        """
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'main'
          AND table_type = 'BASE TABLE'
        """
    ).fetchall()
    return {str(row[0]) for row in rows}


@pytest.mark.parametrize(
    ("opener", "expected"),
    [
        (
            open_market_data_store,
            {
                "option_stream",
                "underlying_iv_observations",
                "feature_snapshots",
                "spot_candles",
                "spot_features",
                "market_regimes",
                "daily_iv_regime",
                "regime_policies",
                "daily_rv_observations",
                "option_chain_snapshots",
            },
        ),
        (
            open_decisions_store,
            {"decisions", "gate_results", "risk_decisions", "decision_evidence", "evidence_snapshots"},
        ),
        (
            open_paper_orders_store,
            {"orders", "positions", "strategy_positions", "exit_events", "post_trade_reviews"},
        ),
    ],
)
def test_operational_factory_initializes_only_owned_tables(tmp_path, opener, expected):
    store = opener(base_path=tmp_path / "legacy.duckdb")
    try:
        assert _tables(store) == expected
    finally:
        store.close()


@pytest.mark.parametrize(
    ("role", "expected"),
    [
        (
            OperationalStore.MARKET_DATA,
            {
                "option_stream",
                "underlying_iv_observations",
                "feature_snapshots",
                "spot_candles",
                "spot_features",
                "market_regimes",
                "daily_iv_regime",
                "regime_policies",
                "daily_rv_observations",
                "option_chain_snapshots",
            },
        ),
        (
            OperationalStore.DECISIONS,
            {"decisions", "gate_results", "risk_decisions", "decision_evidence", "evidence_snapshots"},
        ),
        (
            OperationalStore.PAPER_ORDERS,
            {"orders", "positions", "strategy_positions", "exit_events", "post_trade_reviews"},
        ),
    ],
)
def test_named_factory_uses_the_matching_schema_role(tmp_path, role, expected):
    store = open_operational_store(role, base_path=tmp_path / "legacy.duckdb")
    try:
        assert store.schema_role is StoreSchemaRole(role.value)
        assert _tables(store) == expected
    finally:
        store.close()


def test_read_only_open_does_not_initialize_or_mutate_schema(tmp_path):
    path = tmp_path / "operational" / "market_data.duckdb"
    path.parent.mkdir(parents=True)
    with duckdb.connect(str(path)):
        pass

    store = open_market_data_store(read_only=True, base_path=tmp_path / "legacy.duckdb")
    try:
        assert _tables(store) == set()
    finally:
        store.close()


def test_legacy_constructor_retains_monolithic_compatibility(tmp_path):
    from nse_quant.persistence.duckdb_store import DuckDBStore

    store = DuckDBStore(tmp_path / "legacy.duckdb")
    try:
        tables = _tables(store)
        assert {"option_stream", "decisions", "orders", "positions", "market_events"} <= tables
        assert store.schema_role is StoreSchemaRole.LEGACY
    finally:
        store.close()

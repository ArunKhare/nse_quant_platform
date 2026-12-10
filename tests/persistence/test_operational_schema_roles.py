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
    rows = store.conn.execute("""
        SELECT table_name
        FROM information_schema.tables
        WHERE table_schema = 'main'
          AND table_type = 'BASE TABLE'
        """).fetchall()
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
            {
                "decisions",
                "gate_results",
                "risk_decisions",
                "decision_evidence",
                "evidence_snapshots",
                "decision_context_inbox",
            },
        ),
        (
            open_paper_orders_store,
            {
                "orders",
                "positions",
                "strategy_positions",
                "exit_events",
                "post_trade_reviews",
            },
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
            {
                "decisions",
                "gate_results",
                "risk_decisions",
                "decision_evidence",
                "evidence_snapshots",
                "decision_context_inbox",
            },
        ),
        (
            OperationalStore.PAPER_ORDERS,
            {
                "orders",
                "positions",
                "strategy_positions",
                "exit_events",
                "post_trade_reviews",
            },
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
        assert {
            "option_stream",
            "decisions",
            "orders",
            "positions",
            "market_events",
        } <= tables
        assert store.schema_role is StoreSchemaRole.LEGACY
    finally:
        store.close()


def test_market_data_schema_migrates_legacy_columns_without_losing_rows(tmp_path):
    path = tmp_path / "operational" / "market_data.duckdb"
    path.parent.mkdir(parents=True)
    with duckdb.connect(str(path)) as conn:
        conn.execute("""
            CREATE TABLE market_regimes (
                symbol VARCHAR, ts TIMESTAMPTZ, trend_regime VARCHAR,
                volatility_regime VARCHAR, iv_regime VARCHAR, regime VARCHAR,
                features JSON, PRIMARY KEY (symbol, ts)
            )
            """)
        conn.execute("""
            INSERT INTO market_regimes VALUES (
                'NIFTY', TIMESTAMPTZ '2026-10-01 10:00:00+00',
                'BULL', 'NORMAL', 'NORMAL', 'BULL|NORMAL', '{}'
            )
            """)
        conn.execute("""
            CREATE TABLE regime_policies (
                policy_id VARCHAR PRIMARY KEY, symbol VARCHAR,
                train_start DATE, train_end DATE, test_start DATE, test_end DATE,
                allowed_regimes JSON, regime_metrics JSON, selection_status VARCHAR,
                created_at TIMESTAMPTZ
            )
            """)
        conn.execute("""
            INSERT INTO regime_policies VALUES (
                'legacy-policy', 'NIFTY', DATE '2026-01-01', DATE '2026-06-30',
                DATE '2026-07-01', DATE '2026-12-31', '["BULL|NORMAL"]', '{}', 'READY',
                TIMESTAMPTZ '2026-10-01 10:00:00+00'
            )
            """)

    store = open_market_data_store(base_path=tmp_path / "legacy.duckdb")
    try:
        regime_columns = {row[1] for row in store.conn.execute("PRAGMA table_info('market_regimes')").fetchall()}
        policy_columns = {row[1] for row in store.conn.execute("PRAGMA table_info('regime_policies')").fetchall()}
        assert "regime_vocabulary" in regime_columns
        assert {"risk_limits", "regime_vocabulary"} <= policy_columns
        assert (
            store.conn.execute("SELECT regime FROM market_regimes WHERE symbol='NIFTY'").fetchone()[0] == "BULL|NORMAL"
        )
        assert (
            store.conn.execute("SELECT regime_vocabulary FROM market_regimes WHERE symbol='NIFTY'").fetchone()[0]
            == "legacy_daily_v0"
        )
        assert (
            store.conn.execute(
                "SELECT regime_vocabulary FROM regime_policies WHERE policy_id='legacy-policy'"
            ).fetchone()[0]
            == "legacy_daily_v0"
        )
    finally:
        store.close()


def test_operational_schema_initialization_is_idempotent(tmp_path):
    for _ in range(2):
        store = open_decisions_store(base_path=tmp_path / "legacy.duckdb")
        try:
            assert _tables(store) == {
                "decisions",
                "gate_results",
                "risk_decisions",
                "decision_evidence",
                "evidence_snapshots",
                "decision_context_inbox",
            }
        finally:
            store.close()

"""Role-scoped schemas for the three operational DuckDB stores.

The legacy DuckDBStore schema remains available for explicitly unmigrated
callers. Operational factories select exactly one role from this module.
"""

from __future__ import annotations

from enum import StrEnum
from typing import Any


class StoreSchemaRole(StrEnum):
    MARKET_DATA = "market_data"
    DECISIONS = "decisions"
    PAPER_ORDERS = "paper_orders"
    LEGACY = "legacy"


MARKET_DATA_DDL = (
    """
    CREATE TABLE IF NOT EXISTS option_stream (
        run_id VARCHAR, ts TIMESTAMPTZ, underlying VARCHAR, expiry DATE,
        strike DOUBLE, option_type VARCHAR, tradingsymbol VARCHAR,
        instrument_token BIGINT, lot_size INTEGER, spot DOUBLE, ltp DOUBLE,
        bid DOUBLE, ask DOUBLE, volume BIGINT, oi BIGINT, iv DOUBLE,
        delta DOUBLE, gamma DOUBLE, vega DOUBLE, theta DOUBLE,
        quote_status VARCHAR, payload_json JSON,
        PRIMARY KEY (run_id, ts, instrument_token)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS underlying_iv_observations (
        ts TIMESTAMPTZ NOT NULL, underlying VARCHAR NOT NULL, expiry DATE NOT NULL,
        iv DOUBLE NOT NULL, spot DOUBLE, source VARCHAR NOT NULL,
        PRIMARY KEY (ts, underlying, expiry)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS feature_snapshots (
        feature_id VARCHAR PRIMARY KEY, ts TIMESTAMPTZ, run_id VARCHAR,
        underlying VARCHAR, expiry DATE, spot DOUBLE, atm_iv DOUBLE,
        iv_rank DOUBLE, iv_percentile DOUBLE, realized_vol DOUBLE,
        iv_rv_spread DOUBLE, pcr DOUBLE, total_call_oi BIGINT,
        total_put_oi BIGINT, max_pain DOUBLE, liquidity_score DOUBLE,
        regime VARCHAR, short_momentum DOUBLE, straddle_price DOUBLE,
        expected_move_pct DOUBLE, expected_move_points DOUBLE, diagnostics JSON
    )
    """,
    "ALTER TABLE feature_snapshots ADD COLUMN IF NOT EXISTS intraday_shape VARCHAR",
    """
    CREATE TABLE IF NOT EXISTS spot_candles (
        instrument_token BIGINT, symbol VARCHAR, interval VARCHAR, ts TIMESTAMPTZ,
        open DOUBLE, high DOUBLE, low DOUBLE, close DOUBLE, volume BIGINT, oi BIGINT,
        PRIMARY KEY (instrument_token, interval, ts)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS spot_features (
        symbol VARCHAR, ts TIMESTAMPTZ, close DOUBLE, return_1m DOUBLE,
        rv_1m_30 DOUBLE, atr_1m_14 DOUBLE, vwap_1m DOUBLE,
        vwap_distance_1m DOUBLE, volume_zscore_1m_30 DOUBLE,
        trend_15m DOUBLE, atr_15m_14 DOUBLE, range_position_15m DOUBLE,
        trend_60m DOUBLE, atr_60m_14 DOUBLE, range_position_60m DOUBLE,
        refreshed_at TIMESTAMPTZ,
        PRIMARY KEY (symbol, ts)
    )
    """,
    "ALTER TABLE spot_features ADD COLUMN IF NOT EXISTS refreshed_at TIMESTAMPTZ",
    """
    CREATE INDEX IF NOT EXISTS idx_spot_features_symbol_ts
    ON spot_features (symbol, ts)
    """,
    """
    CREATE TABLE IF NOT EXISTS market_regimes (
        symbol VARCHAR, ts TIMESTAMPTZ, trend_regime VARCHAR,
        volatility_regime VARCHAR, iv_regime VARCHAR, regime VARCHAR,
        features JSON, regime_vocabulary VARCHAR,
        PRIMARY KEY (symbol, ts)
    )
    """,
    "ALTER TABLE market_regimes ADD COLUMN IF NOT EXISTS regime_vocabulary VARCHAR",
    """
    UPDATE market_regimes
    SET regime_vocabulary = CASE
        WHEN json_extract_string(features, '$.iv_level') IS NOT NULL THEN 'iv_daily_v0'
        ELSE 'legacy_daily_v0'
    END
    WHERE regime_vocabulary IS NULL
    """,
    """
    CREATE TABLE IF NOT EXISTS daily_iv_regime (
        symbol VARCHAR NOT NULL, trade_date DATE NOT NULL, iv_level VARCHAR NOT NULL,
        iv_term_regime VARCHAR NOT NULL, iv_skew_regime VARCHAR NOT NULL,
        iv_regime VARCHAR NOT NULL, metrics JSON, regime_vocabulary VARCHAR NOT NULL,
        PRIMARY KEY (symbol, trade_date)
    )
    """,
    """
    INSERT OR IGNORE INTO daily_iv_regime
        (symbol, trade_date, iv_level, iv_term_regime, iv_skew_regime,
         iv_regime, metrics, regime_vocabulary)
    SELECT symbol, CAST(ts AS DATE),
           json_extract_string(features, '$.iv_level'),
           json_extract_string(features, '$.iv_term_regime'),
           json_extract_string(features, '$.iv_skew_regime'),
           iv_regime, features, 'iv_daily_v0'
    FROM market_regimes
    WHERE regime_vocabulary = 'iv_daily_v0'
      AND json_extract_string(features, '$.iv_level') IS NOT NULL
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_market_regimes_symbol_ts
    ON market_regimes (symbol, ts)
    """,
    """
    CREATE TABLE IF NOT EXISTS regime_policies (
        policy_id VARCHAR PRIMARY KEY, symbol VARCHAR, train_start DATE,
        train_end DATE, test_start DATE, test_end DATE, allowed_regimes JSON,
        regime_metrics JSON, selection_status VARCHAR, risk_limits JSON,
        created_at TIMESTAMPTZ, regime_vocabulary VARCHAR
    )
    """,
    "ALTER TABLE regime_policies ADD COLUMN IF NOT EXISTS risk_limits JSON",
    "ALTER TABLE regime_policies ADD COLUMN IF NOT EXISTS regime_vocabulary VARCHAR",
    """
    CREATE TABLE IF NOT EXISTS daily_rv_observations (
        symbol VARCHAR NOT NULL, trading_date DATE NOT NULL, rv DOUBLE NOT NULL,
        observation_count BIGINT NOT NULL, PRIMARY KEY (symbol, trading_date)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS option_chain_snapshots (
        underlying VARCHAR NOT NULL, ts TIMESTAMPTZ NOT NULL, run_id VARCHAR NOT NULL,
        spot DOUBLE, expiry_count INTEGER NOT NULL, quote_count INTEGER NOT NULL,
        complete BOOLEAN NOT NULL, near_expiry DATE, deferred_expiry DATE,
        completeness JSON, PRIMARY KEY (underlying, ts)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_option_chain_snapshots_lookup
    ON option_chain_snapshots (underlying, ts DESC)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_option_stream_ts_expiry
    ON option_stream (underlying, ts, expiry)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_feature_snapshots_time
    ON feature_snapshots (underlying, expiry, ts)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_option_stream_time
    ON option_stream (underlying, expiry, ts)
    """,
)

DECISIONS_DDL = (
    """
    CREATE TABLE IF NOT EXISTS decisions (
        decision_id VARCHAR PRIMARY KEY, ts TIMESTAMPTZ, run_id VARCHAR,
        decision_type VARCHAR, proposal_id VARCHAR, strategy VARCHAR,
        underlying VARCHAR, expiry DATE, payload JSON
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS gate_results (
        gate_result_id VARCHAR PRIMARY KEY, ts TIMESTAMPTZ, run_id VARCHAR,
        proposal_id VARCHAR, strategy VARCHAR, gate VARCHAR, passed BOOLEAN,
        reason VARCHAR, details JSON
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS risk_decisions (
        risk_decision_id VARCHAR PRIMARY KEY, ts TIMESTAMPTZ, run_id VARCHAR,
        proposal_id VARCHAR, strategy VARCHAR, approved BOOLEAN,
        reasons JSON, checks JSON
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS decision_evidence (
        evidence_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, ts TIMESTAMP NOT NULL,
        symbol TEXT NOT NULL, plugin TEXT NOT NULL, available BOOLEAN NOT NULL,
        payload_json TEXT NOT NULL, UNIQUE (run_id, ts, symbol, plugin)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS evidence_snapshots (
        run_id VARCHAR, ts TIMESTAMPTZ, symbol VARCHAR, plugin_name VARCHAR,
        payload_json JSON, PRIMARY KEY (run_id, ts, plugin_name)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS decision_context_inbox (
        event_id VARCHAR PRIMARY KEY,
        bundle_id VARCHAR NOT NULL UNIQUE,
        symbol VARCHAR NOT NULL,
        publication_seq BIGINT NOT NULL,
        payload_sha256 VARCHAR NOT NULL,
        payload_json JSON NOT NULL,
        received_at TIMESTAMPTZ NOT NULL,
        receiver_id VARCHAR NOT NULL,
        decision_eligibility_asserted BOOLEAN NOT NULL
            CHECK (decision_eligibility_asserted = FALSE)
    )
    """,
)

PAPER_ORDERS_DDL = (
    """
    CREATE TABLE IF NOT EXISTS orders (
        order_id VARCHAR PRIMARY KEY, ts TIMESTAMPTZ, run_id VARCHAR,
        proposal_id VARCHAR, strategy VARCHAR, broker VARCHAR, status VARCHAR,
        limit_price DOUBLE, filled_price DOUBLE, filled_at TIMESTAMPTZ,
        reject_reason VARCHAR, payload JSON
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS positions (
        position_id VARCHAR PRIMARY KEY, strategy_position_id VARCHAR,
        proposal_id VARCHAR, strategy VARCHAR, underlying VARCHAR, expiry DATE,
        tradingsymbol VARCHAR, instrument_token BIGINT, option_type VARCHAR,
        strike DOUBLE, side VARCHAR, lots INTEGER, quantity INTEGER,
        opened_at TIMESTAMPTZ, entry_price DOUBLE, current_price DOUBLE,
        realized_pnl DOUBLE, unrealized_pnl DOUBLE, status VARCHAR,
        closed_at TIMESTAMPTZ, exit_reason VARCHAR, mark_stale BOOLEAN DEFAULT FALSE
    )
    """,
    "ALTER TABLE positions ADD COLUMN IF NOT EXISTS mark_stale BOOLEAN DEFAULT FALSE",
    """
    CREATE TABLE IF NOT EXISTS strategy_positions (
        strategy_position_id VARCHAR PRIMARY KEY, proposal_id VARCHAR,
        strategy VARCHAR, underlying VARCHAR, expiry DATE, opened_at TIMESTAMPTZ,
        entry_price DOUBLE, current_price DOUBLE, realized_pnl DOUBLE,
        unrealized_pnl DOUBLE, status VARCHAR, exit_reason VARCHAR,
        all_triggered_exits JSON, closed_at TIMESTAMPTZ, thesis VARCHAR, metadata JSON
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS exit_events (
        exit_event_id VARCHAR PRIMARY KEY, ts TIMESTAMPTZ,
        strategy_position_id VARCHAR, proposal_id VARCHAR, strategy VARCHAR,
        triggered_reasons JSON, selected_reason VARCHAR, details JSON
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS post_trade_reviews (
        review_id VARCHAR PRIMARY KEY, ts TIMESTAMPTZ,
        strategy_position_id VARCHAR, proposal_id VARCHAR, strategy VARCHAR,
        realized_pnl DOUBLE, exit_reason VARCHAR, thesis_status VARCHAR,
        decision_quality_notes VARCHAR, outcome_notes VARCHAR
    )
    """,
)


ROLE_DDL: dict[StoreSchemaRole, tuple[str, ...]] = {
    StoreSchemaRole.MARKET_DATA: MARKET_DATA_DDL,
    StoreSchemaRole.DECISIONS: DECISIONS_DDL,
    StoreSchemaRole.PAPER_ORDERS: PAPER_ORDERS_DDL,
}


def initialize_role_schema(conn: Any, role: StoreSchemaRole) -> None:
    """Initialize only the DDL assigned to one operational store role."""
    if role is StoreSchemaRole.LEGACY:
        raise ValueError("LEGACY_SCHEMA_REQUIRES_DUCKDBSTORE_LEGACY_INITIALIZER")
    for statement in ROLE_DDL[role]:
        conn.execute(statement)
    if role is StoreSchemaRole.MARKET_DATA:
        _migrate_regime_policy_vocabulary(conn)


def _migrate_regime_policy_vocabulary(conn: Any) -> None:
    """Backfill vocabulary tags for existing regime policies without data loss."""
    import json

    from nse_quant.core.regime_registry import is_canonical_regime_label

    rows = conn.execute(
        """
        SELECT policy_id, allowed_regimes, regime_metrics, risk_limits
        FROM regime_policies WHERE regime_vocabulary IS NULL
        """
    ).fetchall()
    for policy_id, allowed_raw, metrics_raw, risk_limits_raw in rows:
        def decode(value: Any) -> Any:
            if value is None or value == "":
                return {}
            if isinstance(value, (dict, list, set)):
                return value
            try:
                return json.loads(value)
            except (TypeError, json.JSONDecodeError):
                return {}

        allowed, metrics, risk_limits = map(decode, (allowed_raw, metrics_raw, risk_limits_raw))
        labels = list(allowed) if isinstance(allowed, list) else []
        canonical = (
            all(is_canonical_regime_label(label) for label in labels)
            and isinstance(metrics, dict)
            and all(is_canonical_regime_label(label) for label in metrics)
            and isinstance(risk_limits, dict)
            and all(is_canonical_regime_label(label) for label in risk_limits)
        )
        conn.execute(
            "UPDATE regime_policies SET regime_vocabulary = ? WHERE policy_id = ?",
            ["canonical_v1" if canonical else "legacy_daily_v0", policy_id],
        )

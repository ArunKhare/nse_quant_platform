"""Report decision outcomes by point-in-time market regime.

Operational tables are read from their owning stores. Cross-store relationships
are resolved explicitly in Python; no DuckDB connection is shared across stores.
"""

from __future__ import annotations

import argparse
import json
from bisect import bisect_right
from collections import defaultdict
from datetime import date, datetime
from typing import Any

from nse_quant.persistence.duckdb_store import DuckDBStore
from nse_quant.persistence.store_factory import (
    open_decisions_store,
    open_market_data_store,
    open_paper_orders_store,
)

COVERAGE_TIERS = [
    (10, "INSUFFICIENT"),
    (30, "INITIAL_EVIDENCE"),
    (100, "USABLE"),
    (300, "STRONG"),
]
DECISION_TYPES = ("signal", "risk_rejected", "dry_run", "paper_filled")
REQUIRED_REGIMES = {"RANGE|LOW", "RANGE|HIGH", "BULL|NORMAL", "BEAR|HIGH"}


def coverage_tier(trade_count: int) -> str:
    for threshold, tier in COVERAGE_TIERS:
        if trade_count < threshold:
            return tier
    return "ROBUST"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Report performance by market regime")
    parser.add_argument("--symbol", default="NIFTY")
    return parser.parse_args()


def _decode_payload(value: object) -> dict[str, Any]:
    if isinstance(value, dict):
        return value
    if not isinstance(value, str) or not value:
        return {}
    try:
        decoded = json.loads(value)
    except json.JSONDecodeError as exc:
        raise ValueError("Decision payload is not valid JSON") from exc
    if not isinstance(decoded, dict):
        raise ValueError("Decision payload must be a JSON object")
    return decoded


def _latest_review_by_position(
    rows: list[tuple[Any, ...]],
) -> dict[str, float]:
    """Choose the latest review per exact strategy-position identifier."""
    reviews: dict[str, float] = {}
    for position_id, _review_ts, realized_pnl in rows:
        if position_id is not None and position_id not in reviews:
            reviews[str(position_id)] = float(realized_pnl or 0.0)
    return reviews


def _position_by_proposal(
    rows: list[tuple[Any, ...]],
) -> dict[str, str]:
    """Map proposal IDs to exact position IDs; reject ambiguous mappings."""
    positions: dict[str, str] = {}
    for proposal_id, position_id in rows:
        if proposal_id is None or position_id is None:
            continue
        proposal_key = str(proposal_id)
        position_key = str(position_id)
        previous = positions.get(proposal_key)
        if previous is not None and previous != position_key:
            raise ValueError(f"Multiple strategy positions found for proposal {proposal_key!r}")
        positions[proposal_key] = position_key
    return positions


def _regime_at(
    decision_ts: Any,
    regime_times: list[Any],
    regime_labels: list[str],
) -> str:
    """Return the latest regime observation at or before the decision time."""
    return regime_labels[bisect_right(regime_times, decision_ts) - 1] if (
        bisect_right(regime_times, decision_ts) > 0
    ) else "UNKNOWN"


def main() -> int:
    args = parse_args()
    market_store: DuckDBStore | None = None
    decisions_store: DuckDBStore | None = None
    paper_orders_store: DuckDBStore | None = None

    try:
        market_store = open_market_data_store(read_only=True)
        decisions_store = open_decisions_store(read_only=True)
        paper_orders_store = open_paper_orders_store(read_only=True)

        decisions = decisions_store.conn.execute(
            """
            SELECT ts, decision_type, payload
            FROM decisions
            WHERE underlying = ?
              AND decision_type IN ('signal', 'risk_rejected', 'dry_run', 'paper_filled')
            ORDER BY ts
            """,
            [args.symbol],
        ).fetchall()

        regimes = market_store.conn.execute(
            """
            SELECT ts, regime
            FROM market_regimes
            WHERE symbol = ?
              AND regime_vocabulary = 'legacy_daily_v0'
            ORDER BY ts
            """,
            [args.symbol],
        ).fetchall()

        if not regimes:
            print(f"No regimes found for {args.symbol}")
            return 0

        positions = paper_orders_store.conn.execute(
            """
            SELECT proposal_id, strategy_position_id
            FROM strategy_positions
            WHERE underlying = ?
            ORDER BY opened_at, strategy_position_id
            """,
            [args.symbol],
        ).fetchall()
        reviews = paper_orders_store.conn.execute(
            """
            SELECT strategy_position_id, ts, realized_pnl
            FROM post_trade_reviews
            ORDER BY ts DESC, review_id DESC
            """
        ).fetchall()

        position_ids = _position_by_proposal(positions)
        review_pnl = _latest_review_by_position(reviews)
        regime_times = [row[0] for row in regimes]
        regime_labels = [str(row[1]) for row in regimes]

        stats: dict[str, dict[str, float | int]] = defaultdict(
            lambda: {
                "decisions": 0,
                "proposals": 0,
                "risk_rejections": 0,
                "trades": 0,
                "wins": 0,
                "pnl": 0.0,
                "gross_profit": 0.0,
                "gross_loss": 0.0,
            }
        )

        for decision_ts, decision_type, payload_json in decisions:
            regime = _regime_at(decision_ts, regime_times, regime_labels)
            bucket = stats[regime]
            bucket["decisions"] += 1

            if decision_type == "signal":
                bucket["proposals"] += 1
            elif decision_type == "risk_rejected":
                bucket["risk_rejections"] += 1

            if decision_type not in {"dry_run", "paper_filled"}:
                continue

            payload = _decode_payload(payload_json)
            proposal = payload.get("proposal") or {}
            proposal_id = proposal.get("proposal_id")
            if not proposal_id:
                continue

            position_id = position_ids.get(str(proposal_id))
            if position_id is None:
                continue

            bucket["trades"] += 1
            pnl = review_pnl.get(position_id)
            if pnl is None:
                continue

            bucket["pnl"] += pnl
            if pnl > 0:
                bucket["wins"] += 1
                bucket["gross_profit"] += pnl
            elif pnl < 0:
                bucket["gross_loss"] += abs(pnl)

        print(f"Regime coverage for {args.symbol}")
        print(
            "regime,decisions,proposals,risk_rejections,trades,"
            "win_rate,avg_pnl,profit_factor,proposal_rate,"
            "risk_rejection_rate,coverage"
        )

        for regime in sorted(stats):
            bucket = stats[regime]
            trades = int(bucket["trades"])
            proposals = int(bucket["proposals"])
            rejections = int(bucket["risk_rejections"])
            decision_count = int(bucket["decisions"])
            win_rate = bucket["wins"] / trades if trades else 0.0
            avg_pnl = bucket["pnl"] / trades if trades else 0.0
            profit_factor = (
                bucket["gross_profit"] / bucket["gross_loss"]
                if bucket["gross_loss"]
                else float("inf") if bucket["gross_profit"] else 0.0
            )
            proposal_rate = proposals / decision_count if decision_count else 0.0
            rejection_rate = rejections / decision_count if decision_count else 0.0
            print(
                f"{regime},{decision_count},{proposals},{rejections},"
                f"{trades},{win_rate:.2%},{avg_pnl:.2f},"
                f"{profit_factor:.2f},{proposal_rate:.2%},"
                f"{rejection_rate:.2%},{coverage_tier(trades)}"
            )

        missing = sorted(REQUIRED_REGIMES - set(stats))
        if missing:
            print("\nMissing required coverage:")
            for regime in missing:
                print(f"- {regime}: INSUFFICIENT")
    finally:
        # Nested cleanup ensures one close failure cannot leak the other stores.
        try:
            if paper_orders_store is not None:
                paper_orders_store.close()
        finally:
            try:
                if decisions_store is not None:
                    decisions_store.close()
            finally:
                if market_store is not None:
                    market_store.close()

    return 0


if __name__ == "__main__":
    raise SystemExit(main())

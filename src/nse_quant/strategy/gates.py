"""Pre-trade strategy gates; execution approval remains a separate concern."""

from __future__ import annotations

import logging
import math
from typing import Any

from nse_quant.core.models import ChainSnapshot, GateResult, MarketFeatures
from nse_quant.core.settings import RiskSettings, get_settings

logger = logging.getLogger(__name__)


def _finite_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


def _strict_int(value: object) -> int | None:
    return value if type(value) is int else None


class MarketOpenGate:
    def evaluate(self, snapshot: ChainSnapshot) -> GateResult:
        passed = snapshot.is_market_open is True
        return GateResult(
            gate="market_open",
            passed=passed,
            reason="market_open" if passed else "market_closed",
        )


class IvRegimeGate:
    def __init__(self, settings: Any | None = None, min_iv_rank: float | None = None) -> None:
        self.settings = settings or get_settings()
        self.min_iv_rank = min_iv_rank if min_iv_rank is not None else self.settings.analytics.min_iv_rank

    def evaluate(
        self,
        features: MarketFeatures,
        iv_history_count: int | None = None,
    ) -> GateResult:
        expected_move = features.expected_move_points
        buffer = self.settings.analytics.max_expected_move_buffer
        diagnostics = features.diagnostics.get("expected_move_inputs", {})
        analytics = self.settings.analytics

        iv_rank = _finite_float(features.iv_rank)
        spread = _finite_float(features.iv_rv_spread)
        history_count = _strict_int(iv_history_count)

        spread_ok = spread is not None and spread >= analytics.min_iv_rv_spread
        has_minimum_history = history_count is not None and history_count >= analytics.min_iv_history_observations
        if not has_minimum_history:
            cold_start_allowed = analytics.allow_iv_rank_cold_start is True
            rank_ok = cold_start_allowed
            mode = "COLD_START"
        else:
            rank_ok = iv_rank is not None and iv_rank >= self.min_iv_rank
            mode = "ENFORCED"

        passed = rank_ok and spread_ok
        return GateResult(
            gate="iv_regime",
            passed=passed,
            reason=(
                f"mode={mode}; iv_history_count={iv_history_count}; iv_rank={iv_rank}; "
                f"iv_rv_spread={spread}; expected_move_points: {expected_move}"
            ),
            details={
                "mode": mode,
                "iv_history_count": iv_history_count,
                "iv_rank": iv_rank,
                "iv_rv_spread": spread,
                "min_iv_rank": self.min_iv_rank,
                "min_iv_rv_spread": analytics.min_iv_rv_spread,
                "min_iv_history_observations": analytics.min_iv_history_observations,
                "cold_start_allowed": analytics.allow_iv_rank_cold_start,
                "expected_move_points": expected_move,
                "max_buffer": buffer,
                "diagnostics": diagnostics,
            },
        )


class ExpectedMoveGate:
    def __init__(self, settings: Any | None = None) -> None:
        self.settings = settings or get_settings()

    def evaluate(self, features: MarketFeatures) -> GateResult:
        expected_move = _finite_float(features.expected_move_points)
        buffer = self.settings.analytics.max_expected_move_buffer
        passed = expected_move is not None and expected_move > 0
        return GateResult(
            gate="expected_move_available",
            passed=passed,
            reason=f"expected_move_points={features.expected_move_points}",
            details={"expected_move_points": features.expected_move_points, "max_buffer": buffer},
        )


class LiquidityGate:
    def __init__(
        self,
        settings: Any | None = None,
        risk_limits: RiskSettings | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.risk_limits = risk_limits or self.settings.risk

    def evaluate(
        self,
        snapshot: ChainSnapshot,
        strikes: list[float],
        required_legs: list[tuple[str, float]] | None = None,
    ) -> GateResult:
        limits = self.risk_limits
        scoped_quotes = [
            quote
            for quote in snapshot.quotes
            if quote.instrument.expiry == snapshot.expiry and quote.instrument.underlying == snapshot.underlying
        ]
        lookup = {(quote.instrument.option_type.value, quote.instrument.strike): quote for quote in scoped_quotes}
        required_contracts = required_legs or [
            (option_type, strike) for strike in strikes for option_type in ("CE", "PE")
        ]
        failures: list[str] = []
        for option_type, strike in required_contracts:
            quote = lookup.get((option_type, strike))
            if quote is None:
                failures.append(f"{option_type}:{strike}:missing")
                continue

            spread = _finite_float(quote.spread_pct)
            oi = _strict_int(quote.oi) or 0
            volume = _strict_int(quote.volume) or 0
            bid = _finite_float(quote.bid)
            ask = _finite_float(quote.ask)
            ltp = _finite_float(quote.ltp)

            has_valid_depth = (
                bid is not None and ask is not None and bid > 0 and ask > 0 and ask >= bid and spread is not None
            )
            if not has_valid_depth:
                failures.append(f"{option_type}:{strike}:missing_or_invalid_bid_ask")
            if ltp is None and not has_valid_depth:
                failures.append(f"{option_type}:{strike}:no_executable_quote")
            if oi < limits.min_oi:
                failures.append(f"{option_type}:{strike}:low_oi={oi}")
            if volume < limits.min_volume:
                failures.append(f"{option_type}:{strike}:low_volume={volume}")
            if spread is not None and spread > limits.max_spread_pct:
                failures.append(f"{option_type}:{strike}:wide_spread={spread}")

        return GateResult(
            gate="strategy_liquidity",
            passed=not failures,
            reason="all_required_legs_liquid" if not failures else "illiquid_or_missing_legs",
            details={
                "failures": failures,
                "selected_expiry": snapshot.expiry.isoformat(),
                "required_contracts": [f"{kind}:{strike}" for kind, strike in required_contracts],
                "quote_scope_version": "selected_expiry_quotes_v1",
                "ignored_quote_count": len(snapshot.quotes) - len(scoped_quotes),
            },
        )


class GateEvaluator:
    def __init__(
        self,
        settings: Any | None = None,
        risk_limits: Any | None = None,
        min_iv_rank: float | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.market_open_gate = MarketOpenGate()
        self.iv_regime_gate = IvRegimeGate(self.settings, min_iv_rank=min_iv_rank)
        self.expected_move_gate = ExpectedMoveGate(self.settings)
        self.liquidity_gate = LiquidityGate(self.settings, risk_limits=risk_limits)

    def evaluate(
        self,
        snapshot: ChainSnapshot,
        features: MarketFeatures,
        strikes: list[float],
        iv_history_count: int | None = None,
        required_legs: list[tuple[str, float]] | None = None,
    ) -> list[GateResult]:
        results = [
            self.market_open_gate.evaluate(snapshot),
            self.iv_regime_gate.evaluate(features, iv_history_count=iv_history_count),
            self.expected_move_gate.evaluate(features),
            self.liquidity_gate.evaluate(snapshot, strikes, required_legs=required_legs),
        ]
        failed = [gate.gate for gate in results if not gate.passed]
        if failed:
            logger.debug(
                "Pre-trade gates failed underlying=%s expiry=%s failed=%s",
                snapshot.underlying,
                snapshot.expiry.isoformat(),
                failed,
            )
        return results

    @staticmethod
    def all_passed(gates: list[GateResult]) -> bool:
        return all(gate.passed for gate in gates)

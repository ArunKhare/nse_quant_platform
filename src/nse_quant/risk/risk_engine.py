"""Independent pre-trade risk controls.

The risk engine never generates strategy ideas and never places orders.
It evaluates TradeProposal objects against persisted portfolio state and
configuration-driven limits.
"""

from __future__ import annotations

import logging
import math
from typing import Any

from nse_quant.core.models import (
    GateResult,
    MarketFeatures,
    OptionQuote,
    RiskDecision,
    TradeProposal,
)
from nse_quant.core.settings import get_settings
from nse_quant.persistence.repositories import PositionRepository
from nse_quant.strategy.iron_condor_evidence import validate_expected_shortfall_evidence
from nse_quant.strategy.iron_condor_payoff import calculate_iron_condor_payoff

logger = logging.getLogger(__name__)


def _is_finite_number(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)


def _calculate_notional(proposal: TradeProposal, spot: float) -> float:
    return sum(abs(leg.quantity) * spot / 10 for leg in proposal.legs)


class RiskEngine:
    def __init__(
        self,
        conn: Any,
        settings: Any | None = None,
        position_repository: PositionRepository | None = None,
        risk_settings: Any | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        self.limits = risk_settings or self.settings.risk
        self.positions = position_repository or PositionRepository(conn)

    def evaluate(
        self,
        proposal: TradeProposal,
        features: MarketFeatures,
        quote_lookup: dict[tuple[str, float], OptionQuote] | None = None,
    ) -> RiskDecision:
        checks: list[GateResult] = []
        reasons: list[str] = []

        self._check_allowed_strategy(proposal, checks, reasons)
        self._check_lot_limit(proposal, checks, reasons)
        self._check_open_positions(checks, reasons)
        self._check_daily_loss(checks, reasons)
        self._check_notional(proposal, features, checks, reasons)
        self._check_defined_risk(proposal, checks, reasons)
        self._check_leg_liquidity(proposal, quote_lookup, checks, reasons)

        if reasons:
            logger.debug(
                "Risk evaluation rejected proposal=%s strategy=%s reasons=%s",
                proposal.proposal_id,
                proposal.strategy,
                reasons,
            )

        return RiskDecision(
            approved=not reasons,
            reasons=reasons,
            checks=checks,
        )

    def apply_regime_limits(
        self,
        proposal: TradeProposal,
        features: MarketFeatures,
        regime_limits: Any,
    ) -> RiskDecision:
        """Apply point-in-time, regime-specific pre-trade limits."""
        checks: list[GateResult] = []
        reasons: list[str] = []

        self._check_allowed_strategy(proposal, checks, reasons)

        spot_valid = _is_finite_number(features.spot) and float(features.spot) > 0
        context_matches = (
            proposal.underlying == features.underlying and proposal.expiry == features.expiry and spot_valid
        )
        checks.append(
            GateResult(
                gate="proposal_market_context",
                passed=context_matches,
                reason="proposal_matches_point_in_time_market_context"
                if context_matches
                else "proposal_market_context_mismatch",
                details={
                    "proposal_underlying": proposal.underlying,
                    "feature_underlying": features.underlying,
                    "proposal_expiry": proposal.expiry.isoformat(),
                    "feature_expiry": features.expiry.isoformat() if features.expiry else None,
                    "spot": features.spot,
                },
            )
        )
        if not context_matches:
            reasons.append("proposal_market_context_mismatch")

        if not regime_limits.allowed:
            checks.append(
                GateResult(
                    gate="regime_risk_limits",
                    passed=False,
                    reason=regime_limits.reason,
                    details={
                        "regime": regime_limits.regime,
                    },
                )
            )
            reasons.append(regime_limits.reason)

            return RiskDecision(
                approved=False,
                reasons=reasons,
                checks=checks,
            )

        max_lots = max((leg.lots for leg in proposal.legs), default=0)
        effective_max_lots = min(
            regime_limits.max_lots_per_order,
            self.settings.risk.max_lots_per_order,
        )
        lots_ok = 0 < max_lots <= effective_max_lots

        checks.append(
            GateResult(
                gate="regime_max_lots_per_order",
                passed=lots_ok,
                reason=f"max_leg_lots={max_lots}",
                details={
                    "max_lots": max_lots,
                    "regime_limit": regime_limits.max_lots_per_order,
                    "global_limit": self.settings.risk.max_lots_per_order,
                    "effective_limit": effective_max_lots,
                },
            )
        )

        if not lots_ok:
            reasons.append("regime_max_lots_exceeded")

        try:
            open_positions = self.positions.get_open_strategy_positions()
            open_position_count = len(open_positions)
            stale_open_positions = sum(1 for position in open_positions if position.mark_stale)
            marks_fresh = stale_open_positions == 0
            checks.append(
                GateResult(
                    gate="regime_open_position_mark_freshness",
                    passed=marks_fresh,
                    reason="all_open_positions_marked" if marks_fresh else "open_position_mark_stale",
                    details={"stale_open_positions": stale_open_positions},
                )
            )
            if not marks_fresh:
                reasons.append("regime_open_position_mark_stale")
            open_unrealized_pnl = sum(float(position.unrealized_pnl) for position in open_positions)
            if not math.isfinite(open_unrealized_pnl):
                raise ValueError("open_position_unrealized_pnl_not_finite")
            effective_open_position_limit = min(
                regime_limits.max_open_positions,
                self.settings.risk.max_open_positions,
            )
            open_positions_ok = open_position_count < effective_open_position_limit
            checks.append(
                GateResult(
                    gate="regime_max_open_positions",
                    passed=open_positions_ok,
                    reason="open_position_capacity_available" if open_positions_ok else "max_open_positions_reached",
                    details={
                        "open_positions": open_position_count,
                        "regime_limit": regime_limits.max_open_positions,
                        "global_limit": self.settings.risk.max_open_positions,
                        "effective_limit": effective_open_position_limit,
                    },
                )
            )
            if not open_positions_ok:
                reasons.append("regime_max_open_positions_reached")

            daily_realized_pnl = float(self.positions.get_daily_realized_pnl())
            if not math.isfinite(daily_realized_pnl):
                raise ValueError("daily_realized_pnl_not_finite")
            daily_total_pnl = daily_realized_pnl + open_unrealized_pnl
            daily_loss = max(0.0, -daily_total_pnl)
            effective_daily_loss_limit = min(
                regime_limits.max_daily_loss,
                self.settings.risk.max_daily_loss,
            )
            daily_loss_ok = daily_loss < effective_daily_loss_limit
            checks.append(
                GateResult(
                    gate="regime_max_daily_loss",
                    passed=daily_loss_ok,
                    reason="daily_loss_within_limit" if daily_loss_ok else "max_daily_loss_reached",
                    details={
                        "daily_realized_pnl": daily_realized_pnl,
                        "open_unrealized_pnl": open_unrealized_pnl,
                        "daily_total_pnl": daily_total_pnl,
                        "daily_loss": daily_loss,
                        "regime_limit": regime_limits.max_daily_loss,
                        "global_limit": self.settings.risk.max_daily_loss,
                        "effective_limit": effective_daily_loss_limit,
                    },
                )
            )
            if not daily_loss_ok:
                reasons.append("regime_max_daily_loss_reached")
        except Exception as exc:
            logger.debug("Portfolio risk state unavailable during regime limits evaluation", exc_info=True)
            checks.append(
                GateResult(
                    gate="regime_portfolio_state",
                    passed=False,
                    reason="portfolio_risk_state_unavailable",
                    details={"error_type": type(exc).__name__},
                )
            )
            reasons.append("regime_portfolio_state_unavailable")

        notional = _calculate_notional(proposal, float(features.spot)) if spot_valid else math.nan
        effective_notional_limit = min(
            regime_limits.max_notional_exposure,
            self.settings.risk.max_notional_exposure,
        )
        notional_ok = math.isfinite(notional) and notional <= effective_notional_limit

        checks.append(
            GateResult(
                gate="regime_max_notional_exposure",
                passed=notional_ok,
                reason=f"notional={notional:.2f}" if math.isfinite(notional) else "notional=invalid",
                details={
                    "notional": notional if math.isfinite(notional) else None,
                    "regime_limit": regime_limits.max_notional_exposure,
                    "global_limit": self.settings.risk.max_notional_exposure,
                    "effective_limit": effective_notional_limit,
                },
            )
        )

        if not notional_ok:
            reasons.append("regime_max_notional_exceeded")

        if proposal.strategy == "iron_condor_monitor":
            es_passed, es_reason, es_details = validate_expected_shortfall_evidence(
                features.diagnostics.get("expected_shortfall"),
                decision_ts=features.ts,
            )
            checks.append(
                GateResult(
                    gate="iron_condor_expected_shortfall_and_risk_evidence",
                    passed=es_passed,
                    reason=es_reason,
                    details=es_details,
                )
            )
            if not es_passed:
                reasons.append("iron_condor_expected_shortfall_or_risk_evidence_unavailable")
            else:
                greeks = es_details["portfolio_greeks"]
                greek_limits = {
                    "delta": float(self.settings.risk.max_portfolio_delta),
                    "gamma": float(self.settings.risk.max_portfolio_gamma),
                    "vega": min(
                        float(regime_limits.max_portfolio_vega),
                        float(self.settings.risk.max_portfolio_vega),
                    ),
                }
                for greek, configured_limit in greek_limits.items():
                    projected = abs(greeks[greek]["projected"])
                    evidence_limit = greeks[greek]["limit"]
                    effective_limit = min(configured_limit, evidence_limit)
                    greek_ok = projected <= effective_limit
                    checks.append(
                        GateResult(
                            gate=f"iron_condor_portfolio_{greek}",
                            passed=greek_ok,
                            reason=f"projected_{greek}={projected}",
                            details={
                                "projected": projected,
                                "configured_limit": configured_limit,
                                "evidence_limit": evidence_limit,
                                "effective_limit": effective_limit,
                            },
                        )
                    )
                    if not greek_ok:
                        reasons.append(f"iron_condor_portfolio_{greek}_limit_exceeded")
            try:
                payoff = calculate_iron_condor_payoff(proposal)
                profile = self.settings.get_strategy_profile(proposal.strategy)
                max_loss_limit = min(
                    float(profile.risk.max_loss_per_trade),
                    float(profile.risk.max_daily_loss),
                    float(self.settings.risk.max_daily_loss),
                )
                payoff_details = {
                    "quantity": payoff.quantity,
                    "net_credit": payoff.net_credit,
                    "credit_per_unit": payoff.credit_per_unit,
                    "put_width_points": payoff.put_width_points,
                    "call_width_points": payoff.call_width_points,
                    "max_profit": payoff.max_profit,
                    "max_loss": payoff.max_loss,
                    "lower_breakeven": payoff.lower_breakeven,
                    "upper_breakeven": payoff.upper_breakeven,
                    "defined_risk_margin_proxy": payoff.defined_risk_margin_proxy,
                    "margin_proxy_is_broker_or_span_quote": False,
                }
                checks.append(
                    GateResult(
                        gate="iron_condor_payoff_geometry",
                        passed=True,
                        reason="four_leg_defined_risk_payoff_valid",
                        details=payoff_details,
                    )
                )
                loss_ok = payoff.max_loss <= max_loss_limit
                checks.append(
                    GateResult(
                        gate="iron_condor_max_loss",
                        passed=loss_ok,
                        reason="max_loss_within_per_trade_limit" if loss_ok else "max_loss_exceeds_per_trade_limit",
                        details={**payoff_details, "max_loss_limit": max_loss_limit},
                    )
                )
                if not loss_ok:
                    reasons.append("iron_condor_max_loss_exceeded")
            except (ValueError, TypeError, AttributeError) as exc:
                checks.append(
                    GateResult(
                        gate="iron_condor_payoff_geometry",
                        passed=False,
                        reason=str(exc),
                    )
                )
                reasons.append("iron_condor_payoff_geometry_invalid")

        if reasons:
            logger.debug(
                "Regime risk limits rejected proposal=%s strategy=%s reasons=%s",
                proposal.proposal_id,
                proposal.strategy,
                reasons,
            )

        return RiskDecision(
            approved=not reasons,
            reasons=reasons,
            checks=checks,
        )

    def _check_allowed_strategy(
        self,
        proposal: TradeProposal,
        checks: list[GateResult],
        reasons: list[str],
    ) -> None:
        allowed = self.settings.safety.allowed_strategies
        passed = proposal.strategy in allowed
        checks.append(
            GateResult(
                gate="allowed_strategy",
                passed=passed,
                reason=proposal.strategy,
                details={"allowed": allowed},
            )
        )

        if not passed:
            reasons.append("strategy_not_allowed")

    def _check_lot_limit(
        self,
        proposal: TradeProposal,
        checks: list[GateResult],
        reasons: list[str],
    ) -> None:
        max_lots = max((leg.lots for leg in proposal.legs), default=0)
        passed = 0 < max_lots <= self.limits.max_lots_per_order

        checks.append(
            GateResult(
                gate="max_lots_per_order",
                passed=passed,
                reason=f"max_leg_lots={max_lots}",
                details={
                    "max_lots": max_lots,
                    "limit": self.limits.max_lots_per_order,
                },
            )
        )

        if not passed:
            reasons.append("max_lots_exceeded")

    def _check_open_positions(
        self,
        checks: list[GateResult],
        reasons: list[str],
    ) -> None:
        open_count = len(self.positions.get_open_strategy_positions())
        passed = open_count < self.limits.max_open_positions

        checks.append(
            GateResult(
                gate="max_open_positions",
                passed=passed,
                reason=f"open_positions={open_count}",
                details={
                    "open_positions": open_count,
                    "limit": self.limits.max_open_positions,
                },
            )
        )

        if not passed:
            reasons.append("max_open_positions_exceeded")

    def _check_daily_loss(
        self,
        checks: list[GateResult],
        reasons: list[str],
    ) -> None:
        realized_pnl = self.positions.get_daily_realized_pnl()
        finite_pnl = _is_finite_number(realized_pnl)
        passed = finite_pnl and float(realized_pnl) > -self.limits.max_daily_loss
        checks.append(
            GateResult(
                gate="max_daily_loss",
                passed=passed,
                reason=f"daily_realized_pnl={float(realized_pnl):.2f}" if finite_pnl else "daily_realized_pnl=invalid",
                details={
                    "daily_realized_pnl": float(realized_pnl) if finite_pnl else None,
                    "max_daily_loss": self.limits.max_daily_loss,
                },
            )
        )

        if not passed:
            reasons.append("daily_loss_limit")

    def _check_notional(
        self,
        proposal: TradeProposal,
        features: MarketFeatures,
        checks: list[GateResult],
        reasons: list[str],
    ) -> None:
        spot_valid = _is_finite_number(features.spot) and float(features.spot) > 0
        notional = _calculate_notional(proposal, float(features.spot)) if spot_valid else math.nan
        passed = math.isfinite(notional) and notional <= self.limits.max_notional_exposure

        checks.append(
            GateResult(
                gate="max_notional_exposure",
                passed=passed,
                reason=f"notional={notional:.2f}" if math.isfinite(notional) else "notional=invalid",
                details={
                    "notional": notional if math.isfinite(notional) else None,
                    "limit": self.limits.max_notional_exposure,
                },
            )
        )

        if not passed:
            reasons.append("max_notional_exposure_exceeded")

    def _check_defined_risk(
        self,
        proposal: TradeProposal,
        checks: list[GateResult],
        reasons: list[str],
    ) -> None:
        short_legs = [leg for leg in proposal.legs if leg.side.value == "SELL"]
        long_legs = [leg for leg in proposal.legs if leg.side.value == "BUY"]

        passed = len(short_legs) == 0 or len(long_legs) >= len(short_legs)

        checks.append(
            GateResult(
                gate="defined_risk",
                passed=passed,
                reason=f"short={len(short_legs)},long={len(long_legs)}",
                details={
                    "short_legs": len(short_legs),
                    "long_legs": len(long_legs),
                },
            )
        )

        if not passed:
            reasons.append("undefined_risk_structure")

    def _check_leg_liquidity(
        self,
        proposal: TradeProposal,
        quote_lookup: dict[tuple[str, float], OptionQuote] | None,
        checks: list[GateResult],
        reasons: list[str],
    ) -> None:
        if quote_lookup is None:
            return

        for leg in proposal.legs:
            key = (
                leg.instrument.option_type.value,
                leg.instrument.strike,
            )
            quote = quote_lookup.get(key)

            if quote is None:
                passed = False
                spread = None
                oi = None
                volume = None
            else:
                spread = quote.spread_pct
                oi = quote.oi
                volume = quote.volume
                passed = (
                    spread is not None
                    and spread <= self.limits.max_spread_pct
                    and (oi or 0) >= self.limits.min_oi
                    and (volume or 0) >= self.limits.min_volume
                )

            checks.append(
                GateResult(
                    gate=f"leg_liquidity:{leg.instrument.tradingsymbol}",
                    passed=passed,
                    reason=f"spread={spread},oi={oi},volume={volume}",
                    details={
                        "spread_pct": spread,
                        "oi": oi,
                        "volume": volume,
                    },
                )
            )

            if not passed:
                reasons.append(f"leg_liquidity_failed:{leg.instrument.tradingsymbol}")

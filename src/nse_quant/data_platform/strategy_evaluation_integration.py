"""Strategy evaluation integration (observational only; no eligibility granted)."""

from __future__ import annotations

import logging
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

logger = logging.getLogger(__name__)
_STRICT_FROZEN = ConfigDict(frozen=True, extra="forbid", strict=True)


class GateOutputs(BaseModel):
    model_config = _STRICT_FROZEN
    market_session_passed: bool
    iv_regime_passed: bool
    expected_move_passed: bool
    liquidity_passed: bool


class AnalyticsOutcome(BaseModel):
    model_config = _STRICT_FROZEN
    valid: bool


class PortfolioRiskOutcome(BaseModel):
    model_config = _STRICT_FROZEN
    approved: bool


class IntegratedDecision(BaseModel):
    model_config = _STRICT_FROZEN
    approved: bool
    reasons: list[str] = Field(default_factory=list)
    checks: list[dict[str, Any]] = Field(default_factory=list)
    decision_eligibility_asserted: Literal[False] = False


def integrate_strategy_evaluation(
    *,
    gates: GateOutputs,
    analytics: AnalyticsOutcome,
    portfolio_risk: PortfolioRiskOutcome,
) -> IntegratedDecision:
    """Combine gate, analytics, and portfolio-risk outcomes into one decision."""
    if (
        type(gates) is not GateOutputs
        or type(analytics) is not AnalyticsOutcome
        or type(portfolio_risk) is not PortfolioRiskOutcome
    ):
        logger.warning("Rejected strategy integration due to invalid input types")
        return IntegratedDecision(approved=False, reasons=["INVALID_INPUTS"])

    outcomes: tuple[tuple[str, bool, str], ...] = (
        ("market_session", gates.market_session_passed, "MARKET_SESSION_FAILED"),
        ("iv_regime", gates.iv_regime_passed, "IV_REGIME_FAILED"),
        ("expected_move", gates.expected_move_passed, "EXPECTED_MOVE_FAILED"),
        ("liquidity", gates.liquidity_passed, "LIQUIDITY_FAILED"),
        ("analytics_valid", analytics.valid, "ANALYTICS_INVALID"),
        ("portfolio_risk_approved", portfolio_risk.approved, "PORTFOLIO_RISK_NOT_APPROVED"),
    )
    checks = [{"check": name, "passed": passed} for name, passed, _ in outcomes]
    reasons = [reason for _, passed, reason in outcomes if not passed]
    approved = not reasons
    logger.info("Strategy evaluation integration approved=%s reasons=%s", approved, reasons)
    return IntegratedDecision(
        approved=approved,
        reasons=reasons,
        checks=checks,
        decision_eligibility_asserted=False,
    )

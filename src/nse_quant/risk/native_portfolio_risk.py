"""Native portfolio-risk evaluation.

Evaluates a trade proposal against portfolio-level limits (max open positions,
max notional exposure, max concentration per underlying). Produces an auditable
risk decision; never places, modifies, or cancels orders and never bypasses the
kill switch.
"""

from __future__ import annotations

import logging
import math
from collections.abc import Sequence
from typing import Any

from pydantic import BaseModel, Field

logger = logging.getLogger(__name__)


def _is_non_negative_finite(value: object) -> bool:
    return not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value) and value >= 0


class PortfolioRiskSettings(BaseModel):
    max_open_positions: int = Field(default=5, ge=1)
    max_notional_exposure: float = Field(default=1000000.0, gt=0.0)
    max_concentration_pct: float = Field(default=30.0, gt=0.0, le=100.0)


class PortfolioRiskDecision(BaseModel):
    approved: bool
    reasons: list[str] = Field(default_factory=list)
    checks: list[dict[str, Any]] = Field(default_factory=list)
    decision_eligibility_asserted: bool = False


def evaluate_portfolio_risk(
    *,
    proposal: dict[str, Any],
    open_positions: Sequence[dict[str, Any]],
    settings: PortfolioRiskSettings,
) -> PortfolioRiskDecision:
    if type(proposal) is not dict or "underlying" not in proposal or "notional" not in proposal:
        logger.debug("Rejected portfolio risk evaluation: invalid_proposal")
        return PortfolioRiskDecision(
            approved=False,
            reasons=["invalid_proposal"],
        )

    if isinstance(open_positions, (str, bytes)) or not isinstance(open_positions, Sequence):
        logger.debug("Rejected portfolio risk evaluation: invalid_open_positions")
        return PortfolioRiskDecision(
            approved=False,
            reasons=["invalid_open_positions"],
        )

    underlying = proposal["underlying"]
    notional = proposal["notional"]

    if type(underlying) is not str or not underlying:
        logger.debug("Rejected portfolio risk evaluation: invalid_underlying")
        return PortfolioRiskDecision(approved=False, reasons=["invalid_underlying"])
    if not _is_non_negative_finite(notional):
        logger.debug("Rejected portfolio risk evaluation: invalid_notional notional=%r", notional)
        return PortfolioRiskDecision(approved=False, reasons=["invalid_notional"])
    proposal_notional = float(notional)

    total_open_notional = 0.0
    same_open_notional = 0.0
    for pos in open_positions:
        if not isinstance(pos, dict):
            continue
        pos_notional = pos.get("notional", 0.0)
        if not _is_non_negative_finite(pos_notional):
            logger.debug("Rejected portfolio risk evaluation: invalid_open_position_notional value=%r", pos_notional)
            return PortfolioRiskDecision(approved=False, reasons=["invalid_open_position_notional"])
        pos_notional_val = float(pos_notional)
        total_open_notional += pos_notional_val
        if pos.get("underlying") == underlying:
            same_open_notional += pos_notional_val

    checks: list[dict[str, Any]] = []
    reasons: list[str] = []

    open_count = len(open_positions)
    count_ok = open_count < settings.max_open_positions
    checks.append(
        dict(
            check="max_open_positions",
            passed=count_ok,
            open_count=open_count,
            limit=settings.max_open_positions,
        )
    )
    if not count_ok:
        reasons.append("max_open_positions_exceeded")

    total_notional = total_open_notional + proposal_notional
    notional_ok = total_notional <= settings.max_notional_exposure
    checks.append(
        dict(
            check="max_notional_exposure",
            passed=notional_ok,
            total_notional=total_notional,
            limit=settings.max_notional_exposure,
        )
    )
    if not notional_ok:
        reasons.append("max_notional_exposure_exceeded")

    same_notional = same_open_notional + proposal_notional
    concentration = same_notional / settings.max_notional_exposure * 100.0
    concentration_ok = concentration <= settings.max_concentration_pct
    checks.append(
        dict(
            check="max_concentration_pct",
            passed=concentration_ok,
            concentration_pct=concentration,
            limit=settings.max_concentration_pct,
        )
    )
    if not concentration_ok:
        reasons.append("max_concentration_pct_exceeded")

    if reasons:
        logger.debug(
            "Portfolio risk rejected underlying=%s reasons=%s",
            underlying,
            reasons,
        )

    return PortfolioRiskDecision(
        approved=not reasons,
        reasons=reasons,
        checks=checks,
    )

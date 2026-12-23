"""Apply an event-risk decision to a trade proposal.

This is a conservative pre-trade adjustment. It never places orders and never
bypasses the kill switch, paper mode, or other risk controls.
"""

from __future__ import annotations

import logging
import math

from nse_quant.core.models import TradeProposal
from nse_quant.risk.event_risk_policy import EventRiskDecision

logger = logging.getLogger(__name__)


def apply_event_risk_to_proposal(
    proposal: TradeProposal,
    decision: EventRiskDecision,
) -> TradeProposal | None:
    if decision.action == "BLOCK_NEW_ENTRIES":
        logger.debug(
            "Blocking proposal %s due to event risk reasons=%s",
            proposal.proposal_id,
            decision.reasons,
        )
        return None

    multiplier = decision.size_multiplier
    if (
        isinstance(multiplier, bool)
        or not isinstance(multiplier, (int, float))
        or not math.isfinite(multiplier)
        or multiplier < 0
    ):
        raise ValueError("event_risk_size_multiplier_invalid")

    if multiplier >= 1.0:
        return proposal

    reduced = proposal.model_copy(deep=True)
    for leg in reduced.legs:
        leg.lots = max(1, int(leg.lots * multiplier))
    logger.debug(
        "Reduced proposal %s size_multiplier=%s reasons=%s",
        proposal.proposal_id,
        multiplier,
        decision.reasons,
    )
    return reduced

"""Fixed-priority exit evaluation for strategy positions."""

from __future__ import annotations

import logging
import math
from datetime import UTC, datetime
from typing import Any

from nse_quant.core.models import (
    EXIT_PRIORITY,
    ExitEvaluation,
    ExitReason,
    LegPosition,
    MarketFeatures,
    StrategyPosition,
    TradeProposal,
)
from nse_quant.core.settings import ExitSettings, get_settings

logger = logging.getLogger(__name__)
DELTA_DEFENCE_THRESHOLD = 0.30


def _require_aware_utc(value: datetime, field: str) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError(f"{field} must be timezone-aware")
    return value.astimezone(UTC)


def _finite_number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


class ExitEngine:
    def __init__(self, settings: Any | None = None) -> None:
        if settings is None:
            settings = get_settings()

        if isinstance(settings, ExitSettings):
            self.settings = settings
            self.exit_settings = settings
        else:
            self.settings = settings
            self.exit_settings = settings.exits

    def evaluate(
        self,
        proposal: TradeProposal,
        strategy_position: StrategyPosition,
        leg_positions: list[LegPosition],
        features: MarketFeatures,
        kill_switch_active: bool = False,
        risk_breached: bool = False,
        data_stale: bool = False,
    ) -> ExitEvaluation:
        features_ts_utc = _require_aware_utc(features.ts, "features.ts")
        opened_at_utc = _require_aware_utc(strategy_position.opened_at, "strategy_position.opened_at")
        as_of_date_utc = features_ts_utc.date()

        triggered: list[ExitReason] = []
        details: dict[str, Any] = {
            "proposal_id": proposal.proposal_id,
            "strategy": proposal.strategy,
            "current_price": strategy_position.current_price,
        }

        if kill_switch_active:
            triggered.append(ExitReason.MANUAL_KILL_SWITCH)

        if risk_breached:
            triggered.append(ExitReason.RISK_LIMIT_BREACH)

        if features.expiry is not None and features.expiry <= as_of_date_utc:
            triggered.append(ExitReason.EXPIRY_FORCE_CLOSE)

        current_price = _finite_number(strategy_position.current_price)
        if current_price is not None:
            stop_loss = _finite_number(proposal.stop_loss_price)
            target_price = _finite_number(proposal.target_price)
            if stop_loss is not None and current_price >= stop_loss:
                triggered.append(ExitReason.STOP_LOSS)
            if target_price is not None and current_price <= target_price:
                triggered.append(ExitReason.TARGET_PROFIT)

        exit_settings = self.exit_settings
        days_to_expiry = (proposal.expiry - as_of_date_utc).days
        holding_days = max((as_of_date_utc - opened_at_utc.date()).days, 0)
        details["days_to_expiry"] = days_to_expiry
        details["holding_days"] = holding_days
        details["time_stop_days"] = exit_settings.time_stop_days
        details["time_stop_basis"] = "days_to_expiry"

        leg_deltas = features.diagnostics.get("option_leg_deltas")
        delta_defence: dict[str, Any] = {
            "status": "UNAVAILABLE",
            "threshold_abs_delta": DELTA_DEFENCE_THRESHOLD,
            "action": "manual_review_required",
            "automated_adjustment": False,
        }
        if isinstance(leg_deltas, dict):
            breached = []
            for leg_position in leg_positions:
                if leg_position.side.value != "SELL":
                    continue
                delta = _finite_number(leg_deltas.get(str(leg_position.instrument.instrument_token)))
                if delta is not None and abs(delta) > DELTA_DEFENCE_THRESHOLD:
                    breached.append(
                        {
                            "instrument_token": leg_position.instrument.instrument_token,
                            "delta": delta,
                        }
                    )
            if breached:
                delta_defence = {
                    "status": "TRIGGERED",
                    "threshold_abs_delta": DELTA_DEFENCE_THRESHOLD,
                    "breached_short_legs": breached,
                    "action": "close_tested_wing_or_adjust_untested_spread",
                    "automated_adjustment": False,
                }
            else:
                delta_defence = {
                    "status": "CLEAR",
                    "threshold_abs_delta": DELTA_DEFENCE_THRESHOLD,
                    "breached_short_legs": [],
                    "automated_adjustment": False,
                }
        details["delta_defence"] = delta_defence

        # The Iron Condor playbook time stop is based on remaining DTE,
        # not elapsed holding days; this reduces concentrated short-gamma exposure.
        if 0 < days_to_expiry <= exit_settings.time_stop_days:
            triggered.append(ExitReason.TIME_STOP)

        expected_move = _finite_number(features.expected_move_points)
        proposal_expected_move = _finite_number(proposal.expected_move_points)
        buffer = _finite_number(exit_settings.expected_move_violation_buffer)
        if (
            expected_move is not None
            and proposal_expected_move is not None
            and buffer is not None
            and expected_move > proposal_expected_move * buffer
        ):
            triggered.append(ExitReason.EXPECTED_MOVE_VIOLATION)

        if data_stale:
            triggered.append(ExitReason.DATA_QUALITY_EXIT)

        selected = self._select_highest_priority(triggered)
        if selected is not None:
            logger.info(
                "Exit triggered proposal_id=%s strategy=%s selected=%s triggered=%s delta_defence=%s",
                proposal.proposal_id,
                proposal.strategy,
                selected.value,
                [reason.value for reason in triggered],
                delta_defence["status"],
            )
        else:
            logger.debug(
                "Exit clear proposal_id=%s strategy=%s dte=%d delta_defence=%s",
                proposal.proposal_id,
                proposal.strategy,
                days_to_expiry,
                delta_defence["status"],
            )

        return ExitEvaluation(
            strategy_position_id=strategy_position.strategy_position_id,
            evaluated_at=datetime.now(UTC),
            triggered_reasons=triggered,
            selected_reason=selected,
            details=details,
        )

    @staticmethod
    def _select_highest_priority(triggered: list[ExitReason]) -> ExitReason | None:
        if not triggered:
            return None

        triggered_set = set(triggered)
        for reason in EXIT_PRIORITY:
            if reason in triggered_set:
                return reason
        return None

"""Fixed-priority exit evaluation for strategy positions."""

from __future__ import annotations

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


class ExitEngine:
    def __init__(self, settings: Any | None = None) -> None:
        if settings is None:
            settings = get_settings()

        if isinstance(settings, ExitSettings):
            # A resolved ExitSettings object was supplied.
            self.settings = settings
            self.exit_settings = settings
        else:
            # Full Settings object was supplied.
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

        if features.expiry <= features.ts.date():
            triggered.append(ExitReason.EXPIRY_FORCE_CLOSE)

        current_price = strategy_position.current_price

        if current_price is not None:
            if proposal.stop_loss_price is not None and current_price >= proposal.stop_loss_price:
                triggered.append(ExitReason.STOP_LOSS)

            if proposal.target_price is not None and current_price <= proposal.target_price:
                triggered.append(ExitReason.TARGET_PROFIT)

        exit_settings = self.exit_settings
        days_to_expiry = (proposal.expiry - features.ts.astimezone(UTC).date()).days
        holding_days = max(
            (features.ts.astimezone(UTC).date() - strategy_position.opened_at.astimezone(UTC).date()).days,
            0,
        )
        details["days_to_expiry"] = days_to_expiry
        details["holding_days"] = holding_days
        details["time_stop_days"] = exit_settings.time_stop_days
        details["time_stop_basis"] = "days_to_expiry"
        leg_deltas = features.diagnostics.get("option_leg_deltas")
        delta_defence: dict[str, Any] = {
            "status": "UNAVAILABLE",
            "threshold_abs_delta": 0.30,
            "action": "manual_review_required",
            "automated_adjustment": False,
        }
        if isinstance(leg_deltas, dict):
            breached = []
            for leg_position in leg_positions:
                if leg_position.side.value != "SELL":
                    continue
                delta = leg_deltas.get(str(leg_position.instrument.instrument_token))
                if isinstance(delta, (int, float)) and not isinstance(delta, bool) and abs(float(delta)) > 0.30:
                    breached.append({
                        "instrument_token": leg_position.instrument.instrument_token,
                        "delta": float(delta),
                    })
            if breached:
                delta_defence = {
                    "status": "TRIGGERED",
                    "threshold_abs_delta": 0.30,
                    "breached_short_legs": breached,
                    "action": "close_tested_wing_or_adjust_untested_spread",
                    "automated_adjustment": False,
                }
            else:
                delta_defence = {
                    "status": "CLEAR",
                    "threshold_abs_delta": 0.30,
                    "breached_short_legs": [],
                    "automated_adjustment": False,
                }
        details["delta_defence"] = delta_defence
        # The Iron Condor playbook time stop is based on remaining DTE,
        # not elapsed holding days; this reduces concentrated short-gamma exposure.
        if 0 < days_to_expiry <= exit_settings.time_stop_days:
            triggered.append(ExitReason.TIME_STOP)

        if (
            features.expected_move_points is not None
            and proposal.expected_move_points is not None
            and features.expected_move_points
            > proposal.expected_move_points * exit_settings.expected_move_violation_buffer
        ):
            triggered.append(ExitReason.EXPECTED_MOVE_VIOLATION)

        if data_stale:
            triggered.append(ExitReason.DATA_QUALITY_EXIT)

        selected = self._select_highest_priority(triggered)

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

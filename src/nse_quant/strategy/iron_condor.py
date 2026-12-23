"""Proposal-only NIFTY iron-condor strategy with selected-expiry quote scope.

Emits proposals only; never submits, modifies, or cancels orders.
"""

from __future__ import annotations

import logging
import math
from datetime import UTC
from typing import Any

from nse_quant.core.models import (
    ChainSnapshot,
    GateResult,
    Leg,
    MarketFeatures,
    OptionType,
    OrderSide,
    TradeProposal,
)
from nse_quant.core.settings import IronCondorProfileSettings, RiskSettings, get_settings
from nse_quant.strategy.gates import GateEvaluator
from nse_quant.strategy.iron_condor_evidence import validate_expected_shortfall_evidence

logger = logging.getLogger(__name__)
QUOTE_SCOPE_VERSION = "selected_expiry_quotes_v1"


def _finite_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = float(value)
    return number if math.isfinite(number) else None


class IronCondorMonitor:
    """Evaluate one selected expiry without borrowing another expiry's quotes."""

    strategy_name = "iron_condor_monitor"

    def __init__(self, settings: Any | None = None) -> None:
        self.settings = settings or get_settings()
        self.profile = self.settings.get_strategy_profile(self.strategy_name)
        if not isinstance(self.profile, IronCondorProfileSettings):
            raise TypeError(f"{self.strategy_name} must use IronCondorProfileSettings")
        self.config = self.profile
        self.risk_settings: RiskSettings = self.settings.get_effective_risk_settings(self.strategy_name)
        self.exit_settings = self.settings.get_effective_exit_settings(self.strategy_name)
        self.gates = GateEvaluator(self.settings, risk_limits=self.risk_settings)

    def evaluate(
        self,
        snapshot: ChainSnapshot,
        features: MarketFeatures,
        iv_history_count: int | None = None,
    ) -> tuple[TradeProposal | None, list[GateResult]]:
        if not snapshot.quotes:
            logger.debug("Iron condor skipped empty snapshot underlying=%s", snapshot.underlying)
            return None, []
        if features.expiry != snapshot.expiry or features.underlying != snapshot.underlying:
            logger.warning(
                "Iron condor feature/snapshot mismatch snapshot=%s:%s features=%s:%s",
                snapshot.underlying,
                snapshot.expiry.isoformat(),
                features.underlying,
                features.expiry.isoformat(),
            )
            return None, [
                GateResult(
                    gate="selected_expiry_inputs",
                    passed=False,
                    reason="feature_snapshot_mismatch",
                    details={
                        "snapshot_expiry": snapshot.expiry.isoformat(),
                        "features_expiry": features.expiry.isoformat(),
                        "snapshot_underlying": snapshot.underlying,
                        "features_underlying": features.underlying,
                    },
                )
            ]
        scoped_quotes = [
            quote
            for quote in snapshot.quotes
            if quote.instrument.expiry == snapshot.expiry and quote.instrument.underlying == snapshot.underlying
        ]
        ignored_quote_count = len(snapshot.quotes) - len(scoped_quotes)
        if not scoped_quotes:
            logger.warning(
                "Iron condor missing selected-expiry quotes underlying=%s expiry=%s ignored=%d",
                snapshot.underlying,
                snapshot.expiry.isoformat(),
                ignored_quote_count,
            )
            return None, [
                GateResult(
                    gate="selected_expiry_quotes",
                    passed=False,
                    reason="no_selected_expiry_quotes",
                    details={
                        "expiry": snapshot.expiry.isoformat(),
                        "quote_scope_version": QUOTE_SCOPE_VERSION,
                        "ignored_quote_count": ignored_quote_count,
                    },
                )
            ]
        snapshot = snapshot.model_copy(update={"quotes": scoped_quotes})
        if snapshot.ts.tzinfo is None or snapshot.ts.utcoffset() is None:
            raise ValueError("snapshot.ts must be timezone-aware")
        snapshot_date = snapshot.ts.astimezone(UTC).date()
        if snapshot_date >= snapshot.expiry:
            return None, [
                GateResult(
                    gate="expiry_available",
                    passed=False,
                    reason="same_day_expiry",
                    details={"snapshot_date": snapshot_date.isoformat(), "expiry": snapshot.expiry.isoformat()},
                )
            ]
        days_to_expiry = (snapshot.expiry - snapshot_date).days
        if not self.config.min_days_to_expiry <= days_to_expiry <= self.config.max_days_to_expiry:
            return None, [
                GateResult(
                    gate="iron_condor_dte",
                    passed=False,
                    reason="expiry_outside_configured_dte_window",
                    details={
                        "days_to_expiry": days_to_expiry,
                        "minimum": self.config.min_days_to_expiry,
                        "maximum": self.config.max_days_to_expiry,
                    },
                )
            ]

        atm_strike = snapshot.atm_strike()
        put_quotes = [quote for quote in snapshot.quotes if quote.instrument.option_type == OptionType.PE]
        call_quotes = [quote for quote in snapshot.quotes if quote.instrument.option_type == OptionType.CE]
        short_put_quote = self._select_delta_quote(
            put_quotes,
            minimum=self.config.short_delta_min,
            maximum=self.config.short_delta_max,
            option_type=OptionType.PE,
            direction=-1,
            reference_strike=snapshot.spot,
        )
        short_call_quote = self._select_delta_quote(
            call_quotes,
            minimum=self.config.short_delta_min,
            maximum=self.config.short_delta_max,
            option_type=OptionType.CE,
            direction=1,
            reference_strike=snapshot.spot,
        )
        if short_put_quote is None or short_call_quote is None:
            return None, [
                GateResult(
                    gate="iron_condor_short_delta",
                    passed=False,
                    reason="short_legs_outside_configured_delta_band_or_missing_delta",
                    details={
                        "minimum_abs_delta": self.config.short_delta_min,
                        "maximum_abs_delta": self.config.short_delta_max,
                    },
                )
            ]
        short_put_strike = short_put_quote.instrument.strike
        short_call_strike = short_call_quote.instrument.strike
        long_put_quote = self._select_delta_quote(
            put_quotes,
            minimum=self.config.long_delta_min,
            maximum=self.config.long_delta_max,
            option_type=OptionType.PE,
            direction=-1,
            reference_strike=short_put_strike,
        )
        long_call_quote = self._select_delta_quote(
            call_quotes,
            minimum=self.config.long_delta_min,
            maximum=self.config.long_delta_max,
            option_type=OptionType.CE,
            direction=1,
            reference_strike=short_call_strike,
        )
        if long_put_quote is None or long_call_quote is None:
            return None, [
                GateResult(
                    gate="iron_condor_protective_delta",
                    passed=False,
                    reason="protective_wings_outside_configured_delta_band_or_missing_delta",
                    details={
                        "minimum_abs_delta": self.config.long_delta_min,
                        "maximum_abs_delta": self.config.long_delta_max,
                    },
                )
            ]
        long_put_strike = long_put_quote.instrument.strike
        long_call_strike = long_call_quote.instrument.strike
        if not (long_put_strike < short_put_strike < short_call_strike < long_call_strike):
            return None, [
                GateResult(
                    gate="iron_condor_leg_geometry",
                    passed=False,
                    reason="four_leg_strike_order_invalid",
                    details={
                        "long_put": long_put_strike,
                        "short_put": short_put_strike,
                        "short_call": short_call_strike,
                        "long_call": long_call_strike,
                    },
                )
            ]
        put_width = short_put_strike - long_put_strike
        call_width = long_call_strike - short_call_strike
        expected_shortfall = features.diagnostics.get("expected_shortfall")
        es_passed, es_reason, es_details = validate_expected_shortfall_evidence(
            expected_shortfall,
            decision_ts=features.ts,
        )
        if put_width != call_width:
            tail_side = es_details.get("tail_side")
            wider_side = "PUT" if put_width > call_width else "CALL"
            justified = es_passed and es_details.get("asymmetric_wing_justified") is True and tail_side == wider_side
            if not justified:
                logger.info(
                    "Iron condor rejected asymmetric wings underlying=%s put_w=%s call_w=%s reason=%s",
                    snapshot.underlying,
                    put_width,
                    call_width,
                    "wider_protective_wing_must_match_passing_measured_tail_risk" if es_passed else es_reason,
                )
                return None, [
                    GateResult(
                        gate="asymmetric_wing_justification",
                        passed=False,
                        reason=(
                            "wider_protective_wing_must_match_passing_measured_tail_risk" if es_passed else es_reason
                        ),
                        details={
                            "put_width": put_width,
                            "call_width": call_width,
                            "measured_tail_side": tail_side,
                        },
                    )
                ]
        quote_lookup = {
            (quote.instrument.option_type.value, quote.instrument.strike): quote for quote in snapshot.quotes
        }
        required_strikes = [long_put_strike, short_put_strike, short_call_strike, long_call_strike]
        required_legs = [
            (OptionType.PE.value, long_put_strike),
            (OptionType.PE.value, short_put_strike),
            (OptionType.CE.value, short_call_strike),
            (OptionType.CE.value, long_call_strike),
        ]
        gates = self.gates.evaluate(
            snapshot,
            features,
            required_strikes,
            iv_history_count=iv_history_count,
            required_legs=required_legs,
        )
        if not self.gates.all_passed(gates):
            failed_gates = [gate.gate for gate in gates if not gate.passed]
            logger.info(
                "Iron condor rejected by gates underlying=%s expiry=%s failed=%s",
                snapshot.underlying,
                snapshot.expiry.isoformat(),
                failed_gates,
            )
            return None, gates
        legs = [
            self._leg(quote_lookup, OptionType.PE, long_put_strike, OrderSide.BUY),
            self._leg(quote_lookup, OptionType.PE, short_put_strike, OrderSide.SELL),
            self._leg(quote_lookup, OptionType.CE, short_call_strike, OrderSide.SELL),
            self._leg(quote_lookup, OptionType.CE, long_call_strike, OrderSide.BUY),
        ]
        if any(leg is None for leg in legs):
            gates.append(
                GateResult(
                    gate="required_legs_available",
                    passed=False,
                    reason="missing_required_quote",
                    details={"required_strikes": required_strikes},
                )
            )
            return None, gates
        valid_legs = [leg for leg in legs if leg is not None]
        credit = self._net_credit(valid_legs)
        credit_per_unit = credit / valid_legs[0].quantity
        if credit_per_unit < self.config.min_credit:
            gates.append(
                GateResult(
                    gate="minimum_credit",
                    passed=False,
                    reason=f"credit_per_unit={credit_per_unit:.2f}",
                    details={
                        "net_credit_total": credit,
                        "credit_per_unit": credit_per_unit,
                        "min_credit_per_unit": self.config.min_credit,
                    },
                )
            )
            return None, gates
        gates.append(
            GateResult(
                gate="minimum_credit",
                passed=True,
                reason=f"credit_per_unit={credit_per_unit:.2f}",
                details={
                    "net_credit_total": credit,
                    "credit_per_unit": credit_per_unit,
                    "min_credit_per_unit": self.config.min_credit,
                },
            )
        )

        short_put_delta = abs(_finite_float(short_put_quote.delta) or 0.0)
        short_call_delta = abs(_finite_float(short_call_quote.delta) or 0.0)
        long_put_delta = abs(_finite_float(long_put_quote.delta) or 0.0)
        long_call_delta = abs(_finite_float(long_call_quote.delta) or 0.0)

        proposal = TradeProposal(
            strategy=self.strategy_name,
            underlying=snapshot.underlying,
            expiry=snapshot.expiry,
            thesis=(
                "Range-bound NIFTY assumption supported by IV rank, IV-RV spread, and available expected-move estimate."
            ),
            legs=valid_legs,
            entry_limit_price=credit,
            target_price=credit * (1.0 - self.exit_settings.profit_target_pct / 100.0),
            stop_loss_price=credit * self.exit_settings.stop_loss_credit_multiple,
            expected_move_points=features.expected_move_points,
            metadata={
                "atm_strike": atm_strike,
                "long_put_strike": long_put_strike,
                "short_put_strike": short_put_strike,
                "short_call_strike": short_call_strike,
                "long_call_strike": long_call_strike,
                "net_credit": credit,
                "credit_per_unit": credit_per_unit,
                "days_to_expiry": days_to_expiry,
                "put_width_points": put_width,
                "call_width_points": call_width,
                "short_put_abs_delta": short_put_delta,
                "short_call_abs_delta": short_call_delta,
                "long_put_abs_delta": long_put_delta,
                "long_call_abs_delta": long_call_delta,
                "expected_shortfall": expected_shortfall,
                "exit_policy": {
                    "profit_target_pct": self.exit_settings.profit_target_pct,
                    "stop_loss_credit_multiple": self.exit_settings.stop_loss_credit_multiple,
                    "time_stop_days": self.exit_settings.time_stop_days,
                },
                "quote_scope_version": QUOTE_SCOPE_VERSION,
                "selected_expiry": snapshot.expiry.isoformat(),
                "ignored_quote_count": ignored_quote_count,
            },
        )
        logger.info(
            "Iron condor proposal emitted underlying=%s expiry=%s credit=%.2f dte=%d",
            snapshot.underlying,
            snapshot.expiry.isoformat(),
            credit,
            days_to_expiry,
        )
        return proposal, gates

    def _leg(
        self,
        quote_lookup: dict[tuple[str, float], Any],
        option_type: OptionType,
        strike: float,
        side: OrderSide,
    ) -> Leg | None:
        quote = quote_lookup.get((option_type.value, strike))
        if quote is None:
            return None
        entry_price = _finite_float(quote.mid) or _finite_float(quote.ltp)
        if entry_price is None or entry_price <= 0:
            return None
        return Leg(instrument=quote.instrument, side=side, lots=1, entry_price=entry_price)

    @staticmethod
    def _net_credit(legs: list[Leg]) -> float:
        credit = 0.0
        for leg in legs:
            premium = _finite_float(leg.entry_price)
            if premium is None:
                return 0.0
            if leg.side == OrderSide.SELL:
                credit += premium * leg.quantity
            else:
                credit -= premium * leg.quantity
        return credit

    @staticmethod
    def _select_delta_quote(
        quotes: list[Any],
        *,
        minimum: float,
        maximum: float,
        option_type: OptionType,
        direction: int,
        reference_strike: float,
    ) -> Any | None:
        candidates = []
        for quote in quotes:
            delta = _finite_float(quote.delta)
            strike = _finite_float(quote.instrument.strike)
            if delta is None or strike is None or not minimum <= abs(delta) <= maximum:
                continue
            if option_type == OptionType.PE and not delta < 0:
                continue
            if option_type == OptionType.CE and not delta > 0:
                continue
            if direction < 0 and strike >= reference_strike:
                continue
            if direction > 0 and strike <= reference_strike:
                continue
            candidates.append(quote)
        if not candidates:
            return None
        target = (minimum + maximum) / 2
        return min(
            candidates,
            key=lambda quote: (
                abs(abs(float(quote.delta)) - target),
                abs(float(quote.instrument.strike) - reference_strike),
                float(quote.instrument.strike),
            ),
        )

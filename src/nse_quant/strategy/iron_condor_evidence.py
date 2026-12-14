"""Validation contract for Iron Condor Monte Carlo and tail-risk evidence."""

from __future__ import annotations

import math
import re
from datetime import datetime
from typing import Any, TypeGuard

REQUIRED_SCENARIOS = frozenset(
    {
        "base_case",
        "bull_shock",
        "bear_shock",
        "volatility_crush",
        "volatility_expansion",
        "gap_up",
        "gap_down",
        "whipsaw",
        "curve_inversion_normalization",
        "skew_migration",
        "liquidity_collapse",
        "expiry_pin",
        "assignment_settlement",
        "correlation_shock",
    }
)


def _finite_number(value: object) -> TypeGuard[int | float]:
    return (
        isinstance(value, (int, float))
        and not isinstance(value, bool)
        and math.isfinite(float(value))
    )


def validate_expected_shortfall_evidence(
    value: object,
    *,
    decision_ts: datetime | None = None,
) -> tuple[bool, str, dict[str, Any]]:
    """Require the manual's full risk-optimization evidence before an IC entry.

    The validator consumes a separately produced and persisted evidence object;
    it does not manufacture Monte Carlo, broker-margin, or cost estimates.
    """
    if not isinstance(value, dict):
        return False, "expected_shortfall_evidence_missing", {}
    if value.get("available") is not True or value.get("complete") is not True:
        return False, "expected_shortfall_evidence_incomplete", {}
    if (
        value.get("method") != "monte_carlo"
        or not isinstance(value.get("model_version"), str)
        or not value.get("model_version").strip()
    ):
        return False, "monte_carlo_model_identity_missing", {}
    as_of = value.get("as_of")
    input_sha256 = value.get("input_sha256")
    source_snapshot_id = value.get("source_snapshot_id")
    if not isinstance(as_of, str) or not as_of.strip():
        return False, "expected_shortfall_as_of_missing", {}
    try:
        as_of_dt = datetime.fromisoformat(as_of.replace("Z", "+00:00"))
    except ValueError:
        return False, "expected_shortfall_as_of_invalid", {}
    if as_of_dt.tzinfo is None or as_of_dt.utcoffset() is None:
        return False, "expected_shortfall_as_of_must_be_timezone_aware", {}
    if decision_ts is not None:
        if decision_ts.tzinfo is None or decision_ts.utcoffset() is None:
            return False, "decision_timestamp_must_be_timezone_aware", {}
        if as_of_dt > decision_ts:
            return False, "expected_shortfall_evidence_is_from_the_future", {}
    if not isinstance(input_sha256, str) or re.fullmatch(r"[0-9a-f]{64}", input_sha256) is None:
        return False, "expected_shortfall_input_hash_invalid", {}
    if not isinstance(source_snapshot_id, str) or not source_snapshot_id.strip():
        return False, "expected_shortfall_source_snapshot_missing", {}

    confidence = value.get("confidence_level")
    simulations = value.get("simulation_count")
    es_value, es_limit = value.get("value"), value.get("limit")
    if not _finite_number(confidence) or not 0.90 < float(confidence) < 1.0:
        return False, "expected_shortfall_confidence_level_invalid", {}
    if type(simulations) is not int or simulations <= 0:
        return False, "expected_shortfall_simulation_count_invalid", {}
    if not _finite_number(es_value) or not _finite_number(es_limit) or float(es_limit) <= 0:
        return False, "expected_shortfall_measure_or_limit_invalid", {}
    if float(es_value) < 0 or float(es_value) > float(es_limit):
        return False, "expected_shortfall_limit_exceeded", {}

    probability = value.get("probability_of_loss")
    if not isinstance(probability, dict):
        return False, "probability_of_loss_evidence_missing", {}
    probability_value, probability_limit = probability.get("value"), probability.get("limit")
    if (
        not _finite_number(probability_value)
        or not _finite_number(probability_limit)
        or not 0 <= float(probability_value) <= float(probability_limit) <= 1
    ):
        return False, "probability_of_loss_limit_exceeded_or_invalid", {}

    drawdown = value.get("drawdown")
    if not isinstance(drawdown, dict) or drawdown.get("gate_passed") is not True:
        return False, "drawdown_gate_not_passed", {}
    drawdown_value, drawdown_limit = drawdown.get("max_drawdown"), drawdown.get("limit")
    if (
        not _finite_number(drawdown_value)
        or not _finite_number(drawdown_limit)
        or float(drawdown_value) < 0
        or float(drawdown_limit) <= 0
        or float(drawdown_value) > float(drawdown_limit)
    ):
        return False, "drawdown_limit_exceeded_or_invalid", {}

    margin = value.get("margin")
    if not isinstance(margin, dict) or margin.get("gate_passed") is not True:
        return False, "broker_margin_gate_not_passed", {}
    if margin.get("source") not in {"broker_span", "exchange_span", "broker_margin"}:
        return False, "broker_or_exchange_margin_source_required", {}
    required_margin = margin.get("required_margin")
    stress_margin = margin.get("stress_margin")
    available_capital = margin.get("available_capital")
    if not all(_finite_number(item) for item in (required_margin, stress_margin, available_capital)):
        return False, "margin_headroom_inputs_invalid", {}
    if (
        float(required_margin) <= 0
        or float(stress_margin) < 0
        or float(available_capital) < float(required_margin) + float(stress_margin)
    ):
        return False, "stressed_margin_headroom_insufficient", {}

    costs = value.get("execution_costs")
    if not isinstance(costs, dict) or costs.get("gate_passed") is not True:
        return False, "execution_cost_gate_not_passed", {}
    estimated_cost = costs.get("estimated_total_cost")
    expected_net_pnl = costs.get("expected_net_pnl")
    if (
        not _finite_number(estimated_cost)
        or not _finite_number(expected_net_pnl)
        or float(estimated_cost) < 0
        or float(expected_net_pnl) <= 0
    ):
        return False, "net_execution_economics_invalid", {}

    scenarios = value.get("scenario_coverage")
    if (
        not isinstance(scenarios, list)
        or any(not isinstance(item, str) for item in scenarios)
        or not REQUIRED_SCENARIOS.issubset(set(scenarios))
    ):
        scenario_values = (
            [item for item in scenarios if isinstance(item, str)]
            if isinstance(scenarios, list)
            else []
        )
        return False, "required_scenario_coverage_incomplete", {
            "missing_scenarios": sorted(REQUIRED_SCENARIOS - set(scenario_values))
        }

    portfolio_greeks = value.get("portfolio_greeks")
    required_greeks = {"delta", "gamma", "theta", "vega", "vanna", "volga"}
    if not isinstance(portfolio_greeks, dict) or not required_greeks.issubset(portfolio_greeks):
        return False, "portfolio_greeks_evidence_incomplete", {}
    normalized_greeks: dict[str, dict[str, float]] = {}
    for greek in sorted(required_greeks):
        measure = portfolio_greeks.get(greek)
        if not isinstance(measure, dict) or measure.get("gate_passed") is not True:
            return False, f"portfolio_{greek}_gate_not_passed", {}
        projected, greek_limit = measure.get("projected"), measure.get("limit")
        if (
            not _finite_number(projected)
            or not _finite_number(greek_limit)
            or float(greek_limit) <= 0
            or abs(float(projected)) > float(greek_limit)
        ):
            return False, f"portfolio_{greek}_limit_exceeded_or_invalid", {}
        normalized_greeks[greek] = {
            "projected": float(projected),
            "limit": float(greek_limit),
        }

    if value.get("gate_passed") is not True:
        return False, "expected_shortfall_gate_not_passed", {}
    return True, "expected_shortfall_and_risk_constraints_passed", {
        "as_of": as_of_dt.isoformat(),
        "source_snapshot_id": source_snapshot_id,
        "input_sha256": input_sha256,
        "confidence_level": float(confidence),
        "simulation_count": simulations,
        "expected_shortfall": float(es_value),
        "expected_shortfall_limit": float(es_limit),
        "probability_of_loss": float(probability_value),
        "probability_of_loss_limit": float(probability_limit),
        "max_drawdown": float(drawdown_value),
        "drawdown_limit": float(drawdown_limit),
        "broker_margin_source": margin.get("source"),
        "required_margin": float(required_margin),
        "stress_margin": float(stress_margin),
        "available_capital": float(available_capital),
        "estimated_total_cost": float(estimated_cost),
        "expected_net_pnl": float(expected_net_pnl),
        "scenario_coverage": sorted(REQUIRED_SCENARIOS),
        "portfolio_greeks": normalized_greeks,
        "asymmetric_wing_justified": value.get("asymmetric_wing_justified") is True,
        "tail_side": value.get("tail_side", "BALANCED"),
    }

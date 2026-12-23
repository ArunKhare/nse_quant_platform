"""Validation contract for Iron Condor Monte Carlo and tail-risk evidence."""

from __future__ import annotations

import math
from datetime import UTC, datetime
from typing import Any

from nse_quant.data_platform.json_codec import is_sha256_hex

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
REQUIRED_GREEKS = frozenset({"delta", "gamma", "theta", "vega", "vanna", "volga"})
ALLOWED_MARGIN_SOURCES = frozenset({"broker_span", "exchange_span", "broker_margin"})


def _finite_float(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    result = float(value)
    return result if math.isfinite(result) else None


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
    model_version = value.get("model_version")
    if value.get("method") != "monte_carlo" or not isinstance(model_version, str) or not model_version.strip():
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
        if as_of_dt.astimezone(UTC) > decision_ts.astimezone(UTC):
            return False, "expected_shortfall_evidence_is_from_the_future", {}
    if not is_sha256_hex(input_sha256):
        return False, "expected_shortfall_input_hash_invalid", {}
    if not isinstance(source_snapshot_id, str) or not source_snapshot_id.strip():
        return False, "expected_shortfall_source_snapshot_missing", {}

    confidence_number = _finite_float(value.get("confidence_level"))
    simulations = value.get("simulation_count")
    if confidence_number is None or not 0.90 < confidence_number < 1.0:
        return False, "expected_shortfall_confidence_level_invalid", {}
    if type(simulations) is not int or simulations <= 0:
        return False, "expected_shortfall_simulation_count_invalid", {}
    es_number = _finite_float(value.get("value"))
    es_limit_number = _finite_float(value.get("limit"))
    if es_number is None or es_limit_number is None or es_limit_number <= 0:
        return False, "expected_shortfall_measure_or_limit_invalid", {}
    if es_number < 0 or es_number > es_limit_number:
        return False, "expected_shortfall_limit_exceeded", {}

    probability = value.get("probability_of_loss")
    if not isinstance(probability, dict):
        return False, "probability_of_loss_evidence_missing", {}
    probability_number = _finite_float(probability.get("value"))
    probability_limit_number = _finite_float(probability.get("limit"))
    if (
        probability_number is None
        or probability_limit_number is None
        or not 0 <= probability_number <= probability_limit_number <= 1
    ):
        return False, "probability_of_loss_limit_exceeded_or_invalid", {}

    drawdown = value.get("drawdown")
    if not isinstance(drawdown, dict) or drawdown.get("gate_passed") is not True:
        return False, "drawdown_gate_not_passed", {}
    drawdown_number = _finite_float(drawdown.get("max_drawdown"))
    drawdown_limit_number = _finite_float(drawdown.get("limit"))
    if (
        drawdown_number is None
        or drawdown_limit_number is None
        or drawdown_number < 0
        or drawdown_limit_number <= 0
        or drawdown_number > drawdown_limit_number
    ):
        return False, "drawdown_limit_exceeded_or_invalid", {}

    margin = value.get("margin")
    if not isinstance(margin, dict) or margin.get("gate_passed") is not True:
        return False, "broker_margin_gate_not_passed", {}
    if margin.get("source") not in ALLOWED_MARGIN_SOURCES:
        return False, "broker_or_exchange_margin_source_required", {}
    required_margin_number = _finite_float(margin.get("required_margin"))
    stress_margin_number = _finite_float(margin.get("stress_margin"))
    available_capital_number = _finite_float(margin.get("available_capital"))
    if required_margin_number is None or stress_margin_number is None or available_capital_number is None:
        return False, "margin_headroom_inputs_invalid", {}
    if (
        required_margin_number <= 0
        or stress_margin_number < 0
        or available_capital_number < required_margin_number + stress_margin_number
    ):
        return False, "stressed_margin_headroom_insufficient", {}

    costs = value.get("execution_costs")
    if not isinstance(costs, dict) or costs.get("gate_passed") is not True:
        return False, "execution_cost_gate_not_passed", {}
    estimated_cost_number = _finite_float(costs.get("estimated_total_cost"))
    expected_net_pnl_number = _finite_float(costs.get("expected_net_pnl"))
    if (
        estimated_cost_number is None
        or expected_net_pnl_number is None
        or estimated_cost_number < 0
        or expected_net_pnl_number <= 0
    ):
        return False, "net_execution_economics_invalid", {}

    scenarios = value.get("scenario_coverage")
    if (
        not isinstance(scenarios, list)
        or any(not isinstance(item, str) for item in scenarios)
        or not REQUIRED_SCENARIOS.issubset(set(scenarios))
    ):
        scenario_values = [item for item in scenarios if isinstance(item, str)] if isinstance(scenarios, list) else []
        return (
            False,
            "required_scenario_coverage_incomplete",
            {"missing_scenarios": sorted(REQUIRED_SCENARIOS - set(scenario_values))},
        )

    portfolio_greeks = value.get("portfolio_greeks")
    if not isinstance(portfolio_greeks, dict) or not REQUIRED_GREEKS.issubset(portfolio_greeks):
        return False, "portfolio_greeks_evidence_incomplete", {}
    normalized_greeks: dict[str, dict[str, float]] = {}
    for greek in sorted(REQUIRED_GREEKS):
        measure = portfolio_greeks.get(greek)
        if not isinstance(measure, dict) or measure.get("gate_passed") is not True:
            return False, f"portfolio_{greek}_gate_not_passed", {}
        projected_number = _finite_float(measure.get("projected"))
        greek_limit_number = _finite_float(measure.get("limit"))
        if (
            projected_number is None
            or greek_limit_number is None
            or greek_limit_number <= 0
            or abs(projected_number) > greek_limit_number
        ):
            return False, f"portfolio_{greek}_limit_exceeded_or_invalid", {}
        normalized_greeks[greek] = {
            "projected": projected_number,
            "limit": greek_limit_number,
        }

    if value.get("gate_passed") is not True:
        return False, "expected_shortfall_gate_not_passed", {}

    raw_tail_side = value.get("tail_side")
    tail_side = raw_tail_side if isinstance(raw_tail_side, str) and raw_tail_side.strip() else "BALANCED"

    return (
        True,
        "expected_shortfall_and_risk_constraints_passed",
        {
            "as_of": as_of_dt.isoformat(),
            "source_snapshot_id": source_snapshot_id,
            "input_sha256": input_sha256,
            "confidence_level": confidence_number,
            "simulation_count": simulations,
            "expected_shortfall": es_number,
            "expected_shortfall_limit": es_limit_number,
            "probability_of_loss": probability_number,
            "probability_of_loss_limit": probability_limit_number,
            "max_drawdown": drawdown_number,
            "drawdown_limit": drawdown_limit_number,
            "broker_margin_source": margin.get("source"),
            "required_margin": required_margin_number,
            "stress_margin": stress_margin_number,
            "available_capital": available_capital_number,
            "estimated_total_cost": estimated_cost_number,
            "expected_net_pnl": expected_net_pnl_number,
            "scenario_coverage": sorted(REQUIRED_SCENARIOS),
            "portfolio_greeks": normalized_greeks,
            "asymmetric_wing_justified": value.get("asymmetric_wing_justified") is True,
            "tail_side": tail_side,
        },
    )

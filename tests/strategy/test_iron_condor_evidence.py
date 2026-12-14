from datetime import UTC, datetime

from nse_quant.strategy.iron_condor_evidence import validate_expected_shortfall_evidence

SCENARIOS = [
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
]


def valid_expected_shortfall_evidence():
    return {
        "available": True,
        "complete": True,
        "method": "monte_carlo",
        "model_version": "test-mc-v1",
        "as_of": datetime(2026, 1, 1, tzinfo=UTC).isoformat(),
        "source_snapshot_id": "snapshot-risk-test-01",
        "input_sha256": "a" * 64,
        "confidence_level": 0.975,
        "simulation_count": 10000,
        "value": 0.018,
        "limit": 0.03,
        "probability_of_loss": {"value": 0.10, "limit": 0.20},
        "drawdown": {"max_drawdown": 0.15, "limit": 0.25, "gate_passed": True},
        "margin": {
            "source": "broker_span",
            "required_margin": 100000.0,
            "stress_margin": 20000.0,
            "available_capital": 150000.0,
            "gate_passed": True,
        },
        "execution_costs": {
            "estimated_total_cost": 500.0,
            "expected_net_pnl": 5000.0,
            "gate_passed": True,
        },
        "portfolio_greeks": {
            "delta": {"projected": 0.0, "limit": 200.0, "gate_passed": True},
            "gamma": {"projected": 0.0, "limit": 0.02, "gate_passed": True},
            "theta": {"projected": 0.0, "limit": 10000.0, "gate_passed": True},
            "vega": {"projected": 0.0, "limit": 10000.0, "gate_passed": True},
            "vanna": {"projected": 0.0, "limit": 1000.0, "gate_passed": True},
            "volga": {"projected": 0.0, "limit": 1000.0, "gate_passed": True},
        },
        "scenario_coverage": SCENARIOS,
        "gate_passed": True,
        "asymmetric_wing_justified": False,
        "tail_side": "BALANCED",
    }


def test_expected_shortfall_evidence_requires_monte_carlo_and_full_scenario_set():
    passed, reason, details = validate_expected_shortfall_evidence(valid_expected_shortfall_evidence())

    assert passed is True
    assert reason == "expected_shortfall_and_risk_constraints_passed"
    assert details["simulation_count"] == 10000


def test_expected_shortfall_evidence_fails_closed_without_broker_margin():
    evidence = valid_expected_shortfall_evidence()
    evidence["margin"]["source"] = "defined_risk_proxy"

    passed, reason, _ = validate_expected_shortfall_evidence(evidence)

    assert passed is False
    assert reason == "broker_or_exchange_margin_source_required"


def test_expected_shortfall_evidence_fails_closed_when_scenario_is_missing():
    evidence = valid_expected_shortfall_evidence()
    evidence["scenario_coverage"].remove("gap_down")

    passed, reason, details = validate_expected_shortfall_evidence(evidence)

    assert passed is False
    assert reason == "required_scenario_coverage_incomplete"
    assert details["missing_scenarios"] == ["gap_down"]

from typing import Any

from nse_quant.ui.dash_app import market_features_table, market_metric_cards


def _component_text(value: Any) -> str:
    if isinstance(value, str):
        return value
    if isinstance(value, (list, tuple)):
        return " ".join(_component_text(item) for item in value)
    children = getattr(value, "children", None)
    return _component_text(children) if children is not None else ""


def test_market_features_table_separates_regime_vocabularies() -> None:
    snapshot = {
        "features": {
            "spot": 25000.0,
            "intraday_shape": "TREND_UP",
            "regime": "BULL|NORMAL",
        },
        "strategy_eligibility": {
            "details": {
                "regime_label": "HIGH_IV_CONTANGO_NORMAL_SKEW_HIGH_VOL_CHOP",
                "institutional_regime_evidence": {
                    "available": True,
                    "complete": True,
                    "regime_label_canonical": True,
                    "regime_label_eligible": False,
                    "thresholds_provisional": True,
                    "missing_components": ["term_structure"],
                },
                "market_context": {"daily_trend_vol": "BULL|NORMAL"},
            }
        },
    }

    rendered = _component_text(market_features_table(snapshot))

    assert "Institutional regime (eligibility evidence)" in rendered
    assert "Daily market context (legacy)" in rendered
    assert "Intraday shape" in rendered
    assert "HIGH IV CONTANGO NORMAL SKEW HIGH VOL CHOP" in rendered
    assert "BULL|NORMAL" in rendered
    assert "Classifier evidence readiness" in rendered
    assert "thresholds_provisional=True" in rendered
    assert "term_structure" in rendered
    assert "Regime" not in rendered


def test_market_metric_cards_display_intraday_shape_not_legacy_regime() -> None:
    snapshot = {
        "features": {
            "intraday_shape": "TREND_UP",
            "regime": "BULL|NORMAL",
        }
    }

    rendered = _component_text(market_metric_cards(snapshot))

    assert "Intraday shape" in rendered
    assert "TREND UP" in rendered
    assert "BULL|NORMAL" not in rendered


def test_decision_context_section_displays_freshness_and_registry_provenance() -> None:
    from nse_quant.ui.dash_app import decision_context_section

    families = (
        "spot_features",
        "multi_timeframe",
        "har_rv",
        "vrp",
        "institutional_regime",
        "option_chain",
    )
    members = {family: {"build_id": f"{index:064x}"} for index, family in enumerate(families, 1)}
    freshness_families = {
        family: {
            "build_id": members[family]["build_id"],
            "status": "STALE" if family == "har_rv" else "FRESH",
            "market_age_seconds": 12.5,
            "max_market_age_seconds": 30.0,
            "knowledge_age_seconds": 8.0,
            "max_knowledge_age_seconds": 20.0,
            "publication_lag_seconds": 1.5,
            "max_publication_lag_seconds": 5.0,
            "reason": "MARKET_AGE_EXCEEDED" if family == "har_rv" else None,
        }
        for family in families
    }
    evaluations = {
        family: {
            "role": "hard_gate" if family == "vrp" else "observation",
            "evaluation_id": f"{index + 10:064x}",
        }
        for index, family in enumerate(families)
    }
    context = {
        "symbol": "NIFTY",
        "publication_seq": 7,
        "bundle_id": "bundle-1",
        "received_at": "2026-12-03T10:00:00+00:00",
        "payload": {
            "market_as_of": "2026-12-03T09:59:00+00:00",
            "knowledge_cutoff": "2026-12-03T10:00:00+00:00",
            "decision_eligibility_asserted": False,
            "members": members,
            "freshness_assessment": {
                "policy_id": "freshness-policy",
                "policy_version": "1",
                "mode": "observe",
                "all_fresh": False,
                "publication_allowed": True,
                "families": freshness_families,
            },
            "evidence": {
                "policy_snapshot_id": "policy-snapshot-1",
                "policy_snapshot": {
                    "policy_id": "iron-condor",
                    "policy_version": "2",
                },
                "evaluations": evaluations,
            },
        },
    }

    rendered = _component_text(decision_context_section([context]))

    assert "Freshness policy: freshness-policy v1" in rendered
    assert "all_fresh=False" in rendered
    assert "publication_allowed=True" in rendered
    assert "Har Rv" in rendered
    assert "STALE" in rendered
    assert "MARKET_AGE_EXCEEDED" in rendered
    assert "Freshness reason" in rendered
    assert "12.5s / 30.0s" in rendered
    assert "Evidence policy: iron-condor v2" in rendered
    assert "hard_gate" in rendered
    assert "observation" in rendered
    assert "Evaluation ID" in rendered
    assert "Registry roles are provenance/classification metadata only" in rendered
    assert "decision eligibility asserted: FALSE" in rendered


def test_decision_context_section_marks_absent_metadata_as_not_pinned() -> None:
    from nse_quant.ui.dash_app import decision_context_section

    rendered = _component_text(
        decision_context_section(
            [
                {
                    "symbol": "NIFTY",
                    "payload": {
                        "members": {"spot_features": {"build_id": "a" * 64}},
                    },
                }
            ]
        )
    )

    assert "NOT PINNED" in rendered
    assert "decision eligibility asserted: FALSE" in rendered

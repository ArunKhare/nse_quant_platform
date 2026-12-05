"""Read-only projection of immutable Medallion Gold into strategy inputs.

This adapter deliberately does not grant decision eligibility. It accepts
exact per-expiry quote marks from the option-chain cohort for paper-position
monitoring, while keeping the resulting views observation-only.
"""
from __future__ import annotations

from collections.abc import Mapping
from datetime import date, datetime
from typing import Any

from nse_quant.core.models import ChainSnapshot, Instrument, MarketFeatures, OptionQuote, OptionType
from nse_quant.data_platform.medallion_decision_context import MEMBER_KEYS, VERSION
from nse_quant.data_platform.medallion_option_chain_cohort import COHORT_VERSION


class MedallionStrategyContextRejected(ValueError):
    """A published decision context cannot be projected safely."""


def _mapping(value: object, field: str) -> Mapping[str, Any]:
    if not isinstance(value, Mapping):
        raise MedallionStrategyContextRejected(f"STRATEGY_CONTEXT_{field}_INVALID")
    return value


def _number(value: object) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)


def _pin(value: object) -> bool:
    return (
        isinstance(value, str)
        and len(value) == 64
        and all(character in "0123456789abcdef" for character in value)
    )


def _member_payload(
    members: Mapping[str, Any],
    family: str,
) -> Mapping[str, Any]:
    member = _mapping(members.get(family), f"{family.upper()}_MEMBER")
    if member.get("decision_eligibility_asserted") is not False:
        raise MedallionStrategyContextRejected(
            f"STRATEGY_CONTEXT_{family.upper()}_ELIGIBILITY_INVALID"
        )
    if (
        not _pin(member.get("build_id"))
        or not _pin(member.get("payload_sha256"))
        or not _pin(member.get("source_manifest_sha256"))
        or not isinstance(member.get("job_id"), str)
        or not member.get("job_id")
    ):
        raise MedallionStrategyContextRejected(
            f"STRATEGY_CONTEXT_{family.upper()}_MEMBER_PINS_INVALID"
        )
    payload = _mapping(member.get("payload"), f"{family.upper()}_PAYLOAD")
    version = member.get("version")
    if not isinstance(version, str) or payload.get("version") != version:
        raise MedallionStrategyContextRejected(
            f"STRATEGY_CONTEXT_{family.upper()}_VERSION_MISMATCH"
        )
    return payload



def _option_chain_records(
    payload: Mapping[str, Any],
    *,
    symbol: str,
) -> list[dict[str, Any]]:
    """Normalize legacy single-expiry and immutable multi-expiry cohort payloads."""
    if payload.get("version") == COHORT_VERSION:
        if (
            payload.get("underlying") != symbol
            or payload.get("quote_marks_complete") is not True
            or payload.get("decision_eligibility_asserted") is not False
        ):
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_COHORT_INVALID")
        raw_expiries = payload.get("expiries")
        if (
            not isinstance(raw_expiries, list)
            or not raw_expiries
            or type(payload.get("expiry_count")) is not int
            or payload["expiry_count"] != len(raw_expiries)
            or type(payload.get("quote_mark_count")) is not int
        ):
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_EXPIRIES_MISSING")
        records: list[dict[str, Any]] = []
        seen_expiries: set[str] = set()
        quote_mark_count = 0
        for item in raw_expiries:
            expiry_item = _mapping(item, "OPTION_CHAIN_EXPIRY")
            expiry_value = expiry_item.get("expiry")
            feature = dict(_mapping(expiry_item.get("feature"), "OPTION_CHAIN_FEATURE"))
            quote_marks = expiry_item.get("quote_marks")
            source = _mapping(expiry_item.get("source"), "OPTION_CHAIN_SOURCE")
            bronze = _mapping(source.get("bronze_pins"), "OPTION_CHAIN_BRONZE_PINS")
            if not isinstance(expiry_value, str):
                raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_EXPIRY_INVALID")
            try:
                expiry = date.fromisoformat(expiry_value).isoformat()
                feature_ts = datetime.fromisoformat(str(expiry_item["feature_ts"]))
            except (KeyError, TypeError, ValueError) as exc:
                raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_CLOCK_INVALID") from exc
            if (
                expiry in seen_expiries
                or not isinstance(quote_marks, list)
                or not quote_marks
                or type(feature.get("observation_count")) is not int
                or feature["observation_count"] <= 0
                or len(quote_marks) != feature["observation_count"]
                or feature.get("quality_status") != "VALID"
                or feature_ts.tzinfo is None
                or feature_ts.utcoffset() is None
                or not _pin(source.get("build_id"))
                or not isinstance(bronze.get("snapshot_id"), str)
                or not bronze.get("snapshot_id")
            ):
                raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_EXPIRY_INVALID")
            seen_expiries.add(expiry)
            quote_mark_count += len(quote_marks)
            feature.update(
                {
                    "version": "option_chain_features@2",
                    "underlying": symbol,
                    "expiry": expiry,
                    "ts": feature_ts.isoformat(),
                    "quote_marks": quote_marks,
                    "quote_marks_complete": True,
                }
            )
            records.append(
                {
                    "expiry": expiry,
                    "feature": feature,
                    "quote_marks": quote_marks,
                    "bronze_pins": bronze,
                    "quote_marks_available": True,
                }
            )
        if quote_mark_count != payload["quote_mark_count"]:
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_MARK_COUNT_MISMATCH")
        return sorted(records, key=lambda record: str(record["expiry"]))

    feature = _mapping(payload.get("feature"), "OPTION_CHAIN_FEATURE")
    bronze = _mapping(payload.get("bronze_pins"), "OPTION_CHAIN_BRONZE_PINS")
    quote_marks = feature.get("quote_marks")
    available = (
        feature.get("quote_marks_complete") is True
        and isinstance(quote_marks, list)
        and bool(quote_marks)
        and len(quote_marks) == feature.get("observation_count")
    )
    return [
        {
            "expiry": feature.get("expiry"),
            "feature": feature,
            "quote_marks": quote_marks,
            "bronze_pins": bronze,
            "quote_marks_available": available,
        }
    ]

def adapt_medallion_decision_context(document: Mapping[str, Any]) -> dict[str, Any]:
    """Project six exact Gold families into a normalized, observation-only strategy view.

    The result is suitable for diagnostics and downstream adapter development.
    It is not a strategy decision, position mark, risk approval or order input.
    """
    if document.get("version") != VERSION:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_VERSION_UNSUPPORTED")
    if document.get("publication_asserted") is not True:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_NOT_PUBLISHED")
    if document.get("decision_eligibility_asserted") is not False:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_ELIGIBILITY_INVALID")

    members = _mapping(document.get("members"), "MEMBERS")
    if set(members) != set(MEMBER_KEYS):
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_MEMBER_FAMILY_MISMATCH")

    spot = _member_payload(members, "spot_features")
    multi = _member_payload(members, "multi_timeframe")
    har = _member_payload(members, "har_rv")
    vrp = _member_payload(members, "vrp")
    regime = _member_payload(members, "institutional_regime")
    option = _member_payload(members, "option_chain")

    symbol = document.get("symbol")
    market_as_of = document.get("market_as_of")
    knowledge_cutoff = document.get("knowledge_cutoff")
    if not isinstance(symbol, str) or not symbol:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_SYMBOL_INVALID")
    if not isinstance(market_as_of, str) or not isinstance(knowledge_cutoff, str):
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_CLOCKS_INVALID")
    try:
        market_clock = datetime.fromisoformat(market_as_of)
        knowledge_clock = datetime.fromisoformat(knowledge_cutoff)
    except ValueError as exc:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_CLOCKS_INVALID") from exc
    if (
        market_clock.tzinfo is None
        or knowledge_clock.tzinfo is None
        or market_clock > knowledge_clock
    ):
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_CLOCK_ORDER_INVALID")

    spot_features = _mapping(spot.get("features"), "SPOT_FEATURES")
    timeframe_features = _mapping(multi.get("timeframes_features"), "TIMEFRAME_FEATURES")
    har_forecast = _mapping(har.get("har_rv_forecast"), "HAR_RV_FORECAST")
    vrp_gate = _mapping(vrp.get("gate"), "VRP_GATE")
    regime_result = _mapping(regime.get("result"), "REGIME_RESULT")
    option_records = _option_chain_records(option, symbol=symbol)
    option_record = option_records[0]
    option_feature = _mapping(option_record["feature"], "OPTION_CHAIN_FEATURE")

    if (
        spot.get("instrument") != f"NSE:{symbol}"
        or multi.get("instrument") != f"NSE:{symbol}"
        or har.get("instrument") != f"NSE:{symbol}"
        or regime.get("underlying") != symbol
        or option_feature.get("underlying") != symbol
        or option_feature.get("version") != "option_chain_features@2"
        or any(
            _mapping(record["feature"], "OPTION_CHAIN_FEATURE").get("quality_status") != "VALID"
            for record in option_records
        )
    ):
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_MEMBER_SYMBOL_MISMATCH")

    quote_marks_available = bool(option_records) and all(
        record["quote_marks_available"] is True for record in option_records
    )
    quote_mark_count = sum(
        count
        for record in option_records
        if type(count := _mapping(record["feature"], "OPTION_CHAIN_FEATURE").get("observation_count")) is int
    )
    unsupported = ["decision_eligibility_not_asserted"]
    evidence = document.get("evidence")
    if not isinstance(evidence, Mapping):
        unsupported.append("decision_evidence_bundle_missing")
    else:
        evaluations = evidence.get("evaluations")
        policy = evidence.get("policy_snapshot")
        if not isinstance(evaluations, Mapping) or set(evaluations) != set(MEMBER_KEYS):
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_EVALUATION_SCOPE_INVALID")
        if (
            not isinstance(policy, Mapping)
            or not isinstance(policy.get("family_roles"), Mapping)
            or not _pin(evidence.get("policy_snapshot_id"))
            or not _pin(evidence.get("policy_snapshot_sha256"))
            or not isinstance(evidence.get("registry_version"), str)
            or not evidence.get("registry_version")
        ):
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_POLICY_SNAPSHOT_INVALID")
        if set(policy["family_roles"]) != set(MEMBER_KEYS):
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_POLICY_FAMILY_SCOPE_INVALID")
        for family in MEMBER_KEYS:
            reference = _mapping(evaluations.get(family), f"{family.upper()}_EVALUATION")
            member = _mapping(members.get(family), f"{family.upper()}_MEMBER")
            if (
                not _pin(reference.get("evaluation_id"))
                or not _pin(reference.get("evaluation_sha256"))
                or reference.get("source_build_id") != member.get("build_id")
                or reference.get("source_payload_sha256") != member.get("payload_sha256")
                or reference.get("role") != policy["family_roles"].get(family)
            ):
                raise MedallionStrategyContextRejected(
                    f"STRATEGY_CONTEXT_{family.upper()}_EVALUATION_PIN_MISMATCH"
                )
    if not quote_marks_available:
        unsupported.append("gold_option_chain_has_no_leg_level_quote_marks")
    if har_forecast.get("gate_eligible") is not True:
        unsupported.append("har_rv_forecast_is_diagnostic_only")
    if regime_result.get("available") is not True:
        unsupported.append("institutional_regime_unavailable")
    if vrp_gate.get("available") is not True:
        unsupported.append("vrp_gate_unavailable")

    return {
        "adapter_version": "medallion-strategy-context-adapter@1",
        "symbol": symbol,
        "market_as_of": market_clock.isoformat(),
        "knowledge_cutoff": knowledge_clock.isoformat(),
        "feature_set_version": document.get("feature_set_version"),
        "market_features": {
            "spot": _number(option_feature.get("spot")),
            "expiry": option_feature.get("expiry"),
            "atm_iv": _number(option_feature.get("atm_iv")),
            "pcr": _number(option_feature.get("pcr")),
            "total_call_oi": option_feature.get("call_oi"),
            "total_put_oi": option_feature.get("put_oi"),
            "expected_move_pct": _number(option_feature.get("expected_move")),
            "straddle_price": _number(option_feature.get("straddle")),
            "daily_close": _number(spot_features.get("close")),
            "daily_rv21_annualized": _number(
                spot_features.get("realized_volatility_21d_annualized")
            ),
        },
        "multi_timeframe": dict(timeframe_features),
        "har_rv": {
            "forecast_annualized_volatility": _number(
                har_forecast.get("forecast_annualized_volatility")
            ),
            "diagnostic_only": har_forecast.get("diagnostic_only"),
            "gate_eligible": har_forecast.get("gate_eligible"),
        },
        "vrp": {
            "available": vrp_gate.get("available"),
            "passed": vrp_gate.get("passed"),
            "variance_risk_premium": _number(
                vrp_gate.get("variance_risk_premium")
            ),
            "reasons": list(vrp_gate.get("reasons", []))
            if isinstance(vrp_gate.get("reasons"), list)
            else [],
        },
        "institutional_regime": {
            "available": regime_result.get("available"),
            "regime_label": regime_result.get("regime_label"),
            "reason": regime_result.get("reason"),
        },
        "option_chain": {
            "expiry": option_feature.get("expiry"),
            "expiries": [record["expiry"] for record in option_records],
            "expiry_count": len(option_records),
            "timestamp": option_feature.get("ts"),
            "observation_count": sum(
                count
                for record in option_records
                if type(count := _mapping(record["feature"], "OPTION_CHAIN_FEATURE").get("observation_count")) is int
            ),
            "quote_mark_count": quote_mark_count,
            "quote_marks_available": quote_marks_available,
        },
        "member_build_ids": {
            family: _mapping(members[family], f"{family.upper()}_MEMBER").get("build_id")
            for family in MEMBER_KEYS
        },
        "evidence": evidence,
        "decision_eligibility_asserted": False,
        "execution_ready": False,
        "unsupported_reasons": unsupported,
    }


def build_chain_snapshots_from_medallion_context(
    document: Mapping[str, Any],
) -> list[ChainSnapshot]:
    """Build one exact ChainSnapshot per expiry in a verified Gold cohort."""
    projection = adapt_medallion_decision_context(document)
    if projection["option_chain"]["quote_marks_available"] is not True:
        raise MedallionStrategyContextRejected(
            "STRATEGY_CONTEXT_COMPLETE_QUOTE_MARKS_REQUIRED"
        )
    members = _mapping(document.get("members"), "MEMBERS")
    option_member = _mapping(members.get("option_chain"), "OPTION_CHAIN_MEMBER")
    option_payload = _mapping(option_member.get("payload"), "OPTION_CHAIN_PAYLOAD")
    records = _option_chain_records(option_payload, symbol=str(document["symbol"]))
    symbol = str(document["symbol"])
    cohort_build_id = str(option_member.get("build_id"))
    snapshots: list[ChainSnapshot] = []
    seen_tokens: set[int] = set()
    for record in records:
        feature = _mapping(record["feature"], "OPTION_CHAIN_FEATURE")
        quote_marks = record["quote_marks"]
        bronze = _mapping(record["bronze_pins"], "OPTION_CHAIN_BRONZE_PINS")
        if not isinstance(quote_marks, list) or not quote_marks:
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_QUOTE_MARKS_INVALID")
        spot = _number(feature.get("spot"))
        if spot is None or spot <= 0:
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_SPOT_INVALID")
        try:
            snapshot_expiry = date.fromisoformat(str(record["expiry"]))
            snapshot_ts = datetime.fromisoformat(str(feature["ts"]))
        except (KeyError, TypeError, ValueError) as exc:
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_CLOCK_INVALID") from exc
        if snapshot_ts.tzinfo is None or snapshot_ts.utcoffset() is None:
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_CLOCK_INVALID")
        quotes: list[OptionQuote] = []
        for item in quote_marks:
            mark = _mapping(item, "QUOTE_MARK")
            try:
                mark_ts = datetime.fromisoformat(str(mark["ts"]))
                mark_expiry = date.fromisoformat(str(mark["expiry"]))
                option_type = OptionType(str(mark["option_type"]))
                token = mark["instrument_token"]
                lot_size = mark["lot_size"]
                strike = mark["strike"]
            except (KeyError, TypeError, ValueError) as exc:
                raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_QUOTE_MARK_INVALID") from exc
            if (
                mark_ts.tzinfo is None
                or mark_ts.utcoffset() is None
                or mark_ts.astimezone(snapshot_ts.tzinfo) != snapshot_ts
                or mark_expiry != snapshot_expiry
                or mark.get("underlying") != symbol
                or mark.get("quality_status") != "VALID"
                or type(token) is not int
                or token <= 0
                or type(lot_size) is not int
                or lot_size <= 0
                or isinstance(strike, bool)
                or not isinstance(strike, (int, float))
                or strike <= 0
                or token in seen_tokens
                or not isinstance(mark.get("tradingsymbol"), str)
                or not mark["tradingsymbol"]
            ):
                raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_QUOTE_MARK_COHORT_INVALID")
            seen_tokens.add(token)
            instrument = Instrument(
                tradingsymbol=mark["tradingsymbol"],
                instrument_token=token,
                underlying=symbol,
                expiry=mark_expiry,
                strike=float(strike),
                option_type=option_type,
                lot_size=lot_size,
            )
            quotes.append(
                OptionQuote(
                    instrument=instrument,
                    instrument_token=token,
                    ltp=_number(mark.get("ltp")),
                    bid=_number(mark.get("bid")),
                    ask=_number(mark.get("ask")),
                    volume=int(mark["volume"]) if type(mark.get("volume")) is int else None,
                    oi=int(mark["oi"]) if type(mark.get("oi")) is int else None,
                    iv=_number(mark.get("iv")),
                    delta=_number(mark.get("delta")),
                    gamma=_number(mark.get("gamma")),
                    vega=_number(mark.get("vega")),
                    theta=_number(mark.get("theta")),
                    exchange_ts=mark_ts,
                )
            )
        if len(quotes) != feature.get("observation_count"):
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_QUOTE_MARK_COUNT_MISMATCH")
        acquisition_id = bronze.get("snapshot_id")
        if not isinstance(acquisition_id, str) or not acquisition_id:
            raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_BRONZE_SNAPSHOT_PIN_INVALID")
        snapshots.append(
            ChainSnapshot(
                run_id=f"{cohort_build_id}:{snapshot_expiry.isoformat()}",
                acquisition_id=acquisition_id,
                ts=snapshot_ts,
                underlying=symbol,
                spot=spot,
                expiry=snapshot_expiry,
                quotes=quotes,
            )
        )
    return snapshots


def build_chain_snapshot_from_medallion_context(
    document: Mapping[str, Any],
) -> ChainSnapshot:
    """Compatibility wrapper returning the nearest-expiry snapshot from a cohort."""
    snapshots = build_chain_snapshots_from_medallion_context(document)
    if not snapshots:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_EXPIRIES_MISSING")
    return snapshots[0]


def build_market_features_from_medallion_context(
    document: Mapping[str, Any],
    *,
    expiry: date | None = None,
) -> MarketFeatures:
    """Build legacy-compatible MarketFeatures from one exact Gold expiry member."""
    projection = adapt_medallion_decision_context(document)
    members = _mapping(document.get("members"), "MEMBERS")
    option_member = _mapping(members.get("option_chain"), "OPTION_CHAIN_MEMBER")
    option_payload = _mapping(option_member.get("payload"), "OPTION_CHAIN_PAYLOAD")
    records = _option_chain_records(option_payload, symbol=str(document["symbol"]))
    selected = next(
        (
            record for record in records
            if expiry is None or record["expiry"] == expiry.isoformat()
        ),
        None,
    )
    if selected is None:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_OPTION_CHAIN_EXPIRY_UNAVAILABLE")
    feature = _mapping(selected["feature"], "OPTION_CHAIN_FEATURE")
    har_member = _mapping(document["members"]["har_rv"], "HAR_RV_MEMBER")
    har_payload = _mapping(har_member.get("payload"), "HAR_RV_PAYLOAD")
    daily_rv = _mapping(har_payload.get("daily_rv"), "DAILY_RV")
    spot = _number(feature.get("spot"))
    expiry_value = selected.get("expiry")
    if not isinstance(spot, float) or spot <= 0 or not isinstance(expiry_value, str):
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_MARKET_FEATURES_INCOMPLETE")
    try:
        expiry_date = date.fromisoformat(expiry_value)
        market_clock = datetime.fromisoformat(str(feature["ts"]))
    except (KeyError, ValueError) as exc:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_MARKET_FEATURES_CLOCK_INVALID") from exc
    if market_clock.tzinfo is None or market_clock.utcoffset() is None:
        raise MedallionStrategyContextRejected("STRATEGY_CONTEXT_MARKET_FEATURES_CLOCK_INVALID")
    expected_move_pct = _number(feature.get("expected_move"))
    return MarketFeatures(
        ts=market_clock,
        underlying=str(projection["symbol"]),
        spot=spot,
        expiry=expiry_date,
        atm_iv=_number(feature.get("atm_iv")),
        realized_vol=_number(daily_rv.get("annualized_realized_volatility_21d")),
        pcr=_number(feature.get("pcr")),
        total_call_oi=feature.get("call_oi") if type(feature.get("call_oi")) is int else None,
        total_put_oi=feature.get("put_oi") if type(feature.get("put_oi")) is int else None,
        straddle_price=_number(feature.get("straddle")),
        expected_move_pct=expected_move_pct,
        expected_move_points=(
            spot * expected_move_pct
            if isinstance(expected_move_pct, float)
            else None
        ),
        diagnostics={
            "source": "medallion_gold_decision_context",
            "bundle_id": document.get("bundle_id"),
            "member_build_ids": projection["member_build_ids"],
            "option_chain_expiry": expiry_value,
            "institutional_regime": projection["institutional_regime"],
            "vrp": projection["vrp"],
            "har_rv_forecast": projection["har_rv"],
            "decision_eligibility_asserted": False,
        },
    )

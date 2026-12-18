"""Paper decision loop: market data to post-trade review.


Flow:
market data -> analytics -> feature snapshot -> open-position monitoring
-> strategy proposal -> gates -> risk check -> paper order
-> independent leg positions -> marking/P&L -> exit evaluation
-> close -> post-trade review.
"""

from __future__ import annotations

import hashlib
import logging
import math
import time
from collections.abc import Callable
from datetime import UTC, date, datetime, timedelta
from datetime import time as dt_time
from pathlib import Path
from typing import Any, cast
from uuid import uuid4

from nse_quant.analytics.features import build_features
from nse_quant.analytics.internal_cm_iv30_contract import resolve_replayed_internal_iv30
from nse_quant.core.constants import IST
from nse_quant.core.evidence import EvidenceMode
from nse_quant.core.market_calendar import NSE_HOLIDAYS
from nse_quant.core.models import (
    ChainSnapshot,
    GateResult,
    LegPosition,
    MarketFeatures,
    OptionQuote,
    OrderSide,
    PaperOrder,
    PostTradeReview,
    StrategyPosition,
    StrategyPositionStatus,
    TradeProposal,
)
from nse_quant.core.regime_registry import REGIME_REGISTRY_VERSION, is_canonical_regime_label
from nse_quant.core.settings import IronCondorProfileSettings, Settings, get_settings
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.execution.broker import PaperBroker
from nse_quant.features.availability import FeatureAvailability
from nse_quant.features.availability_checker import (
    FeatureAvailabilityChecker,
)
from nse_quant.features.feature_gates import SpotFeatureGate
from nse_quant.features.feature_service import SpotFeatureService
from nse_quant.features.feature_store import FeatureStore
from nse_quant.ops.data_quality import DataQualityChecker, DataQualityReport
from nse_quant.ops.eligibility_alerts import EligibilityAlertManager
from nse_quant.ops.kill_switch import KillSwitch
from nse_quant.ops.live_snapshot import build_snapshot, write_live_snapshot
from nse_quant.ops.notifier import Notifier
from nse_quant.persistence.repositories import (
    DecisionRepository,
    PositionRepository,
)
from nse_quant.research.evidence_plugins.base import DecisionContext, EvidencePlugin
from nse_quant.research.evidence_plugins.event_impact import EventImpactMapper
from nse_quant.research.evidence_plugins.event_risk import EventRiskPlugin
from nse_quant.research.evidence_plugins.execution_quality import ExecutionQualityPlugin
from nse_quant.research.evidence_plugins.institutional_regime import InstitutionalRegimePlugin
from nse_quant.research.evidence_plugins.market_context import MarketContextPlugin
from nse_quant.research.evidence_plugins.market_structure import MarketStructurePlugin
from nse_quant.research.evidence_plugins.mutli_timeframe import MultiTimeframeTrendPlugin
from nse_quant.research.evidence_plugins.option_positioning import OptionPositioningPlugin
from nse_quant.research.evidence_plugins.registry import EvidencePluginRunner
from nse_quant.research.evidence_plugins.technical_indicators import TechnicalIndicatorsPlugin
from nse_quant.research.evidence_plugins.volume_flow import VolumeFlowPlugin
from nse_quant.research.har_realized_volatility import (
    CALIBRATION_MINIMUM_SAMPLES,
    HAR_RV_CALIBRATION_VERSION,
    build_daily_rv_observations,
    calibrate_har_rv_forecast_errors,
    forecast_har_rv_30d,
)
from nse_quant.research.regime_policy import RegimePolicy
from nse_quant.research.regime_policy_evaluation import resolve_effective_regimes
from nse_quant.research.regime_risk_policy import RegimeRiskLimits, build_regime_risk_limits
from nse_quant.research.variance_risk_premium import (
    HAR_RV_HORIZON_DAYS,
    HAR_RV_MEASURE,
    HAR_RV_METHOD,
    HAR_RV_VERSION,
    VRP_CALCULATION_VERSION,
    evaluate_variance_risk_premium,
    trailing_daily_realized_volatility,
)
from nse_quant.risk.risk_engine import RiskEngine
from nse_quant.strategy.canonical_risk_context import (
    canonical_regime_for_risk,
    canonical_risk_rejection,
)
from nse_quant.strategy.exit_engine import ExitEngine
from nse_quant.strategy.iron_condor import IronCondorMonitor
from nse_quant.strategy.medallion_context_adapter import (
    MedallionStrategyContextRejected,
    adapt_medallion_decision_context,
    build_chain_snapshots_from_medallion_context,
    build_market_features_from_medallion_context,
)
from nse_quant.strategy.timing_filters import MultiTimeframeTimingFilter

logger = logging.getLogger(__name__)


def _isoformat_utc(value: datetime) -> str:
    """Serialize aware timestamps consistently across live and snapshot stores."""
    return value.astimezone(UTC).isoformat()


def _build_decision_context_audit(
    record: object,
    *,
    status: str,
    reason: str,
    legacy_analytics_read: bool,
) -> dict[str, Any]:
    """Project immutable Gold/evidence pins into the durable decisions audit."""
    context = record if isinstance(record, dict) else {}
    payload = context.get("payload")
    document = payload if isinstance(payload, dict) else {}
    members = document.get("members")
    member_pins: dict[str, Any] = {}
    if isinstance(members, dict):
        for family, member in members.items():
            if not isinstance(member, dict):
                continue
            member_pins[str(family)] = {
                key: member.get(key)
                for key in (
                    "build_id",
                    "version",
                    "payload_sha256",
                    "source_manifest_sha256",
                    "job_id",
                    "source_pins",
                )
            }
    evidence = document.get("evidence")
    evidence_doc = evidence if isinstance(evidence, dict) else {}
    evaluations = evidence_doc.get("evaluations")
    evaluation_pins: dict[str, Any] = {}
    if isinstance(evaluations, dict):
        for family, reference in evaluations.items():
            if not isinstance(reference, dict):
                continue
            evaluation_pins[str(family)] = {
                key: reference.get(key)
                for key in (
                    "evaluation_id",
                    "evaluation_sha256",
                    "source_build_id",
                    "source_payload_sha256",
                    "role",
                )
            }
    policy = evidence_doc.get("policy_snapshot")
    policy_doc = policy if isinstance(policy, dict) else {}
    try:
        strategy_projection = adapt_medallion_decision_context(document)
        strategy_projection_status = "PROJECTED_OBSERVATION_ONLY"
    except MedallionStrategyContextRejected as exc:
        strategy_projection = None
        strategy_projection_status = str(exc)
    return {
        "status": status,
        "reason": reason,
        "bundle_id": context.get("bundle_id"),
        "payload_sha256": context.get("payload_sha256"),
        "symbol": document.get("symbol") or context.get("symbol"),
        "market_as_of": document.get("market_as_of"),
        "knowledge_cutoff": document.get("knowledge_cutoff"),
        "publication_seq": context.get("publication_seq"),
        "feature_set_version": document.get("feature_set_version"),
        "member_manifest_sha256": document.get("member_manifest_sha256"),
        "member_pins": member_pins,
        "evidence_registry_version": evidence_doc.get("registry_version"),
        "policy_snapshot_id": evidence_doc.get("policy_snapshot_id"),
        "policy_snapshot_sha256": evidence_doc.get("policy_snapshot_sha256"),
        "strategy_id": policy_doc.get("strategy_id"),
        "strategy_version_id": policy_doc.get("strategy_version_id"),
        "policy_id": policy_doc.get("policy_id"),
        "policy_version": policy_doc.get("policy_version"),
        "evaluation_pins": evaluation_pins,
        "strategy_projection_status": strategy_projection_status,
        "strategy_context_projection": strategy_projection,
        "decision_eligibility_asserted": False,
        "execution_authorized": False,
        "legacy_analytics_read": legacy_analytics_read,
    }


class DecisionLoop:
    def __init__(
        self,
        store: Any,
        provider: Any,
        broker: PaperBroker,
        run_id: str,
        settings: Settings,
        spot_instrument_token_resolver: Callable[[str], int] | None = None,
        feature_gate: SpotFeatureGate | None = None,
        live_snapshot_path: Path | None = None,
        kill_switch: KillSwitch | None = None,
        chain_snapshot_provider: Any | None = None,
        decisions_store: Any | None = None,
        paper_orders_store: Any | None = None,
        surface_iv30_provider: Callable[[str, datetime], dict[str, Any]] | None = None,
        decision_context_provider: Callable[[str, datetime], dict[str, Any] | None] | None = None,
        context_only_mode: bool = False,
    ) -> None:
        self.settings = settings if settings is not None else get_settings()
        # Context-only live mode has no market-data database dependency. It
        # consumes immutable published Gold context and the two owned
        # operational stores; replay/legacy runners retain split-store validation.
        split_store_mode = decisions_store is not None or paper_orders_store is not None
        if split_store_mode and (decisions_store is None or paper_orders_store is None):
            raise ValueError("split-store DecisionLoop requires both decisions_store and paper_orders_store")
        if context_only_mode and decision_context_provider is None:
            raise ValueError("context_only_DecisionLoop_requires_decision_context_provider")
        if context_only_mode:
            if store is not None:
                raise ValueError("context_only_DecisionLoop_must_not_receive_market_data_store")
            context_stores = (decisions_store, paper_orders_store)
            connections = tuple(getattr(item, "conn", None) for item in context_stores)
            if any(connection is None for connection in connections):
                raise ValueError("context_only_DecisionLoop_requires_owned_operational_stores")
            if len({id(connection) for connection in connections}) != 2:
                raise ValueError("context_only_DecisionLoop_requires_independent_operational_stores")
        elif split_store_mode:
            if chain_snapshot_provider is None:
                raise ValueError("split-store DecisionLoop requires an explicit chain_snapshot_provider")
            split_stores = (store, decisions_store, paper_orders_store)
            connections = tuple(getattr(item, "conn", None) for item in split_stores)
            if any(connection is None for connection in connections):
                raise ValueError("split-store DecisionLoop requires three connection-owning store adapters")
            if len({id(connection) for connection in connections}) != 3:
                raise ValueError("split-store DecisionLoop requires three independent database connections")
            market_role = getattr(getattr(store, "schema_role", None), "value", None)
            if market_role != "market_data" and getattr(store, "read_only", False) is not True:
                raise ValueError("split-store DecisionLoop requires a market-data store or read-only market snapshot")
        if split_store_mode:
            decision_role = getattr(getattr(decisions_store, "schema_role", None), "value", None)
            paper_role = getattr(getattr(paper_orders_store, "schema_role", None), "value", None)
            if decision_role != "decisions" or paper_role != "paper_orders":
                raise ValueError("split-store DecisionLoop requires decisions and paper_orders schema roles")
            decision_path = getattr(decisions_store, "path", None)
            paper_path = getattr(paper_orders_store, "path", None)
            if (decision_path is not None and paper_path is not None) and (
                Path(decision_path).resolve() == Path(paper_path).resolve()
            ):
                raise ValueError("split-store DecisionLoop requires distinct decisions and paper-orders databases")
        self.context_only_mode = context_only_mode
        self.store = store
        self.decisions_store = decisions_store if decisions_store is not None else store
        self.paper_orders_store = paper_orders_store if paper_orders_store is not None else store
        # Optional provider must replay one exact native surface recording against
        # its retained Bronze/Silver evidence. Absence is deliberately fail-closed.
        self.surface_iv30_provider = surface_iv30_provider
        # Live paper-loop entry evaluation is gated by a receipt-confirmed,
        # point-in-time Medallion context. The relay currently asserts that
        # contexts are not decision-eligible, so receipt alone cannot enable entries.
        self.decision_context_provider = decision_context_provider
        self._persist_feature_snapshots = not split_store_mode
        plugins: list[EvidencePlugin] = []
        if not context_only_mode:
            if self.settings.evidence.enabled:
                mtf = self.settings.evidence.plugins.multi_timeframe

                if mtf.enabled:
                    plugins.append(
                        MultiTimeframeTrendPlugin(
                            store=store,
                            timeframes=mtf.timeframes,
                            history_limit=mtf.history_limit,
                        )
                    )
            if self.settings.evidence.plugins.event_risk.enabled:
                plugins.append(
                    EventRiskPlugin(
                        store=store,
                        settings=self.settings.evidence.plugins.event_risk,
                    )
                )

            if self.settings.evidence.plugins.technical_indicators.enabled:
                plugins.append(
                    TechnicalIndicatorsPlugin(
                        store=store,
                        settings=self.settings.evidence.plugins.technical_indicators,
                    )
                )

            if self.settings.evidence.plugins.volume_flow.enabled:
                plugins.append(
                    VolumeFlowPlugin(
                        store=store,
                        settings=self.settings.evidence.plugins.volume_flow,
                    )
                )

            if self.settings.evidence.plugins.option_positioning.enabled:
                plugins.append(
                    OptionPositioningPlugin(
                        store=store,
                        settings=self.settings.evidence.plugins.option_positioning,
                    )
                )

            if self.settings.evidence.plugins.market_structure.enabled:
                plugins.append(
                    MarketStructurePlugin(
                        store=store,
                        settings=self.settings.evidence.plugins.market_structure,
                    )
                )

            if self.settings.evidence.enabled and self.settings.evidence.plugins.market_context.enabled:
                plugins.append(
                    MarketContextPlugin(
                        store=store,
                        settings=self.settings.evidence.plugins.market_context,
                    )
                )

            execution_quality = self.settings.evidence.plugins.execution_quality
            if self.settings.evidence.enabled and execution_quality.enabled:
                plugins.append(
                    ExecutionQualityPlugin(
                        settings=execution_quality,
                    )
                )

            institutional_regime = self.settings.evidence.plugins.institutional_regime
            if self.settings.evidence.enabled and institutional_regime.enabled:
                plugins.append(
                    InstitutionalRegimePlugin(
                        store=store,
                        settings=institutional_regime,
                    )
                )

            if self.settings.evidence.enabled and self.settings.evidence.plugins.event_impact.enabled:
                plugins.append(
                    EventImpactMapper(
                        store=store,
                        settings=self.settings.evidence.plugins.event_impact,
                    )
                )

        self.evidence_runner = EvidencePluginRunner(plugins)
        self.provider = provider
        self.broker = broker
        self.run_id = run_id
        self._current_strategy_eligibility: dict[str, Any] | None = None
        # Cast the intentionally absent legacy services to their legacy types;
        # context-only run_once returns before any of these can be accessed.
        self.feature_store = cast(FeatureStore, None) if context_only_mode else FeatureStore(store.conn)
        self.decisions = DecisionRepository(self.decisions_store.conn)
        self.positions = PositionRepository(self.paper_orders_store.conn)
        self.risk = RiskEngine(
            self.paper_orders_store.conn,
            self.settings,
            self.positions,
            risk_settings=self.settings.risk,
        )
        self.exit_engine = ExitEngine(self.settings.get_effective_exit_settings("iron_condor_monitor"))
        self.strategy = IronCondorMonitor(self.settings)
        self.quality_checker = DataQualityChecker(
            stale_seconds=self.settings.runtime.stale_seconds,
        )
        self.feature_service = (
            cast(SpotFeatureService, None)
            if context_only_mode
            else SpotFeatureService(
                store=store,
                max_age_seconds=int(self.settings.runtime.stale_seconds),
            )
        )
        self.feature_gate = feature_gate or SpotFeatureGate(
            max_age_seconds=int(self.settings.runtime.stale_seconds),
        )
        self._spot_instrument_token_resolver = spot_instrument_token_resolver or self._default_spot_token_resolver
        self.availability_checker = (
            cast(FeatureAvailabilityChecker, None) if context_only_mode else FeatureAvailabilityChecker(store)
        )
        self._live_snapshot_path = live_snapshot_path
        self.eligibility_alerts = EligibilityAlertManager(self.decisions)
        self.kill_switch = kill_switch or KillSwitch()
        # Chain-snapshot source. When an explicit chain_snapshot_provider is
        # supplied (e.g. PersistedChainSnapshotProvider fed by the paper loop's
        # background capture thread), snapshots are already persisted and are
        # not re-written. Otherwise the injected provider is used directly and
        # its snapshot is persisted to option_stream, as before 28b93f3.
        # self.provider is never replaced, so spot-token resolution and other
        # provider capabilities are preserved.
        self.chain_snapshot_provider = chain_snapshot_provider
        self._persist_fetched_snapshots = chain_snapshot_provider is None
        # trading date so the 15-second decision loop does not refit it each cycle.
        # HAR-RV and prior-session trailing RV depend only on completed prior
        # sessions; cache both for the trading date so the 15-second loop does
        # not refit or re-query DuckDB each cycle.
        self._har_rv_cache: dict[
            tuple[int, date, int],
            tuple[float | None, dict[str, Any], dict[str, Any]],
        ] = {}
        self._cycle_regime_cache: tuple[str, datetime, dict[str, Any] | None, dict[str, Any] | None] | None = None

    def run_once(
        self,
        as_of: datetime | None = None,
        *,
        market_events: list[Any] | None = None,
        market_event_state: dict[int, Any] | None = None,
    ) -> dict[str, Any]:
        """Run one cycle and return a stable result shape on every exit path."""
        result = self._run_once(
            as_of=as_of,
            market_events=market_events,
            market_event_state=market_event_state,
        )
        result.setdefault("position_outcomes", [])
        return result

    def _run_once(
        self,
        as_of: datetime | None = None,
        *,
        market_events: list[Any] | None = None,
        market_event_state: dict[int, Any] | None = None,
    ) -> dict[str, Any]:
        decision_ts = as_of or datetime.now(UTC)
        if decision_ts.tzinfo is None or decision_ts.utcoffset() is None:
            raise ValueError("decision_loop_as_of_must_be_timezone_aware")
        decision_ts = decision_ts.astimezone(UTC)
        self._current_strategy_eligibility = None
        if self.kill_switch.is_active():
            return self.handle_kill_switch()
        symbol = self.settings.market_data.default_symbol
        market_event_audit: dict[str, Any] | None = None
        if market_events:
            event_session = market_events[0].session_id
            event_sequences = [int(event.sequence) for event in market_events]
            event_times = [event.received_at.astimezone(UTC) for event in market_events]
            event_age_seconds = [(decision_ts - received_at).total_seconds() for received_at in event_times]
            continuity_ok = all(event.session_id == event_session for event in market_events)
            continuity_ok = continuity_ok and all(
                event_sequences[index] == event_sequences[index - 1] + 1 for index in range(1, len(event_sequences))
            )
            freshness_ok = all(
                age >= 0 and age <= float(self.settings.runtime.stale_seconds) for age in event_age_seconds
            )
            market_event_audit = {
                "session_id": event_session,
                "event_count": len(market_events),
                "first_sequence": event_sequences[0],
                "last_sequence": event_sequences[-1],
                "instrument_tokens": sorted({int(event.instrument_token) for event in market_events}),
                "first_received_at": min(event_times).isoformat(),
                "last_received_at": max(event_times).isoformat(),
                "oldest_event_age_seconds": max(event_age_seconds),
                "hot_state_instrument_count": len(market_event_state or {}),
                "hot_state_last_sequence": max(
                    (int(event.sequence) for event in (market_event_state or {}).values()),
                    default=0,
                ),
                "continuity_valid": continuity_ok,
                "freshness_valid": freshness_ok,
                "decision_trigger": "live_market_event",
                "decision_eligibility_asserted": False,
                "execution_authorized": False,
                "legacy_analytics_read": False,
            }
            if not continuity_ok or not freshness_ok:
                market_event_audit["status"] = "REJECTED"
                market_event_audit["reason"] = (
                    "event_batch_sequence_invalid" if not continuity_ok else "event_batch_stale_or_future"
                )
                self.decisions.save_system_event(
                    run_id=self.run_id,
                    event_type="decision_market_event_batch_rejected",
                    payload=market_event_audit,
                )
                return {
                    "status": "decision_event_batch_rejected",
                    "symbol": symbol,
                    "market_event_batch": market_event_audit,
                    "legacy_analytics_read": False,
                }
            if self.context_only_mode:
                spot_events: list[tuple[Any, dict[str, Any]]] = []
                for event in (market_event_state or {}).values():
                    payload = event.payload()
                    if payload.get("event_kind") == "spot" and payload.get("underlying") == symbol:
                        spot_events.append((event, payload))
                if not spot_events:
                    market_event_audit["status"] = "BLOCKED"
                    market_event_audit["reason"] = "live_spot_hot_state_unavailable"
                    self.decisions.save_system_event(
                        run_id=self.run_id,
                        event_type="decision_market_event_state_rejected",
                        payload=market_event_audit,
                    )
                    return {
                        "status": "decision_event_spot_state_unavailable",
                        "symbol": symbol,
                        "market_event_batch": market_event_audit,
                        "legacy_analytics_read": False,
                    }
                latest_spot_event, spot_payload = max(spot_events, key=lambda item: item[0].received_at)
                spot_age_seconds = (decision_ts - latest_spot_event.received_at.astimezone(UTC)).total_seconds()
                spot_ltp = spot_payload.get("ltp")
                if spot_ltp is None:
                    spot_price = 0.0
                else:
                    try:
                        spot_price = float(spot_ltp)
                    except (TypeError, ValueError):
                        spot_price = 0.0
                spot_state_valid = (
                    math.isfinite(spot_price)
                    and spot_price > 0
                    and 0 <= spot_age_seconds <= float(self.settings.runtime.stale_seconds)
                )
                market_event_audit["spot_state"] = {
                    "instrument_token": latest_spot_event.instrument_token,
                    "ltp": spot_price if math.isfinite(spot_price) else None,
                    "received_at": latest_spot_event.received_at.astimezone(UTC).isoformat(),
                    "age_seconds": spot_age_seconds,
                    "fresh_and_valid": spot_state_valid,
                }
                if not spot_state_valid:
                    market_event_audit["status"] = "BLOCKED"
                    market_event_audit["reason"] = "live_spot_hot_state_stale_or_invalid"
                    self.decisions.save_system_event(
                        run_id=self.run_id,
                        event_type="decision_market_event_state_rejected",
                        payload=market_event_audit,
                    )
                    return {
                        "status": "decision_event_spot_state_invalid",
                        "symbol": symbol,
                        "market_event_batch": market_event_audit,
                        "legacy_analytics_read": False,
                    }
            market_event_audit["status"] = "APPLIED_TO_HOT_STATE"
            self.decisions.save_system_event(
                run_id=self.run_id,
                event_type="decision_market_event_batch",
                payload=market_event_audit,
            )

        # The live context-only consumer must establish the published context
        # before any legacy feature/evidence read. Open positions are monitored
        # only from complete, fresh Gold leg quotes; there is no legacy fallback.
        open_positions: list[StrategyPosition] | None = None
        if self.decision_context_provider is not None:
            open_positions = self.positions.get_open_strategy_positions()
        if self.decision_context_provider is not None and not open_positions:
            try:
                decision_context = self.decision_context_provider(symbol, decision_ts)
            except Exception as exc:  # noqa: BLE001
                decision_context = None
                context_status = "decision_context_unavailable"
                context_reason = f"decision_context_read_failed:{type(exc).__name__}"
            else:
                context_payload = decision_context.get("payload") if isinstance(decision_context, dict) else None
                if not isinstance(context_payload, dict):
                    context_status = "decision_context_unavailable"
                    context_reason = "receipt_confirmed_context_missing"
                elif (
                    not isinstance(decision_context, dict)
                    or context_payload.get("publication_asserted") is not True
                    or context_payload.get("decision_eligibility_asserted") is not True
                    or decision_context.get("decision_eligibility_asserted") is not True
                ):
                    context_status = "decision_context_not_eligible"
                    context_reason = "published_context_does_not_assert_decision_eligibility"
                else:
                    context_status = "decision_context_contract_unapproved"
                    context_reason = "eligible_context_requires_approved_strategy_adapter"

            context_audit = _build_decision_context_audit(
                decision_context,
                status=context_status,
                reason=context_reason,
                legacy_analytics_read=False,
            )
            self.decisions.save_system_event(
                run_id=self.run_id,
                event_type="decision_context_entry_gate",
                payload=context_audit,
            )
            return {
                "status": context_status,
                "symbol": symbol,
                "decision_context": context_audit,
                "market_event_batch": market_event_audit,
                "legacy_analytics_read": False,
            }

        monitoring_context: dict[str, Any] | None = None
        if self.decision_context_provider is not None:
            try:
                monitoring_context = self.decision_context_provider(symbol, decision_ts)
            except Exception:  # noqa: BLE001
                monitoring_context = None
            monitoring_payload = monitoring_context.get("payload") if isinstance(monitoring_context, dict) else None
            if (
                isinstance(monitoring_context, dict)
                and isinstance(monitoring_payload, dict)
                and monitoring_payload.get("publication_asserted") is True
                and monitoring_payload.get("decision_eligibility_asserted") is False
                and monitoring_context.get("decision_eligibility_asserted") is False
            ):
                assert open_positions is not None
                try:
                    gold_snapshots = build_chain_snapshots_from_medallion_context(monitoring_payload)
                    outcomes: list[dict[str, Any]] = []
                    stale_marks = 0
                    monitored_position_ids: set[str] = set()
                    for gold_snapshot in gold_snapshots:
                        expiry_positions = [
                            position
                            for position in open_positions
                            if position.underlying == symbol and position.expiry == gold_snapshot.expiry
                        ]
                        if not expiry_positions:
                            continue
                        quote_keys = {
                            (quote.instrument.option_type.value, quote.instrument.strike)
                            for quote in gold_snapshot.quotes
                        }
                        leg_positions_by_id: dict[str, list[LegPosition]] = {}
                        coverage_complete = True
                        for position in expiry_positions:
                            leg_positions = self.positions.get_leg_positions(position.strategy_position_id)
                            if not leg_positions or any(
                                (leg.instrument.option_type.value, leg.instrument.strike) not in quote_keys
                                for leg in leg_positions
                            ):
                                coverage_complete = False
                                break
                            leg_positions_by_id[position.strategy_position_id] = leg_positions
                        if not coverage_complete:
                            continue
                        gold_features = build_market_features_from_medallion_context(
                            monitoring_payload,
                            expiry=gold_snapshot.expiry,
                        )
                        gold_quality = self.quality_checker.assess(gold_snapshot, now=decision_ts)
                        if not gold_quality.is_usable:
                            continue
                        expiry_outcomes, expiry_stale_marks = self._monitor_open_positions(
                            snapshot=gold_snapshot,
                            features=gold_features,
                            quality=gold_quality,
                            strategy_positions=expiry_positions,
                            leg_positions_by_id=leg_positions_by_id,
                        )
                        outcomes.extend(expiry_outcomes)
                        stale_marks += expiry_stale_marks
                        monitored_position_ids.update(position.strategy_position_id for position in expiry_positions)
                except MedallionStrategyContextRejected:
                    outcomes = []
                    monitored_position_ids = set()
                    stale_marks = 0
                if open_positions and len(monitored_position_ids) == len(open_positions):
                    context_audit = _build_decision_context_audit(
                        monitoring_context,
                        status="gold_context_position_monitoring",
                        reason="complete_fresh_leg_quote_coverage_across_expiries",
                        legacy_analytics_read=False,
                    )
                    self.decisions.save_system_event(
                        run_id=self.run_id,
                        event_type="decision_context_position_monitoring",
                        payload=context_audit,
                    )
                    return {
                        "status": "monitoring_open_positions_gold_context",
                        "symbol": symbol,
                        "position_outcomes": outcomes,
                        "stale_marks": stale_marks,
                        "legacy_analytics_read": False,
                        "decision_context": context_audit,
                    }

        if getattr(self, "context_only_mode", False):
            if open_positions is None:
                open_positions = self.positions.get_open_strategy_positions()
            context_status = (
                "decision_context_unavailable"
                if monitoring_context is None
                else "gold_context_position_monitoring_unavailable"
            )
            context_reason = (
                "receipt_confirmed_fresh_context_unavailable"
                if monitoring_context is None
                else "gold_leg_quote_coverage_or_quality_incomplete"
            )
            context_audit = _build_decision_context_audit(
                monitoring_context,
                status=context_status,
                reason=context_reason,
                legacy_analytics_read=False,
            )
            self.decisions.save_system_event(
                run_id=self.run_id,
                event_type="decision_context_position_monitoring_blocked",
                payload=context_audit,
            )
            return {
                "status": context_status,
                "symbol": symbol,
                "open_positions": len(open_positions),
                "reason": context_reason,
                "legacy_analytics_read": False,
                "decision_context": context_audit,
            }

        spot_feature_snapshot = self.feature_service.latest(symbol)
        provider_token = self._resolve_spot_instrument_token(symbol)
        availability = self.availability_checker.evaluate(
            symbol=symbol,
            instrument_token=provider_token,
            as_of=decision_ts,
        )

        regime_policy: dict[str, Any] | None = None
        total_stale_marks = 0
        persisted_rows = 0

        self.decisions_store.write_feature_availability_result(
            gate_result_id=uuid4().hex,
            ts=decision_ts,
            run_id=self.run_id,
            symbol=symbol,
            passed=availability.core_status == FeatureAvailability.READY,
            reasons=availability.reasons,
            checks={
                "core_status": availability.core_status.value,
                "htf_status": availability.htf_status.value,
                "iv_status": availability.iv_status.value,
                "overall_status": availability.overall_status.value,
                "observations": availability.observations,
                "missing": availability.missing,
                "enforced": (self.settings.research.enforce_feature_availability),
            },
        )

        availability_enforced = self.settings.research.enforce_feature_availability

        if availability_enforced and availability.core_status != FeatureAvailability.READY:
            return {
                "status": "feature_availability_rejected",
                "symbol": symbol,
                "reasons": availability.reasons,
                "checks": {
                    "core_status": availability.core_status.value,
                    "htf_status": availability.htf_status.value,
                    "iv_status": availability.iv_status.value,
                    "overall_status": (availability.overall_status.value),
                },
            }

        if availability_enforced and not availability.can_evaluate_new_entries:
            open_positions = self.positions.get_open_strategy_positions()

            if not open_positions:
                return {
                    "status": "warming_up",
                    "symbol": symbol,
                    "reasons": availability.reasons,
                    "checks": {
                        "overall_status": (availability.overall_status.value),
                        "observations": availability.observations,
                    },
                }

            # Continue only through open-position monitoring/exits.
            return self._monitor_and_exit_only(
                symbol=symbol,
                availability=availability,
                instrument_token=provider_token,
            )
        gate = self.feature_gate.evaluate(spot_feature_snapshot, as_of=decision_ts)

        self.decisions_store.write_feature_gate_result(
            gate_result_id=uuid4().hex,
            ts=decision_ts,
            run_id=self.run_id,
            symbol=symbol,
            passed=gate.passed,
            reasons=gate.reasons,
            checks=gate.checks,
        )

        if not gate.passed:
            return {
                "status": "feature_gate_rejected",
                "symbol": symbol,
                "reasons": gate.reasons,
                "checks": gate.checks,
                "evidence": {},
            }

        t0 = time.perf_counter()
        snapshots = self._fetch_chain_snapshots()
        logger.info("chain_snapshots_seconds=%.3f", time.perf_counter() - t0)

        if not snapshots:
            return {
                "status": "no_complete_chain_snapshot",
                "symbol": symbol,
                "reasons": ["No complete option-chain snapshots available"],
                "checks": [],
                "evidence": {},
            }

        snapshot = snapshots[0]
        # An explicit as_of is a replay boundary and must reject any snapshot
        # published after it. In a live cycle, however, the chain is acquired
        # after run_once starts; comparing its timestamp with the cycle-start
        # clock would reject every normally timestamped provider response.
        # For live calls, validate against wall-clock time at acquisition.
        snapshot_time_reference = decision_ts if as_of is not None else datetime.now(UTC)
        if snapshot.ts.astimezone(UTC) > snapshot_time_reference:
            return {
                "status": "future_chain_snapshot",
                "symbol": symbol,
                "reasons": ["chain_snapshot_after_decision_as_of"],
                "checks": [],
                "evidence": {},
            }
        persisted_rows = self._persist_snapshot(snapshot)

        expiry_count = len({quote.instrument.expiry for quote in snapshot.quotes})

        if expiry_count < self.settings.analytics.expiries_per_snapshot:
            return {
                "status": "incomplete_chain_snapshot",
                "symbol": symbol,
                "reasons": [f"Required {self.settings.analytics.expiries_per_snapshot} expiries; found {expiry_count}"],
                "checks": [],
                "evidence": {},
            }

        t0 = time.perf_counter()
        features, iv_history_count, evidence = self._build_features(snapshot, instrument_token=provider_token)
        timing_filter_result = evidence.get("timing_filter")

        if timing_filter_result is None:
            timing_filter_result = {
                "strategy_id": "unknown",
                "filter_name": "multi_timeframe_timing",
                "filter_version": "multi_timeframe_timing_v1",
                "mode": "observation",
                "status": "OBSERVE",
                "alignment": None,
                "size_multiplier": 1.0,
                "reasons": ["timing_filter_result_missing"],
                "details": {},
            }

            evidence["timing_filter"] = timing_filter_result

        logger.info("features_evidence_seconds=%.3f", time.perf_counter() - t0)

        # Diagnostics
        features.diagnostics["expected_move_inputs"] = self.build_expected_move_diagnostics(
            snapshot=snapshot,
            features=features,
            now=decision_ts,
        )

        quality: DataQualityReport = self.quality_checker.assess(
            snapshot,
            now=decision_ts,
        )
        position_outcomes, monitored_stale_marks = self._monitor_open_positions(
            snapshot=snapshot,
            features=features,
            quality=quality,
        )
        total_stale_marks += monitored_stale_marks

        if self._persist_feature_snapshots:
            self.feature_store.save(self.run_id, features)

        data_quality = {
            "is_usable": quality.is_usable,
            "stale": quality.stale,
            "missing_quotes": quality.missing_quotes,
            "missing_bid_ask": quality.missing_bid_ask,
            "zero_volume_legs": quality.zero_volume_legs,
            "issues": quality.issues,
            "warnings": quality.warnings,
        }

        self.decisions.save_decision(
            self.run_id,
            "data_quality",
            None,
            data_quality,
        )

        features.diagnostics["iv_smile"] = [
            {
                "strike": quote.instrument.strike,
                "option_type": quote.instrument.option_type.value,
                "iv": quote.iv,
            }
            for quote in snapshot.quotes
            if quote.iv is not None
        ]

        iv_history = {
            "observation_count": iv_history_count,
            "minimum_required": (self.settings.analytics.min_iv_history_observations),
            "mode": (
                "ENFORCED" if iv_history_count >= self.settings.analytics.min_iv_history_observations else "COLD_START"
            ),
        }

        profile = cast(
            IronCondorProfileSettings,
            self.settings.get_strategy_profile("iron_condor_monitor"),
        )
        open_positions = self.positions.get_open_strategy_positions()
        effective_risk = self.settings.get_effective_risk_settings("iron_condor_monitor")
        if len(open_positions) >= effective_risk.max_open_positions:
            return self._finish_cycle(
                status="max_open_positions",
                features=features,
                data_quality=data_quality,
                iv_history=iv_history,
                extra={
                    "open_positions": len(open_positions),
                    "position_outcomes": position_outcomes,
                    "persisted_option_rows": persisted_rows,
                },
            )

        if self.decision_context_provider is not None:
            try:
                decision_context = self.decision_context_provider(symbol, decision_ts)
            except Exception as exc:  # noqa: BLE001
                decision_context = None
                context_status = "decision_context_unavailable"
                context_reason = f"decision_context_read_failed:{type(exc).__name__}"
            else:
                context_payload = decision_context.get("payload") if isinstance(decision_context, dict) else None
                if not isinstance(context_payload, dict):
                    context_status = "decision_context_unavailable"
                    context_reason = "receipt_confirmed_context_missing"
                elif (
                    not isinstance(decision_context, dict)
                    or context_payload.get("publication_asserted") is not True
                    or context_payload.get("decision_eligibility_asserted") is not True
                    or decision_context.get("decision_eligibility_asserted") is not True
                ):
                    context_status = "decision_context_not_eligible"
                    context_reason = "published_context_does_not_assert_decision_eligibility"
                else:
                    context_status = "decision_context_contract_unapproved"
                    context_reason = "eligible_context_requires_approved_strategy_adapter"

            context_audit = _build_decision_context_audit(
                decision_context,
                status=context_status,
                reason=context_reason,
                legacy_analytics_read=True,
            )
            self.decisions.save_system_event(
                run_id=self.run_id,
                event_type="decision_context_entry_gate",
                payload=context_audit,
            )
            return self._finish_cycle(
                status=context_status,
                features=features,
                data_quality=data_quality,
                iv_history=iv_history,
                extra={
                    "decision_context": context_audit,
                    "position_outcomes": position_outcomes,
                    "persisted_option_rows": persisted_rows,
                    "evidence": evidence,
                },
            )

        timing_mode = EvidenceMode(timing_filter_result["mode"])
        timing_status = timing_filter_result["status"]
        _timing_size_multiplier = float(timing_filter_result["size_multiplier"])
        if timing_mode is EvidenceMode.HARD_GATE and timing_status == "BLOCK":
            return self._finish_cycle(
                status="timing_filter_rejected",
                features=features,
                data_quality=data_quality,
                iv_history=iv_history,
                extra={
                    "timing_filter": timing_filter_result,
                    "position_outcomes": position_outcomes,
                    "persisted_option_rows": persisted_rows,
                    "evidence": evidence,
                },
            )
        # Mandatory iron-condor VRP entry gate (charter section 7). Fails closed:
        # an unavailable VRP blocks a new entry exactly like a negative one.
        vrp_result = evidence.get("variance_risk_premium") or {}
        if vrp_result.get("applicable") and not vrp_result.get("gate_passed"):
            return self._finish_cycle(
                status="vrp_gate_rejected",
                features=features,
                data_quality=data_quality,
                iv_history=iv_history,
                extra={
                    "rejection_reason": (
                        "variance_risk_premium_unavailable"
                        if not vrp_result.get("available")
                        else (
                            "variance_risk_premium_estimator_not_gate_eligible"
                            if not vrp_result.get("estimator_gate_eligible")
                            else (
                                "variance_risk_premium_iv_not_gate_eligible"
                                if not vrp_result.get("implied_volatility_gate_eligible")
                                else "variance_risk_premium_below_minimum"
                            )
                        )
                    ),
                    "position_outcomes": position_outcomes,
                    "persisted_option_rows": persisted_rows,
                    "evidence": evidence,
                },
            )
        if self.settings.research.enforce_strategy_eligibility:
            cached_regime = self._cycle_regime_cache
            if cached_regime is not None and cached_regime[0] == symbol and cached_regime[1] == features.ts:
                market_regime, regime_policy = cached_regime[2], cached_regime[3]
            else:
                market_regime = self.store.get_market_regime_as_of(
                    symbol=symbol,
                    ts=features.ts,
                )
                regime_policy = self.store.latest_regime_policy(
                    symbol=symbol,
                    as_of=features.ts,
                )

            trend_regime = market_regime.get("trend_regime") if market_regime else None
            volatility_regime = market_regime.get("volatility_regime") if market_regime else None
            market_context_daily_trend_vol = (
                f"{trend_regime}|{volatility_regime}" if trend_regime and volatility_regime else None
            )
            market_context_source = "daily_market_regime" if market_context_daily_trend_vol else "unavailable"
            market_context_vocabulary = market_regime.get("regime_vocabulary") if market_regime else None

            strategy_id = "iron_condor_monitor"
            profile = self.settings.get_strategy_profile(strategy_id)

            if not isinstance(profile, IronCondorProfileSettings):
                raise TypeError(f"{strategy_id!r} must use IronCondorProfileSettings")

            effective_regimes, _regime_source, _policy_status = resolve_effective_regimes(
                profile,
                learned_policy=regime_policy,
            )

            # Charter section 6: iron-condor eligibility uses the full canonical
            # institutional regime_label. Daily/spot regimes (e.g. BULL|NORMAL)
            # are market context only and are never compared to the allowlist.
            institutional = self._institutional_regime_audit(evidence)
            eligibility_regime = institutional["regime_label"] if institutional["regime_label_eligible"] else None
            regime_allowed = eligibility_regime is not None and eligibility_regime in effective_regimes

            eligibility = self._evaluate_strategy_eligibility(
                profile=profile,
                features=features,
                iv_history_count=iv_history_count,
                regime_label=eligibility_regime or "UNKNOWN",
                regime_allowed=regime_allowed,
                regime_policy=regime_policy,
                regime_source="institutional_regime",
                effective_regimes=effective_regimes,
                market_context_daily_trend_vol=market_context_daily_trend_vol,
                market_context_source=market_context_source,
                market_context_vocabulary=market_context_vocabulary,
                classifier_version=institutional["classifier_version"],
                institutional_regime_audit=institutional,
            )
            eligibility_payload = eligibility.model_dump(mode="json")
            self._current_strategy_eligibility = eligibility_payload

            self.decisions.save_decision(
                self.run_id,
                "strategy_eligibility",
                None,
                {"gate": eligibility_payload},
            )
            self.decisions.save_gate_result(
                self.run_id,
                eligibility,
                strategy=strategy_id,
            )

            self.eligibility_alerts.evaluate(
                run_id=self.run_id,
                eligibility=eligibility_payload,
                notify=self._send_eligibility_alert,
            )
            if not eligibility.passed:
                return self._finish_cycle(
                    status="strategy_eligibility_rejected",
                    features=features,
                    data_quality=data_quality,
                    iv_history=iv_history,
                    gates=[eligibility],
                    extra={
                        "strategy_id": "iron_condor_monitor",
                        "rejection_reason": eligibility.reason,
                        "position_outcomes": position_outcomes,
                        "persisted_option_rows": persisted_rows,
                        "evidence": evidence,
                    },
                )

        proposal, gates = self.strategy.evaluate(
            snapshot,
            features,
            iv_history_count=iv_history_count,
        )

        if proposal:
            self.decisions.save_gate_results(
                self.run_id,
                proposal,
                gates,
            )

        if proposal is None:
            return self._finish_cycle(
                status="no_proposal",
                features=features,
                data_quality=data_quality,
                iv_history=iv_history,
                gates=gates,
                extra={
                    "position_outcomes": position_outcomes,
                    "persisted_option_rows": persisted_rows,
                    "evidence": evidence,
                },
            )

        self.decisions.save_decision(
            self.run_id,
            "signal",
            proposal,
            {
                "gates": [gate.model_dump(mode="json") for gate in gates],
                "proposal": proposal.model_dump(mode="json"),
            },
        )

        regime_limits = self._apply_regime_limits(
            current_regime=canonical_regime_for_risk(evidence) or "UNKNOWN",
            regime_policy=regime_policy,
        )

        regime_risk_decision = self.risk.apply_regime_limits(
            proposal=proposal,
            features=features,
            regime_limits=regime_limits,
        )
        self.decisions.save_risk_decision(
            self.run_id,
            proposal,
            regime_risk_decision,
        )
        if not regime_risk_decision.approved:
            return self._finish_cycle(
                status="regime_risk_rejected",
                features=features,
                data_quality=data_quality,
                iv_history=iv_history,
                proposal=proposal,
                extra={
                    "proposal_id": proposal.proposal_id,
                    "reasons": regime_risk_decision.reasons,
                    "position_outcomes": position_outcomes,
                    "persisted_option_rows": persisted_rows,
                    "evidence": evidence,
                },
            )

        if self.settings.safety.dry_run:
            self.decisions.save_decision(
                self.run_id,
                "dry_run_order_skipped",
                proposal,
                {"would_submit": True},
            )

            return self._finish_cycle(
                status="dry_run",
                features=features,
                data_quality=data_quality,
                iv_history=iv_history,
                proposal=proposal,
                extra={
                    "proposal_id": proposal.proposal_id,
                    "position_outcomes": position_outcomes,
                    "persisted_option_rows": persisted_rows,
                    "evidence": evidence,
                },
            )

        order = self.broker.submit(proposal)

        if order.status.value != "FILLED":
            self._persist_order(order)
            return self._finish_cycle(
                status=order.status.value,
                features=features,
                data_quality=data_quality,
                iv_history=iv_history,
                proposal=proposal,
                extra={
                    "proposal_id": proposal.proposal_id,
                    "reason": order.reject_reason,
                    "position_outcomes": position_outcomes,
                    "persisted_option_rows": persisted_rows,
                    "evidence": evidence,
                    "stale_marks": total_stale_marks,
                },
            )

        strategy_position, leg_positions = self._persist_filled_order_and_open_positions(
            proposal,
            order,
        )

        new_position_stale_marks = self._mark_positions(
            strategy_position=strategy_position,
            leg_positions=leg_positions,
            snapshot=snapshot,
        )

        total_stale_marks += new_position_stale_marks

        return self._finish_cycle(
            status="paper_filled",
            features=features,
            data_quality=data_quality,
            iv_history=iv_history,
            proposal=proposal,
            extra={
                "proposal_id": proposal.proposal_id,
                "strategy_position_id": strategy_position.strategy_position_id,
                "exit_reason": None,
                "position_outcomes": position_outcomes,
                "persisted_option_rows": persisted_rows,
                "evidence": evidence,
                "stale_marks": total_stale_marks,
            },
        )

    def _build_features(
        self, snapshot: ChainSnapshot, instrument_token: int
    ) -> tuple[MarketFeatures, int, dict[str, Any]]:
        iv_history = self.store.latest_iv_history(
            snapshot.underlying,
            as_of=snapshot.ts,
        )

        spot_history = self.store.latest_spot_closes(
            instrument_token=instrument_token,
            interval="1m",
            limit=60,
            as_of=snapshot.ts,
        )

        features = build_features(
            snapshot,
            iv_history,
            spot_history,
        )
        diagnostics = dict(features.diagnostics or {})
        diagnostics["option_leg_deltas"] = {
            str(quote.instrument_token): float(quote.delta) for quote in snapshot.quotes if quote.delta is not None
        }
        diagnostics.setdefault(
            "expected_shortfall",
            {
                "available": False,
                "complete": False,
                "gate_passed": False,
                "reason": "monte_carlo_expected_shortfall_evidence_not_connected",
            },
        )
        features = features.model_copy(update={"diagnostics": diagnostics})

        market_regime = self.store.get_market_regime_as_of(
            symbol=snapshot.underlying,
            ts=snapshot.ts,
        )

        current_regime = market_regime["regime"] if market_regime else "UNKNOWN"

        regime_policy = self.store.latest_regime_policy(
            symbol=snapshot.underlying,
            as_of=snapshot.ts,
        )
        self._cycle_regime_cache = (snapshot.underlying, snapshot.ts, market_regime, regime_policy)
        profile = cast(
            IronCondorProfileSettings,
            self.settings.get_strategy_profile("iron_condor_monitor"),
        )

        effective_regimes, _regime_source, _policy_status = resolve_effective_regimes(
            profile,
            learned_policy=regime_policy,
        )

        context = DecisionContext(
            run_id=self.run_id,
            symbol=snapshot.underlying,
            ts=snapshot.ts,
            features=features,
            snapshot=snapshot,
            iv_history_count=len(iv_history),
            current_regime=current_regime,
            effective_regimes=effective_regimes,
            regime_policy=regime_policy,
            spot_instrument_token=instrument_token,
        )

        evidence_results = self.evidence_runner.run(context)
        evidence = {result.plugin: result.payload for result in evidence_results}
        expected_shortfall = evidence.get("expected_shortfall")
        if not isinstance(expected_shortfall, dict):
            expected_shortfall = features.diagnostics.get("expected_shortfall")
        if not isinstance(expected_shortfall, dict):
            expected_shortfall = {
                "available": False,
                "complete": False,
                "gate_passed": False,
                "reason": "monte_carlo_expected_shortfall_evidence_not_connected",
            }
        evidence["expected_shortfall"] = expected_shortfall
        features = features.model_copy(
            update={
                "diagnostics": {
                    **dict(features.diagnostics or {}),
                    "expected_shortfall": expected_shortfall,
                }
            }
        )
        evidence_pins: dict[str, str] = {}
        for result in evidence_results:
            evidence_id = self.decisions_store.write_decision_evidence(
                run_id=self.run_id,
                ts=context.ts,
                symbol=context.symbol,
                plugin=result.plugin,
                evidence=result.payload,
            )
            if result.plugin in {"institutional_regime", "expected_shortfall"}:
                evidence_pins[result.plugin] = evidence_id
        evidence["_decision_evidence_pins"] = evidence_pins

        strategy_id = self._resolve_active_strategy_id()
        timing_filter = self._resolve_timing_filter(strategy_id)

        timing_result = timing_filter.evaluate(evidence.get("multi_timeframe_trend"))

        evidence["timing_filter"] = {
            "strategy_id": strategy_id,
            "filter_name": timing_result.filter_name,
            "filter_version": timing_result.filter_version,
            "mode": timing_result.mode.value,
            "status": timing_result.status.value,
            "alignment": timing_result.alignment,
            "size_multiplier": timing_result.size_multiplier,
            "reasons": timing_result.reasons,
            "details": timing_result.details,
        }
        evidence["variance_risk_premium"] = self._evaluate_vrp(
            strategy_id=strategy_id,
            features=features,
            snapshot=snapshot,
            instrument_token=instrument_token,
        )

        # Derived decision evidence is persisted alongside plugin evidence so
        # every decision can be replayed from decision_evidence alone.
        for plugin_name in ("timing_filter", "variance_risk_premium", "expected_shortfall"):
            if plugin_name == "expected_shortfall" and plugin_name in evidence_pins:
                continue
            evidence_id = self.decisions_store.write_decision_evidence(
                run_id=self.run_id,
                ts=context.ts,
                symbol=context.symbol,
                plugin=plugin_name,
                evidence=evidence[plugin_name],
            )
            if plugin_name == "expected_shortfall":
                evidence_pins[plugin_name] = evidence_id

        return features, len(iv_history), evidence

    def _finish_cycle(
        self,
        status: str,
        features: MarketFeatures,
        data_quality: dict[str, Any],
        iv_history: dict[str, Any],
        **details: Any,
    ) -> dict[str, Any]:
        proposal = details.get("proposal")
        gates = cast(list[Any] | None, details.get("gates"))
        extra = dict(cast(dict[str, Any] | None, details.get("extra")) or {})

        # Stage 1 audit: every decision that reached evidence retains regime,
        # RV/VRP, timing-filter, provenance, and outcome fields (charter s7/s8).
        cycle_evidence = extra.get("evidence")
        if isinstance(cycle_evidence, dict) and cycle_evidence:
            extra.setdefault("timing_filter", cycle_evidence.get("timing_filter"))
            extra.setdefault("variance_risk_premium", cycle_evidence.get("variance_risk_premium"))
            extra.setdefault("expected_shortfall", cycle_evidence.get("expected_shortfall"))
            extra["decision_audit"] = self._decision_audit(status=status, evidence=cycle_evidence)

        kill_switch_active = self.kill_switch.is_active()

        eligibility_gate = next(
            (gate for gate in (gates or []) if getattr(gate, "gate", None) == "strategy_eligibility"),
            None,
        )

        strategy_eligibility = (
            eligibility_gate.model_dump(mode="json")
            if eligibility_gate is not None
            else getattr(self, "_current_strategy_eligibility", None)
        )
        serialized_gates = [gate.model_dump(mode="json") for gate in (gates or [])]
        self.decisions.save_decision(
            self.run_id,
            status,
            proposal,
            {
                "gates": serialized_gates,
                "proposal": (proposal.model_dump(mode="json") if proposal is not None else None),
                **(extra or {}),
            },
        )
        write_live_snapshot(
            build_snapshot(
                features=features,
                open_positions=self.positions.get_open_strategy_positions(),
                kill_switch_active=kill_switch_active,
                loop_status=status,
                data_quality=data_quality,
                iv_history=iv_history,
                strategy_eligibility=strategy_eligibility,
            ),
            snapshot_path=self._live_snapshot_path,
        )

        return {
            "status": status,
            **(extra or {}),
            "gates": serialized_gates,
        }

    @staticmethod
    def _quote_lookup(
        snapshot: ChainSnapshot,
    ) -> dict[tuple[str, float], OptionQuote]:
        return {
            (
                quote.instrument.option_type.value,
                quote.instrument.strike,
            ): quote
            for quote in snapshot.quotes
        }

    def _persist_order(self, order: PaperOrder) -> None:
        self.paper_orders_store.conn.execute(
            """
            INSERT OR REPLACE INTO orders VALUES (
                ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            [
                order.order_id,
                datetime.now(UTC),
                self.run_id,
                order.proposal_id,
                order.strategy,
                "PaperBroker",
                order.status.value,
                order.limit_price,
                order.filled_price,
                order.filled_at,
                order.reject_reason,
                order.model_dump_json(),
            ],
        )

    def _persist_filled_order_and_open_positions(
        self,
        proposal: TradeProposal,
        order: PaperOrder,
    ) -> tuple[StrategyPosition, list[LegPosition]]:
        """Persist a simulated fill and its complete multi-leg position atomically."""
        if order.status.value != "FILLED":
            raise ValueError("only_filled_orders_can_open_positions")
        with self.positions.transaction():
            self._persist_order(order)
            return self._open_positions(proposal, order)

    def _open_positions(
        self,
        proposal: TradeProposal,
        order: PaperOrder,
    ) -> tuple[StrategyPosition, list[LegPosition]]:
        filled_at = order.filled_at or datetime.now(UTC)
        entry_price = order.filled_price or proposal.entry_limit_price
        if not proposal.legs:
            raise ValueError("Cannot open a position without legs")

        leg_entry_prices: list[float] = []
        for leg in proposal.legs:
            if leg.entry_price is None or leg.entry_price <= 0:
                raise ValueError(f"Missing or invalid entry premium for leg {leg.instrument.tradingsymbol}")
            leg_entry_prices.append(leg.entry_price)

        proposal_payload = proposal.model_dump(mode="json")

        metadata = {
            **proposal.metadata,
            "original_proposal": proposal_payload,
        }

        strategy_position = StrategyPosition(
            proposal_id=proposal.proposal_id,
            strategy=proposal.strategy,
            underlying=proposal.underlying,
            expiry=proposal.expiry,
            opened_at=filled_at,
            entry_price=entry_price,
            current_price=entry_price,
            thesis=proposal.thesis,
            metadata=metadata,
        )

        leg_positions: list[LegPosition] = []

        with self.positions.transaction():
            self.positions.create_strategy_position(strategy_position)

            for leg, leg_entry_price in zip(proposal.legs, leg_entry_prices, strict=True):
                leg_position = LegPosition(
                    leg_position_id=(f"{strategy_position.strategy_position_id}:{leg.instrument.tradingsymbol}"),
                    strategy_position_id=strategy_position.strategy_position_id,
                    proposal_id=proposal.proposal_id,
                    strategy=proposal.strategy,
                    instrument=leg.instrument,
                    side=leg.side,
                    lots=leg.lots,
                    opened_at=filled_at,
                    entry_price=leg_entry_price,
                    current_price=leg_entry_price,
                )

                self.positions.create_leg_position(leg_position)
                leg_positions.append(leg_position)

        return strategy_position, leg_positions

    def _mark_positions(
        self,
        strategy_position: StrategyPosition,
        leg_positions: list[LegPosition],
        snapshot: ChainSnapshot,
        quote_lookup: dict[tuple[str, float], OptionQuote] | None = None,
    ) -> int:
        """Update all leg marks and the parent position atomically."""
        lookup = quote_lookup if quote_lookup is not None else self._quote_lookup(snapshot)
        remaining_credit = 0.0
        unrealized_pnl = 0.0
        stale_marks = 0

        for leg_position in leg_positions:
            leg_position.mark_stale = False
            quote = lookup.get(
                (
                    leg_position.instrument.option_type.value,
                    leg_position.instrument.strike,
                )
            )
            mark = self._mark_price(quote)
            if mark is None:
                mark = leg_position.current_price or leg_position.entry_price
                leg_position.mark_stale = True
                stale_marks += 1
            leg_position.current_price = mark

            if leg_position.side == OrderSide.SELL:
                leg_pnl = (leg_position.entry_price - mark) * leg_position.quantity
                remaining_credit += mark * leg_position.quantity
            else:
                leg_pnl = (mark - leg_position.entry_price) * leg_position.quantity
                remaining_credit -= mark * leg_position.quantity

            leg_position.unrealized_pnl = leg_pnl
            unrealized_pnl += leg_pnl

        # Exit thresholds use non-negative strategy premium marks; signed leg cash
        # flows remain reflected in the P&L aggregation above.
        strategy_position.current_price = abs(remaining_credit)
        strategy_position.unrealized_pnl = unrealized_pnl
        leg_pnl_total = sum(leg_position.unrealized_pnl for leg_position in leg_positions)
        if abs(leg_pnl_total - strategy_position.unrealized_pnl) > 0.01:
            raise ValueError(
                "Strategy unrealized P&L does not match leg-level P&L: "
                f"strategy={strategy_position.unrealized_pnl}, "
                f"legs={leg_pnl_total}"
            )

        with self.positions.transaction():
            for leg_position in leg_positions:
                self.positions.update_leg_position(leg_position)
            self.positions.update_strategy_position(strategy_position)

        return stale_marks

    def handle_kill_switch(self) -> dict[str, Any]:
        """Handle a dashboard or CLI kill switch signal."""
        kill_switch_active = self.kill_switch.is_active()

        write_live_snapshot(
            build_snapshot(
                kill_switch_active=kill_switch_active,
                loop_status="kill_switch_active",
            ),
            snapshot_path=self._live_snapshot_path,
        )

        self.decisions.save_system_event(
            run_id=self.run_id,
            event_type="kill_switch_active",
            payload={
                "reason": "dashboard_or_cli_kill_switch",
            },
        )

        return {
            "status": "kill_switch_active",
            "kill_switch_active": kill_switch_active,
        }

    def handle_loop_error(self, exc: Exception) -> dict[str, Any]:
        payload = {
            "error": str(exc),
            "error_type": type(exc).__name__,
        }

        self.decisions.save_system_event(
            run_id=self.run_id,
            event_type="loop_error",
            payload=payload,
        )

        return {
            "status": "loop_error",
            **payload,
        }

    @staticmethod
    def _mark_price(quote: OptionQuote | None) -> float | None:
        if quote is None:
            return None

        if quote.bid is not None and quote.ask is not None and quote.ask >= quote.bid > 0:
            return (quote.bid + quote.ask) / 2

        return quote.ltp

    def _close_positions(
        self,
        proposal: TradeProposal,
        strategy_position: StrategyPosition,
        leg_positions: list[LegPosition],
        exit_reason: Any,
    ) -> None:
        """Close parent and legs with their post-trade review in one commit."""
        closed_at = datetime.now(UTC)
        strategy_position.status = StrategyPositionStatus.CLOSED
        strategy_position.closed_at = closed_at
        strategy_position.exit_reason = exit_reason
        strategy_position.realized_pnl = strategy_position.unrealized_pnl
        strategy_position.unrealized_pnl = 0.0

        for leg_position in leg_positions:
            leg_position.status = StrategyPositionStatus.CLOSED
            leg_position.closed_at = closed_at
            leg_position.exit_reason = exit_reason
            leg_position.realized_pnl = leg_position.unrealized_pnl
            leg_position.unrealized_pnl = 0.0

        review = PostTradeReview(
            strategy_position_id=strategy_position.strategy_position_id,
            proposal_id=proposal.proposal_id,
            strategy=proposal.strategy,
            closed_at=closed_at,
            realized_pnl=strategy_position.realized_pnl,
            exit_reason=exit_reason,
            thesis_status=("VALID" if strategy_position.realized_pnl >= 0 else "INVALID"),
            decision_quality_notes=("Thesis and gate evidence retained in decision history."),
            outcome_notes=("Realized P&L is an outcome measure, not a decision-quality measure."),
        )

        with self.positions.transaction():
            self.positions.update_strategy_position(strategy_position)
            for leg_position in leg_positions:
                self.positions.update_leg_position(leg_position)
            self.positions.save_post_trade_review(review)

    def _monitor_open_positions(
        self,
        snapshot: ChainSnapshot,
        features: MarketFeatures,
        quality: DataQualityReport,
        strategy_positions: list[StrategyPosition] | None = None,
        leg_positions_by_id: dict[str, list[LegPosition]] | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        kill_switch_active = self.kill_switch.is_active()
        outcomes: list[dict[str, Any]] = []
        total_stale_marks = 0
        positions = (
            strategy_positions if strategy_positions is not None else self.positions.get_open_strategy_positions()
        )
        if not positions:
            return outcomes, total_stale_marks
        quote_lookup = self._quote_lookup(snapshot)
        for strategy_position in positions:
            leg_positions = (
                leg_positions_by_id[strategy_position.strategy_position_id]
                if leg_positions_by_id is not None and strategy_position.strategy_position_id in leg_positions_by_id
                else self.positions.get_leg_positions(strategy_position.strategy_position_id)
            )
            if not leg_positions:
                continue

            stale_marks = self._mark_positions(
                strategy_position=strategy_position,
                leg_positions=leg_positions,
                snapshot=snapshot,
                quote_lookup=quote_lookup,
            )
            total_stale_marks += stale_marks

            if stale_marks:
                stale_legs = [
                    leg_position.instrument.tradingsymbol for leg_position in leg_positions if leg_position.mark_stale
                ]
                self.decisions.save_system_event(
                    run_id=self.run_id,
                    event_type="stale_position_marks",
                    payload={
                        "strategy_position_id": strategy_position.strategy_position_id,
                        "proposal_id": strategy_position.proposal_id,
                        "strategy": strategy_position.strategy,
                        "underlying": strategy_position.underlying,
                        "snapshot_ts": snapshot.ts.isoformat(),
                        "stale_mark_count": stale_marks,
                        "stale_legs": stale_legs,
                    },
                    proposal=None,
                )

            logger.info(
                "position_marks_completed",
                extra={
                    "strategy_position_id": strategy_position.strategy_position_id,
                    "stale_marks": stale_marks,
                },
            )

            proposal = self._load_proposal(strategy_position)

            if proposal is None:
                outcomes.append(
                    {
                        "strategy_position_id": (strategy_position.strategy_position_id),
                        "status": "missing_proposal",
                    }
                )
                continue

            exit_evaluation = self.exit_engine.evaluate(
                proposal,
                strategy_position,
                leg_positions,
                features,
                kill_switch_active=kill_switch_active,
                risk_breached=False,
                data_stale=not quality.is_usable,
            )

            self.positions.save_exit_evaluation(exit_evaluation)

            outcome = {
                "strategy_position_id": (strategy_position.strategy_position_id),
                "status": "open",
                "selected_exit_reason": (
                    exit_evaluation.selected_reason.value if exit_evaluation.selected_reason else None
                ),
            }

            if exit_evaluation.selected_reason is not None:
                self._close_positions(
                    proposal=proposal,
                    strategy_position=strategy_position,
                    leg_positions=leg_positions,
                    exit_reason=exit_evaluation.selected_reason,
                )

                outcome["status"] = "closed"

            outcomes.append(outcome)

        return outcomes, total_stale_marks

    def _load_proposal(
        self,
        strategy_position: StrategyPosition,
    ) -> TradeProposal | None:
        payload = strategy_position.metadata.get("original_proposal")

        if not payload:
            return None

        return TradeProposal.model_validate(payload)

    def _default_spot_token_resolver(self, symbol: str) -> int:
        resolver = getattr(
            self.provider,
            "resolve_spot_instrument_token",
            None,
        )

        if callable(resolver):
            typed_resolver = cast(Callable[[str], int], resolver)
            return int(typed_resolver(symbol))

        configured_token = self.settings.market_data.index_instrument_tokens.get(symbol)

        if configured_token:
            return int(configured_token)

        raise ValueError(f"No spot instrument token resolver available for {symbol!r}")

    def _monitor_and_exit_only(
        self,
        *,
        symbol: str,
        availability: Any,
        instrument_token: int,
    ) -> dict[str, Any]:

        t0 = time.perf_counter()
        snapshots = self._fetch_chain_snapshots()
        logger.info("chain_snapshots_seconds=%.3f", time.perf_counter() - t0)

        if not snapshots:
            return {
                "status": "no_complete_chain_snapshot",
                "symbol": symbol,
                "availability": availability,
            }

        snapshot = snapshots[0]
        persisted_rows = self._persist_snapshot(snapshot)

        features, _iv_history_count, evidence = self._build_features(
            snapshot,
            instrument_token=instrument_token,
        )
        quality = self.quality_checker.assess(snapshot)

        position_outcomes = self._monitor_open_positions(
            snapshot=snapshot,
            features=features,
            quality=quality,
        )

        return {
            "status": "monitoring_open_positions",
            "symbol": symbol,
            "availability": availability.overall_status.value,
            "position_outcomes": position_outcomes,
            "persisted_option_rows": persisted_rows,
            "evidence": evidence,
        }

    def _fetch_chain_snapshots(self) -> list[ChainSnapshot]:
        """Return chain snapshots from the configured snapshot source.

        Uses chain_snapshot_provider when supplied; otherwise the injected
        provider. Providers exposing only get_chain_snapshot() are wrapped.
        """
        source = self.chain_snapshot_provider or self.provider
        many = getattr(source, "get_chain_snapshots", None)
        if callable(many):
            return list(cast(Callable[[], list[ChainSnapshot]], many)())
        single = cast(Callable[[], ChainSnapshot], source.get_chain_snapshot)
        return [single()]

    def _persist_snapshot(self, snapshot: ChainSnapshot) -> int:
        """Persist a directly fetched snapshot; persisted sources are not re-written."""
        if not self._persist_fetched_snapshots:
            return 0
        return int(self.store.write_option_stream(self.run_id, snapshot))

    def _resolve_spot_instrument_token(self, symbol: str) -> int:
        if self._spot_instrument_token_resolver is None:
            raise ValueError("A spot_instrument_token_resolver is required to evaluate feature availability")

        return int(self._spot_instrument_token_resolver(symbol))

    def _apply_regime_limits(
        self,
        *,
        current_regime: str,
        regime_policy: dict[str, Any] | None,
    ) -> RegimeRiskLimits:
        if not is_canonical_regime_label(current_regime):
            return RegimeRiskLimits(
                regime="UNKNOWN",
                allowed=False,
                max_lots_per_order=0,
                max_open_positions=0,
                max_notional_exposure=0.0,
                max_portfolio_vega=0.0,
                max_daily_loss=0.0,
                reason="non_canonical_regime",
            )

        profile = self.settings.get_strategy_profile("iron_condor_monitor")
        configured_allowlist = set(profile.regime_policy.allowed_regimes)
        configured_blocklist = set(profile.regime_policy.blocked_regimes)
        if current_regime not in configured_allowlist or current_regime in configured_blocklist:
            return RegimeRiskLimits(
                regime=current_regime,
                allowed=False,
                max_lots_per_order=0,
                max_open_positions=0,
                max_notional_exposure=0.0,
                max_portfolio_vega=0.0,
                max_daily_loss=0.0,
                reason="regime_not_in_configured_allowlist",
            )

        if isinstance(regime_policy, dict) and regime_policy.get("selection_status") == "STALE":
            # A stale research selection may use bounded static profile limits,
            # but only after the canonical regime and profile allowlist checks
            # above and after validating the stale policy's canonical keys.
            fallback_policy = {**regime_policy, "selection_status": "READY"}
            fallback_rejection = canonical_risk_rejection(current_regime, fallback_policy)
            if fallback_rejection is None:
                configured_limits = self.settings.get_effective_risk_settings("iron_condor_monitor")
                return RegimeRiskLimits(
                    regime=current_regime,
                    allowed=True,
                    max_lots_per_order=int(configured_limits.max_lots_per_order),
                    max_open_positions=int(configured_limits.max_open_positions),
                    max_notional_exposure=float(configured_limits.max_notional_exposure),
                    max_portfolio_vega=float(configured_limits.max_portfolio_vega),
                    max_daily_loss=float(configured_limits.max_daily_loss),
                    reason="STATIC_CONFIGURED_FALLBACK",
                )
            return RegimeRiskLimits(
                regime=current_regime,
                allowed=False,
                max_lots_per_order=0,
                max_open_positions=0,
                max_notional_exposure=0.0,
                max_portfolio_vega=0.0,
                max_daily_loss=0.0,
                reason=fallback_rejection,
            )

        if (
            not isinstance(regime_policy, dict)
            or regime_policy.get("selection_status") != "READY"
            or regime_policy.get("regime_vocabulary") != "canonical_v1"
        ):
            return RegimeRiskLimits(
                regime=current_regime,
                allowed=False,
                max_lots_per_order=0,
                max_open_positions=0,
                max_notional_exposure=0.0,
                max_portfolio_vega=0.0,
                max_daily_loss=0.0,
                reason="policy_not_ready",
            )

        rejection = canonical_risk_rejection(current_regime, regime_policy)
        if rejection is not None:
            return RegimeRiskLimits(
                regime=current_regime,
                allowed=False,
                max_lots_per_order=0,
                max_open_positions=0,
                max_notional_exposure=0.0,
                max_portfolio_vega=0.0,
                max_daily_loss=0.0,
                reason=rejection,
            )

        regime_limits_config = regime_policy["risk_limits"].get(current_regime) if regime_policy else None

        if regime_limits_config:
            regime_limits = RegimeRiskLimits(
                regime=current_regime,
                allowed=bool(regime_limits_config.get("allowed", False)),
                max_lots_per_order=int(regime_limits_config["max_lots_per_order"]),
                max_open_positions=int(regime_limits_config["max_open_positions"]),
                max_notional_exposure=float(regime_limits_config["max_notional_exposure"]),
                max_portfolio_vega=float(regime_limits_config["max_portfolio_vega"]),
                max_daily_loss=float(regime_limits_config["max_daily_loss"]),
                reason=str(regime_limits_config.get("reason", "CONFIGURED")),
            )
        else:
            regime_limits = build_regime_risk_limits(
                regime=current_regime,
                policy=self._policy_from_lookup(regime_policy),
                base_limits=self.settings.risk,
            )
        return regime_limits

    @staticmethod
    def _policy_from_lookup(
        regime_policy: dict[str, Any] | None,
    ) -> Any:
        if regime_policy is None:
            return RegimePolicy(
                allowed_regimes=frozenset(),
                regime_metrics={},
                selection_status="INSUFFICIENT_TRAIN_DATA",
            )

        return RegimePolicy(
            allowed_regimes=frozenset(regime_policy["allowed_regimes"]),
            regime_metrics=regime_policy.get("regime_metrics", {}),
            selection_status=regime_policy["selection_status"],
        )

    def _evaluate_strategy_eligibility(
        self,
        *,
        profile: IronCondorProfileSettings,
        features: MarketFeatures,
        iv_history_count: int,
        regime_label: str,
        regime_allowed: bool,
        regime_policy: dict[str, Any] | None,
        regime_source: str,
        market_context_daily_trend_vol: str | None = None,
        market_context_source: str | None = None,
        market_context_vocabulary: str | None = None,
        effective_regimes: list[str] | None = None,
        classifier_version: str | None = None,
        institutional_regime_audit: dict[str, Any] | None = None,
    ) -> GateResult:
        iv_rank = features.iv_rank
        iv_rank_available = iv_rank is not None
        iv_rank_valid = iv_rank_available and math.isfinite(iv_rank) and 0.0 <= iv_rank <= 100.0

        require_iv_rank = profile.regime_policy.require_iv_rank_available
        minimum_iv_history = self.settings.analytics.min_iv_history_observations
        iv_analytics = features.iv_analytics

        checks = {
            "strategy_id": "iron_condor_monitor",
            "profile_enabled": profile.enabled,
            "underlying_allowed": (self.settings.market_data.default_symbol in profile.underlyings),
            "regime_label": regime_label,
            "regime_label_source": regime_source,
            "regime_allowed": regime_allowed,
            "allowed_regimes": sorted(effective_regimes or []),
            "regime_classifier_version": classifier_version,
            "regime_registry_version": REGIME_REGISTRY_VERSION,
            "institutional_regime_evidence": {
                "available": (institutional_regime_audit or {}).get("available", False),
                "complete": (institutional_regime_audit or {}).get("complete", False),
                "regime_label_canonical": (institutional_regime_audit or {}).get("regime_label_canonical", False),
                "regime_label_eligible": (institutional_regime_audit or {}).get("regime_label_eligible", False),
                "thresholds_provisional": (institutional_regime_audit or {}).get("thresholds_provisional"),
                "decision_eligibility_asserted": (institutional_regime_audit or {}).get(
                    "decision_eligibility_asserted"
                ),
                "as_of": (institutional_regime_audit or {}).get("as_of"),
                "missing_components": (institutional_regime_audit or {}).get("missing_components", []),
                "reason": (institutional_regime_audit or {}).get("reason"),
            },
            "market_context": {
                "daily_trend_vol": market_context_daily_trend_vol,
                "source": market_context_source,
                "regime_vocabulary": market_context_vocabulary,
            },
            "intraday_shape": features.intraday_shape.value,
            "iv_history_count": iv_history_count,
            "minimum_iv_history": minimum_iv_history,
            "iv_history_available": iv_history_count >= minimum_iv_history,
            "current_iv": iv_analytics.current_iv if iv_analytics else None,
            "iv_min": iv_analytics.iv_min if iv_analytics else None,
            "iv_max": iv_analytics.iv_max if iv_analytics else None,
            "valid_iv_history_count": (iv_analytics.valid_history_count if iv_analytics else 0),
            "iv_rank": features.iv_rank,
            "iv_rank_available": features.iv_rank is not None,
            "iv_rank_valid": iv_rank_valid,
            "iv_rank_required": require_iv_rank,
            "iv_rank_calculation_version": (iv_analytics.calculation_version if iv_analytics else None),
        }

        reasons: list[str] = []

        if not profile.enabled:
            reasons.append("strategy profile disabled")

        if not checks["underlying_allowed"]:
            reasons.append("underlying not allowed by strategy profile")

        if not regime_allowed:
            reasons.append(f"IV regime not allowed: {regime_label}")

        if require_iv_rank and not iv_rank_available:
            reasons.append("IV rank unavailable")

        if iv_rank_available and not iv_rank_valid:
            reasons.append("IV rank outside valid range")

        if not checks["iv_history_available"]:
            reasons.append("IV history below minimum required observations")

        passed = not reasons

        return GateResult(
            gate="strategy_eligibility",
            passed=passed,
            reason=("strategy eligibility satisfied" if passed else "; ".join(reasons)),
            details=checks,
        )

    def _send_eligibility_alert(self, message: str) -> None:
        if not self.settings.notifier.enabled:
            return

        if not self.settings.notifier.telegram.enabled:
            return
        notifier = Notifier()
        notifier.send(message)

    @staticmethod
    def build_expected_move_diagnostics(
        snapshot: ChainSnapshot,
        features: MarketFeatures,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Build diagnostics explaining the expected-move calculation."""

        now = now or datetime.now(UTC)

        if not snapshot.quotes:
            return {
                "spot": snapshot.spot,
                "atm_strike": None,
                "atm_iv": None,
                "nearest_expiry": None,
                "dte_days": None,
                "expected_move_points": features.expected_move_points,
                "implied_annualised_iv_from_expected_move": None,
                "error": "no_option_quotes",
            }

        atm_strike = min(
            (quote.instrument.strike for quote in snapshot.quotes),
            key=lambda strike: abs(strike - snapshot.spot),
        )

        atm_ivs = [
            quote.iv for quote in snapshot.quotes if quote.instrument.strike == atm_strike and quote.iv is not None
        ]

        atm_iv = sum(atm_ivs) / len(atm_ivs) if atm_ivs else None

        nearest_expiry = min(quote.instrument.expiry for quote in snapshot.quotes)

        dte_days = max(
            (nearest_expiry - now.date()).days,
            0,
        )

        implied_iv = None

        if features.expected_move_points and snapshot.spot and dte_days > 0:
            implied_iv = features.expected_move_points / snapshot.spot / (dte_days / 365) ** 0.5 * 100

        return {
            "spot": snapshot.spot,
            "atm_strike": atm_strike,
            "atm_iv": atm_iv,
            "nearest_expiry": nearest_expiry.isoformat(),
            "dte_days": dte_days,
            "expected_move_points": features.expected_move_points,
            "implied_annualised_iv_from_expected_move": implied_iv,
        }

    def _evaluate_vrp(
        self,
        *,
        strategy_id: str,
        features: MarketFeatures,
        snapshot: ChainSnapshot,
        instrument_token: int,
    ) -> dict[str, Any]:
        """Evaluate VRP using a point-in-time HAR-RV forecast.

        HAR-RV is fitted to complete 5-minute intraday realized variance plus
        the prior-session-close to current-session-open overnight return.
        Near-expiry ATM IV remains diagnostic only: the charter requires a
        30-day constant-maturity IV series before the gate can pass.
        """
        profile = self.settings.get_strategy_profile(strategy_id)
        if not isinstance(profile, IronCondorProfileSettings):
            return {
                "applicable": False,
                "strategy_id": strategy_id,
                "calculation_version": VRP_CALCULATION_VERSION,
                "reason": "vrp_gate_not_applicable_to_strategy_type",
            }

        gate = profile.vrp_gate
        snapshot_ts = snapshot.ts if snapshot.ts.tzinfo else snapshot.ts.replace(tzinfo=UTC)
        session_start = datetime.combine(snapshot_ts.astimezone(IST).date(), dt_time.min, tzinfo=IST)
        cache_key = (instrument_token, session_start.date(), gate.rv_window_days)
        expected_rv: float | None
        rv_details: dict[str, Any]
        calibration: dict[str, Any]
        cached = self._har_rv_cache.get(cache_key)
        if cached is not None:
            expected_rv, rv_details, calibration = cached
        else:
            source_start = session_start - timedelta(days=550)
            configured_holidays = set(self.settings.trading_calendar.closed_dates)
            for year_holidays in NSE_HOLIDAYS.values():
                configured_holidays.update(year_holidays)
            calendar = NSETradingCalendar(closed_dates=configured_holidays)
            candle_reader = getattr(self.store, "completed_one_minute_candles", None)
            minute_candles = (
                candle_reader(
                    instrument_token=instrument_token,
                    start=source_start,
                    before=session_start,
                    limit=210000,
                )
                if callable(candle_reader)
                else []
            )
            source_digest = hashlib.sha256()
            for candle_ts, candle_open, candle_close in minute_candles:
                source_digest.update(
                    (f"{_isoformat_utc(candle_ts)}|{float(candle_open).hex()}|{float(candle_close).hex()}\\n").encode()
                )
            rv_details = {
                "method": HAR_RV_METHOD,
                "version": HAR_RV_VERSION,
                "horizon_days": HAR_RV_HORIZON_DAYS,
                "measure": HAR_RV_MEASURE,
                "is_forecast": True,
                "gate_eligible": False,
                "diagnostic_only": True,
                "source_table": "spot_candles",
                "source_interval": "1m",
                "derived_interval": "5m",
                "instrument_token": instrument_token,
                "source_start": source_start.isoformat(),
                "source_before": session_start.isoformat(),
                "source_minute_rows": len(minute_candles),
                "source_first_minute_ts": _isoformat_utc(minute_candles[0][0]) if minute_candles else None,
                "source_last_minute_ts": _isoformat_utc(minute_candles[-1][0]) if minute_candles else None,
                "source_data_sha256": source_digest.hexdigest(),
                "expected_minute_rows_per_session": 375,
                "five_minute_observations_per_session": 75,
            }
            expected_rv = None
            calibration = {
                "reason": "har_rv_observations_unavailable",
                "diagnostic_only": True,
                "gate_margin_eligible": False,
            }
            try:
                observations = build_daily_rv_observations(
                    minute_candles,
                    calendar=calendar,
                    as_of=snapshot_ts,
                )
                daily_variances = [item.realized_variance for item in observations]
                expected_rv, forecast_details = forecast_har_rv_30d(daily_variances)
                calibration = calibrate_har_rv_forecast_errors(daily_variances)
                rv_details.update(forecast_details)
                calibration_margin_value = calibration.get("absolute_error_p90")
                calibration_eligible = (
                    calibration.get("gate_margin_eligible") is True
                    and calibration.get("version") == HAR_RV_CALIBRATION_VERSION
                    and isinstance(calibration.get("samples"), int)
                    and not isinstance(calibration.get("samples"), bool)
                    and calibration.get("samples", 0) >= CALIBRATION_MINIMUM_SAMPLES
                    and isinstance(calibration_margin_value, (int, float))
                    and not isinstance(calibration_margin_value, bool)
                    and math.isfinite(float(calibration_margin_value))
                    and float(calibration_margin_value) >= 0.0
                )
                rv_details["calibration_gate_eligible"] = calibration_eligible
                rv_details["gate_eligible"] = expected_rv is not None and calibration_eligible
                rv_details["diagnostic_only"] = not rv_details["gate_eligible"]
                rv_details["complete_sessions"] = len(observations)
                rv_details["first_session_date"] = observations[0].session_date.isoformat() if observations else None
                rv_details["last_session_date"] = observations[-1].session_date.isoformat() if observations else None
                rv_details["last_session_close_ts"] = (
                    _isoformat_utc(observations[-1].last_minute_ts) if observations else None
                )
                rv_details["calibration"] = calibration
                last_session_age = (session_start.date() - observations[-1].session_date).days if observations else None
                rv_details["last_complete_session_age_days"] = last_session_age
                rv_details["max_daily_close_age_days"] = gate.max_daily_close_age_days
                if last_session_age is None or last_session_age > gate.max_daily_close_age_days:
                    expected_rv = None
                    rv_details["gate_eligible"] = False
                    rv_details["diagnostic_only"] = True
                    rv_details["reason"] = "stale_or_missing_complete_intraday_sessions"
            except (ValueError, TypeError) as exc:
                rv_details["reason"] = f"intraday_rv_input_rejected:{exc}"

            # Preserve the former close-to-close series strictly as an auditable
            # fallback diagnostic. It is never supplied to the VRP evaluator.
            daily = self.store.completed_daily_closes(
                instrument_token=instrument_token,
                before=session_start,
                limit=gate.rv_window_days + 1,
            )
            trailing_rv, trailing_details = trailing_daily_realized_volatility(
                [close for _ts, close in daily],
                window_days=gate.rv_window_days,
            )
            trailing_details["last_close_ts"] = _isoformat_utc(daily[-1][0]) if daily else None
            rv_details["trailing_close_to_close_fallback"] = {
                **trailing_details,
                "value": trailing_rv,
                "used_for_gate": False,
            }
            self._har_rv_cache[cache_key] = (expected_rv, rv_details, calibration)

        calibration_margin_value = calibration.get("absolute_error_p90")
        calibration_margin = (
            float(calibration_margin_value)
            if rv_details.get("calibration_gate_eligible") is True
            and isinstance(calibration_margin_value, (int, float))
            and not isinstance(calibration_margin_value, bool)
            else None
        )
        effective_minimum_vrp = gate.minimum_vrp + (calibration_margin or 0.0)
        har_identity: dict[str, Any] = {}
        if expected_rv is not None and calibration_margin is not None:
            har_identity = {
                "expected_realized_volatility_method": HAR_RV_METHOD,
                "expected_realized_volatility_version": HAR_RV_VERSION,
                "expected_realized_volatility_horizon_days": HAR_RV_HORIZON_DAYS,
                "expected_realized_volatility_measure": HAR_RV_MEASURE,
                "expected_realized_volatility_is_forecast": True,
                "expected_realized_volatility_calibration_is_eligible": True,
                "expected_realized_volatility_calibration_version": str(calibration["version"]),
                "expected_realized_volatility_calibration_samples": int(calibration["samples"]),
                "expected_realized_volatility_calibration_margin": calibration_margin,
            }
        surface_envelope: dict[str, Any] | None = None
        surface_provider_error: str | None = None
        surface_provider = getattr(self, "surface_iv30_provider", None)
        if surface_provider is not None:
            try:
                surface_envelope = surface_provider(snapshot.underlying, snapshot_ts)
            except Exception as exc:  # provider failures must close the gate, not abort the paper loop
                surface_provider_error = f"native_surface_provider_error:{type(exc).__name__}"
        implied_volatility, iv30_input = resolve_replayed_internal_iv30(
            surface_envelope,
            underlying=snapshot.underlying,
            decision_as_of=snapshot_ts,
        )
        if surface_provider_error is not None:
            iv30_input = {**iv30_input, "reason": surface_provider_error}
        result = evaluate_variance_risk_premium(
            implied_volatility=implied_volatility,
            expected_realized_volatility=expected_rv,
            minimum_vrp=effective_minimum_vrp,
            configured_minimum_vrp=gate.minimum_vrp,
            implied_volatility_source="internal_cm",
            implied_volatility_is_30d_constant_maturity=implied_volatility is not None,
            **har_identity,
        )
        return {
            "applicable": True,
            "strategy_id": strategy_id,
            "calculation_version": result.calculation_version,
            "available": result.available,
            "passed": result.passed,
            "estimator_gate_eligible": result.details.get("estimator_gate_eligible", False),
            "implied_volatility_gate_eligible": result.details.get("implied_volatility_gate_eligible", False),
            "gate_passed": result.available and result.passed,
            "gate_mode": EvidenceMode.HARD_GATE.value,
            "minimum_vrp": effective_minimum_vrp,
            "configured_minimum_vrp": gate.minimum_vrp,
            "forecast_error_margin": calibration_margin,
            "implied_volatility": result.implied_volatility,
            "implied_volatility_input": iv30_input,
            "diagnostic_near_expiry_atm_iv": {
                "value": features.atm_iv,
                "source": "features.atm_iv",
                "used_for_gate": False,
                "as_of": features.ts.isoformat(),
            },
            "expected_realized_volatility": expected_rv,
            "expected_realized_variance": result.expected_realized_variance,
            "expected_realized_volatility_input": rv_details,
            "variance_risk_premium": result.variance_risk_premium,
            "reasons": result.reasons,
            "details": result.details,
        }

    def _decision_audit(self, *, status: str, evidence: dict[str, Any]) -> dict[str, Any]:
        """Build the replayable Stage 1 decision-audit record."""
        timing = evidence.get("timing_filter") or {}
        vrp = evidence.get("variance_risk_premium") or {}
        provenance: dict[str, Any] = {}
        for plugin, payload in evidence.items():
            if plugin.startswith("_") or not isinstance(payload, dict):
                continue
            provenance[plugin] = {
                "available": payload.get("available"),
                "complete": payload.get("complete"),
                "as_of": payload.get("as_of"),
                "version": (
                    payload.get("classifier_version")
                    or payload.get("calculation_version")
                    or payload.get("filter_version")
                    or payload.get("version")
                ),
                "mode": payload.get("mode") or payload.get("gate_mode"),
            }
        regime_audit = self._institutional_regime_audit(evidence)
        evidence_pins = evidence.get("_decision_evidence_pins")
        if isinstance(evidence_pins, dict):
            regime_audit["evidence_id"] = evidence_pins.get("institutional_regime")
        return {
            "audit_version": "stage1_decision_audit_v1",
            "decision_outcome": status,
            "run_id": self.run_id,
            "regime": regime_audit,
            "realized_volatility_input": vrp.get("expected_realized_volatility_input"),
            "variance_risk_premium": {
                "applicable": vrp.get("applicable"),
                "calculation_version": vrp.get("calculation_version"),
                "available": vrp.get("available"),
                "value": vrp.get("variance_risk_premium"),
                "implied_volatility": vrp.get("implied_volatility"),
                "expected_realized_volatility": vrp.get("expected_realized_volatility"),
                "expected_realized_volatility_input": vrp.get("expected_realized_volatility_input"),
                "estimator_gate_eligible": vrp.get("estimator_gate_eligible"),
                "implied_volatility_gate_eligible": vrp.get("implied_volatility_gate_eligible"),
                "estimator_details": vrp.get("details"),
                "minimum_vrp": vrp.get("minimum_vrp"),
                "configured_minimum_vrp": vrp.get("configured_minimum_vrp"),
                "forecast_error_margin": vrp.get("forecast_error_margin"),
                "gate_passed": vrp.get("gate_passed"),
                "reasons": vrp.get("reasons"),
            },
            "expected_shortfall": evidence.get("expected_shortfall"),
            "expected_shortfall_evidence_id": (
                evidence_pins.get("expected_shortfall") if isinstance(evidence_pins, dict) else None
            ),
            "timing_filter": {
                "filter_name": timing.get("filter_name"),
                "filter_version": timing.get("filter_version"),
                "mode": timing.get("mode"),
                "status": timing.get("status"),
                "size_multiplier": timing.get("size_multiplier"),
                "reasons": timing.get("reasons"),
            },
            "evidence_provenance": provenance,
            "paper_trading": self.settings.safety.paper_trading,
            "dry_run": self.settings.safety.dry_run,
            "decision_eligibility_asserted": False,
        }

    @staticmethod
    def _institutional_regime_audit(evidence: dict[str, Any]) -> dict[str, Any]:
        """Extract the canonical-regime audit fields from institutional evidence."""
        payload = evidence.get("institutional_regime")
        institutional = payload if isinstance(payload, dict) else {}
        label = institutional.get("regime_label")
        available = institutional.get("available") is True
        complete = institutional.get("complete") is True
        thresholds_approved = institutional.get("thresholds_provisional") is False
        eligibility_not_asserted = institutional.get("decision_eligibility_asserted") is False
        canonical = is_canonical_regime_label(label)
        eligible = available and complete and thresholds_approved and eligibility_not_asserted and canonical
        return {
            "regime_label": label,
            "regime_label_canonical": canonical,
            "regime_label_eligible": eligible,
            "available": available,
            "complete": complete,
            "thresholds_provisional": institutional.get("thresholds_provisional"),
            "decision_eligibility_asserted": institutional.get("decision_eligibility_asserted"),
            "classifier_version": institutional.get("classifier_version"),
            "regime_registry_version": REGIME_REGISTRY_VERSION,
            "as_of": institutional.get("as_of"),
            "missing_components": institutional.get("missing_components") or [],
            "reason": institutional.get("reason") if institutional else "institutional_regime_evidence_missing",
        }

    def _resolve_active_strategy_id(self) -> str:
        allowed_strategy_ids = self.settings.safety.allowed_strategies

        if not allowed_strategy_ids:
            raise ValueError("No allowed strategies configured")

        enabled_strategy_ids = [
            strategy_id
            for strategy_id in allowed_strategy_ids
            if self.settings.get_strategy_profile(strategy_id).enabled
        ]

        if len(enabled_strategy_ids) != 1:
            raise ValueError(
                "Exactly one enabled strategy must be active; "
                f"found {len(enabled_strategy_ids)}: {sorted(enabled_strategy_ids)}"
            )

        return enabled_strategy_ids[0]

    def _resolve_timing_filter(self, strategy_id: str) -> MultiTimeframeTimingFilter:
        profile = self.settings.get_strategy_profile(strategy_id)
        timing_settings = getattr(profile, "timing_filter", None)

        if timing_settings is None or not timing_settings.enabled:
            return MultiTimeframeTimingFilter(mode=EvidenceMode.OBSERVATION)

        return MultiTimeframeTimingFilter(
            mode=timing_settings.mode,
            min_trend_strength=timing_settings.min_trend_strength,
            required_timeframes=tuple(timing_settings.required_timeframes),
        )

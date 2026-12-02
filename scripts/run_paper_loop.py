"""Run the paper decision loop.

This script never enables live trading. It uses PaperBroker only and respects
the persistent kill switch.
"""

from __future__ import annotations

import argparse
import json
import shutil
import tempfile
import threading
import time
import traceback
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol
from uuid import uuid4
from zoneinfo import ZoneInfo

from nse_quant.analytics.option_analytics import enrich_quote
from nse_quant.core.market_calendar import is_market_open_now
from nse_quant.core.settings import get_settings
from nse_quant.data_platform import medallion_decision_context_relay
from nse_quant.data_platform.medallion_decision_context_cache import (
    MedallionDecisionContextCache,
    warmup_decision_context,
)
from nse_quant.data_platform.native_surface_quack import (
    QuackNativeSurfaceIV30Provider,
    connect_native_surface_reader,
)
from nse_quant.execution.broker import PaperBroker
from nse_quant.features.feature_gates import SpotFeatureGate
from nse_quant.market_data.decision_event_transport import DecisionEventServer
from nse_quant.market_data.market_state_consumer import read_published_market_state_payload
from nse_quant.market_data.market_state_history import MarketStateHistoryError
from nse_quant.market_data.market_state_publication import MarketStateSnapshotError
from nse_quant.market_data.persisted_provider import PersistedChainSnapshotProvider
from nse_quant.market_data.published_snapshot_provider import (
    PublishedMarketStateError,
    PublishedMarketStateProvider,
)
from nse_quant.market_data.quack_snapshot_boundary import (
    MarketStateSnapshotUnavailable,
    QuackSnapshotSession,
    connect_reader,
)
from nse_quant.market_data.replay_provider import (
    ReplayExhaustedError,
    ReplayMarketDataProvider,
)
from nse_quant.market_data.snapshot_market_data_store import (
    open_market_state_snapshot_store,
)
from nse_quant.ops.kill_switch import KillSwitch
from nse_quant.ops.notifier import Notifier, NullNotifier
from nse_quant.ops.paper_loop_lock import PaperLoopProcessLock
from nse_quant.ops.redis_heartbeat import RedisProcessHeartbeatWorker
from nse_quant.persistence.duckdb_store import DuckDBStore
from nse_quant.persistence.operational_schema import StoreSchemaRole
from nse_quant.persistence.repositories import DecisionRepository, PositionRepository
from nse_quant.persistence.store_factory import (
    open_decisions_store,
    open_paper_orders_store,
)
from nse_quant.persistence.store_paths import (
    decisions_store_path,
    market_data_store_path,
    paper_orders_store_path,
)
from nse_quant.strategy.decision_loop import DecisionLoop

IST = ZoneInfo("Asia/Kolkata")


def to_ist(value: datetime) -> datetime:
    """Return an IST-rendered datetime for logs and status artifacts."""
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(IST)


def read_received_decision_context(
    *,
    relay_root: Path,
    symbol: str,
    as_of: datetime,
    max_age_seconds: float,
) -> dict[str, Any] | None:
    """Return the newest receipt-confirmed context valid at the decision clock.

    This reads the immutable relay transport only; it never opens Medallion
    DuckDB or reads Bronze/Silver directly. A context with the current relay
    contract's false eligibility assertion is returned for audit, not approval.
    """
    if as_of.tzinfo is None or as_of.utcoffset() is None:
        raise ValueError("decision_context_as_of_must_be_timezone_aware")
    if max_age_seconds <= 0:
        raise ValueError("decision_context_max_age_must_be_positive")
    cutoff = as_of.astimezone(UTC)
    for record in medallion_decision_context_relay.read_received_contexts(
        relay_root=relay_root,
        limit=100,
    ):
        if record.get("symbol") != symbol:
            continue
        payload = record.get("payload")
        if not isinstance(payload, dict) or payload.get("symbol") != symbol:
            continue
        try:
            market_as_of = datetime.fromisoformat(str(payload["market_as_of"]))
            knowledge_cutoff = datetime.fromisoformat(str(payload["knowledge_cutoff"]))
        except (KeyError, TypeError, ValueError):
            continue
        if (
            market_as_of.tzinfo is None
            or market_as_of.utcoffset() is None
            or knowledge_cutoff.tzinfo is None
            or knowledge_cutoff.utcoffset() is None
        ):
            continue
        market_clock = market_as_of.astimezone(UTC)
        knowledge_clock = knowledge_cutoff.astimezone(UTC)
        age_seconds = (cutoff - market_clock).total_seconds()
        if (
            market_clock > cutoff
            or knowledge_clock > cutoff
            or age_seconds < 0
            or age_seconds > max_age_seconds
        ):
            continue
        return record
    return None


CHAIN_CAPTURE_INTERVAL_SECONDS = 30


class ChainSnapshotProvider(Protocol):
    def get_chain_snapshots(self) -> list[Any]: ...


def capture_chain_snapshots(
    *,
    provider: ChainSnapshotProvider,
    store: DuckDBStore,
    run_id: str,
    settings: Any,
    db_lock: threading.RLock,
) -> int:
    """Capture, enrich, persist, and summarize the current option chains."""
    snapshots = provider.get_chain_snapshots()

    if not snapshots:
        print("No chain snapshots returned by provider")
        return 0

    snapshot_ts = datetime.now(UTC)

    for snapshot in snapshots:
        snapshot.ts = snapshot_ts

    for snapshot in snapshots:
        for quote in snapshot.quotes:
            enrich_quote(
                quote=quote,
                spot=snapshot.spot,
                expiry=snapshot.expiry,
                now=snapshot_ts,
                rate=settings.analytics.risk_free_rate,
            )

    with db_lock:
        for snapshot in snapshots:
            store.write_option_stream(
                run_id,
                snapshot,
                {},
            )

        store.write_chain_snapshot_summary(
            run_id=run_id,
            snapshots=snapshots,
        )

    print(
        "Captured chain snapshots:",
        [(str(snapshot.expiry), len(snapshot.quotes)) for snapshot in snapshots],
    )

    return len(snapshots)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the NSE Quant paper loop")
    parser.add_argument(
        "--seconds",
        type=int,
        default=120,
        help="Duration to run the loop",
    )
    parser.add_argument(
        "--config",
        default=None,
        help="Optional path to settings YAML",
    )
    parser.add_argument(
        "--allow-out-of-hours",
        action="store_true",
        help="Allow strategy testing while NSE is closed",
    )
    parser.add_argument(
        "--context-warmup-seconds",
        type=float,
        default=10.0,
        help="Maximum bounded wait for a fresh receipt-confirmed Gold context at startup",
    )
    parser.add_argument(
        "--replay-file",
        default=None,
        help=("Run against a saved chain-snapshot replay JSON instead of live Kite data"),
    )
    parser.add_argument(
        "--symbol",
        action="append",
        default=None,
        help="Underlying symbol; repeat for multiple symbols",
    )
    parser.add_argument(
        "--warmup-from",
        dest="warmup_from",
        default=None,
        help=("Optional ISO start datetime for explicit historical candle warm-up; no default lookback is applied"),
    )
    parser.add_argument(
        "--warmup-to",
        dest="warmup_to",
        default=None,
        help=(
            "Optional ISO end datetime for explicit historical candle warm-up; required when --warmup-from is supplied"
        ),
    )
    parser.add_argument(
        "--allow-stale-features",
        action="store_true",
        help=("Allow stale historical spot features during out-of-hours testing. Never use for live decision-making."),
    )
    parser.add_argument(
        "--spot-token",
        type=int,
        default=None,
        help=("Spot instrument token used in replay mode; required when --replay-file is supplied"),
    )
    parser.add_argument(
        "--replay-market-data-db",
        default=None,
        help=(
            "Quiescent copy of a market-data database used only as the seed for isolated replay; "
            "the source file must not be open by a writer"
        ),
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    settings = get_settings(args.config)

    if args.allow_out_of_hours:
        settings.runtime.allow_out_of_hours_testing = True

    if settings.safety.trading_enabled:
        raise RuntimeError("Live trading is blocked in v0.3.0. Set TRADING_ENABLED=false.")

    replay_mode = bool(args.replay_file)
    symbols: list[str] = args.symbol if args.symbol else [settings.market_data.default_symbol]
    if not replay_mode and len(symbols) != 1:
        raise ValueError("published market-state paper loop accepts exactly one captured underlying")
    if args.warmup_from or args.warmup_to:
        raise ValueError(
            "historical warm-up belongs to the kite_stream capture owner; "
            "run the capture process with --warmup-from/--warmup-to"
        )
    if args.allow_stale_features and not replay_mode:
        raise ValueError("--allow-stale-features is restricted to isolated replay mode")
    if args.context_warmup_seconds < 0:
        raise ValueError("--context-warmup-seconds must be non-negative")

    heartbeat: RedisProcessHeartbeatWorker | None = None
    decision_event_server: DecisionEventServer | None = None
    quack_session: Any | None = None
    process_lock = None if replay_mode else PaperLoopProcessLock(paper_orders_store_path().with_suffix(".lock"))
    if process_lock is not None:
        process_lock.acquire()

    replay_directory: tempfile.TemporaryDirectory | None = None
    active_snapshot_id: str | None = None
    snapshot_payload: dict[str, Any] | None = None
    published_provider: PublishedMarketStateProvider | None = None
    surface_iv30_provider: Callable[[str, datetime], dict[str, Any]] | None = None
    provider: ReplayMarketDataProvider | PublishedMarketStateProvider
    market_store: Any | None = None
    decisions_store: Any | None = None
    paper_orders_store: Any | None = None
    decision_context_cache: MedallionDecisionContextCache | None = None

    try:
        if replay_mode:
            if args.spot_token is None:
                raise ValueError("--spot-token is required with --replay-file")
            if args.replay_market_data_db is None:
                raise ValueError(
                    "--replay-market-data-db is required so replay history is isolated from operational stores"
                )
            replay_source_db = Path(args.replay_market_data_db).expanduser().resolve()
            if not replay_source_db.is_file():
                raise FileNotFoundError(f"replay market-data database not found: {replay_source_db}")
            operational_store_paths = {
                market_data_store_path().resolve(),
                decisions_store_path().resolve(),
                paper_orders_store_path().resolve(),
            }
            if replay_source_db in operational_store_paths:
                raise ValueError("replay source must be a separate quiescent copy, not an operational database")
            provider = ReplayMarketDataProvider.from_json(
                args.replay_file,
                spot_instrument_tokens={settings.market_data.default_symbol: args.spot_token},
            )
            spot_token: int | None = args.spot_token
            replay_directory = tempfile.TemporaryDirectory(prefix="nse-quant-paper-replay-")
            replay_market_data_copy = Path(replay_directory.name) / "market_data.duckdb"
            shutil.copy2(replay_source_db, replay_market_data_copy)
            market_store = DuckDBStore(
                path=replay_market_data_copy,
                schema_role=StoreSchemaRole.MARKET_DATA,
            )
        else:
            if settings.native_surface_quack.enabled:
                if not settings.medallion.native_surface.enabled:
                    raise RuntimeError("Native surface Quack reader requires Medallion native surface recording")
                if settings.quack.enabled and settings.quack.port == settings.native_surface_quack.port:
                    raise RuntimeError("Native surface and market-state Quack services require distinct loopback ports")
                native_quack_uri = f"quack:127.0.0.1:{settings.native_surface_quack.port}"

                @contextmanager
                def native_surface_reader() -> Iterator[QuackSnapshotSession]:
                    session = connect_native_surface_reader(
                        native_quack_uri,
                        str(settings.native_surface_quack.token),
                    )
                    try:
                        yield session
                    finally:
                        session.close()

                surface_iv30_provider = QuackNativeSurfaceIV30Provider(
                    reader=native_surface_reader,
                    max_age_seconds=settings.native_surface_quack.max_age_seconds,
                )
            else:
                surface_iv30_provider = None
            native_iv30_provider_status = (
                "authenticated owner Quack snapshot"
                if surface_iv30_provider is not None
                else "unconfigured; VRP gate remains fail-closed"
            )
            print("Native Black-76 IV30 provider:", native_iv30_provider_status)
            if settings.universe.underlying != settings.market_data.default_symbol:
                raise ValueError("universe underlying and market-data capture symbol must match")
            published_provider = PublishedMarketStateProvider(
                required_expiries=settings.analytics.expiries_per_snapshot,
            )
            provider = published_provider
            market_data_root = market_data_store_path().parent.parent
            market_state_root = market_data_root / "market_state"
            if settings.quack.enabled:
                quack_session = connect_reader(
                    f"quack:127.0.0.1:{settings.quack.port}",
                    str(settings.quack.token),
                )
            snapshot_payload = read_published_market_state_payload(
                market_state_root=market_state_root,
                max_age_seconds=float(settings.runtime.stale_seconds),
                quack_session=quack_session,
                quack_max_age_seconds=(
                    settings.quack.max_age_seconds if quack_session is not None else None
                ),
            )
            market_store = open_market_state_snapshot_store(
                market_state_root,
                snapshot_payload,
                max_age_seconds=float(settings.runtime.stale_seconds),
                settings=settings,
            )
            published_provider.update(snapshot_payload)
            active_snapshot_id = str(snapshot_payload["snapshot_id"])
            spot_token = published_provider.resolve_spot_instrument_token(settings.market_data.default_symbol)
            if symbols[0] != settings.market_data.default_symbol:
                raise ValueError("requested symbol does not match the configured market-state capture symbol")
            print("Published market-state root:", market_state_root)
            print("Published market-state snapshot:", active_snapshot_id)
            print("Live spot token:", settings.market_data.default_symbol, spot_token)

        stale_seconds = int(getattr(settings.runtime, "stale_seconds", 50 * 60 * 60))
        stale_feature_max_age_seconds = 7 * 24 * 60 * 60

        def build_feature_gate(*, allow_stale: bool) -> SpotFeatureGate:
            return SpotFeatureGate(
                max_age_seconds=(stale_feature_max_age_seconds if allow_stale else stale_seconds),
                index_symbols=tuple(settings.market_data.index_symbols),
            )

        feature_gate = build_feature_gate(
            allow_stale=args.allow_stale_features,
        )
        db_lock = threading.RLock()
        decisions_store = (
            open_decisions_store(base_path=Path(replay_directory.name) / "decisions.duckdb")
            if replay_directory is not None
            else open_decisions_store()
        )
        paper_orders_store = (
            open_paper_orders_store(base_path=Path(replay_directory.name) / "paper_orders.duckdb")
            if replay_directory is not None
            else open_paper_orders_store()
        )
        if market_store is None or decisions_store is None or paper_orders_store is None:
            raise RuntimeError("paper_loop_operational_store_initialization_incomplete")
        lifecycle_errors = PositionRepository(paper_orders_store.conn).validate_lifecycle_consistency()
        if lifecycle_errors:
            raise RuntimeError("paper_orders_startup_reconciliation_failed: " + ";".join(lifecycle_errors))
        if not replay_mode:
            relay_root = settings.medallion.root_path / "decision_context_relay"
            decision_context_cache = MedallionDecisionContextCache(
                relay_root=relay_root,
                max_age_seconds=float(settings.runtime.stale_seconds),
            )
            warmup_started = time.perf_counter()
            warm_context = warmup_decision_context(
                cache=decision_context_cache,
                decisions_conn=decisions_store.conn,
                relay_root=relay_root,
                symbol=settings.market_data.default_symbol,
                timeout_seconds=float(args.context_warmup_seconds),
            )
            print(
                "Medallion decision-context warmup:",
                {
                    "status": "READY" if warm_context is not None else "WAITING_FAIL_CLOSED",
                    "elapsed_seconds": round(time.perf_counter() - warmup_started, 3),
                    "cache": decision_context_cache.diagnostics(),
                    "decision_eligibility_granted": False,
                },
                flush=True,
            )
        broker = PaperBroker()
        kill_switch = KillSwitch()
        notifier = Notifier() if settings.notifier.enabled else NullNotifier()
        run_id = uuid4().hex
        decision = DecisionRepository(decisions_store.conn)

        print(
            "provider:",
            type(provider).__module__,
            type(provider).__name__,
            "has_resolver:",
            hasattr(provider, "resolve_spot_instrument_token"),
        )

        def resolve_spot_token(symbol: str) -> int:
            if symbol != settings.market_data.default_symbol or spot_token is None:
                raise ValueError("spot instrument token is unavailable for the requested symbol")
            return int(spot_token)

        chain_snapshot_provider = (
            PersistedChainSnapshotProvider(
                store=market_store,
                underlying=settings.universe.underlying,
                required_expiries=settings.analytics.expiries_per_snapshot,
            )
            if replay_mode
            else provider
        )
        loop = DecisionLoop(
            store=market_store,
            provider=provider,
            broker=broker,
            run_id=run_id,
            settings=settings,
            spot_instrument_token_resolver=resolve_spot_token,
            feature_gate=feature_gate,
            chain_snapshot_provider=chain_snapshot_provider,
            decisions_store=decisions_store,
            paper_orders_store=paper_orders_store,
            surface_iv30_provider=surface_iv30_provider,
            decision_context_provider=(
                (lambda symbol, as_of: decision_context_cache.get(symbol, as_of))
                if decision_context_cache is not None
                else None
            ),
        )

        primary_symbol = symbols[0]
        heartbeat_ttl = max(
            90,
            settings.runtime.loop_interval_seconds * 3,
            settings.runtime.market_closed_wait_seconds * 2,
        )
        candidate_heartbeat: RedisProcessHeartbeatWorker | None = None
        try:
            if not replay_mode:
                candidate_heartbeat = RedisProcessHeartbeatWorker.from_url(
                    settings.redis_url,
                    role="paper_loop",
                    run_id=run_id,
                    ttl_seconds=heartbeat_ttl,
                )
            heartbeat = candidate_heartbeat
        except Exception as exc:  # noqa: BLE001
            print(
                "Optional Redis heartbeat worker unavailable; paper loop continues without telemetry:",
                type(exc).__name__,
            )
            if candidate_heartbeat is not None:
                try:
                    candidate_heartbeat.close(final_status="failed")
                except Exception:  # noqa: BLE001
                    traceback.print_exc()

        notifier.send(
            "NSE Quant paper loop started\n"
            f"Run ID: {run_id}\n"
            f"Symbol: {primary_symbol}\n"
            f"Duration: {args.seconds}s\n"
            f"Mode: {'isolated-replay' if replay_mode else 'published-market-state-paper'}",
        )

        feature_snapshot = loop.feature_service.latest(primary_symbol) if replay_mode else None

        if feature_snapshot is not None:
            feature_age = datetime.now(UTC) - feature_snapshot.ts.tz_convert(UTC)

            print(
                "Latest feature:",
                to_ist(feature_snapshot.ts).isoformat(),
                "age_seconds:",
                feature_age.total_seconds(),
            )

        print(
            "Gate max age seconds:",
            (stale_feature_max_age_seconds if args.allow_stale_features else stale_seconds),
        )

    except BaseException:
        if quack_session is not None:
            try:
                quack_session.close()
            except Exception:  # noqa: BLE001
                traceback.print_exc()
        if heartbeat is not None:
            try:
                heartbeat.close(final_status="failed")
            except Exception:  # noqa: BLE001
                traceback.print_exc()
        for owned_store in (paper_orders_store, decisions_store, market_store):
            if owned_store is not None:
                try:
                    owned_store.close()
                except Exception:  # noqa: BLE001
                    traceback.print_exc()
        try:
            if replay_directory is not None:
                replay_directory.cleanup()
        finally:
            if process_lock is not None:
                process_lock.release()
        raise

    if market_store is None or decisions_store is None or paper_orders_store is None:
        raise RuntimeError("paper_loop_operational_store_initialization_incomplete")

    loop_failed = False
    failure_error: BaseException | None = None
    stop_capture = threading.Event()
    decision_event_wakeup = threading.Event()
    last_event_evaluation = time.monotonic()
    capture_thread: threading.Thread | None = None

    try:
        if not replay_mode and settings.decision_event_transport.enabled:
            decision_event_server = DecisionEventServer(
                host=settings.decision_event_transport.host,
                port=settings.decision_event_transport.port,
                token=str(settings.decision_event_transport.token),
                on_event=lambda event: decision_event_wakeup.set(),
                on_fault=lambda reason: decision_event_wakeup.set(),
            )
            decision_event_server.start()
            print(
                "Authenticated decision-event listener:",
                f"{settings.decision_event_transport.host}:{decision_event_server.port}",
            )
        if replay_mode:
            print("Replay mode uses isolated temporary market-data storage.")

        def chain_capture_worker() -> None:
            next_capture = 0.0

            while not stop_capture.is_set():
                if time.monotonic() < next_capture:
                    time.sleep(0.25)
                    continue

                capture_started = time.perf_counter()
                try:
                    captured_expiries = capture_chain_snapshots(
                        provider=provider,
                        store=market_store,
                        run_id=run_id,
                        settings=settings,
                        db_lock=db_lock,
                    )
                    print(
                        "Replay chain capture elapsed seconds:",
                        f"{time.perf_counter() - capture_started:.3f}",
                        "expiries:",
                        captured_expiries,
                    )
                except Exception:  # noqa: BLE001
                    print("Replay chain capture failed:")
                    traceback.print_exc()
                next_capture = time.monotonic() + CHAIN_CAPTURE_INTERVAL_SECONDS

        if replay_mode:
            capture_thread = threading.Thread(
                target=chain_capture_worker,
                name="replay-chain-capture-worker",
                daemon=True,
            )
            capture_thread.start()
        end_time = time.monotonic() + args.seconds
        result: dict[str, Any] = {}
        last_decision_snapshot_id: str | None = None
        candle_minute: datetime | None = None
        spot_price: float | None = None

        while time.monotonic() < end_time:
            if decision_event_server is not None and decision_event_server.fault is not None:
                raise RuntimeError("decision_event_transport_fault: " + decision_event_server.fault)
            if heartbeat is not None:
                try:
                    heartbeat.publish("running")
                except Exception as exc:  # noqa: BLE001
                    print(
                        "Optional Redis heartbeat worker unavailable; paper loop continues without telemetry:",
                        type(exc).__name__,
                    )
                    try:
                        heartbeat.close()
                    except Exception:  # noqa: BLE001
                        traceback.print_exc()
                    heartbeat = None

            if not replay_mode:
                try:
                    relay_outcomes = medallion_decision_context_relay.consume_pending(
                        decisions_store.conn,
                        relay_root=settings.medallion.root_path / "decision_context_relay",
                    )
                    for relay_outcome in relay_outcomes:
                        if relay_outcome.get("status") == "RECEIVED":
                            print("Decision-context relay:", relay_outcome)
                    if decision_context_cache is not None and any(
                        outcome.get("receipt_status") == "WRITTEN"
                        for outcome in relay_outcomes
                    ):
                        decision_context_cache.refresh()
                except Exception as exc:  # noqa: BLE001
                    print(
                        "Decision-context relay deferred; no trading eligibility is granted:",
                        type(exc).__name__,
                        str(exc)[:240],
                    )

            if kill_switch.is_active():
                loop.handle_kill_switch()
                print("Kill switch active. Paper loop stopped.")
                notifier.send("NSE Quant: kill switch active; loop stopped.")
                break

            if not is_market_open_now() and not settings.runtime.allow_out_of_hours_testing:
                print("NSE Market is closed. Waiting...")
                time.sleep(settings.runtime.market_closed_wait_seconds)
                continue

            if not is_market_open_now() and settings.runtime.allow_out_of_hours_testing:
                print("NSE Market is closed. Out-of-hours strategy testing enabled.")

            market_open = is_market_open_now()
            allow_stale_features = replay_mode and (args.allow_stale_features or not market_open)

            loop.feature_gate = build_feature_gate(
                allow_stale=allow_stale_features,
            )

            if not market_open:
                print(
                    "NSE Market is closed. Using allow-stale feature gate:",
                    "max_age_seconds=",
                    (stale_feature_max_age_seconds if allow_stale_features else stale_seconds),
                )

            try:
                if not replay_mode:
                    snapshot_payload = read_published_market_state_payload(
                        market_state_root=market_data_store_path().parent.parent / "market_state",
                        max_age_seconds=float(settings.runtime.stale_seconds),
                        quack_session=quack_session,
                        quack_max_age_seconds=(
                            settings.quack.max_age_seconds if quack_session is not None else None
                        ),
                    )
                    snapshot_id = str(snapshot_payload["snapshot_id"])
                    snapshot_updated = snapshot_id != active_snapshot_id
                    if snapshot_updated:
                        market_store.refresh_from_snapshot(
                            snapshot_payload,
                            max_age_seconds=float(settings.runtime.stale_seconds),
                        )
                        active_snapshot_id = snapshot_id
                    if published_provider is None:
                        raise PublishedMarketStateError("published_snapshot_provider_unavailable")
                    published_provider.update(snapshot_payload)
                    latest_feature = snapshot_payload.get("spot", {}).get("latest_feature")
                    if isinstance(latest_feature, dict):
                        feature_ts = latest_feature.get("ts")
                        if isinstance(feature_ts, str):
                            candle_minute = datetime.fromisoformat(feature_ts)
                        spot_price_value = latest_feature.get("close")
                        if isinstance(spot_price_value, (int, float)):
                            spot_price = float(spot_price_value)

                if decision_event_server is not None and (
                    not decision_event_server.connected
                    or decision_event_server.last_event is None
                    or snapshot_id == last_decision_snapshot_id
                ):
                    result = {
                        "status": "awaiting_decision_event_or_new_snapshot",
                        "symbol": primary_symbol,
                        "event_id": (
                            decision_event_server.last_event.event_id
                            if decision_event_server.last_event is not None
                            else None
                        ),
                        "event_transport_connected": decision_event_server.connected,
                    }
                else:
                    with db_lock:
                        result = loop.run_once()
                    if decision_event_server is not None:
                        last_decision_snapshot_id = snapshot_id
                print(result)

            except (
                MarketStateSnapshotError,
                MarketStateSnapshotUnavailable,
                MarketStateHistoryError,
                PublishedMarketStateError,
            ) as exc:
                result = {
                    "status": "market_state_snapshot_unavailable",
                    "symbol": primary_symbol,
                    "reasons": [str(exc)],
                    "checks": {"snapshot_validated": False},
                    "evidence": {},
                }
                print(result)
                notifier.send(f"NSE Quant: market-state snapshot unavailable: {exc}")
                decision.save_system_event(
                    run_id,
                    event_type="market_state_snapshot_unavailable",
                    payload={"error": str(exc), "error_type": type(exc).__name__},
                )

            except ReplayExhaustedError:
                print("Replay exhausted. Paper loop stopped.")
                break

            except Exception as exc:  # noqa: BLE001
                traceback.print_exc()

                result = {
                    "status": "loop_error",
                    "error": str(exc),
                    "error_type": type(exc).__name__,
                }

                notifier.send(f"NSE Quant loop error: {exc}")

                decision.save_system_event(
                    run_id,
                    event_type="loop_error",
                    payload={
                        "error": str(exc),
                        "error_type": type(exc).__name__,
                    },
                )

            # Retain the latest structured evidence for the read-only readiness CLI.
            # This artifact is diagnostic only and is replaced by the next loop cycle.
            decision_artifact = {
                "run_id": run_id,
                "captured_at": datetime.now(UTC).isoformat(),
                "paper_trading": settings.safety.paper_trading,
                "dry_run": settings.safety.dry_run,
                "result": result,
            }
            decision_artifact_path = Path("logs/paper_loop_last_decision.json")
            decision_artifact_path.parent.mkdir(parents=True, exist_ok=True)
            decision_artifact_path.write_text(
                json.dumps(decision_artifact, indent=2, default=str),
                encoding="utf-8",
            )

            status_path = Path("logs/live_status.json")
            status_path.parent.mkdir(parents=True, exist_ok=True)

            current_status: dict[str, Any] = {}
            if status_path.exists():
                try:
                    current_status = json.loads(status_path.read_text(encoding="utf-8"))
                except (json.JSONDecodeError, OSError):
                    current_status = {}
            eligibility = result.get("strategy_eligibility", {})
            features = result.get("features", {})

            if candle_minute is not None and spot_price is not None:
                current_status.update(
                    {
                        "updated_at": to_ist(datetime.now(UTC)).isoformat(),
                        "symbol": primary_symbol,
                        "loop_status": result.get("status"),
                        "latest_candle": to_ist(candle_minute).isoformat(),
                        "latest_close": spot_price,
                        "regime": features.get("regime"),
                        "realized_vol": features.get("realized_vol"),
                        "iv_rank": features.get("iv_rank"),
                        "strategy_eligibility": {
                            "passed": eligibility.get("passed"),
                            "reason": eligibility.get("reason"),
                        },
                        "open_positions": result.get("open_positions", []),
                        "latest_orders": result.get("latest_orders", []),
                        "latest_exits": result.get("latest_exits", []),
                    }
                )

            status_path.write_text(
                json.dumps(current_status, indent=2, default=str),
                encoding="utf-8",
            )

            if result.get("status") in {"risk_rejected", "dry_run"}:
                reasons = ", ".join(result.get("reasons", []))
                notifier.send(f"NSE Quant: {result.get('status')} {reasons}".strip())

            if decision_event_server is not None:
                if decision_event_wakeup.is_set():
                    remaining = 1.0 - (time.monotonic() - last_event_evaluation)
                    if remaining > 0:
                        time.sleep(remaining)
                    decision_event_wakeup.clear()
                    last_event_evaluation = time.monotonic()
                else:
                    decision_event_wakeup.wait(settings.runtime.loop_interval_seconds)
            else:
                time.sleep(settings.runtime.loop_interval_seconds)

    except KeyboardInterrupt:
        print("Paper loop interrupted.")
        notifier.send(
            f"NSE Quant paper loop interrupted by user.\nRun ID: {run_id}",
        )
    except Exception as exc:  # noqa: BLE001
        loop_failed = True
        failure_error = exc
        traceback.print_exc()

        notifier.send(
            "NSE Quant paper loop FAILED\n"
            f"Run ID: {run_id}\n"
            f"Symbol: {primary_symbol}\n"
            f"Error type: {type(exc).__name__}\n"
            f"Error: {exc}",
        )

    finally:
        if decision_event_server is not None:
            decision_event_server.close()
        if quack_session is not None:
            try:
                quack_session.close()
            except Exception:  # noqa: BLE001
                traceback.print_exc()
        if heartbeat is not None:
            try:
                heartbeat.close(final_status="failed" if loop_failed else "stopped")
            except Exception:  # noqa: BLE001
                traceback.print_exc()
        stop_capture.set()
        if capture_thread is not None:
            # Do not close the market-data connection while its owner thread
            # may still be writing to it.
            capture_thread.join()
        end_status = "failed" if loop_failed and failure_error is not None else "completed"

        try:
            notifier.send(
                f"NSE Quant paper loop {end_status}\n"
                f"Run ID: {run_id}\n"
                f"Symbol: {primary_symbol}\n"
                f"Ended at: {to_ist(datetime.now(UTC)).isoformat()}",
            )
        finally:
            try:
                market_store.close()
            finally:
                try:
                    decisions_store.close()
                finally:
                    try:
                        paper_orders_store.close()
                    finally:
                        try:
                            if replay_directory is not None:
                                replay_directory.cleanup()
                        finally:
                            if process_lock is not None:
                                process_lock.release()

    return 1 if loop_failed else 0


if __name__ == "__main__":
    raise SystemExit(main())

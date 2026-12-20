"""Run the paper decision loop.

This script never enables live trading. It uses PaperBroker only and respects
the persistent kill switch.
"""

from __future__ import annotations

import argparse
import os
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
from nse_quant.data_platform.json_codec import JSONDecodeError, dumps_str_legacy, loads
from nse_quant.data_platform.medallion_decision_context_cache import (
    MedallionDecisionContextCache,
    warmup_decision_context,
)
from nse_quant.data_platform.medallion_decision_context_worker import (
    MedallionDecisionContextRelayWorker,
)
from nse_quant.data_platform.native_surface_quack import (
    QuackNativeSurfaceIV30Provider,
    connect_native_surface_reader,
)
from nse_quant.execution.broker import PaperBroker
from nse_quant.features.feature_gates import SpotFeatureGate
from nse_quant.market_data.decision_event_transport import (
    DecisionEventInbox,
    DecisionEventServer,
)
from nse_quant.market_data.persisted_provider import PersistedChainSnapshotProvider
from nse_quant.market_data.quack_snapshot_boundary import (
    QuackSnapshotSession,
)
from nse_quant.market_data.replay_provider import (
    ReplayExhaustedError,
    ReplayMarketDataProvider,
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


def _write_json_atomic(path: Path, payload: str, *, retries: int = 3) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_name(f"{path.name}.tmp.{os.getpid()}.{uuid4().hex[:8]}")
    try:
        with tmp_path.open("w", encoding="utf-8", newline="\n") as fh:
            fh.write(payload)
            fh.flush()
            os.fsync(fh.fileno())

        for attempt in range(retries):
            try:
                os.replace(tmp_path, path)
                return
            except PermissionError:
                if attempt == retries - 1:
                    raise
                time.sleep(0.05 * (attempt + 1))
    except BaseException:
        tmp_path.unlink(missing_ok=True)
        raise


def _should_notify_status(
    *,
    status: str | None,
    reasons: list[str],
    last_signature: tuple[str, tuple[str, ...]] | None,
    last_sent_mono: float,
    now_mono: float,
    cooldown_seconds: float = 900.0,
) -> bool:
    if status not in {"risk_rejected", "dry_run"}:
        return False
    sig = (status, tuple(reasons))
    if sig != last_signature:
        return True
    return (now_mono - last_sent_mono) >= cooldown_seconds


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
        if market_clock > cutoff or knowledge_clock > cutoff or age_seconds < 0 or age_seconds > max_age_seconds:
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


def _reject_legacy_replay_mode(replay_file: str | None) -> None:
    """Keep legacy persisted-chain replay out of the supported PaperLoop runtime."""
    if replay_file:
        raise RuntimeError(
            "legacy_persisted_chain_replay_quarantined: replay currently reads "
            "legacy option_stream/market_data tables and invokes legacy analytics; "
            "use only receipt-confirmed Medallion Gold context until a "
            "Medallion-native replay consumer is implemented"
        )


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
        "--context-poll-seconds",
        type=float,
        default=1.0,
        help="Maximum wait between durable relay polls in the live Medallion consumer",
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
    _reject_legacy_replay_mode(args.replay_file)
    settings = get_settings(args.config)

    if args.allow_out_of_hours:
        settings.runtime.allow_out_of_hours_testing = True

    if settings.safety.trading_enabled:
        raise RuntimeError("Live trading is blocked in v0.3.0. Set TRADING_ENABLED=false.")

    replay_mode = bool(args.replay_file)
    symbols: list[str] = args.symbol if args.symbol else [settings.market_data.default_symbol]
    if not replay_mode and len(symbols) != 1:
        raise ValueError("live Medallion context consumer accepts exactly one configured underlying")
    if args.warmup_from or args.warmup_to:
        raise ValueError(
            "historical warm-up belongs to the kite_stream capture owner; "
            "run the capture process with --warmup-from/--warmup-to"
        )
    if args.allow_stale_features and not replay_mode:
        raise ValueError("--allow-stale-features is restricted to isolated replay mode")
    if args.context_warmup_seconds < 0:
        raise ValueError("--context-warmup-seconds must be non-negative")
    if args.context_poll_seconds <= 0:
        raise ValueError("--context-poll-seconds must be positive")

    heartbeat: RedisProcessHeartbeatWorker | None = None
    process_lock = None if replay_mode else PaperLoopProcessLock(paper_orders_store_path().with_suffix(".lock"))
    if process_lock is not None:
        process_lock.acquire()

    replay_directory: tempfile.TemporaryDirectory | None = None
    surface_iv30_provider: Callable[[str, datetime], dict[str, Any]] | None = None
    provider: ReplayMarketDataProvider | None
    market_store: Any | None = None
    decisions_store: Any | None = None
    paper_orders_store: Any | None = None
    decision_context_cache: MedallionDecisionContextCache | None = None
    decision_context_relay_worker: MedallionDecisionContextRelayWorker | None = None
    decision_event_inbox: DecisionEventInbox | None = None
    decision_event_server: DecisionEventServer | None = None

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
            if symbols[0] != settings.market_data.default_symbol:
                raise ValueError("requested symbol does not match the configured Medallion underlying")
            # Live analytics come only from receipt-confirmed published Medallion
            # context. Do not open market-state snapshots or the transitional DB.
            provider = None
            spot_token = None
            print("Analytical input: receipt-confirmed six-family Medallion Gold context")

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
        if (replay_mode and market_store is None) or decisions_store is None or paper_orders_store is None:
            raise RuntimeError("paper_loop_operational_store_initialization_incomplete")
        lifecycle_errors = PositionRepository(paper_orders_store.conn).validate_lifecycle_consistency()
        if lifecycle_errors:
            raise RuntimeError("paper_orders_startup_reconciliation_failed: " + ";".join(lifecycle_errors))
        if not replay_mode:
            relay_root = settings.medallion.root_path / "decision_context_relay"
            decision_context_cache = MedallionDecisionContextCache(
                relay_root=relay_root,
                max_age_seconds=float(settings.runtime.stale_seconds),
                read_limit=1000,
                max_entries=1000,
            )
            decision_context_relay_worker = MedallionDecisionContextRelayWorker(
                decisions_db_path=Path(decisions_store.path),
                relay_root=relay_root,
                cache=decision_context_cache,
                poll_seconds=float(args.context_poll_seconds),
                event_wakeup_enabled=True,
            )
            decision_context_relay_worker.start()
            if settings.decision_event_transport.enabled:
                decision_event_inbox = DecisionEventInbox(
                    maxsize=settings.decision_event_transport.max_queue_size,
                )
                decision_event_server = DecisionEventServer(
                    host=settings.decision_event_transport.host,
                    port=settings.decision_event_transport.port,
                    token=str(settings.decision_event_transport.token),
                    on_event=decision_event_inbox.enqueue,
                    on_fault=decision_event_inbox.latch_fault,
                )
                decision_event_server.start()
                print(
                    "Authenticated live decision-event receiver:",
                    {
                        "host": settings.decision_event_transport.host,
                        "port": decision_event_server.port,
                        "queue_capacity": settings.decision_event_transport.max_queue_size,
                        "recovery_contract": (
                            "stop_both_processes_restart_paper_loop_then_kite_stream; "
                            "new_session_sequence_1_and_fresh_spot_event_required"
                        ),
                        "initial_hot_state_ready": False,
                        "strategy_eligibility_granted": False,
                    },
                    flush=True,
                )
            warmup_started = time.perf_counter()
            warm_context = warmup_decision_context(
                cache=decision_context_cache,
                symbol=settings.market_data.default_symbol,
                timeout_seconds=float(args.context_warmup_seconds),
            )
            print(
                "Medallion decision-context warmup:",
                {
                    "status": "READY" if warm_context is not None else "WAITING_FAIL_CLOSED",
                    "elapsed_seconds": round(time.perf_counter() - warmup_started, 3),
                    "cache": decision_context_cache.diagnostics(),
                    "relay_worker": decision_context_relay_worker.diagnostics(),
                    "decision_eligibility_granted": False,
                },
                flush=True,
            )
        broker = PaperBroker()
        kill_switch = KillSwitch()
        notifier = Notifier() if settings.notifier.enabled else NullNotifier()
        run_id = uuid4().hex
        decision = DecisionRepository(decisions_store.conn)

        if provider is None:
            print("provider: receipt-confirmed Medallion decision context")
        else:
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

        if replay_mode:
            if market_store is None:
                raise RuntimeError("replay_market_data_store_unavailable")
            chain_snapshot_provider = PersistedChainSnapshotProvider(
                store=market_store,
                underlying=settings.universe.underlying,
                required_expiries=settings.analytics.expiries_per_snapshot,
            )
        else:
            chain_snapshot_provider = None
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
            context_only_mode=not replay_mode,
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
            f"Mode: {'isolated-replay' if replay_mode else 'medallion-context-paper'}",
        )

        feature_snapshot = (
            loop.feature_service.latest(primary_symbol) if replay_mode and loop.feature_service is not None else None
        )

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
        if decision_event_server is not None:
            try:
                decision_event_server.close()
            except Exception:  # noqa: BLE001
                traceback.print_exc()
        if decision_context_relay_worker is not None:
            try:
                decision_context_relay_worker.stop()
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

    if (replay_mode and market_store is None) or decisions_store is None or paper_orders_store is None:
        raise RuntimeError("paper_loop_operational_store_initialization_incomplete")

    loop_failed = False
    failure_error: BaseException | None = None
    stop_capture = threading.Event()
    capture_thread: threading.Thread | None = None

    try:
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
                    if provider is None or market_store is None:
                        raise RuntimeError("replay_chain_capture_dependencies_unavailable")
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
        last_decision_snapshot_id: str | None = "__UNSEEN__"
        last_notify_sig: tuple[str, tuple[str, ...]] | None = None
        last_notify_mono = float("-inf")
        candle_minute: datetime | None = None
        spot_price: float | None = None

        while time.monotonic() < end_time:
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

            if kill_switch.is_active():
                loop.handle_kill_switch()
                print("Kill switch active. Paper loop stopped.")
                notifier.send("NSE Quant: kill switch active; loop stopped.")
                break

            if decision_event_inbox is not None:
                transport_fault = decision_event_inbox.fault or (
                    decision_event_server.fault if decision_event_server is not None else None
                )
                if transport_fault is not None:
                    raise RuntimeError(f"DECISION_EVENT_RUNTIME_FAIL_CLOSED:{transport_fault}")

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
                snapshot_id: str | None = None
                if not replay_mode and decision_context_cache is not None:
                    current_context = decision_context_cache.get(primary_symbol, datetime.now(UTC))
                    if current_context is not None:
                        snapshot_id = str(current_context.get("bundle_id") or "")

                context_key = snapshot_id if not replay_mode else None
                market_event_batch = (
                    decision_event_inbox.wait_and_drain(
                        max_events=256,
                        timeout_seconds=float(args.context_poll_seconds),
                    )
                    if decision_event_inbox is not None
                    else []
                )
                if decision_event_inbox is not None:
                    transport_fault = decision_event_inbox.fault or (
                        decision_event_server.fault if decision_event_server is not None else None
                    )
                    if transport_fault is not None:
                        raise RuntimeError(f"DECISION_EVENT_RUNTIME_FAIL_CLOSED:{transport_fault}")
                context_changed = not replay_mode and context_key != last_decision_snapshot_id
                if not replay_mode and not context_changed and not market_event_batch:
                    if decision_event_inbox is None:
                        time.sleep(args.context_poll_seconds)
                    continue
                with db_lock:
                    if market_event_batch:
                        result = loop.run_once(
                            market_events=market_event_batch,
                            market_event_state=decision_event_inbox.latest_state()
                            if decision_event_inbox is not None
                            else None,
                        )
                    else:
                        result = loop.run_once()
                if not replay_mode and context_changed:
                    last_decision_snapshot_id = context_key
                if market_event_batch:
                    result["decision_trigger"] = "live_market_event"
                    result["event_runtime"] = decision_event_inbox.diagnostics() if decision_event_inbox else {}
                print(result)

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
            _write_json_atomic(decision_artifact_path, dumps_str_legacy(decision_artifact, indent=2))

            status_path = Path("logs/live_status.json")
            status_path.parent.mkdir(parents=True, exist_ok=True)

            current_status: dict[str, Any] = {}
            if status_path.exists():
                try:
                    current_status = loads(status_path.read_text(encoding="utf-8"))
                except (JSONDecodeError, OSError):
                    current_status = {}
            status = result.get("status")
            reasons: list[str] = [str(item) for item in result.get("reasons", [])]
            now_mono = time.monotonic()
            if _should_notify_status(
                status=status,
                reasons=reasons,
                last_signature=last_notify_sig,
                last_sent_mono=last_notify_mono,
                now_mono=now_mono,
            ):
                summary = ", ".join(reasons)
                notifier.send(f"NSE Quant: {status} {summary}".strip())
                if status is not None:
                    last_notify_sig = (status, tuple(reasons))
                last_notify_mono = now_mono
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

            _write_json_atomic(status_path, dumps_str_legacy(current_status, indent=2))

            if result.get("status") in {"risk_rejected", "dry_run"}:
                reason_summary = ", ".join(result.get("reasons", []))
                notifier.send(f"NSE Quant: {result.get('status')} {reason_summary}".strip())

            if replay_mode:
                time.sleep(settings.runtime.loop_interval_seconds)
            elif decision_event_inbox is None:
                time.sleep(args.context_poll_seconds)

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
            try:
                decision_event_server.close()
            except Exception:  # noqa: BLE001
                traceback.print_exc()
        if decision_context_relay_worker is not None:
            try:
                decision_context_relay_worker.stop()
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
                if market_store is not None:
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

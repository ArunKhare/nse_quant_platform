"""Single-writer continuous consumer for acknowledged Kite capture sessions.

The capture process owns the append-only journal. This process alone opens the
unified Medallion DuckDB for writes and imports only clean, audited, sealed sessions.
"""

from __future__ import annotations

import errno
import json
import logging
import os
import re
import tarfile
import time
from collections import Counter, deque
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta
from functools import partial
from pathlib import Path
from typing import Any, cast

import duckdb
import orjson

from nse_quant.analytics import constant_maturity_inputs as cm
from nse_quant.core.constants import IST
from nse_quant.core.settings import (
    MedallionDecisionContextFreshnessSettings,
    MedallionDecisionContextRelayRetentionSettings,
    MedallionWarmupSettings,
    NativeSurfaceQuackSettings,
)
from nse_quant.core.trading_calendar import NSETradingCalendar
from nse_quant.data_platform import (
    medallion_decision_context,
    medallion_decision_context_relay,
    medallion_decision_context_retention,
    medallion_freshness,
    medallion_india_vix_history,
    medallion_native_option_chain_bronze,
    medallion_native_option_chain_silver,
    medallion_regime_gold,
    native_surface_recording,
    native_surface_reference_owner,
    rbi_reference_pipeline,
    rbi_session_freeze_store,
    research_gold_black76,
)
from nse_quant.data_platform.analytics_warmup import AnalyticsWarmupPolicy
from nse_quant.data_platform.analytics_warmup_store import (
    get_analytics_warmup_checkpoint_head_sha256,
    initialize_analytics_warmup_store,
)
from nse_quant.data_platform.audit import AuditLedger
from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore, BronzeReceipt, qualified_bronze_name
from nse_quant.data_platform.bronze_import import parse_events
from nse_quant.data_platform.contracts import DatasetContract, Layer, WritePolicy
from nse_quant.data_platform.json_codec import (
    dumps_pretty,
    sha256_file,
    sha256_hex,
)
from nse_quant.data_platform.manifests import ManifestStore
from nse_quant.data_platform.medallion_har_rv_gold import (
    initialize_har_rv_gold,
    publish_har_rv_gold,
)
from nse_quant.data_platform.medallion_har_rv_warmup import evaluate_medallion_har_rv_warmup
from nse_quant.data_platform.medallion_instrument_registry import (
    initialize_instrument_processing_registry,
    latest_completed_regular_session_date,
    read_active_instruments,
    refresh_active_instrument_registry,
    select_due_active_instruments,
)
from nse_quant.data_platform.medallion_market_candles import (
    initialize_market_candles_silver,
    normalize_historical_candle_session,
)
from nse_quant.data_platform.medallion_market_daily_candles import (
    normalize_historical_daily_candle_session,
)
from nse_quant.data_platform.medallion_market_silver import normalize_kite_session
from nse_quant.data_platform.medallion_multi_timeframe_gold import (
    initialize_multi_timeframe_gold,
    publish_multi_timeframe_gold,
)
from nse_quant.data_platform.medallion_multi_timeframe_warmup import (
    evaluate_medallion_multi_timeframe_warmup,
)
from nse_quant.data_platform.medallion_regime_assembler import (
    RegimeSourceUnavailable,
    assemble_regime_inputs,
)
from nse_quant.data_platform.medallion_spot_features_gold import (
    initialize_spot_features_gold,
    publish_spot_features_gold,
)
from nse_quant.data_platform.medallion_vrp_gold import (
    initialize_vrp_gold,
    publish_vrp_gold,
)
from nse_quant.data_platform.native_kite_capture import (
    CaptureFailure,
    VerifiedSegment,
    verify_sealed_session,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    VERSION as NATIVE_OPTION_CHAIN_CODEC_VERSION,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    replay_snapshot,
)
from nse_quant.data_platform.native_option_chain_snapshot import (
    sha as native_snapshot_sha256,
)
from nse_quant.data_platform.native_surface_quack import NativeSurfaceSnapshotPublisher, serve_native_surface_snapshot
from nse_quant.data_platform.native_surface_recording import initialize as initialize_native_surface
from nse_quant.data_platform.native_surface_reference_resolver import SilverAssessmentPin
from nse_quant.data_platform.research_gold_black76_store import (
    initialize_research_gold_black76_store,
    publish_research_gold_black76,
    retrieve_research_gold_black76,
    retrieve_research_gold_black76_owner,
)
from nse_quant.market_data.native_surface_reference_providers import (
    KiteMatchedFuturesForwardProvider,
    build_nse_expiry_calendar_provider,
)

logger = logging.getLogger(__name__)

_CAPTURE_COMMANDS = {
    "capture.kite_raw@1",
    "capture.kite_decoded_ticks@1",
    "capture.kite_source_observations@1",
}
_INGEST_CONFIG_HASH = sha256_hex(b"medallion-kite-segment-ingest-v1")
_SESSION_RETRY_BACKOFF_SECONDS = (30.0, 120.0, 600.0, 1800.0)
_OPEN_CAPTURE_SESSION_LOG_INTERVAL_SECONDS = 30.0
_SUCCESS_GOLD_STATES = frozenset({"PUBLISHED", "ALREADY_PUBLISHED", "EXACT_RETRY", "ALREADY_EXACT_RETRY"})
_ARCHIVED_SEGMENT_NAME_RE = re.compile(r"^segment-[0-9]{6}\.jsonl(?:\.seal\.json)?$")


class _SessionIngestPaused(Exception):
    """Raised when the configured per-cycle ingest quantum is exhausted."""

    def __init__(self, *, session_id: str, ingested: int, remaining: int) -> None:
        super().__init__(f"ingest quantum exhausted session={session_id} ingested={ingested} remaining={remaining}")
        self.session_id = session_id
        self.ingested = ingested
        self.remaining = remaining


def _orjson_dumps_str(payload: Any) -> str:
    """Serialize structured telemetry payloads quickly with deterministic sorted keys."""
    return orjson.dumps(payload, option=orjson.OPT_SORT_KEYS, default=str).decode("utf-8")


def _emit_consumer_event(event: str, **fields: Any) -> None:
    """Emit a single-line structured JSON telemetry event to stdout."""
    payload = {
        "event": event,
        "timestamp": datetime.now(UTC).isoformat(timespec="milliseconds"),
        **fields,
    }
    print(_orjson_dumps_str(payload), flush=True)


def _log_connection_settings(conn: duckdb.DuckDBPyConnection, *, label: str) -> None:
    """Emit the effective DuckDB resource settings of an owner connection once."""
    settings: dict[str, str] = {}
    try:
        for name in (
            "memory_limit",
            "threads",
            "temp_directory",
            "preserve_insertion_order",
            "checkpoint_threshold",
        ):
            row = conn.execute("SELECT current_setting(?)", [name]).fetchone()
            settings[name] = str(row[0]) if row is not None else "UNKNOWN"
    except duckdb.Error as exc:
        settings = {"error": type(exc).__name__}
    _emit_consumer_event("DUCKDB_CONNECTION_SETTINGS", connection=label, **settings)


def _summarize_outcome_statuses(outcomes: list[dict[str, object]]) -> dict[str, int]:
    """Count outcome statuses for concise stage-level telemetry."""
    counts: Counter[str] = Counter()
    for item in outcomes:
        counts[str(item.get("status", "UNKNOWN"))] += 1
    return dict(sorted(counts.items()))


class MedallionOwnerAlreadyRunning(RuntimeError):
    """Another process currently owns the Medallion write lock."""


class MedallionCaptureConsumer:
    """Consume completed capture sessions into one unified Medallion database."""

    _VERIFY_PIN_NAME = ".owner_verify_pin.json"
    _REJECTION_MEMO_NAME = ".owner_rejected.json"

    def __init__(
        self,
        *,
        journal_root: Path,
        medallion_db: Path,
        manifest_root: Path,
        reference_silver_db: Path | None = None,
        actor: str,
        code_revision: str,
        poll_seconds: float = 1.0,
        warmup_settings: object | None = None,
        trading_calendar: NSETradingCalendar | None = None,
        native_surface_underlyings: tuple[str, ...] = (),
        kite_forward_provider: KiteMatchedFuturesForwardProvider | None = None,
        native_surface_quack_settings: NativeSurfaceQuackSettings | None = None,
        india_vix_history_path: Path | None = None,
        vrp_minimum_by_underlying: dict[str, float] | None = None,
        decision_context_freshness_settings: MedallionDecisionContextFreshnessSettings | None = None,
        decision_context_relay_retention_settings: MedallionDecisionContextRelayRetentionSettings | None = None,
        decision_context_evidence_policy: dict[str, object] | None = None,
        decision_context_underlyings: tuple[str, ...] = (),
        segment_prepare_workers: int = 2,
        ingest_segment_quantum: int = 2500,
        ingest_time_budget_seconds: float = 180.0,
        bulk_segment_threshold: int = 250,
        duckdb_memory_limit: str = "4GB",
        historical_source_memory_limit: str = "2GB",
    ) -> None:
        if not actor.strip() or not code_revision.strip():
            raise ValueError("Medallion owner actor and code revision are required")
        if poll_seconds <= 0:
            raise ValueError("Polling interval must be positive")
        reference_path = reference_silver_db if reference_silver_db is not None else medallion_db
        if (
            journal_root.is_symlink()
            or medallion_db.is_symlink()
            or manifest_root.is_symlink()
            or reference_path.is_symlink()
        ):
            raise ValueError("Medallion owner paths must not be symlinks")
        self.journal_root = journal_root.resolve()
        self.medallion_db = medallion_db.resolve()
        if reference_path.resolve() != self.medallion_db:
            raise ValueError("REFERENCE_SILVER_MUST_SHARE_MEDALLION_OWNER_DATABASE")
        self.decision_context_relay_root = self.medallion_db.parent / "decision_context_relay"
        if self.decision_context_relay_root.is_symlink():
            raise ValueError("Decision-context relay root must not be a symlink")
        self.manifest_root = manifest_root.resolve()
        self.reference_silver_db = self.medallion_db
        if self.reference_silver_db == self.journal_root or self.journal_root in self.reference_silver_db.parents:
            raise ValueError("Reference-data Silver database must be outside the capture journal root")
        if self.reference_silver_db == self.manifest_root or self.manifest_root in self.reference_silver_db.parents:
            raise ValueError("Reference-data Silver database must be outside ingestion manifests")
        self.actor = actor
        self.code_revision = code_revision
        self.poll_seconds = poll_seconds
        if type(segment_prepare_workers) is not int or not 1 <= segment_prepare_workers <= 8:
            raise ValueError("Segment preparation workers must be between 1 and 8")
        self.segment_prepare_workers = segment_prepare_workers
        if type(ingest_segment_quantum) is not int or not 1 <= ingest_segment_quantum <= 100_000:
            raise ValueError("Ingest segment quantum must be between 1 and 100000")
        if (
            not isinstance(ingest_time_budget_seconds, (int, float))
            or isinstance(ingest_time_budget_seconds, bool)
            or not 1.0 <= float(ingest_time_budget_seconds) <= 3600.0
        ):
            raise ValueError("Ingest time budget must be between 1 and 3600 seconds")
        if type(bulk_segment_threshold) is not int or not 1 <= bulk_segment_threshold <= 1_000_000:
            raise ValueError("Bulk segment threshold must be between 1 and 1000000")
        self.ingest_segment_quantum = ingest_segment_quantum
        self.ingest_time_budget_seconds = float(ingest_time_budget_seconds)
        self.bulk_segment_threshold = bulk_segment_threshold
        if not duckdb_memory_limit or not historical_source_memory_limit:
            raise ValueError("Medallion DuckDB memory limits must be configured")
        self.duckdb_memory_limit = duckdb_memory_limit
        self.historical_source_memory_limit = historical_source_memory_limit
        self.warmup_settings = warmup_settings
        self.vrp_minimum_by_underlying = dict(vrp_minimum_by_underlying or {})
        if any(
            not symbol
            or symbol != symbol.strip()
            or symbol != symbol.upper()
            or not isinstance(value, (int, float))
            or isinstance(value, bool)
            or not 0.0 <= float(value) < float("inf")
            for symbol, value in self.vrp_minimum_by_underlying.items()
        ):
            raise ValueError("VRP_GOLD_MINIMUM_POLICY_INVALID")
        self.trading_calendar = trading_calendar
        self.decision_context_freshness_settings = decision_context_freshness_settings
        self.decision_context_relay_retention_settings = decision_context_relay_retention_settings
        self.decision_context_evidence_policy = decision_context_evidence_policy
        self.decision_context_underlyings = decision_context_underlyings
        if len(self.decision_context_underlyings) != len(set(self.decision_context_underlyings)) or any(
            not value or value != value.strip() or value != value.upper() for value in self.decision_context_underlyings
        ):
            raise ValueError("DECISION_CONTEXT_UNDERLYING_SCOPE_INVALID")
        self._last_decision_context_relay_compaction_at: float | None = None
        if (
            decision_context_freshness_settings is not None
            and decision_context_freshness_settings.enabled
            and trading_calendar is None
        ):
            raise ValueError("Enabled decision-context freshness requires the governed NSE trading calendar")
        self.native_surface_underlyings = native_surface_underlyings
        self.kite_forward_provider = kite_forward_provider
        self.native_surface_quack_settings = native_surface_quack_settings
        if india_vix_history_path is not None and india_vix_history_path.is_symlink():
            raise ValueError("India VIX history source path must not be a symlink")
        self.india_vix_history_path = india_vix_history_path.resolve() if india_vix_history_path is not None else None
        if bool(getattr(native_surface_quack_settings, "enabled", False)) and not native_surface_underlyings:
            raise ValueError("Native surface Quack serving requires an enabled native surface underlying scope")
        if bool(getattr(warmup_settings, "enabled", False)) and trading_calendar is None:
            raise ValueError("Enabled Medallion warmup requires the governed NSE trading calendar")
        if native_surface_underlyings and (trading_calendar is None or kite_forward_provider is None):
            raise ValueError("Enabled native surface references require the governed calendar and Kite provider")
        if len(native_surface_underlyings) != len(set(native_surface_underlyings)):
            raise ValueError("Native surface underlying scope must not contain duplicates")
        if any(
            not value
            or value != value.strip()
            or value != value.upper()
            or any(character.isspace() for character in value)
            for value in native_surface_underlyings
        ):
            raise ValueError("Native surface underlying scope must use canonical symbols")
        if self.journal_root == self.medallion_db.parent or self.journal_root in self.medallion_db.parents:
            raise ValueError("Medallion database must be outside the capture journal root")
        if self.journal_root == self.manifest_root or self.journal_root in self.manifest_root.parents:
            raise ValueError("Ingestion manifests must be outside capture session directories")
        self._lock_path = self.medallion_db.parent / ".locks" / "medallion-store-owner.lock"
        if self._lock_path.parent.is_symlink() or self._lock_path.is_symlink():
            raise ValueError("Medallion owner lock path must not be a symlink")
        if self.manifest_root == self.medallion_db or self.medallion_db in self.manifest_root.parents:
            raise ValueError("Ingestion manifests must not overlap the Medallion database file")
        self._completed_session_ids: set[str] = set()
        self._session_failures: dict[str, tuple[int, float]] = {}
        self._open_capture_session_last_log: dict[str, float] = {}
        self._artifact_digest_cache: dict[str, str] = {}
        self._pruned_archive_cache: dict[str, tuple[tuple[str, int, int, str, int], tuple[bool, str]]] = {}
        self._offload_manifest_cache: dict[str, tuple[bool, str]] = {}
        self._offload_manifest_index: dict[str, list[tuple[Path, dict[str, object]]]] | None = None
        self._receipt_variants_table_cache: dict[str, str] = {}
        self._archive_cache_cycle_token: object | None = None
        self._preserved_acks: dict[str, tuple[tuple[int, int], list[dict[str, object]]]] = {}
        self._instrument_registry_initialized = False
        self._instrument_registry_session_date: str | None = None
        self._initialized_store_signature: tuple[Path, tuple[str, ...]] | None = None

    @contextmanager
    def _owner_lock(self) -> Iterator[None]:
        """Hold an OS-released advisory lock for the lifetime of the owner process."""
        self._lock_path.parent.mkdir(parents=True, exist_ok=True)
        handle = self._lock_path.open("a+b")
        try:
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"0")
                handle.flush()
            handle.seek(0)
            try:
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    fcntl_module = __import__("fcntl")

                    fcntl_module.flock(
                        handle.fileno(),
                        fcntl_module.LOCK_EX | fcntl_module.LOCK_NB,
                    )
            except OSError as exc:
                lock_conflict_errnos = {
                    errno.EACCES,
                    errno.EAGAIN,
                    errno.EDEADLK,
                    getattr(errno, "EDEADLOCK", errno.EDEADLK),
                }
                if exc.errno not in lock_conflict_errnos:
                    raise
                raise MedallionOwnerAlreadyRunning("Another Medallion store owner holds the database lock") from exc
            try:
                yield
            finally:
                handle.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl_module = __import__("fcntl")

                    fcntl_module.flock(handle.fileno(), fcntl_module.LOCK_UN)
        finally:
            handle.close()

    @staticmethod
    def _capture_audit_succeeded(
        session_dir: Path,
        audit_job_id: str,
        *,
        session_status: str = "CLOSED",
    ) -> bool:
        audit_path = session_dir / "audit.duckdb"
        if audit_path.is_symlink() or not audit_path.is_file():
            return False
        allowed_states = ("SUCCEEDED", "FAILED", "CANCELLED") if session_status == "INTERRUPTED" else ("SUCCEEDED",)
        conn: duckdb.DuckDBPyConnection | None = None
        try:
            conn = duckdb.connect(str(audit_path), read_only=True)
            row = conn.execute(
                """
                SELECT j.command_name, e.state
                FROM medallion_audit.jobs AS j
                JOIN medallion_audit.job_events AS e ON e.job_id = j.job_id
                WHERE j.job_id = ?
                ORDER BY e.event_index DESC
                LIMIT 1
                """,
                [audit_job_id],
            ).fetchone()
            return row is not None and row[0] in _CAPTURE_COMMANDS and row[1] in allowed_states
        except duckdb.Error:
            return False
        finally:
            if conn is not None:
                conn.close()

    @staticmethod
    def _validate_segment_events(
        events: tuple[BronzeEvent, ...],
        *,
        session_id: str,
        first_sequence: int,
        expected_source: str = "kite_websocket",
        expected_origin: str = "live_provider",
    ) -> None:
        for offset, event in enumerate(events):
            if (
                event.capture_session_id != session_id
                or event.source_record_id != f"frame-{first_sequence + offset:012d}"
                or event.source != expected_source
                or event.origin_kind != expected_origin
            ):
                raise CaptureFailure("Capture segment identity/session mismatch")
            if event.payload_format == "kite_decoded_tick_json@1":
                try:
                    tick = orjson.loads(event.payload)
                except orjson.JSONDecodeError as exc:
                    raise CaptureFailure("Invalid decoded Kite tick source observation") from exc
                if (
                    not isinstance(tick, dict)
                    or type(tick.get("instrument_token")) is not int
                    or not isinstance(event.instrument_ref, str)
                    or not event.instrument_ref
                    or event.instrument_ref.split(":")[-1] != str(tick["instrument_token"])
                ):
                    raise CaptureFailure("Decoded Kite tick instrument identity mismatch")
            if event.payload_format == NATIVE_OPTION_CHAIN_CODEC_VERSION:
                try:
                    document = replay_snapshot(
                        event.payload,
                        expected_snapshot_id=native_snapshot_sha256(event.payload),
                    )
                    snapshot = document["snapshot"]
                    expected_instrument_ref = f"{snapshot['underlying']}:{snapshot['expiry']}"
                    source_label = document["source_label"]
                    expected_source_label = f"kite_live_option_chain:{session_id}:{snapshot['ts']}:{snapshot['expiry']}"
                    source_time = datetime.fromisoformat(snapshot["ts"])
                except (KeyError, TypeError, ValueError) as exc:
                    raise CaptureFailure("Invalid native option-chain source observation") from exc
                if (
                    event.instrument_ref != expected_instrument_ref
                    or source_label != expected_source_label
                    or source_time.utcoffset() is None
                    or source_time.astimezone(UTC) != event.received_at.astimezone(UTC)
                ):
                    raise CaptureFailure("Native option-chain source envelope mismatch")

    @staticmethod
    def _prepare_segment_events(
        segment: VerifiedSegment,
        *,
        session_id: str,
        first_sequence: int,
        expected_source: str,
        expected_origin: str,
    ) -> tuple[bytes, tuple[BronzeEvent, ...]]:
        """Read, checksum, parse and validate one sealed segment off the writer thread."""
        if segment.path.is_symlink():
            raise CaptureFailure("Capture segment became a symlink after verification")
        if segment.raw_bytes is not None and segment.parsed_events is not None:
            raw = segment.raw_bytes
            events = segment.parsed_events
        else:
            with segment.path.open("rb") as handle:
                raw = handle.read(8_388_609)
            if len(raw) > 8_388_608 or sha256_hex(raw) != segment.sha256:
                raise CaptureFailure("Capture segment changed after verification")
            events = parse_events(raw)
        if len(events) != segment.records:
            raise CaptureFailure("Capture segment record count changed")
        MedallionCaptureConsumer._validate_segment_events(
            events,
            session_id=session_id,
            first_sequence=first_sequence,
            expected_source=expected_source,
            expected_origin=expected_origin,
        )
        return raw, events

    def _register_contract(self, ledger: AuditLedger) -> None:
        ledger.register_contract(
            DatasetContract(
                name="bronze.event_variants",
                version="1",
                layer=Layer.BRONZE,
                write_policy=WritePolicy.APPEND_OBSERVATIONS,
                entity_keys=("capture_event_id", "envelope_hash"),
                required_columns=(
                    "capture_event_id",
                    "envelope_hash",
                    "received_at",
                    "recorded_at",
                    "source",
                    "payload_hash",
                ),
                owner="capture",
            )
        )

    def _preserve_acknowledgements(self, session_dir: Path, manifests: ManifestStore) -> list[dict[str, object]]:
        start = orjson.loads((session_dir / "session_start.json").read_bytes())
        if start.get("acknowledgement_version") != 1:
            return []
        ack_paths = sorted(session_dir.glob("ack-*.json"))
        if any(path.is_symlink() for path in ack_paths):
            raise CaptureFailure("Symlinked acknowledgement is not accepted")
        try:
            signature = (len(ack_paths), sum(path.stat().st_size for path in ack_paths))
        except OSError as exc:
            raise CaptureFailure("Capture acknowledgement became unreadable") from exc
        cached = self._preserved_acks.get(session_dir.name)
        if cached is not None and cached[0] == signature:
            return [dict(item) for item in cached[1]]
        preserved: list[dict[str, object]] = []
        for ack_path in ack_paths:
            raw = ack_path.read_bytes()
            ack = orjson.loads(raw)
            ack_sha256 = sha256_hex(raw)
            manifests.put(raw)
            preserved.append(
                {
                    "file": ack_path.name,
                    "manifest_sha256": ack_sha256,
                    "ack_sequence": ack["ack_sequence"],
                    "first_record_id": ack["first_record_id"],
                    "last_record_id": ack["last_record_id"],
                    "record_count": ack["record_count"],
                    "segments": ack["segments"],
                    "data_durable_at": ack["data_durable_at"],
                }
            )
        self._preserved_acks[session_dir.name] = (signature, preserved)
        return [dict(item) for item in preserved]

    def _load_verification_pin(self, session_dir: Path, *, final_sha256: str) -> tuple[VerifiedSegment, ...] | None:
        """Trust a prior full verification of this sealed session when unchanged."""
        pin_path = session_dir / self._VERIFY_PIN_NAME
        if pin_path.is_symlink() or not pin_path.is_file():
            return None
        try:
            pin = orjson.loads(pin_path.read_bytes())
        except (OSError, ValueError):
            return None
        if (
            not isinstance(pin, dict)
            or pin.get("version") != 1
            or pin.get("session_final_sha256") != final_sha256
            or pin.get("code_revision") != self.code_revision
        ):
            return None
        rows = pin.get("segments")
        if not isinstance(rows, list) or not rows:
            return None
        segments: list[VerifiedSegment] = []
        for row in rows:
            if (
                not isinstance(row, dict)
                or not isinstance(row.get("file"), str)
                or not isinstance(row.get("sha256"), str)
                or len(row["sha256"]) != 64
                or isinstance(row.get("records"), bool)
                or not isinstance(row.get("records"), int)
                or row["records"] < 1
            ):
                return None
            segment_path = session_dir / row["file"]
            if segment_path.is_symlink() or not segment_path.is_file():
                return None
            segments.append(VerifiedSegment(segment_path, row["sha256"], row["records"]))
        try:
            seal_count = sum(1 for item in session_dir.iterdir() if item.name.endswith(".seal.json"))
        except OSError:
            return None
        if seal_count != len(segments):
            return None
        return tuple(segments)

    def _write_verification_pin(
        self, session_dir: Path, *, final_sha256: str, segments: tuple[VerifiedSegment, ...]
    ) -> None:
        pin_path = session_dir / self._VERIFY_PIN_NAME
        if pin_path.is_symlink():
            return
        payload = {
            "version": 1,
            "session_dir": session_dir.name,
            "session_final_sha256": final_sha256,
            "code_revision": self.code_revision,
            "segments": [{"file": item.path.name, "sha256": item.sha256, "records": item.records} for item in segments],
        }
        tmp_path = session_dir / (self._VERIFY_PIN_NAME + ".tmp")
        tmp_path.write_bytes(orjson.dumps(payload))
        os.replace(tmp_path, pin_path)

    @staticmethod
    def _rejection_source_fingerprint(session_dir: Path) -> str | None:
        """Fingerprint every source file that can change the sealed-session verdict."""
        try:
            rows: list[dict[str, object]] = []
            candidates = sorted(
                path
                for path in session_dir.iterdir()
                if (
                    path.name in {"session_start.json", "session_final.json", "instrument_manifest.json"}
                    or path.name.startswith("segment-")
                    or path.name.startswith("ack-")
                )
            )
            for path in candidates:
                if path.is_symlink() or not path.is_file():
                    return None
                rows.append(
                    {
                        "name": path.name,
                        "bytes": path.stat().st_size,
                        "sha256": sha256_file(path),
                    }
                )
            return sha256_hex(orjson.dumps(rows, option=orjson.OPT_SORT_KEYS))
        except OSError:
            return None

    def _load_rejection_memo(self, session_dir: Path, *, final_sha256: str) -> dict[str, object] | None:
        """Return a rejection verdict only while all original source bytes remain unchanged."""
        memo_path = session_dir / self._REJECTION_MEMO_NAME
        if memo_path.is_symlink() or not memo_path.is_file():
            return None
        try:
            memo = orjson.loads(memo_path.read_bytes())
        except (OSError, ValueError):
            return None
        source_fingerprint = self._rejection_source_fingerprint(session_dir)
        if (
            not isinstance(memo, dict)
            or memo.get("version") != 2
            or memo.get("session_final_sha256") != final_sha256
            or memo.get("source_fingerprint") != source_fingerprint
            or source_fingerprint is None
            or memo.get("code_revision") != self.code_revision
            or not isinstance(memo.get("reason"), str)
        ):
            return None
        return memo

    def _write_rejection_memo(self, session_dir: Path, *, final_sha256: str, error_type: str, reason: str) -> None:
        memo_path = session_dir / self._REJECTION_MEMO_NAME
        if memo_path.is_symlink():
            return
        source_fingerprint = self._rejection_source_fingerprint(session_dir)
        if source_fingerprint is None:
            return
        payload = {
            "version": 2,
            "session_dir": session_dir.name,
            "session_final_sha256": final_sha256,
            "source_fingerprint": source_fingerprint,
            "code_revision": self.code_revision,
            "reason": f"{error_type}: {reason[:240]}",
            "recorded_at": datetime.now(UTC).isoformat(),
        }
        tmp_path = session_dir / (self._REJECTION_MEMO_NAME + ".tmp")
        tmp_path.write_bytes(orjson.dumps(payload))
        os.replace(tmp_path, memo_path)

    def _note_session_preload_failure(self, session_id: str) -> tuple[int, float]:
        attempts = self._session_failures.get(session_id, (0, 0.0))[0] + 1
        delay = _SESSION_RETRY_BACKOFF_SECONDS[min(attempts, len(_SESSION_RETRY_BACKOFF_SECONDS)) - 1]
        self._session_failures[session_id] = (attempts, time.monotonic() + delay)
        return attempts, delay

    def _clear_archive_cycle_cache(self, cycle_token: object) -> None:
        """Drop every per-cycle verdict when a new scan cycle begins."""
        if self._archive_cache_cycle_token is not cycle_token:
            self._archive_cache_cycle_token = cycle_token
            self._pruned_archive_cache.clear()
            self._offload_manifest_cache.clear()
            self._offload_manifest_index = None
            self._receipt_variants_table_cache.clear()

    def _build_offload_manifest_index(self) -> dict[str, list[tuple[Path, dict[str, object]]]]:
        """Group every readable, non-symlinked offload manifest by session id."""
        index: dict[str, list[tuple[Path, dict[str, object]]]] = {}
        manifest_root = self.medallion_db.parent / "bronze_parquet" / "event_variants"
        for path in manifest_root.rglob("_offload_manifest.json"):
            if path.is_symlink():
                continue
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(payload, dict):
                continue
            session_id = payload.get("session_id")
            if isinstance(session_id, str):
                index.setdefault(session_id, []).append((path, payload))
        return index

    def _offload_manifests_for_session(
        self,
        session_id: str,
        *,
        cycle_token: object | None,
    ) -> list[tuple[Path, dict[str, object]]]:
        """Return a session's manifests, walking the tree at most once per cycle."""
        if cycle_token is None:
            return self._build_offload_manifest_index().get(session_id, [])
        self._clear_archive_cycle_cache(cycle_token)
        if self._offload_manifest_index is None:
            self._offload_manifest_index = self._build_offload_manifest_index()
        return self._offload_manifest_index.get(session_id, [])

    def _get_offload_manifest_verdict(
        self,
        session_id: str,
        *,
        cycle_token: object | None = None,
    ) -> tuple[bool, str]:
        if cycle_token is not None:
            self._clear_archive_cycle_cache(cycle_token)
            cached = self._offload_manifest_cache.get(session_id)
            if cached is not None:
                return cached

        matching = self._offload_manifests_for_session(session_id, cycle_token=cycle_token)
        valid = len(matching) == 1
        reason = "OFFLOAD_VERIFIED" if valid else "OFFLOAD_NOT_PRUNED_OR_INVALID"
        if valid:
            manifest_path, payload = matching[0]
            parquet_files = payload.get("parquet_files")
            if payload.get("duckdb_pruned") is True and isinstance(parquet_files, list) and parquet_files:
                valid = True
                for entry in parquet_files:
                    if not isinstance(entry, dict):
                        valid = False
                        break
                    name, digest, size = entry.get("name"), entry.get("sha256"), entry.get("bytes")
                    if (
                        not isinstance(name, str)
                        or Path(name).name != name
                        or not isinstance(digest, str)
                        or type(size) is not int
                    ):
                        valid = False
                        break
                    parquet_file = manifest_path.parent / name
                    try:
                        if (
                            parquet_file.is_symlink()
                            or not parquet_file.is_file()
                            or parquet_file.stat().st_size != size
                            or sha256_file(parquet_file) != digest
                        ):
                            valid = False
                            break
                    except OSError:
                        valid = False
                        break
            else:
                valid = False
            if not valid:
                reason = "OFFLOAD_NOT_PRUNED_OR_INVALID"

        verdict = (valid, reason)
        if cycle_token is not None:
            self._offload_manifest_cache[session_id] = verdict
        return verdict

    def _is_session_pruned_and_archived(
        self,
        conn: duckdb.DuckDBPyConnection,
        session_dir: Path,
        *,
        cycle_token: object | None = None,
        require_complete_receipts: bool = True,
    ) -> tuple[bool, str]:
        """Verify a cold source archive; optionally require complete ingestion/Silver receipts.

        The skip path requires the full receipt set. Segment-receipt lookup may
        use the archive as a Bronze read source even when the final session
        receipt is missing, so the owner can replay and complete that receipt.
        """
        session_id = session_dir.name
        if cycle_token is not None:
            self._clear_archive_cycle_cache(cycle_token)
        final_path = session_dir / "session_final.json"
        if session_dir.is_symlink() or final_path.is_symlink() or not final_path.is_file():
            return False, "SESSION_NOT_CLOSED"
        try:
            final = json.loads(final_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False, "SESSION_FINAL_INVALID"
        if (
            not isinstance(final, dict)
            or final.get("capture_session_id") != session_id
            or final.get("status") not in {"CLOSED", "INTERRUPTED"}
        ):
            return False, "SESSION_FINAL_IDENTITY_OR_STATUS_INVALID"
        audit_job_id = final.get("audit_job_id")
        if not isinstance(audit_job_id, str) or not self._capture_audit_succeeded(
            session_dir,
            audit_job_id,
            session_status=str(final.get("status")),
        ):
            return False, "CAPTURE_AUDIT_NOT_TERMINAL_SUCCESS_OR_INTERRUPTED"

        medallion_root = self.medallion_db.parent
        archive_dir = medallion_root / "archive" / "journals" / session_id
        manifest_path = archive_dir / "archive_manifest.json"
        if manifest_path.is_symlink() or not manifest_path.is_file():
            return False, "MISSING_ARCHIVE_MANIFEST"
        try:
            archive_manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False, "INVALID_ARCHIVE_MANIFEST"
        if not isinstance(archive_manifest, dict) or archive_manifest.get("capture_session_id") != session_id:
            return False, "INVALID_ARCHIVE_MANIFEST"
        # A verified TAR is not proof that ingestion was published. Require
        # the pre-prune parity receipt and the completed Bronze/Silver owner
        # receipts before allowing this early-skip path.
        archive_manifest_sha = archive_manifest.get("manifest_sha256")
        unsigned_archive_manifest = dict(archive_manifest)
        unsigned_archive_manifest.pop("manifest_sha256", None)
        actual_archive_manifest_sha = sha256_hex(
            dumps_pretty(unsigned_archive_manifest, sort_keys=True, indent=2).encode("utf-8")
        )
        if not isinstance(archive_manifest_sha, str) or actual_archive_manifest_sha != archive_manifest_sha:
            return False, "ARCHIVE_MANIFEST_HASH_MISMATCH"

        capture_audit_path = session_dir / "audit.duckdb"
        session_start_path = session_dir / "session_start.json"
        if (
            capture_audit_path.is_symlink()
            or not capture_audit_path.is_file()
            or session_start_path.is_symlink()
            or not session_start_path.is_file()
        ):
            return False, "ARCHIVE_CAPTURE_CONTROL_FILES_MISSING_OR_UNSAFE"
        if (
            archive_manifest.get("capture_audit_job_id") != audit_job_id
            or archive_manifest.get("capture_audit_sha256") != sha256_file(capture_audit_path)
            or archive_manifest.get("session_start_sha256") != sha256_file(session_start_path)
            or archive_manifest.get("session_final_sha256") != sha256_file(final_path)
        ):
            return False, "ARCHIVE_CAPTURE_CONTROL_IDENTITY_MISMATCH"
        observed_ack_hashes = {
            path.name: sha256_file(path)
            for path in sorted(session_dir.glob("ack-*.json"))
            if path.is_file() and not path.is_symlink()
        }
        if (
            archive_manifest.get("acknowledgement_sha256s") != observed_ack_hashes
            or not observed_ack_hashes
        ):
            return False, "ARCHIVE_ACKNOWLEDGEMENT_IDENTITY_MISMATCH"

        parity_evidence = archive_manifest.get("parity_evidence")
        parity_digest = archive_manifest.get("parity_evidence_sha256")
        if not isinstance(parity_evidence, dict) or not isinstance(parity_digest, str) or len(parity_digest) != 64:
            return False, "MISSING_ARCHIVE_PARITY_RECEIPT"
        from nse_quant.data_platform.json_codec import dumps_pretty

        actual_parity_digest = sha256_hex(
            dumps_pretty(parity_evidence, sort_keys=True, indent=2).encode("utf-8")
        )
        parity_report = parity_evidence.get("report")
        if (
            actual_parity_digest != parity_digest
            or parity_evidence.get("session_id") != session_id
            or not isinstance(parity_report, dict)
            or parity_report.get("session_id") != session_id
            or any(
                parity_report.get(flag) is not True
                for flag in ("parity_ok", "duplicate_free", "source_identity_preserved", "compaction_safe")
            )
        ):
            return False, "INVALID_ARCHIVE_PARITY_RECEIPT"
        diff = parity_report.get("diff")
        if (
            not isinstance(diff, dict)
            or diff.get("missing_in_silver_distinct_events") != 0
            or diff.get("extra_in_silver_distinct_events") != 0
        ):
            return False, "ARCHIVE_PARITY_EVENT_DIFF_NONZERO"
        try:
            verified_at = datetime.fromisoformat(str(parity_evidence.get("verified_at_utc")).replace("Z", "+00:00"))
            pruned_at = datetime.fromisoformat(str(archive_manifest.get("bronze_pruned_at_utc")).replace("Z", "+00:00"))
            unlinked_at = datetime.fromisoformat(str(archive_manifest.get("last_unlink_at_utc")).replace("Z", "+00:00"))
        except (TypeError, ValueError):
            return False, "ARCHIVE_PARITY_CLOCK_INVALID"
        if (
            verified_at.tzinfo is None
            or pruned_at.tzinfo is None
            or unlinked_at.tzinfo is None
            or not (pruned_at <= verified_at <= unlinked_at)
        ):
            return False, "ARCHIVE_PARITY_CLOCK_ORDER_INVALID"
        member_list = archive_manifest.get("members")
        member_count = archive_manifest.get("file_count")
        if (
            not isinstance(member_list, list)
            or not member_list
            or len(member_list) != len(set(member_list))
            or any(not isinstance(name, str) or not _ARCHIVED_SEGMENT_NAME_RE.fullmatch(name) for name in member_list)
            or type(member_count) is not int
            or member_count != len(member_list)
        ):
            return False, "INVALID_ARCHIVE_MANIFEST"
        if (
            archive_manifest.get("originals_deleted") is not True
            or type(archive_manifest.get("file_count")) is not int
            or type(archive_manifest.get("deleted_file_count")) is not int
            or archive_manifest["file_count"] <= 0
            or archive_manifest["deleted_file_count"] != archive_manifest["file_count"]
            or any((session_dir / name).exists() for name in member_list)
        ):
            return False, "ARCHIVE_UNLINK_COMPLETION_NOT_VERIFIED"

        archive_path = archive_dir / "segments.tar.gz"
        configured_archive_path = archive_manifest.get("archive_file")
        if (
            not isinstance(configured_archive_path, str)
            or Path(configured_archive_path).resolve() != archive_path.resolve()
            or archive_path.is_symlink()
            or not archive_path.is_file()
        ):
            return False, "INVALID_ARCHIVE_PATH"

        expected_sha = archive_manifest.get("archive_sha256")
        expected_bytes = archive_manifest.get("archive_bytes")
        expected_count = archive_manifest.get("file_count")
        member_list = archive_manifest.get("members")
        if (
            not isinstance(expected_sha, str)
            or len(expected_sha) != 64
            or not isinstance(expected_bytes, int)
            or not isinstance(expected_count, int)
            or expected_count <= 0
            or not isinstance(member_list, list)
            or len(member_list) != expected_count
            or any(not isinstance(name, str) or not _ARCHIVED_SEGMENT_NAME_RE.fullmatch(name) for name in member_list)
            or len(set(member_list)) != expected_count
        ):
            return False, "INVALID_ARCHIVE_MANIFEST"

        try:
            archive_stat = archive_path.stat()
        except OSError:
            return False, "MISSING_ARCHIVE"
        fingerprint = (
            str(archive_path.resolve()),
            archive_stat.st_size,
            archive_stat.st_mtime_ns,
            expected_sha,
            expected_count,
        )
        cached_archive = (\n            self._pruned_archive_cache.get(session_id)\n            if cycle_token is not None and require_complete_receipts else None\n        )
        if cached_archive is not None and cached_archive[0] == fingerprint:
            return cached_archive[1]

        def _memoize(verdict: tuple[bool, str]) -> tuple[bool, str]:
            if cycle_token is not None and require_complete_receipts:
                self._pruned_archive_cache[session_id] = (fingerprint, verdict)
            return verdict

        if archive_stat.st_size != expected_bytes:
            return _memoize((False, "ARCHIVE_SIZE_MISMATCH"))

        try:
            if sha256_file(archive_path) != expected_sha:
                return _memoize((False, "ARCHIVE_SHA256_MISMATCH"))
            with tarfile.open(archive_path, mode="r:gz") as archive:
                members = archive.getmembers()
        except (OSError, tarfile.TarError, EOFError):
            return _memoize((False, "INVALID_ARCHIVE"))
        member_names: list[str] = []
        for member in members:
            if (
                not member.isfile()
                or Path(member.name).name != member.name
                or not _ARCHIVED_SEGMENT_NAME_RE.fullmatch(member.name)
            ):
                return _memoize((False, "INVALID_ARCHIVE_MEMBER"))
            member_names.append(member.name)
        if len(member_names) != expected_count or set(member_names) != set(member_list):
            return _memoize((False, "ARCHIVE_MEMBER_SET_MISMATCH"))

        offload_verdict = self._get_offload_manifest_verdict(session_id, cycle_token=cycle_token)
        if not offload_verdict[0]:
            return _memoize((False, offload_verdict[1]))
        offload_matches = self._offload_manifests_for_session(session_id, cycle_token=cycle_token)
        if len(offload_matches) != 1:
            return _memoize((False, "OFFLOAD_MANIFEST_MISSING_OR_AMBIGUOUS"))
        _offload_path, offload_payload = offload_matches[0]
        expected_offload_sha = offload_payload.get("manifest_sha256")
        unsigned_offload = dict(offload_payload)
        unsigned_offload.pop("manifest_sha256", None)
        actual_offload_sha = sha256_hex(
            dumps_pretty(unsigned_offload, sort_keys=True, indent=2).encode("utf-8")
        )
        offload_evidence = offload_payload.get("parity_evidence")
        if (
            not isinstance(expected_offload_sha, str)
            or actual_offload_sha != expected_offload_sha
            or not isinstance(offload_evidence, dict)
            or offload_payload.get("parity_evidence_sha256") != parity_digest
            or offload_evidence != parity_evidence
            or offload_payload.get("duckdb_pruned") is not True
        ):
            return _memoize((False, "OFFLOAD_AND_ARCHIVE_EVIDENCE_MISMATCH"))
        try:
            offload_pruned_at = datetime.fromisoformat(
                str(offload_payload.get("pruned_at_utc")).replace("Z", "+00:00")
            )
        except ValueError:
            return _memoize((False, "OFFLOAD_PRUNE_TIMESTAMP_INVALID"))
        if (
            offload_pruned_at.tzinfo is None
            or offload_pruned_at != pruned_at
            or verified_at < offload_pruned_at
            or verified_at > unlinked_at
        ):
            return _memoize((False, "OFFLOAD_PRUNE_EVIDENCE_CLOCK_MISMATCH"))

        try:
            receipt_rows = conn.execute(
                """
                SELECT ingestion_job_id, manifest_sha256, segment_count, record_count
                FROM medallion_audit.capture_session_receipts
                WHERE capture_session_id=?
                """,
                [session_id],
            ).fetchall()
            if len(receipt_rows) > 1 or (require_complete_receipts and len(receipt_rows) != 1):
                return _memoize((False, "DURABLE_SESSION_RECEIPT_MISSING_OR_DUPLICATE"))
            if receipt_rows:
                ingestion_job_id, session_manifest_sha256, receipt_segment_count, receipt_record_count = receipt_rows[0]
            else:
                # The archive manifest is itself pinned to the original session
                # plan and receipt. Use those immutable pins to verify committed
                # segment receipts without pretending the parent receipt exists.
                ingestion_job_id = archive_manifest.get("ingestion_job_id")
                session_manifest_sha256 = archive_manifest.get("session_manifest_sha256")
                receipt_segment_count = archive_manifest.get("ingestion_receipt_segment_count")
                receipt_record_count = archive_manifest.get("ingestion_receipt_record_count")
            if (
                not isinstance(ingestion_job_id, str)
                or not ingestion_job_id
                or not isinstance(session_manifest_sha256, str)
                or len(session_manifest_sha256) != 64
            ):
                return _memoize((False, "DURABLE_SESSION_RECEIPT_INVALID"))
            if (
                type(receipt_segment_count) is not int
                or type(receipt_record_count) is not int
                or archive_manifest.get("ingestion_job_id") != ingestion_job_id
                or archive_manifest.get("session_manifest_sha256") != session_manifest_sha256
                or archive_manifest.get("ingestion_receipt_segment_count") != receipt_segment_count
                or archive_manifest.get("ingestion_receipt_record_count") != receipt_record_count
            ):
                return _memoize((False, "ARCHIVE_INGESTION_RECEIPT_IDENTITY_MISMATCH"))
            manifest_path = self.manifest_root / f"{session_manifest_sha256}.json"
            if manifest_path.is_symlink() or not manifest_path.is_file():
                return _memoize((False, "SESSION_PLAN_MANIFEST_MISSING_OR_UNSAFE"))
            manifest_bytes = manifest_path.read_bytes()
            if sha256_hex(manifest_bytes) != session_manifest_sha256:
                return _memoize((False, "SESSION_PLAN_MANIFEST_HASH_MISMATCH"))
            try:
                session_plan = orjson.loads(manifest_bytes)
            except (orjson.JSONDecodeError, TypeError):
                return _memoize((False, "SESSION_PLAN_MANIFEST_INVALID"))
            archived_segments = archive_manifest.get("verified_segments")
            archived_segment_count = archive_manifest.get("verified_segment_count")
            archived_record_count = archive_manifest.get("verified_record_count")
            if (
                not isinstance(session_plan, dict)
                or session_plan.get("command") != "medallion.ingest_kite_session@1"
                or session_plan.get("session_id") != session_id
                or not isinstance(archived_segments, list)
                or session_plan.get("segments") != archived_segments
                or any(
                    not isinstance(item, dict)
                    or not isinstance(item.get("file"), str)
                    or not isinstance(item.get("sha256"), str)
                    or len(item["sha256"]) != 64
                    or type(item.get("records")) is not int
                    or item["records"] <= 0
                    for item in archived_segments
                )
                or type(archived_segment_count) is not int
                or archived_segment_count <= 0
                or archived_segment_count != receipt_segment_count
                or type(archived_record_count) is not int
                or archived_record_count <= 0
                or archived_record_count != receipt_record_count
                or archived_segment_count != len(archived_segments)
                or sum(item["records"] for item in archived_segments) != archived_record_count
                or not isinstance(session_plan.get("acknowledgements"), list)
            ):
                return _memoize((False, "ARCHIVE_SESSION_PLAN_SEGMENT_IDENTITY_MISMATCH"))
            expected_ack_hashes = {
                str(item.get("file")): item.get("manifest_sha256")
                for item in session_plan.get("acknowledgements", [])
                if isinstance(item, dict)
            }
            if expected_ack_hashes != observed_ack_hashes:
                return _memoize((False, "ARCHIVE_SESSION_PLAN_ACKNOWLEDGEMENT_MISMATCH"))
            segment_names = {
                str(item["file"])
                for item in archived_segments
                if isinstance(item, dict) and isinstance(item.get("file"), str)
            }
            seal_names = {f"{name}.seal.json" for name in segment_names}
            if segment_names | seal_names != set(member_list):
                return _memoize((False, "ARCHIVE_MEMBER_SET_NOT_PINNED_TO_SESSION_PLAN"))

            expected_batch_keys: set[str] = set()
            for segment in archived_segments:
                segment_name = str(segment["file"])
                segment_sha = str(segment["sha256"])
                segment_records = int(segment["records"])
                batch_key = f"kite:{session_id}:{segment_name}:{segment_sha}"
                expected_batch_keys.add(batch_key)
                batch_rows = conn.execute(
                    """
                    SELECT batch_fingerprint, input_file_hash, input_events,
                           inserted_variants, exact_retries, conflict_variants, job_id
                    FROM bronze.ingest_batches
                    WHERE batch_key=?
                    """,
                    [batch_key],
                ).fetchall()
                if len(batch_rows) != 1:
                    return _memoize((False, f"ARCHIVE_SEGMENT_BATCH_MISSING_OR_DUPLICATE:{segment_name}"))
                fingerprint, input_hash, input_events, inserted, retries, conflicts, child_job_id = batch_rows[0]
                if (
                    not isinstance(fingerprint, str)
                    or len(fingerprint) != 64
                    or input_hash != segment_sha
                    or input_events != segment_records
                    or type(inserted) is not int
                    or type(retries) is not int
                    or type(conflicts) is not int
                    or inserted < 0
                    or retries < 0
                    or conflicts != 0
                    or inserted + retries + conflicts != segment_records
                    or not isinstance(child_job_id, str)
                    or not child_job_id
                ):
                    return _memoize((False, f"ARCHIVE_SEGMENT_BATCH_INVALID:{segment_name}"))
                artifact = conn.execute(
                    """
                    SELECT sha256(artifact_bytes)
                    FROM bronze.input_artifacts
                    WHERE artifact_hash=?
                    """,
                    [segment_sha],
                ).fetchone()
                if artifact is None or artifact[0] != segment_sha:
                    return _memoize((False, f"ARCHIVE_SEGMENT_ARTIFACT_MISSING_OR_MISMATCHED:{segment_name}"))
                segment_plan = {
                    "session_id": session_id,
                    "segment": segment_name,
                    "sha256": segment_sha,
                }
                expected_scope = "sha256:" + sha256_hex(
                    orjson.dumps(segment_plan, option=orjson.OPT_SORT_KEYS)
                )
                child_audit = conn.execute(
                    """
                    SELECT j.command_name, j.parent_job_id, j.scope_ref,
                           (SELECT e.state FROM medallion_audit.job_events AS e
                            WHERE e.job_id=j.job_id
                            ORDER BY e.event_index DESC LIMIT 1)
                    FROM medallion_audit.jobs AS j
                    WHERE j.job_id=?
                    """,
                    [child_job_id],
                ).fetchone()
                if child_audit != (
                    "medallion.ingest_kite_segment@1",
                    ingestion_job_id,
                    expected_scope,
                    "SUCCEEDED",
                ):
                    return _memoize((False, f"ARCHIVE_SEGMENT_AUDIT_INVALID:{segment_name}"))
                first_write_count = conn.execute(
                    """
                    SELECT count(*)
                    FROM bronze.event_variants_unified
                    WHERE capture_session_id=? AND first_batch_key=?
                    """,
                    [session_id, batch_key],
                ).fetchone()
                if first_write_count is None or first_write_count[0] != inserted:
                    return _memoize((False, f"ARCHIVE_SEGMENT_FIRST_WRITE_COUNT_MISMATCH:{segment_name}"))

            session_batch_rows = conn.execute(
                """
                SELECT batch_key
                FROM bronze.ingest_batches
                WHERE starts_with(batch_key, ?)
                """,
                [f"kite:{session_id}:"],
            ).fetchall()
            if {str(row[0]) for row in session_batch_rows} != expected_batch_keys:
                return _memoize((False, "ARCHIVE_SESSION_SEGMENT_BATCH_SET_MISMATCH"))

            parent_audit = conn.execute(
                """
                SELECT j.command_name, j.parent_job_id, j.scope_ref,
                       (SELECT e.state FROM medallion_audit.job_events AS e
                        WHERE e.job_id=j.job_id
                        ORDER BY e.event_index DESC LIMIT 1)
                FROM medallion_audit.jobs AS j
                WHERE j.job_id=?
                """,
                [ingestion_job_id],
            ).fetchone()
            if parent_audit != (
                "medallion.ingest_kite_session@1",
                None,
                "sha256:" + session_manifest_sha256,
                "SUCCEEDED",
            ):
                return _memoize((False, "SESSION_INGESTION_AUDIT_NOT_SUCCEEDED_OR_SCOPE_MISMATCH"))

            remaining_bronze = conn.execute(
                'SELECT COUNT(*) FROM "bronze"."event_variants" WHERE capture_session_id = ?',
                [session_id],
            ).fetchone()
            if not require_complete_receipts:
                if remaining_bronze is None or int(remaining_bronze[0] or 0) != 0:
                    return _memoize((False, "BRONZE_ROWS_REMAIN"))
                return _memoize((True, "ARCHIVE_READ_SOURCE_VERIFIED"))
            silver_rows = conn.execute(
                'SELECT COUNT(*) FROM "silver"."market_observations" WHERE capture_session_id = ?',
                [session_id],
            ).fetchone()
            native_option_chain_rows = int(
                conn.execute(
                    """
                    SELECT count(*)
                    FROM "bronze"."event_variants_unified"
                    WHERE capture_session_id=?
                      AND payload_format='native-option-chain-snapshot@1'
                    """,
                    [session_id],
                ).fetchone()[0]
            )
            native_silver_normalized = (
                medallion_native_option_chain_silver.native_option_chain_session_normalized(
                    conn,
                    capture_session_id=session_id,
                    parent_job_id=ingestion_job_id,
                )
                if native_option_chain_rows > 0
                else True
            )
        except duckdb.Error:
            return _memoize((False, "MEDALLION_TABLES_UNAVAILABLE"))
        except ValueError:
            return _memoize((False, "NATIVE_SILVER_SESSION_RECEIPT_CONFLICT"))
        if remaining_bronze is None or int(remaining_bronze[0] or 0) != 0:
            verdict = (False, "BRONZE_ROWS_REMAIN")
        elif silver_rows is None or int(silver_rows[0] or 0) <= 0:
            verdict = (False, "SILVER_ROWS_MISSING")
        elif not native_silver_normalized:
            verdict = (False, "NATIVE_SILVER_SESSION_RECEIPT_MISSING")
        else:
            verdict = (True, "PRUNED_AND_ARCHIVED")
        return _memoize(verdict)

    @staticmethod
    def _segment_receipt_variants_table(
        conn: duckdb.DuckDBPyConnection,
        *,
        allow_unified_fallback: bool = False,
    ) -> str:
        if allow_unified_fallback:
            unified_exists = conn.execute(
                """
                SELECT COUNT(*)
                FROM information_schema.tables
                WHERE table_catalog = current_database()
                  AND table_schema = 'bronze'
                  AND table_name = 'event_variants_unified'
                """
            ).fetchone()
            if unified_exists and int(unified_exists[0] or 0) > 0:
                return qualified_bronze_name(conn, "event_variants_unified")
        return qualified_bronze_name(conn, "event_variants")

    def _session_receipt_variants_table(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        session_id: str,
        cycle_token: object | None = None,
    ) -> str:
        """Resolve the receipt source table, at most once per session and cycle.

        The unified view is eligible only when no base rows remain and the
        session is verified as pruned and archived; otherwise use the base table.
        """
        if cycle_token is not None:
            self._clear_archive_cycle_cache(cycle_token)
            cached_table = self._receipt_variants_table_cache.get(session_id)
            if cached_table is not None:
                return cached_table
        table = qualified_bronze_name(conn, "event_variants")
        base_rows = conn.execute(
            f"SELECT COUNT(*) FROM {table} WHERE capture_session_id = ?",
            [session_id],
        ).fetchone()
        if base_rows is not None and int(base_rows[0] or 0) == 0:
            is_archived, _ = self._is_session_pruned_and_archived(
                conn,
                self.journal_root / session_id,
                cycle_token=cycle_token,
                require_complete_receipts=False,
            )
            table = self._segment_receipt_variants_table(
                conn,
                allow_unified_fallback=is_archived,
            )
        if cycle_token is not None:
            self._receipt_variants_table_cache[session_id] = table
        return table

    def _preload_session_segment_receipts(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        session_id: str,
        artifact_digest_cache: dict[str, str] | None = None,
        cycle_token: object | None = None,
    ) -> dict[str, list[tuple[Any, ...]]]:
        """Load all committed batch, artifact hash, variant count, and audit rows for a session."""
        batches = qualified_bronze_name(conn, "ingest_batches")
        artifacts = qualified_bronze_name(conn, "input_artifacts")
        session_prefix = f"kite:{session_id}:"
        batch_rows_raw = conn.execute(
            f"""
            WITH session_batches AS (
                SELECT b.batch_key, b.batch_fingerprint, b.input_file_hash, b.input_events,
                       b.inserted_variants, b.exact_retries, b.conflict_variants,
                       b.last_sequence, b.job_id,
                       j.command_name, j.scope_ref
                FROM {batches} AS b
                LEFT JOIN medallion_audit.jobs AS j ON j.job_id = b.job_id
                WHERE starts_with(b.batch_key, ?)
            ),
            latest_job_events AS (
                SELECT e.job_id, e.state,
                       ROW_NUMBER() OVER (PARTITION BY e.job_id ORDER BY e.event_index DESC) AS rn
                FROM medallion_audit.job_events AS e
                INNER JOIN (SELECT DISTINCT job_id FROM session_batches WHERE job_id IS NOT NULL) AS sj
                    ON sj.job_id = e.job_id
            )
            SELECT sb.batch_key, sb.batch_fingerprint, sb.input_file_hash, sb.input_events,
                   sb.inserted_variants, sb.exact_retries, sb.conflict_variants,
                   sb.last_sequence, sb.job_id,
                   CAST(NULL AS VARCHAR) AS artifact_sha256,
                   sb.command_name, sb.scope_ref,
                   lje.state AS audit_state
            FROM session_batches AS sb
            LEFT JOIN latest_job_events AS lje ON lje.job_id = sb.job_id AND lje.rn = 1
            ORDER BY sb.batch_key
            """,
            [session_prefix],
        ).fetchall()
        if not batch_rows_raw:
            return {}
        variants = self._session_receipt_variants_table(
            conn,
            session_id=session_id,
            cycle_token=cycle_token,
        )
        cache = artifact_digest_cache if artifact_digest_cache is not None else {}
        input_hashes = list(dict.fromkeys(str(r[2]) for r in batch_rows_raw if r[2] is not None))
        uncached_hashes = [h for h in input_hashes if h not in cache]
        if uncached_hashes:
            for artifact_hash, digest in conn.execute(
                f"""
                SELECT artifact_hash, sha256(artifact_bytes)
                FROM {artifacts}
                WHERE artifact_hash IN (SELECT unnest(?))
                """,
                [uncached_hashes],
            ).fetchall():
                if artifact_hash is not None and digest is not None:
                    cache[str(artifact_hash)] = str(digest)
        artifact_sha256_by_hash: dict[str, str] = {h: cache[h] for h in input_hashes if h in cache}
        batch_rows = [(*r[:9], artifact_sha256_by_hash.get(str(r[2])), *r[10:]) for r in batch_rows_raw]
        variant_counts = {
            str(row[0]): int(row[1])
            for row in conn.execute(
                f"""
                SELECT first_batch_key, count(*)
                FROM {variants}
                WHERE capture_session_id = ?
                  AND starts_with(first_batch_key, ?)
                GROUP BY first_batch_key
                """,
                [session_id, session_prefix],
            ).fetchall()
            if row[0] is not None
        }
        grouped: dict[str, list[tuple[Any, ...]]] = {}
        for row in batch_rows:
            batch_key = str(row[0])
            remainder = batch_key[len(session_prefix) :]
            segment_name = remainder.split(":", 1)[0]
            first_write_count = variant_counts.get(batch_key, 0)
            grouped.setdefault(segment_name, []).append((*row, first_write_count))
        return grouped

    @staticmethod
    def _validate_preloaded_segment_rows(
        rows: list[tuple[Any, ...]],
        *,
        session_id: str,
        segment: VerifiedSegment,
    ) -> tuple[str, BronzeReceipt] | None:
        """Validate preloaded batch/artifact/variant/audit metadata for one segment."""
        if not rows:
            return None
        batch_key = f"kite:{session_id}:{segment.path.name}:{segment.sha256}"
        if len(rows) != 1 or rows[0][0] != batch_key:
            raise CaptureFailure("CAPTURE_SEGMENT_CONTENT_CHANGED_AFTER_COMMIT")
        (
            stored_batch_key,
            fingerprint,
            input_file_hash,
            input_events,
            inserted,
            retries,
            conflicts,
            last_sequence,
            job_id,
            artifact_sha256,
            command_name,
            scope_ref,
            audit_state,
            first_write_count,
        ) = rows[0]
        if (
            stored_batch_key != batch_key
            or not isinstance(fingerprint, str)
            or len(fingerprint) != 64
            or input_file_hash != segment.sha256
            or input_events != segment.records
            or type(inserted) is not int
            or type(retries) is not int
            or type(conflicts) is not int
            or inserted < 0
            or retries < 0
            or conflicts < 0
            or inserted + retries + conflicts != segment.records
            or conflicts != 0
            or not isinstance(job_id, str)
            or not job_id
        ):
            raise CaptureFailure("CAPTURE_SEGMENT_RECEIPT_INVALID")
        if not isinstance(artifact_sha256, str) or artifact_sha256.lower() != segment.sha256:
            raise CaptureFailure("CAPTURE_SEGMENT_ARTIFACT_RECEIPT_INVALID")
        if first_write_count != inserted:
            raise CaptureFailure("CAPTURE_SEGMENT_FIRST_WRITE_COUNT_MISMATCH")
        segment_plan = {
            "session_id": session_id,
            "segment": segment.path.name,
            "sha256": segment.sha256,
        }
        segment_bytes = orjson.dumps(segment_plan, option=orjson.OPT_SORT_KEYS)
        expected_scope = "sha256:" + sha256_hex(segment_bytes)
        if command_name != "medallion.ingest_kite_segment@1" or scope_ref != expected_scope:
            raise CaptureFailure("CAPTURE_SEGMENT_AUDIT_RECEIPT_INVALID")
        if audit_state != "SUCCEEDED":
            return None
        return job_id, BronzeReceipt(
            batch_key=batch_key,
            batch_fingerprint=fingerprint,
            inserted_variants=inserted,
            exact_retries=retries,
            conflict_variants=conflicts,
            last_sequence=last_sequence,
            already_committed=True,
        )

    def _committed_segment_receipt(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        session_id: str,
        segment: VerifiedSegment,
        preloaded_session_rows: dict[str, list[tuple[Any, ...]]] | None = None,
        cycle_token: object | None = None,
    ) -> tuple[str, BronzeReceipt] | None:
        """Return a validated durable receipt for an already committed segment.

        A segment is skipped only when the exact session/name/checksum batch has
        a matching Bronze artifact, internally consistent batch counts, matching
        first-write rows, and a successful audit job. Interrupted or incomplete
        audit transitions fall back to append_batch's full fingerprint check.
        """
        if preloaded_session_rows is not None:
            return self._validate_preloaded_segment_rows(
                preloaded_session_rows.get(segment.path.name, []),
                session_id=session_id,
                segment=segment,
            )

        batch_key = f"kite:{session_id}:{segment.path.name}:{segment.sha256}"
        prefix = f"kite:{session_id}:{segment.path.name}:"
        batches = qualified_bronze_name(conn, "ingest_batches")
        variants = self._session_receipt_variants_table(
            conn,
            session_id=session_id,
            cycle_token=cycle_token,
        )
        artifacts = qualified_bronze_name(conn, "input_artifacts")
        rows = conn.execute(
            f"""
            SELECT batch_key, batch_fingerprint, input_file_hash, input_events,
                   inserted_variants, exact_retries, conflict_variants,
                   last_sequence, job_id
            FROM {batches}
            WHERE starts_with(batch_key, ?)
            ORDER BY batch_key
            """,
            [prefix],
        ).fetchall()
        if not rows:
            return None
        if len(rows) != 1 or rows[0][0] != batch_key:
            raise CaptureFailure("CAPTURE_SEGMENT_CONTENT_CHANGED_AFTER_COMMIT")
        (
            stored_batch_key,
            fingerprint,
            input_file_hash,
            input_events,
            inserted,
            retries,
            conflicts,
            last_sequence,
            job_id,
        ) = rows[0]
        if (
            stored_batch_key != batch_key
            or not isinstance(fingerprint, str)
            or len(fingerprint) != 64
            or input_file_hash != segment.sha256
            or input_events != segment.records
            or type(inserted) is not int
            or type(retries) is not int
            or type(conflicts) is not int
            or inserted < 0
            or retries < 0
            or conflicts < 0
            or inserted + retries + conflicts != segment.records
            or conflicts != 0
            or not isinstance(job_id, str)
            or not job_id
        ):
            raise CaptureFailure("CAPTURE_SEGMENT_RECEIPT_INVALID")
        artifact = conn.execute(
            f"SELECT sha256(artifact_bytes) FROM {artifacts} WHERE artifact_hash = ?",
            [input_file_hash],
        ).fetchone()
        if artifact is None or not isinstance(artifact[0], str) or artifact[0].lower() != segment.sha256:
            raise CaptureFailure("CAPTURE_SEGMENT_ARTIFACT_RECEIPT_INVALID")
        first_write_count = conn.execute(
            f"SELECT count(*) FROM {variants} WHERE first_batch_key = ?",
            [batch_key],
        ).fetchone()
        if first_write_count is None or first_write_count[0] != inserted:
            raise CaptureFailure("CAPTURE_SEGMENT_FIRST_WRITE_COUNT_MISMATCH")
        segment_plan = {
            "session_id": session_id,
            "segment": segment.path.name,
            "sha256": segment.sha256,
        }
        segment_bytes = orjson.dumps(segment_plan, option=orjson.OPT_SORT_KEYS)
        expected_scope = "sha256:" + sha256_hex(segment_bytes)
        audit = conn.execute(
            """
            SELECT j.command_name, j.scope_ref,
                   (SELECT e.state FROM medallion_audit.job_events AS e
                    WHERE e.job_id = j.job_id
                    ORDER BY e.event_index DESC LIMIT 1)
            FROM medallion_audit.jobs AS j
            WHERE j.job_id = ?
            """,
            [job_id],
        ).fetchone()
        if audit is None or audit[0] != "medallion.ingest_kite_segment@1" or audit[1] != expected_scope:
            raise CaptureFailure("CAPTURE_SEGMENT_AUDIT_RECEIPT_INVALID")
        # A crash between the Bronze transaction and the audit SUCCEEDED
        # transition is recoverable: replay through append_batch, which verifies
        # the full event fingerprint before returning an exact retry.
        if audit[2] != "SUCCEEDED":
            return None
        return job_id, BronzeReceipt(
            batch_key=batch_key,
            batch_fingerprint=fingerprint,
            inserted_variants=inserted,
            exact_retries=retries,
            conflict_variants=conflicts,
            last_sequence=last_sequence,
            already_committed=True,
        )

    def _ingest_session(
        self,
        conn: duckdb.DuckDBPyConnection,
        store: BronzeEventStore,
        ledger: AuditLedger,
        manifests: ManifestStore,
        session_dir: Path,
        segments: tuple[VerifiedSegment, ...],
        *,
        preloaded_session_rows: dict[str, list[tuple[Any, ...]]] | None = None,
        cycle_token: object | None = None,
        max_ingested_segments: int | None = None,
        ingest_time_budget_seconds: float | None = None,
    ) -> dict[str, object]:
        batch_txn_limit = 10 if len(segments) > self.bulk_segment_threshold else 1
        ingest_started = time.perf_counter()
        logger.info(
            "Capture session stage started stage=session_plan session_dir=%s",
            session_dir.name,
        )
        final = orjson.loads((session_dir / "session_final.json").read_bytes())
        start = orjson.loads((session_dir / "session_start.json").read_bytes())
        session_id = final["capture_session_id"]
        session_source = start.get("source", "kite_websocket")
        session_origin = start.get("origin_kind", "live_provider")
        acknowledgement_refs = self._preserve_acknowledgements(session_dir, manifests)
        plan_signature = (
            session_id,
            len(segments),
            sum(item.records for item in segments),
            tuple(acknowledgement_refs),
            segments[-1].sha256 if segments else "",
        )
        plan_cache = getattr(self, "_session_plan_cache", None)
        if plan_cache is None:
            plan_cache = {}
            self._session_plan_cache = plan_cache
        cached_plan = plan_cache.get(session_id)
        if cached_plan is not None and cached_plan[0] == plan_signature:
            plan_hash = cached_plan[1]
        else:
            plan = {
                "command": "medallion.ingest_kite_session@1",
                "session_id": session_id,
                "acknowledgements": acknowledgement_refs,
                "segments": [
                    {"file": item.path.name, "sha256": item.sha256, "records": item.records} for item in segments
                ],
                "target_db": str(self.medallion_db),
                "actor": self.actor,
                "code_revision": self.code_revision,
            }
            plan_bytes = orjson.dumps(plan, option=orjson.OPT_SORT_KEYS)
            plan_hash = sha256_hex(plan_bytes)
            manifests.put(plan_bytes)
            plan_cache[session_id] = (plan_signature, plan_hash)
        parent = ledger.plan_job(
            command_name="medallion.ingest_kite_session@1",
            actor_id=self.actor,
            scope_ref="sha256:" + plan_hash,
            code_revision=self.code_revision,
            config_hash=_INGEST_CONFIG_HASH,
        )
        total_records = sum(item.records for item in segments)
        logger.info(
            "Capture session stage completed stage=session_plan session=%s segments=%d "
            "acknowledgements=%d duration_ms=%.2f",
            session_id,
            len(segments),
            len(acknowledgement_refs),
            (time.perf_counter() - ingest_started) * 1000,
        )
        _emit_consumer_event(
            "CAPTURE_SESSION_INGESTION_STARTED",
            session_id=session_id,
            job_id=parent,
            source=session_source,
            segment_count=len(segments),
            record_count=total_records,
        )
        receipts: list[dict[str, object]] = []
        cached_segment_count = 0
        ingested_segment_count = 0
        with ledger.execution(parent):
            # Prepare at most N immutable segments concurrently. Futures are
            # consumed in journal order, so the single DuckDB writer preserves
            # deterministic batch ordering and never shares its connection.
            pending: deque[
                tuple[
                    VerifiedSegment,
                    Future[tuple[bytes, tuple[BronzeEvent, ...]]] | None,
                    tuple[str, BronzeReceipt] | None,
                ]
            ] = deque()
            next_segment = 0
            receipt_reconciliation_started = time.perf_counter()
            receipt_lookup_seconds = 0.0
            manifest_write_seconds = 0.0
            quantum_started: float | None = None
            first_sequences: list[int] = []
            sequence = 1
            for item in segments:
                first_sequences.append(sequence)
                sequence += item.records
            in_batch_txn = False
            batch_txn_segments = 0
            pending_artifact_hashes: list[str] = []

            def _commit_batch_txn() -> None:
                nonlocal in_batch_txn, batch_txn_segments
                if not in_batch_txn:
                    return
                conn.execute("COMMIT")
                for digest in pending_artifact_hashes:
                    self._artifact_digest_cache[digest] = digest
                pending_artifact_hashes.clear()
                in_batch_txn = False
                batch_txn_segments = 0

            with ThreadPoolExecutor(
                max_workers=self.segment_prepare_workers,
                thread_name_prefix="medallion-segment-prepare",
            ) as executor:
                try:
                    while next_segment < len(segments) or pending:
                        while next_segment < len(segments) and len(pending) < self.segment_prepare_workers:
                            segment = segments[next_segment]
                            receipt_lookup_started = time.perf_counter()
                            committed = self._committed_segment_receipt(
                                conn,
                                session_id=session_id,
                                segment=segment,
                                preloaded_session_rows=preloaded_session_rows,
                                cycle_token=cycle_token,
                            )
                            receipt_lookup_seconds += time.perf_counter() - receipt_lookup_started
                            if committed is not None:
                                cached_segment_count += 1
                                pending.append((segment, None, committed))
                            else:
                                preparation = executor.submit(
                                    self._prepare_segment_events,
                                    segment,
                                    session_id=session_id,
                                    first_sequence=first_sequences[next_segment],
                                    expected_source=session_source,
                                    expected_origin=session_origin,
                                )
                                pending.append((segment, preparation, None))
                            next_segment += 1
                        segment, pending_future, committed = pending.popleft()
                        segment_plan = {
                            "session_id": session_id,
                            "segment": segment.path.name,
                            "sha256": segment.sha256,
                        }
                        segment_bytes = orjson.dumps(segment_plan, option=orjson.OPT_SORT_KEYS)
                        manifest_started = time.perf_counter()
                        manifests.put(segment_bytes)
                        manifest_write_seconds += time.perf_counter() - manifest_started
                        if committed is not None:
                            _commit_batch_txn()
                            child, receipt = committed
                            logger.debug(
                                "Reused committed segment receipt session=%s segment=%s records=%d",
                                session_id,
                                segment.path.name,
                                segment.records,
                            )
                        else:
                            if quantum_started is None:
                                quantum_started = time.perf_counter()
                            if pending_future is None:
                                raise RuntimeError("Capture segment preparation future is missing")
                            raw, events = pending_future.result()
                            if not in_batch_txn:
                                conn.execute("BEGIN TRANSACTION")
                                in_batch_txn = True
                                batch_txn_segments = 0
                            child = ledger.plan_job(
                                command_name="medallion.ingest_kite_segment@1",
                                actor_id=self.actor,
                                scope_ref="sha256:" + sha256_hex(segment_bytes),
                                code_revision=self.code_revision,
                                parent_job_id=parent,
                                config_hash=_INGEST_CONFIG_HASH,
                                manage_transaction=False,
                            )
                            with ledger.execution(child):
                                batch_key = f"kite:{session_id}:{segment.path.name}:{segment.sha256}"
                                receipt = store.append_batch(
                                    events,
                                    batch_key=batch_key,
                                    input_artifact=raw,
                                    job_id=child,
                                    manage_transaction=False,
                                )
                            pending_artifact_hashes.append(segment.sha256)
                            ingested_segment_count += 1
                            batch_txn_segments += 1
                            if batch_txn_segments >= batch_txn_limit or ingested_segment_count % 2500 == 0:
                                _commit_batch_txn()
                            if ingested_segment_count % 2500 == 0:
                                conn.execute("CHECKPOINT")
                            logger.debug(
                                "Appended Bronze segment session=%s segment=%s inserted=%d retries=%d",
                                session_id,
                                segment.path.name,
                                receipt.inserted_variants,
                                receipt.exact_retries,
                            )
                            remaining = len(segments) - (cached_segment_count + ingested_segment_count)
                            if remaining > 0 and (
                                (max_ingested_segments is not None and ingested_segment_count >= max_ingested_segments)
                                or (
                                    ingest_time_budget_seconds is not None
                                    and quantum_started is not None
                                    and (time.perf_counter() - quantum_started) >= ingest_time_budget_seconds
                                )
                            ):
                                _commit_batch_txn()
                                raise _SessionIngestPaused(
                                    session_id=session_id,
                                    ingested=ingested_segment_count,
                                    remaining=remaining,
                                )
                        session_item: dict[str, object] = {
                            "child_job_id": child,
                            "segment": segment.path.name,
                            "receipt": asdict(receipt),
                        }
                        receipts.append(session_item)
                    _commit_batch_txn()
                except BaseException:
                    if in_batch_txn:
                        conn.execute("ROLLBACK")
                        store.invalidate_dedup_cache()
                        pending_artifact_hashes.clear()
                        in_batch_txn = False
                    raise
            logger.info(
                "Capture session stage completed stage=segment_receipt_reconciliation session=%s "
                "segments=%d cached=%d ingested=%d receipt_lookup_ms=%.2f manifest_write_ms=%.2f "
                "duration_ms=%.2f",
                session_id,
                len(segments),
                cached_segment_count,
                ingested_segment_count,
                receipt_lookup_seconds * 1000,
                manifest_write_seconds * 1000,
                (time.perf_counter() - receipt_reconciliation_started) * 1000,
            )
            conflict_check_started = time.perf_counter()
            logger.info(
                "Capture session stage started stage=bronze_conflict_check session=%s",
                session_id,
            )
            table = qualified_bronze_name(conn, "event_variants")
            conflicts = conn.execute(
                f"SELECT count(*) FROM (SELECT capture_event_id FROM {table} "
                "WHERE source = ? AND capture_session_id = ? "
                "GROUP BY capture_event_id HAVING count(*) > 1)",
                [session_source, session_id],
            ).fetchone()
            if conflicts is None:
                raise RuntimeError("Capture conflict reconciliation returned no result")
            logger.info(
                "Capture session stage completed stage=bronze_conflict_check session=%s conflicts=%d duration_ms=%.2f",
                session_id,
                int(conflicts[0]),
                (time.perf_counter() - conflict_check_started) * 1000,
            )
            status = "COMMITTED_WITH_CONFLICTS" if conflicts[0] else "INGESTED"
            silver_result: dict[str, object] | None = None
            if conflicts[0] == 0 and session_source == "kite_websocket":
                segment_record_ends: list[tuple[int, str]] = []
                last_record = 0
                for segment in segments:
                    last_record += segment.records
                    segment_record_ends.append((last_record, segment.path.name))
                silver_result = normalize_kite_session(
                    conn,
                    capture_session_id=session_id,
                    parent_job_id=parent,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                    segment_record_ends=tuple(segment_record_ends),
                )
            elif conflicts[0] == 0 and session_source == "kite_rest_historical":
                interval_rows = conn.execute(
                    """SELECT DISTINCT json_extract_string(decode(payload), '$.interval')
                    FROM "bronze"."event_variants"
                    WHERE capture_session_id=? AND source=? AND payload_format=?""",
                    [session_id, session_source, "kite_historical_candle_json@1"],
                ).fetchall()
                intervals = {row[0] for row in interval_rows}
                if intervals == {"day"}:
                    silver_result = normalize_historical_daily_candle_session(
                        conn,
                        capture_session_id=session_id,
                        parent_job_id=parent,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                    )
                elif intervals == {"1m"}:
                    silver_result = normalize_historical_candle_session(
                        conn,
                        capture_session_id=session_id,
                        parent_job_id=parent,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                    )
                else:
                    raise ValueError("MEDALLION_HISTORICAL_CANDLE_SESSION_INTERVAL_MIXED_OR_UNSUPPORTED")
            result: dict[str, object] = {
                "status": status,
                "session_id": session_id,
                "job_id": parent,
                "record_count": total_records,
                "conflicting_capture_id_count": conflicts[0],
                "receipts": receipts,
                "silver": silver_result,
            }
        conn.execute("BEGIN TRANSACTION")
        try:
            conn.execute(
                """
                INSERT INTO medallion_audit.capture_session_receipts
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                [
                    session_id,
                    parent,
                    plan_hash,
                    len(segments),
                    total_records,
                    datetime.now(UTC),
                ],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
        conn.execute("CHECKPOINT")

        _emit_consumer_event(
            "CAPTURE_SESSION_INGESTION_COMPLETED",
            session_id=session_id,
            job_id=parent,
            source=session_source,
            status=status,
            segment_count=len(segments),
            ingested_segments=ingested_segment_count,
            cached_segments=cached_segment_count,
            record_count=total_records,
            conflicting_capture_id_count=conflicts[0],
            silver_status=silver_result.get("status") if isinstance(silver_result, dict) else None,
            duration_ms=round((time.perf_counter() - ingest_started) * 1000, 2),
        )
        return result

    def _normalize_native_option_chain_silver(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        capture_session_id: str,
        parent_job_id: str,
    ) -> dict[str, object]:
        """Build/replay native quote Silver only after its Bronze parent is committed."""
        try:
            return medallion_native_option_chain_silver.normalize_native_option_chain_session(
                conn,
                capture_session_id=capture_session_id,
                parent_job_id=parent_job_id,
                actor_id=self.actor,
                code_revision=self.code_revision,
            )
        except Exception as exc:  # noqa: BLE001
            if _is_duckdb_interrupt(exc):
                raise
            logger.warning(
                "Native option-chain Silver normalization failed session=%s parent_job_id=%s error=%s: %s",
                capture_session_id,
                parent_job_id,
                type(exc).__name__,
                str(exc)[:240],
            )
            return {
                "status": "FAILED",
                "capture_session_id": capture_session_id,
                "error_type": type(exc).__name__,
                "reason": str(exc)[:512],
                "publication_asserted": False,
                "decision_eligibility_asserted": False,
            }

    @staticmethod
    def _session_receipt_exists(conn: duckdb.DuckDBPyConnection, session_id: str) -> bool:
        return (
            conn.execute(
                "SELECT 1 FROM medallion_audit.capture_session_receipts WHERE capture_session_id = ?",
                [session_id],
            ).fetchone()
            is not None
        )

    def _log_open_capture_session(self, session_dir: Path) -> None:
        """Report progress for an active journal that is not ready for ingestion yet."""
        now = time.monotonic()
        previous = self._open_capture_session_last_log.get(session_dir.name, 0.0)
        if now - previous < _OPEN_CAPTURE_SESSION_LOG_INTERVAL_SECONDS:
            return
        self._open_capture_session_last_log[session_dir.name] = now

        try:
            entries = list(session_dir.iterdir())
            segment_paths = sorted(
                path
                for path in entries
                if path.is_file() and path.name.startswith("segment-") and path.suffix == ".jsonl"
            )
            acknowledgement_paths = sorted(
                path for path in entries if path.is_file() and path.name.startswith("ack-") and path.suffix == ".json"
            )
            sealed_segment_count = sum((session_dir / f"{path.name}.seal.json").is_file() for path in segment_paths)
            current_segment = next(
                (path for path in reversed(segment_paths) if not (session_dir / f"{path.name}.seal.json").exists()),
                None,
            )
            latest_ack = acknowledgement_paths[-1] if acknowledgement_paths else None
            last_durable_record_id: str | None = None
            if latest_ack is not None and not latest_ack.is_symlink():
                try:
                    acknowledgement = orjson.loads(latest_ack.read_bytes())
                    record_id = acknowledgement.get("last_record_id")
                    if isinstance(record_id, str):
                        last_durable_record_id = record_id
                except (OSError, ValueError, TypeError):
                    pass
            activity_paths = [path for path in (current_segment, latest_ack) if path is not None]
            last_activity = max((path.stat().st_mtime for path in activity_paths), default=session_dir.stat().st_mtime)
            last_activity_utc = datetime.fromtimestamp(last_activity, UTC).isoformat(timespec="milliseconds")
            _emit_consumer_event(
                "CAPTURE_SESSION_WAITING_FOR_CLOSE",
                session_id=session_dir.name,
                state="OPEN_NOT_YET_INGESTED",
                owner_action="WAITING_FOR_SESSION_FINAL",
                sealed_segments=sealed_segment_count,
                segment_files=len(segment_paths),
                current_segment=current_segment.name if current_segment is not None else None,
                current_segment_bytes=current_segment.stat().st_size if current_segment is not None else 0,
                acknowledgements=len(acknowledgement_paths),
                last_durable_record_id=last_durable_record_id,
                last_capture_file_update=last_activity_utc,
            )
        except OSError as exc:
            logger.debug(
                "Could not report open capture session progress session=%s error=%s",
                session_dir.name,
                type(exc).__name__,
            )

    def _core_silver_replay_required(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        session_dir: Path,
        session_id: str,
        cycle_token: object,
    ) -> bool:
        """Compare supported Bronze source-event counts with current core Silver counts."""
        start_path = session_dir / "session_start.json"
        if start_path.is_symlink() or not start_path.is_file():
            raise CaptureFailure("CAPTURE_SILVER_REPLAY_SESSION_START_MISSING")
        start = orjson.loads(start_path.read_bytes())
        if not isinstance(start, dict) or start.get("capture_session_id") != session_id:
            raise CaptureFailure("CAPTURE_SILVER_REPLAY_SESSION_IDENTITY_INVALID")
        source = start.get("source", "kite_websocket")
        source_table = self._session_receipt_variants_table(
            conn,
            session_id=session_id,
            cycle_token=cycle_token,
        )
        if source == "kite_websocket":
            expected = int(
                conn.execute(
                    f"""
                    SELECT count(DISTINCT capture_event_id)
                    FROM {source_table}
                    WHERE capture_session_id=?
                      AND source IN ('kite_websocket','kite')
                      AND payload_format='kite_decoded_tick_json@1'
                    """,
                    [session_id],
                ).fetchone()[0]
                or 0
            )
            silver_exists = conn.execute(
                """
                SELECT count(*) FROM information_schema.tables
                WHERE table_schema='silver' AND table_name='market_observations'
                """
            ).fetchone()
            actual = (
                int(
                    conn.execute(
                        """
                        SELECT count(DISTINCT capture_event_id)
                        FROM silver.market_observations
                        WHERE capture_session_id=?
                        """,
                        [session_id],
                    ).fetchone()[0]
                    or 0
                )
                if silver_exists is not None and int(silver_exists[0]) > 0
                else 0
            )
            if actual > expected:
                raise CaptureFailure("CORE_SILVER_EVENT_COUNT_EXCEEDS_BRONZE_SOURCE")
            return expected > actual
        if source == "kite_rest_historical":
            expected_by_interval = {
                str(row[0]): int(row[1] or 0)
                for row in conn.execute(
                    f"""
                    SELECT json_extract_string(decode(payload), '$.interval'),
                           count(DISTINCT capture_event_id)
                    FROM {source_table}
                    WHERE capture_session_id=?
                      AND source='kite_rest_historical'
                      AND payload_format='kite_historical_candle_json@1'
                    GROUP BY 1
                    """,
                    [session_id],
                ).fetchall()
                if row[0] is not None
            }
            table_by_interval = {
                "1m": "market_candles_1m",
                "day": "market_candles_1d",
            }
            for interval, expected in expected_by_interval.items():
                table_name = table_by_interval.get(interval)
                if table_name is None:
                    raise CaptureFailure("CORE_SILVER_HISTORICAL_INTERVAL_UNSUPPORTED")
                table_exists = conn.execute(
                    """
                    SELECT count(*) FROM information_schema.tables
                    WHERE table_schema='silver' AND table_name=?
                    """,
                    [table_name],
                ).fetchone()
                actual = (
                    int(
                        conn.execute(
                            f"""
                            SELECT count(DISTINCT capture_event_id)
                            FROM silver."{table_name}"
                            WHERE capture_session_id=?
                            """,
                            [session_id],
                        ).fetchone()[0]
                        or 0
                    )
                    if table_exists is not None and int(table_exists[0]) > 0
                    else 0
                )
                if actual > expected:
                    raise CaptureFailure("CORE_SILVER_CANDLE_COUNT_EXCEEDS_BRONZE_SOURCE")
                if expected > actual:
                    return True
            return False
        raise CaptureFailure("CAPTURE_SILVER_REPLAY_SOURCE_UNSUPPORTED")

    def _normalize_core_capture_silver(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        session_dir: Path,
        session_id: str,
        parent_job_id: str,
        cycle_token: object,
    ) -> dict[str, object]:
        """Idempotently replay the core Silver projection from governed Bronze/Parquet lineage."""
        start_path = session_dir / "session_start.json"
        if start_path.is_symlink() or not start_path.is_file():
            raise CaptureFailure("CAPTURE_SILVER_REPLAY_SESSION_START_MISSING")
        start = orjson.loads(start_path.read_bytes())
        if not isinstance(start, dict) or start.get("capture_session_id") != session_id:
            raise CaptureFailure("CAPTURE_SILVER_REPLAY_SESSION_IDENTITY_INVALID")
        source = start.get("source", "kite_websocket")
        source_table = self._session_receipt_variants_table(
            conn,
            session_id=session_id,
            cycle_token=cycle_token,
        )
        if source == "kite_websocket":
            final = orjson.loads((session_dir / "session_final.json").read_bytes())
            segments: list[dict[str, object]] = []
            archive_manifest_path = (
                self.medallion_db.parent / "archive" / "journals" / session_id / "archive_manifest.json"
            )
            if archive_manifest_path.is_file() and not archive_manifest_path.is_symlink():
                archive_manifest = orjson.loads(archive_manifest_path.read_bytes())
                archived_segments = archive_manifest.get("verified_segments")
                if isinstance(archived_segments, list):
                    segments = [item for item in archived_segments if isinstance(item, dict)]
            if not segments:
                verified = verify_sealed_session(
                    session_dir,
                    acknowledgement_manifest_root=self.manifest_root,
                )
                segments = [
                    {"file": item.path.name, "sha256": item.sha256, "records": item.records}
                    for item in verified
                ]
            ends: list[tuple[int, str]] = []
            total = 0
            for item in segments:
                records = item.get("records")
                name = item.get("file")
                if type(records) is not int or records <= 0 or not isinstance(name, str):
                    raise CaptureFailure("CAPTURE_SILVER_REPLAY_SEGMENT_PINS_INVALID")
                total += records
                ends.append((total, name))
            if total != final.get("records"):
                raise CaptureFailure("CAPTURE_SILVER_REPLAY_RECORD_COUNT_MISMATCH")
            return normalize_kite_session(
                conn,
                capture_session_id=session_id,
                parent_job_id=parent_job_id,
                actor_id=self.actor,
                code_revision=self.code_revision,
                segment_record_ends=tuple(ends),
                replay_unified_fallback=True,
                replay_allow_kite_source=True,
            )
        if source == "kite_rest_historical":
            intervals = {
                row[0]
                for row in conn.execute(
                    f"""
                    SELECT DISTINCT json_extract_string(decode(payload), '$.interval')
                    FROM {source_table}
                    WHERE capture_session_id=? AND source=?
                      AND payload_format='kite_historical_candle_json@1'
                    """,
                    [session_id, source],
                ).fetchall()
                if row[0] is not None
            }
            results: list[dict[str, object]] = []
            if "1m" in intervals:
                results.append(
                    normalize_historical_candle_session(
                        conn,
                        capture_session_id=session_id,
                        parent_job_id=parent_job_id,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                        allow_unified_fallback=True,
                    )
                )
            if "day" in intervals:
                results.append(
                    normalize_historical_daily_candle_session(
                        conn,
                        capture_session_id=session_id,
                        parent_job_id=parent_job_id,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                        allow_unified_fallback=True,
                    )
                )
            if not results or intervals - {"1m", "day"}:
                raise CaptureFailure("CAPTURE_SILVER_REPLAY_HISTORICAL_INTERVAL_MISSING_OR_UNSUPPORTED")
            if any(result.get("status") == "FAILED" for result in results):
                return {"status": "FAILED", "datasets": results}
            return {"status": "NORMALIZED", "datasets": results}
        raise CaptureFailure("CAPTURE_SILVER_REPLAY_SOURCE_UNSUPPORTED")

    def _consume_ready_sessions(
        self,
        conn: duckdb.DuckDBPyConnection,
        store: BronzeEventStore,
        ledger: AuditLedger,
        manifests: ManifestStore,
    ) -> list[dict[str, object]]:
        scan_started = time.perf_counter()
        outcomes: list[dict[str, object]] = []
        if not self.journal_root.exists():
            logger.debug("Capture journal root does not exist yet: %s", self.journal_root)
            return outcomes
        if self.journal_root.is_symlink():
            raise CaptureFailure("Capture journal root must not be a symlink")

        receipt_rows = conn.execute(
            """
            SELECT capture_session_id, ingestion_job_id
            FROM medallion_audit.capture_session_receipts
            WHERE capture_session_id IS NOT NULL
            ORDER BY capture_session_id, ingestion_job_id
            """
        ).fetchall()
        receipt_jobs_by_session: dict[str, list[str | None]] = {}
        for receipt_session_id, receipt_job_id in receipt_rows:
            receipt_jobs_by_session.setdefault(str(receipt_session_id), []).append(
                str(receipt_job_id) if receipt_job_id is not None else None
            )
        existing_receipts: dict[str, str] = {}
        invalid_receipts: set[str] = set()
        for receipt_session_id, job_ids in receipt_jobs_by_session.items():
            if len(job_ids) != 1 or not job_ids[0]:
                invalid_receipts.add(receipt_session_id)
            else:
                existing_receipts[receipt_session_id] = job_ids[0]
        cycle_token = object()
        session_dirs: list[Path] = []
        journal_dirs = 0
        for entry in self.journal_root.iterdir():
            if entry.is_symlink() or not entry.is_dir():
                continue
            journal_dirs += 1
            is_pruned, prune_reason = self._is_session_pruned_and_archived(
                conn,
                entry,
                cycle_token=cycle_token,
            )
            if is_pruned:
                outcomes.append(
                    {
                        "status": "PRUNED_AND_ARCHIVED",
                        "session_id": entry.name,
                        "reason": prune_reason,
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            if entry.name in invalid_receipts:
                outcomes.append(
                    {
                        "status": "SESSION_RECEIPT_MISSING_OR_DUPLICATE",
                        "session_id": entry.name,
                        "reason": "MEDALLION_CAPTURE_SESSION_RECEIPT_INVALID",
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            if entry.name not in existing_receipts:
                archive_source_verified, archive_source_reason = self._is_session_pruned_and_archived(
                    conn,
                    entry,
                    cycle_token=cycle_token,
                    require_complete_receipts=False,
                )
                if archive_source_verified:
                    outcomes.append(
                        {
                            "status": "ARCHIVED_SESSION_RECEIPT_MISSING",
                            "session_id": entry.name,
                            "reason": "PINNED_PARENT_AND_SEGMENT_RECEIPTS_REQUIRE_EXPLICIT_RECONSTRUCTION",
                            "archive_source_verification": archive_source_reason,
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue
            session_dirs.append(entry)

        seal_counts: dict[str, int] = {}

        def _count_seals(entry: Path) -> int:
            cached = seal_counts.get(entry.name)
            if cached is not None:
                return cached
            try:
                count = sum(1 for p in entry.iterdir() if p.name.endswith(".seal.json"))
            except OSError:
                count = 1_000_000
            seal_counts[entry.name] = count
            return count

        def _session_priority(entry: Path) -> tuple[int, int, str]:
            name = entry.name
            if name in self._completed_session_ids:
                return (0, 0, name)
            if name.startswith("historical-candles-"):
                return (1, 0, name)
            if name in existing_receipts:
                return (2, 0, name)
            return (3, _count_seals(entry), name)

        already_completed_count = 0
        silver_replays_this_cycle = 0
        max_silver_replays_this_cycle = 0 if not getattr(self, "_initial_gold_cycle_done", False) else 1
        self._initial_gold_cycle_done = True
        for session_dir in sorted(session_dirs, key=_session_priority):
            if session_dir.name in self._completed_session_ids:
                already_completed_count += 1
                continue
            final_path = session_dir / "session_final.json"
            if final_path.is_symlink():
                continue
            if not final_path.is_file():
                # Active/incomplete sessions are intentionally left untouched.
                self._log_open_capture_session(session_dir)
                continue
            self._open_capture_session_last_log.pop(session_dir.name, None)
            try:
                final_bytes = final_path.read_bytes()
                final = orjson.loads(final_bytes)
                status = final.get("status")
                if status not in ("CLOSED", "INTERRUPTED"):
                    logger.debug(
                        "Skipping unclosed capture session dir=%s status=%s",
                        session_dir.name,
                        status,
                    )
                    if status == "FAILED":
                        self._completed_session_ids.add(session_dir.name)
                    outcomes.append(
                        {"status": "NOT_INGESTED", "session": session_dir.name, "reason": "SESSION_NOT_CLOSED"}
                    )
                    continue
                session_id = final.get("capture_session_id")
                if not isinstance(session_id, str) or not session_id.strip():
                    raise CaptureFailure("Capture session identity is missing")
                if session_dir.name != session_id:
                    raise CaptureFailure("Capture session directory identity mismatch")
                memo = self._load_rejection_memo(session_dir, final_sha256=sha256_hex(final_bytes))
                if memo is not None:
                    self._completed_session_ids.add(session_id)
                    outcomes.append(
                        {
                            "status": "REJECTED_TERMINAL_CACHED",
                            "session": session_dir.name,
                            "reason": memo["reason"],
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue
                if session_id in self._completed_session_ids:
                    already_completed_count += 1
                    continue
                if session_id in existing_receipts:
                    ingestion_job_id = existing_receipts[session_id]
                    if not ingestion_job_id:
                        raise CaptureFailure("Capture session receipt parent job is missing")
                    parent_audit = conn.execute(
                        """
                        SELECT j.command_name,
                               (SELECT e.state FROM medallion_audit.job_events AS e
                                WHERE e.job_id=j.job_id
                                ORDER BY e.event_index DESC LIMIT 1)
                        FROM medallion_audit.jobs AS j
                        WHERE j.job_id=?
                        """,
                        [ingestion_job_id],
                    ).fetchone()
                    if parent_audit != ("medallion.ingest_kite_session@1", "SUCCEEDED"):
                        outcomes.append(
                            {
                                "status": "SESSION_PARENT_AUDIT_NOT_SUCCEEDED",
                                "session_id": session_id,
                                "ingestion_job_id": ingestion_job_id,
                                "decision_eligibility_asserted": False,
                            }
                        )
                        continue
                    try:
                        core_replay_required = self._core_silver_replay_required(
                            conn,
                            session_dir=session_dir,
                            session_id=session_id,
                            cycle_token=cycle_token,
                        )
                        native_already_normalized = (
                            medallion_native_option_chain_silver.native_option_chain_session_normalized(
                                conn,
                                capture_session_id=session_id,
                                parent_job_id=ingestion_job_id,
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "SILVER_REPLAY_PREFLIGHT_BLOCKED",
                                "session_id": session_id,
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                        continue

                    if not core_replay_required and native_already_normalized:
                        self._completed_session_ids.add(session_id)
                        already_completed_count += 1
                        continue
                    if silver_replays_this_cycle >= max_silver_replays_this_cycle:
                        outcomes.append(
                            {
                                "status": "SILVER_REPLAY_DEFERRED",
                                "session_id": session_id,
                                "core_silver_replay_required": core_replay_required,
                                "native_silver_replay_required": not native_already_normalized,
                                "decision_eligibility_asserted": False,
                            }
                        )
                        continue
                    silver_replays_this_cycle += 1
                    replay_started = time.perf_counter()
                    try:
                        core_silver = (
                            self._normalize_core_capture_silver(
                                conn,
                                session_dir=session_dir,
                                session_id=session_id,
                                parent_job_id=ingestion_job_id,
                                cycle_token=cycle_token,
                            )
                            if core_replay_required
                            else {"status": "ALREADY_RECONCILED"}
                        )
                        if core_silver.get("status") == "FAILED":
                            raise CaptureFailure("CORE_SILVER_REPLAY_FAILED")
                        native_silver = (
                            {"status": "ALREADY_NORMALIZED"}
                            if native_already_normalized
                            else self._normalize_native_option_chain_silver(
                                conn,
                                capture_session_id=session_id,
                                parent_job_id=ingestion_job_id,
                            )
                        )
                        if native_silver.get("status") == "FAILED":
                            raise CaptureFailure("NATIVE_OPTION_CHAIN_SILVER_REPLAY_FAILED")
                    except Exception as exc:
                        logger.error(
                            "Capture session Silver replay failed session=%s error=%s: %s",
                            session_id,
                            type(exc).__name__,
                            str(exc)[:240],
                        )
                        _emit_consumer_event(
                            "CAPTURE_SESSION_SILVER_REPLAY_FAILED",
                            session_id=session_id,
                            parent_job_id=ingestion_job_id,
                            error_type=type(exc).__name__,
                            reason=str(exc)[:512],
                            decision_eligibility_asserted=False,
                        )
                        outcomes.append(
                            {
                                "status": "SILVER_RETRY_PENDING",
                                "session_id": session_id,
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                        continue
                    _emit_consumer_event(
                        "CAPTURE_SESSION_SILVER_REPLAYED",
                        session_id=session_id,
                        parent_job_id=ingestion_job_id,
                        status="SILVER_REPLAYED",
                        core_silver_status=core_silver.get("status"),
                        native_silver_status=native_silver.get("status"),
                        duration_ms=round((time.perf_counter() - replay_started) * 1000, 2),
                    )
                    outcomes.append(
                        {
                            "status": "SILVER_REPLAYED",
                            "session_id": session_id,
                            "core_silver": core_silver,
                            "native_option_chain_silver": native_silver,
                            "decision_eligibility_asserted": False,
                        }
                    )
                    self._completed_session_ids.add(session_id)
                    continue

                if (
                    max_silver_replays_this_cycle == 0
                    and not session_dir.name.startswith("historical-")
                    and _count_seals(session_dir) > self.bulk_segment_threshold
                ):
                    outcomes.append(
                        {
                            "status": "LARGE_SESSION_DEFERRED_FOR_INITIAL_GOLD",
                            "session": session_dir.name,
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue

                audit_started = time.perf_counter()
                logger.info(
                    "Capture session stage started stage=capture_audit_check session=%s",
                    session_id,
                )
                audit_job_id = final.get("audit_job_id")
                audit_succeeded = isinstance(audit_job_id, str) and self._capture_audit_succeeded(
                    session_dir,
                    audit_job_id,
                    session_status=str(final.get("status") or "CLOSED"),
                )
                logger.info(
                    "Capture session stage completed stage=capture_audit_check session=%s "
                    "succeeded=%s duration_ms=%.2f",
                    session_id,
                    audit_succeeded,
                    (time.perf_counter() - audit_started) * 1000,
                )
                if not audit_succeeded:
                    logger.warning(
                        "Capture audit not succeeded for session=%s audit_job_id=%s",
                        session_dir.name,
                        audit_job_id,
                    )
                    self._completed_session_ids.add(session_id)
                    outcomes.append(
                        {"status": "NOT_INGESTED", "session": session_dir.name, "reason": "CAPTURE_AUDIT_NOT_SUCCEEDED"}
                    )
                    continue

                backoff = self._session_failures.get(session_id)
                if backoff is not None and time.monotonic() < backoff[1]:
                    outcomes.append(
                        {
                            "status": "SESSION_RETRY_BACKOFF",
                            "session": session_dir.name,
                            "attempts": backoff[0],
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue
                preload_started = time.perf_counter()
                try:
                    preloaded_session_rows = self._preload_session_segment_receipts(
                        conn,
                        session_id=session_id,
                        artifact_digest_cache=self._artifact_digest_cache,
                        cycle_token=cycle_token,
                    )
                except duckdb.OutOfMemoryException as exc:
                    attempts, delay = self._note_session_preload_failure(session_id)
                    logger.error(
                        "Session receipt preload out of memory session=%s attempts=%d retry_in=%.0fs",
                        session_dir.name,
                        attempts,
                        delay,
                    )
                    first_line = (str(exc).splitlines() or [""])[0][:200]
                    logger.debug("Full preload OOM detail session=%s: %s", session_id, exc)
                    _emit_consumer_event(
                        "CAPTURE_SESSION_PRELOAD_FAILED",
                        session_id=session_id,
                        error_type=type(exc).__name__,
                        error_message=first_line,
                        memory_limit=self.duckdb_memory_limit,
                        attempts=attempts,
                        retry_in_seconds=delay,
                        decision_eligibility_asserted=False,
                    )
                    outcomes.append(
                        {
                            "status": "SESSION_PRELOAD_FAILED",
                            "session": session_dir.name,
                            "reason": "DUCKDB_OUT_OF_MEMORY",
                            "attempts": attempts,
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue
                preload_ms = round((time.perf_counter() - preload_started) * 1000, 2)
                self._session_failures.pop(session_id, None)
                _emit_consumer_event(
                    "CAPTURE_SESSION_PRELOAD_COMPLETED",
                    session_id=session_id,
                    batch_rows=sum(len(rows) for rows in preloaded_session_rows.values()),
                    duration_ms=preload_ms,
                )
                if preload_ms > 10_000:
                    logger.warning(
                        "Slow session receipt preload session=%s duration_ms=%.0f",
                        session_dir.name,
                        preload_ms,
                    )

                verify_started = time.perf_counter()
                logger.info(
                    "Capture session stage started stage=sealed_session_verification session=%s",
                    session_id,
                )
                segments: tuple[VerifiedSegment, ...] = ()
                pinned_segments = self._load_verification_pin(session_dir, final_sha256=sha256_hex(final_bytes))
                try:
                    if pinned_segments is not None:
                        segments = pinned_segments
                        _emit_consumer_event(
                            "CAPTURE_SESSION_VERIFY_PIN_HIT",
                            session_id=session_id,
                            segments=len(segments),
                        )
                    else:
                        segments = verify_sealed_session(
                            session_dir,
                            trusted_segment_receipt=(
                                lambda segment, session_id=session_id, rows=preloaded_session_rows: (
                                    self._committed_segment_receipt(
                                        conn,
                                        session_id=session_id,
                                        segment=segment,
                                        preloaded_session_rows=rows,
                                        cycle_token=cycle_token,
                                    )
                                    is not None
                                )
                            ),
                            acknowledgement_manifest_root=manifests.root,
                            include_parsed_events=True,
                        )
                    if segments:
                        self._write_verification_pin(
                            session_dir, final_sha256=sha256_hex(final_bytes), segments=segments
                        )
                finally:
                    logger.info(
                        "Capture session stage completed stage=sealed_session_verification session=%s "
                        "segments=%d duration_ms=%.2f",
                        session_id,
                        len(segments),
                        (time.perf_counter() - verify_started) * 1000,
                    )
                if not segments:
                    logger.info("Skipping empty sealed capture session=%s", session_dir.name)
                    self._completed_session_ids.add(session_id)
                    outcomes.append({"status": "EMPTY_SESSION", "session": session_dir.name})
                    continue
                _emit_consumer_event(
                    "CAPTURE_SESSION_DISCOVERED",
                    session_id=session_id,
                    segment_count=len(segments),
                    record_count=sum(item.records for item in segments),
                    segment_bytes=sum(item.path.stat().st_size for item in segments),
                    preloaded_committed_segments=len(preloaded_session_rows),
                )
            except (CaptureFailure, OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
                logger.warning(
                    "Rejected capture session=%s reason=%s: %s",
                    session_dir.name,
                    type(exc).__name__,
                    str(exc)[:240],
                )
                self._write_rejection_memo(
                    session_dir,
                    final_sha256=sha256_hex(final_bytes),
                    error_type=type(exc).__name__,
                    reason=str(exc)[:240],
                )
                if isinstance(exc, CaptureFailure):
                    self._completed_session_ids.add(session_id)
                outcomes.append(
                    {
                        "status": "REJECTED",
                        "session": session_dir.name,
                        "reason": type(exc).__name__,
                    }
                )
                continue
            is_bulk_session = len(segments) > self.bulk_segment_threshold
            try:
                outcome = self._ingest_session(
                    conn,
                    store,
                    ledger,
                    manifests,
                    session_dir,
                    segments,
                    preloaded_session_rows=preloaded_session_rows,
                    cycle_token=cycle_token,
                    max_ingested_segments=self.ingest_segment_quantum if is_bulk_session else None,
                    ingest_time_budget_seconds=self.ingest_time_budget_seconds if is_bulk_session else None,
                )
            except _SessionIngestPaused as pause:
                _emit_consumer_event(
                    "CAPTURE_SESSION_INGESTION_PAUSED",
                    session_id=pause.session_id,
                    ingested_segments=pause.ingested,
                    remaining_segments=pause.remaining,
                )
                outcomes.append(
                    {
                        "status": "INGESTION_PAUSED_QUANTUM",
                        "session_id": pause.session_id,
                        "ingested_segments": pause.ingested,
                        "remaining_segments": pause.remaining,
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            except Exception as exc:
                # A failed session may have committed earlier segment batches.
                # Keep its deterministic batch identities for replay, but do
                # not let one large/backlogged session starve later sessions.
                if _is_duckdb_interrupt(exc):
                    raise
                logger.error(
                    "Capture session ingestion failed session=%s error=%s: %s",
                    session_id,
                    type(exc).__name__,
                    str(exc)[:240],
                )
                outcomes.append(
                    {
                        "status": "INGESTION_FAILED",
                        "session_id": session_id,
                        "error_type": type(exc).__name__,
                        "reason": str(exc)[:512],
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            native_silver = self._normalize_native_option_chain_silver(
                conn,
                capture_session_id=session_id,
                parent_job_id=str(outcome["job_id"]),
            )
            outcome["native_option_chain_silver"] = native_silver
            if native_silver.get("status") != "FAILED":
                self._completed_session_ids.add(session_id)
            outcomes.append(outcome)

        if outcomes:
            _emit_consumer_event(
                "CAPTURE_SESSION_SCAN_SUMMARY",
                journal_dirs=journal_dirs,
                preloaded_receipts=len(existing_receipts),
                already_completed=already_completed_count,
                status_counts=_summarize_outcome_statuses(outcomes),
                duration_ms=round((time.perf_counter() - scan_started) * 1000, 2),
            )
        else:
            logger.debug(
                "Capture scan idle journal_dirs=%d preloaded_receipts=%d already_completed=%d duration_ms=%.2f",
                journal_dirs,
                len(existing_receipts),
                already_completed_count,
                (time.perf_counter() - scan_started) * 1000,
            )
        return outcomes

    def _refresh_instrument_processing_registry(
        self, conn: duckdb.DuckDBPyConnection, *, now: datetime | None = None
    ) -> dict[str, object]:
        # The owner always bootstraps the versioned registry schema. A missing
        # governed calendar blocks reconciliation, not schema creation; this
        # keeps downstream read-only reviews able to report an empty scope.
        initialize_instrument_processing_registry(conn)
        calendar = self.trading_calendar
        if calendar is None:
            # Without a governed session boundary the prior active set cannot
            # be asserted current. Deactivate it before any downstream reader
            # can select stale instruments for Gold or decision-context work.
            conn.execute(
                """
                UPDATE medallion_audit.instrument_processing_registry
                SET active=FALSE, updated_at=?
                WHERE active=TRUE
                """,
                [datetime.now(UTC)],
            )
            self._instrument_registry_session_date = None
            logger.warning("Instrument processing registry blocked: governed calendar unavailable")
            return {
                "family": "instrument_processing_registry",
                "status": "BLOCKED",
                "reason": "GOVERNED_CALENDAR_UNAVAILABLE",
                "active_count": 0,
                "decision_eligibility_asserted": False,
            }
        result = refresh_active_instrument_registry(conn, calendar=calendar, as_of=now or datetime.now(UTC))
        session_date = result.get("session_date")
        if isinstance(session_date, str):
            self._instrument_registry_session_date = session_date
        logger.info(
            "Refreshed instrument processing registry status=%s session_date=%s active_count=%s",
            result.get("status"),
            result.get("session_date"),
            result.get("active_count"),
        )
        return {"family": "instrument_processing_registry", **result}

    def _run_warmup_cycle(self, conn: duckdb.DuckDBPyConnection) -> list[dict[str, object]]:
        """Run bounded, due instrument warmups inside the existing owner connection."""
        if self.warmup_settings is None:
            return []
        warmup = cast(MedallionWarmupSettings, self.warmup_settings)
        if not warmup.enabled:
            logger.debug("Analytics warmup disabled; skipping warmup cycle")
            return []
        calendar = self.trading_calendar
        if calendar is None:
            raise RuntimeError("MEDALLION_WARMUP_GOVERNED_CALENDAR_UNAVAILABLE")

        now = datetime.now(UTC)
        interval_seconds = warmup.evaluation_interval_seconds  # noqa: B009
        max_instruments = warmup.max_instruments_per_cycle  # noqa: B009
        due = select_due_active_instruments(
            conn,
            schedule="warmup",
            as_of=now,
            interval_seconds=interval_seconds,
            limit=max_instruments,
        )
        if not due:
            logger.debug("No active instruments due for analytics warmup")
            return []

        policy_settings = list(warmup.policies)  # noqa: B009
        policies = [
            AnalyticsWarmupPolicy(
                policy_id=item.policy_id,
                policy_version=item.policy_version,
                analytics_family=item.analytics_family,
                minimum_observations=item.minimum_observations,
                minimum_window_seconds=item.minimum_window_seconds,
                maximum_age_seconds=item.maximum_age_seconds,
                maximum_gap_seconds=item.maximum_gap_seconds,
                required_dependencies=tuple(item.required_dependencies),
            )
            for item in policy_settings
        ]
        rv_policies = [item for item in policies if item.analytics_family == "realized_volatility"]
        mtf_policies = [item for item in policies if item.analytics_family == "multi_timeframe_trend"]
        timeframe_policies = {
            configured.timeframe: policy
            for configured, policy in zip(policy_settings, policies, strict=True)
            if policy.analytics_family == "multi_timeframe_trend"
        }

        outcomes: list[dict[str, object]] = []
        for instrument in due:
            instrument_outcome: dict[str, object] = {
                "status": "WARMUP_EVALUATED",
                "instrument": instrument.symbol,
                "decision_eligible": False,
                "families": {},
            }
            try:
                family_results: dict[str, object] = {}
                if rv_policies:
                    policy = rv_policies[0]
                    previous = get_analytics_warmup_checkpoint_head_sha256(
                        conn,
                        policy_id=policy.policy_id,
                        analytics_family=policy.analytics_family,
                        instrument=f"NSE:{instrument.symbol}",
                        timeframe="1d",
                    )
                    result = evaluate_medallion_har_rv_warmup(
                        conn,
                        symbol=instrument.symbol,
                        instrument_token=instrument.instrument_token,
                        as_of=now,
                        evaluated_at=now,
                        calendar=calendar,
                        policy=policy,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                        expected_previous_checkpoint_sha256=previous,
                    )
                    family_results["realized_volatility"] = {
                        "state": result.warmup.state.value,
                        "reasons": list(result.warmup.reasons),
                        "checkpoint_persistence": result.checkpoint_persistence,
                        "decision_eligible": False,
                    }
                if mtf_policies:
                    previous_heads = {
                        timeframe: get_analytics_warmup_checkpoint_head_sha256(
                            conn,
                            policy_id=policy.policy_id,
                            analytics_family=policy.analytics_family,
                            instrument=f"NSE:{instrument.symbol}",
                            timeframe=timeframe,
                        )
                        for timeframe, policy in timeframe_policies.items()
                    }
                    result = evaluate_medallion_multi_timeframe_warmup(
                        conn,
                        symbol=instrument.symbol,
                        instrument_token=instrument.instrument_token,
                        as_of=now,
                        evaluated_at=now,
                        calendar=calendar,
                        policies=timeframe_policies,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                        expected_previous_checkpoint_sha256=previous_heads,
                    )
                    family_results["multi_timeframe_trend"] = {
                        timeframe: {
                            "state": item.warmup.state.value,
                            "reasons": list(item.warmup.reasons),
                            "checkpoint_persistence": item.checkpoint_persistence,
                            "decision_eligible": False,
                        }
                        for timeframe, item in result.timeframes.items()
                    }
                instrument_outcome["families"] = family_results
                logger.debug("Evaluated warmup instrument=%s families=%s", instrument.symbol, list(family_results))
            except Exception as exc:
                logger.warning(
                    "Warmup evaluation failed instrument=%s error=%s: %s",
                    instrument.symbol,
                    type(exc).__name__,
                    str(exc)[:240],
                )
                instrument_outcome["status"] = "WARMUP_FAILED"
                instrument_outcome["reason"] = f"{type(exc).__name__}:{str(exc)[:240]}"

            recorded_at = datetime.now(UTC)
            conn.execute(
                """
                INSERT INTO "analytics_warmup"."runtime_schedule"
                    (instrument_symbol, last_evaluated_at, last_status, last_error)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (instrument_symbol) DO UPDATE SET
                    last_evaluated_at = excluded.last_evaluated_at,
                    last_status = excluded.last_status,
                    last_error = excluded.last_error
                """,
                [
                    instrument.symbol,
                    recorded_at,
                    str(instrument_outcome["status"]),
                    str(instrument_outcome.get("reason", "")) or None,
                ],
            )
            outcomes.append(instrument_outcome)
        logger.info(
            "Completed analytics warmup cycle due=%d statuses=%s",
            len(due),
            _summarize_outcome_statuses(outcomes),
        )
        return outcomes

    def _open_store(self) -> tuple[duckdb.DuckDBPyConnection, BronzeEventStore, AuditLedger]:
        open_started = time.perf_counter()
        self.medallion_db.parent.mkdir(parents=True, exist_ok=True)
        spill_dir = self.medallion_db.parent / "duckdb_tmp"
        spill_dir.mkdir(parents=True, exist_ok=True)
        db_existed = self.medallion_db.exists()
        conn = duckdb.connect(
            str(self.medallion_db),
            config={
                "memory_limit": self.duckdb_memory_limit,
                "checkpoint_threshold": "2048MB",
                "enable_object_cache": "true",
                "threads": "4",
                "preserve_insertion_order": "false",
                "temp_directory": str(spill_dir),
            },
        )
        _log_connection_settings(conn, label="medallion_owner")
        try:
            store = BronzeEventStore(conn)
            ledger = AuditLedger(conn)
            signature = (self.medallion_db, self.native_surface_underlyings)
            has_sentinel = (
                db_existed
                and conn.execute(
                    """
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema = 'medallion_audit'
                      AND table_name = 'capture_session_receipts'
                    LIMIT 1
                    """
                ).fetchone()
                is not None
            )
            ddl_executed = not (db_existed and has_sentinel and self._initialized_store_signature == signature)
            if ddl_executed:
                store.initialize()
                ledger.initialize()
                if self.native_surface_underlyings:
                    initialize_native_surface(
                        conn,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                        medallion_owner=True,
                    )
                medallion_native_option_chain_silver.initialize_native_option_chain_silver(conn)
                initialize_market_candles_silver(conn)
                initialize_spot_features_gold(conn)
                initialize_multi_timeframe_gold(conn)
                initialize_har_rv_gold(conn)
                initialize_vrp_gold(conn)
                medallion_regime_gold.initialize(conn)
                medallion_decision_context.initialize(conn)
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.gold_coverage_checks (
                        coverage_id VARCHAR PRIMARY KEY,
                        symbol VARCHAR NOT NULL,
                        checked_at TIMESTAMPTZ NOT NULL,
                        status VARCHAR NOT NULL,
                        family_status_json VARCHAR NOT NULL,
                        member_pins_json VARCHAR NOT NULL,
                        decision_eligibility_asserted BOOLEAN NOT NULL
                            CHECK (decision_eligibility_asserted = FALSE)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.gold_coverage_schedule (
                        symbol VARCHAR PRIMARY KEY,
                        last_checked_at TIMESTAMPTZ NOT NULL,
                        last_coverage_id VARCHAR NOT NULL,
                        last_status VARCHAR NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.native_iv30_surface_schedule (
                        underlying VARCHAR PRIMARY KEY,
                        observation_id VARCHAR NOT NULL,
                        surface_sha256 VARCHAR NOT NULL,
                        market_as_of TIMESTAMPTZ NOT NULL,
                        recorded_at TIMESTAMPTZ NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.vrp_gold_schedule (
                        underlying VARCHAR PRIMARY KEY,
                        last_attempt_at TIMESTAMPTZ NOT NULL,
                        last_status VARCHAR NOT NULL,
                        last_build_id VARCHAR,
                        last_error VARCHAR,
                        iv30_observation_id VARCHAR NOT NULL,
                        iv30_surface_sha256 VARCHAR NOT NULL,
                        har_rv_build_id VARCHAR NOT NULL,
                        configured_minimum_vrp DOUBLE NOT NULL
                    )
                    """
                )
                conn.execute(
                    "ALTER TABLE medallion_audit.vrp_gold_schedule "
                    "ADD COLUMN IF NOT EXISTS configured_minimum_vrp DOUBLE DEFAULT 0.0"
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.institutional_regime_gold_schedule (
                        underlying VARCHAR PRIMARY KEY,
                        last_attempt_at TIMESTAMPTZ NOT NULL,
                        last_status VARCHAR NOT NULL,
                        last_build_id VARCHAR,
                        last_error VARCHAR
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.option_chain_gold_schedule (
                        underlying VARCHAR PRIMARY KEY,
                        feature_revision_id VARCHAR,
                        market_as_of TIMESTAMPTZ,
                        recorded_at TIMESTAMPTZ NOT NULL,
                        last_status VARCHAR NOT NULL,
                        last_error VARCHAR
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.decision_context_schedule (
                        symbol VARCHAR PRIMARY KEY,
                        last_attempt_at TIMESTAMPTZ NOT NULL,
                        last_status VARCHAR NOT NULL,
                        member_pins VARCHAR NOT NULL,
                        last_bundle_id VARCHAR,
                        last_error VARCHAR
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.har_rv_gold_schedule (
                        symbol VARCHAR NOT NULL,
                        instrument_token BIGINT NOT NULL,
                        last_attempt_at TIMESTAMPTZ NOT NULL,
                        last_status VARCHAR NOT NULL,
                        last_build_id VARCHAR,
                        last_error VARCHAR,
                        PRIMARY KEY (symbol, instrument_token)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.multi_timeframe_gold_schedule (
                        symbol VARCHAR NOT NULL,
                        instrument_token BIGINT NOT NULL,
                        timeframe_key VARCHAR NOT NULL,
                        last_attempt_at TIMESTAMPTZ NOT NULL,
                        last_status VARCHAR NOT NULL,
                        last_build_id VARCHAR,
                        last_error VARCHAR,
                        PRIMARY KEY (symbol, instrument_token, timeframe_key)
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.spot_features_gold_schedule (
                        symbol VARCHAR NOT NULL,
                        instrument_token BIGINT NOT NULL,
                        last_attempt_at TIMESTAMPTZ NOT NULL,
                        last_status VARCHAR NOT NULL,
                        last_build_id VARCHAR,
                        last_error VARCHAR,
                        PRIMARY KEY (symbol, instrument_token)
                    )
                    """
                )
                # MD-03 starts by placing the existing immutable Black-76 Gold
                # artifact store under the single Medallion writer. Build scheduling
                # and publication remain separate, versioned work.
                initialize_research_gold_black76_store(conn)
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.research_gold_black76_schedule (
                        underlying VARCHAR NOT NULL,
                        source_snapshot_ts TIMESTAMPTZ NOT NULL,
                        source_artifact_id VARCHAR,
                        source_artifact_sha256 VARCHAR,
                        artifact_id VARCHAR,
                        artifact_sha256 VARCHAR,
                        status VARCHAR NOT NULL,
                        attempted_at TIMESTAMPTZ NOT NULL,
                        completed_at TIMESTAMPTZ,
                        error_type VARCHAR,
                        error_message VARCHAR,
                        PRIMARY KEY (underlying, source_snapshot_ts)
                    )
                    """
                )
                initialize_analytics_warmup_store(conn)
                rbi_session_freeze_store.initialize(conn)
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS medallion_audit.capture_session_receipts (
                        capture_session_id VARCHAR PRIMARY KEY,
                        ingestion_job_id VARCHAR NOT NULL,
                        manifest_sha256 VARCHAR NOT NULL,
                        segment_count BIGINT NOT NULL,
                        record_count BIGINT NOT NULL,
                        ingested_at TIMESTAMPTZ NOT NULL
                    )
                    """
                )
                self._initialized_store_signature = signature
            store.verify_target()
            rbi_session_freeze_store.verify_all(conn)
            self._register_contract(ledger)
            logger.debug(
                "Opened Medallion store db=%s ddl_executed=%s duration_ms=%.2f",
                self.medallion_db,
                ddl_executed,
                (time.perf_counter() - open_started) * 1000,
            )
            return conn, store, ledger
        except BaseException:
            conn.close()
            raise

    def _persist_rbi_session_rate_freeze_on_owner_connection(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        metadata: dict[str, object],
        rate: tuple[bytes, str],
    ) -> dict[str, object]:
        """Persist using the connection already owned by the active owner loop."""
        return rbi_session_freeze_store.persist(
            conn,
            metadata=metadata,
            rate=rate,
            actor_id=self.actor,
            code_revision=self.code_revision,
        )

    def _replay_rbi_session_rate_freeze_on_owner_connection(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        underlying: str,
        session_id: str,
    ) -> dict[str, object]:
        """Recover using the connection already owned by the active owner loop."""
        return rbi_session_freeze_store.replay(
            conn,
            underlying=underlying,
            session_id=session_id,
        )

    def persist_rbi_session_rate_freeze(
        self,
        *,
        metadata: dict[str, object],
        rate: tuple[bytes, str],
    ) -> dict[str, object]:
        """Persist one immutable RBI rate freeze through the Medallion owner."""
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                return self._persist_rbi_session_rate_freeze_on_owner_connection(conn, metadata=metadata, rate=rate)
            finally:
                conn.close()

    def replay_rbi_session_rate_freeze(
        self,
        *,
        underlying: str,
        session_id: str,
    ) -> dict[str, object]:
        """Recover the immutable session rate freeze through the Medallion owner."""
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                return self._replay_rbi_session_rate_freeze_on_owner_connection(
                    conn, underlying=underlying, session_id=session_id
                )
            finally:
                conn.close()

    def build_and_publish_institutional_regime(
        self,
        *,
        underlying: str,
        inputs: dict[str, Any],
        source_pins: dict[str, str],
        market_as_of: datetime,
        knowledge_cutoff: datetime,
        evaluated_at: datetime,
    ) -> dict[str, Any]:
        """Publish one exact-pinned v5 regime observation through the sole owner."""
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                receipt = medallion_regime_gold.publish(
                    conn,
                    underlying=underlying,
                    inputs=inputs,
                    source_pins=source_pins,
                    market_as_of=market_as_of,
                    knowledge_cutoff=knowledge_cutoff,
                    evaluated_at=evaluated_at,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                )
                if receipt.get("decision_eligibility_asserted") is not False:
                    raise RuntimeError("REGIME_GOLD_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")
                return {
                    **receipt,
                    "analytics_version": medallion_regime_gold.VERSION,
                    "owner_managed": True,
                    "decision_eligibility_asserted": False,
                }
            finally:
                conn.close()

    def build_and_publish_native_vrp(
        self,
        *,
        underlying: str,
        iv30_observation_id: str,
        iv30_surface_sha256: str,
        har_rv_build_id: str,
        as_of: datetime,
        configured_minimum_vrp: float,
        max_iv30_age_seconds: float = 300.0,
        max_daily_close_age_days: int = 5,
    ) -> dict[str, Any]:
        """Publish VRP from explicit immutable IV30 and calibrated HAR-RV Gold pins.

        No latest-row lookup is performed. The caller supplies both immutable
        artifact identities; the owner verifies them, evaluates the existing
        VRP kernel and writes one immutable Gold artifact on its sole connection.
        """
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                receipt = publish_vrp_gold(
                    conn,
                    underlying=underlying,
                    iv30_observation_id=iv30_observation_id,
                    iv30_surface_sha256=iv30_surface_sha256,
                    har_rv_build_id=har_rv_build_id,
                    as_of=as_of,
                    evaluated_at=datetime.now(UTC),
                    configured_minimum_vrp=configured_minimum_vrp,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                    max_iv30_age_seconds=max_iv30_age_seconds,
                    max_daily_close_age_days=max_daily_close_age_days,
                )
                if receipt.get("decision_eligibility_asserted") is not False:
                    raise RuntimeError("VRP_GOLD_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")
                return {
                    **receipt,
                    "analytics_version": "medallion-vrp-gold@1",
                    "owner_managed": True,
                    "decision_eligibility_asserted": False,
                }
            finally:
                conn.close()

    def publish_decision_context(
        self,
        *,
        symbol: str,
        instrument_token: int,
        market_as_of: datetime,
        knowledge_cutoff: datetime,
        feature_set_version: str,
        member_build_ids: dict[str, str],
    ) -> dict[str, Any]:
        """Publish one exact-pinned common context through the sole Medallion owner."""
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                receipt = medallion_decision_context.publish(
                    conn,
                    symbol=symbol,
                    instrument_token=instrument_token,
                    market_as_of=market_as_of,
                    knowledge_cutoff=knowledge_cutoff,
                    feature_set_version=feature_set_version,
                    member_build_ids=member_build_ids,
                    evidence_policy=self.decision_context_evidence_policy,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                )
                if receipt.get("decision_eligibility_asserted") is not False:
                    raise RuntimeError("DECISION_CONTEXT_ELIGIBILITY_MUST_REMAIN_FALSE")
                return {
                    **receipt,
                    "owner_managed": True,
                    "decision_eligibility_asserted": False,
                }
            finally:
                conn.close()

    def build_and_publish_research_black76(
        self,
        *,
        source_artifact: dict[str, Any],
        expected_source_sha256: str,
        snapshot_ts: datetime,
        calendar_artifact: bytes,
        calendar_sha256: str,
        forward_artifact: bytes,
        forward_sha256: str,
        rate_artifact: bytes,
        rate_sha256: str,
        policy: dict[str, Any],
    ) -> dict[str, Any]:
        """Build and publish one exact-pinned Black-76 artifact as Medallion owner.

        Reference and Research Gold source resolution is deliberately supplied as
        immutable, exact-pinned inputs by the caller. This method performs one
        bounded build, canonical replay validation and Gold publication while
        holding the sole Medallion owner lock and using its existing connection.
        It does not select latest source/reference rows or grant decision eligibility.
        """
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                candidate = research_gold_black76.build_research_gold_black76_bundle(
                    source_artifact,
                    expected_source_sha256=expected_source_sha256,
                    snapshot_ts=snapshot_ts,
                    calendar_artifact=calendar_artifact,
                    calendar_sha256=calendar_sha256,
                    forward_artifact=forward_artifact,
                    forward_sha256=forward_sha256,
                    rate_artifact=rate_artifact,
                    rate_sha256=rate_sha256,
                    policy=policy,
                )
                receipt = publish_research_gold_black76(
                    conn,
                    candidate,
                    source_artifact=source_artifact,
                    expected_source_sha256=expected_source_sha256,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                )
                if receipt.get("decision_eligibility_asserted") is not False:
                    raise RuntimeError("BLACK76_GOLD_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")
                return {
                    **receipt,
                    "analytics_version": research_gold_black76.VERSION,
                    "owner_managed": True,
                    "decision_eligibility_asserted": False,
                }
            finally:
                conn.close()

    def retrieve_research_black76_as_of(
        self,
        *,
        artifact_id: str,
        expected_sha256: str,
        as_of: datetime,
    ) -> dict[str, Any]:
        """Retrieve one exact Black-76 Gold artifact at an explicit point in time.

        The owner lock serializes retrieval against owner-managed publication.
        The writer connection is closed before opening the read-only Gold reader;
        the store rechecks the immutable digest, publication audit, canonical
        bundle replay and availability timestamp. Retrieval never grants
        decision eligibility.
        """
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            conn.close()
            reader: duckdb.DuckDBPyConnection | None = None
            try:
                reader = duckdb.connect(str(self.medallion_db), read_only=True)
                result = retrieve_research_gold_black76(
                    reader,
                    artifact_id=artifact_id,
                    expected_sha256=expected_sha256,
                    as_of=as_of,
                )
                if result.get("decision_eligibility_asserted") is not False:
                    raise RuntimeError("BLACK76_GOLD_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")
                return {**result, "owner_managed": True}
            finally:
                if reader is not None:
                    reader.close()

    def _open_reference_silver(
        self, owner_connection: duckdb.DuckDBPyConnection | None = None
    ) -> duckdb.DuckDBPyConnection:
        """Initialize reference-data Silver in the unified owner connection."""
        if self.reference_silver_db != self.medallion_db:
            raise RuntimeError("REFERENCE_SILVER_MUST_USE_UNIFIED_OWNER_DATABASE")
        if owner_connection is None:
            raise RuntimeError("REFERENCE_SILVER_UNIFIED_OWNER_CONNECTION_REQUIRED")
        rbi_reference_pipeline.initialize_rbi_reference_silver(owner_connection, allow_shared_catalog=True)
        return owner_connection

    def _run_institutional_regime_gold_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
        max_underlyings: int = 5,
        interval_seconds: int = 900,
    ) -> list[dict[str, object]]:
        """Build due v5 regime observations from exact-replayed governed sources."""
        if not self.native_surface_underlyings:
            return []
        calendar = self.trading_calendar
        if calendar is None:
            raise RuntimeError("INSTITUTIONAL_REGIME_GOVERNED_CALENDAR_UNAVAILABLE")
        captured_at = now or datetime.now(UTC)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("INSTITUTIONAL_REGIME_OWNER_CLOCK_MUST_BE_AWARE")
        if max_underlyings <= 0 or interval_seconds <= 0:
            raise ValueError("INSTITUTIONAL_REGIME_SCHEDULE_BOUNDS_INVALID")
        medallion_regime_gold.initialize(conn)
        scheduled = {
            str(row[0]): row[1]
            for row in conn.execute(
                """
                SELECT underlying, last_attempt_at
                FROM medallion_audit.institutional_regime_gold_schedule
                """
            ).fetchall()
        }
        due_candidates = [
            underlying
            for underlying in self.native_surface_underlyings
            if scheduled.get(underlying) is None
            or (captured_at - scheduled[underlying]).total_seconds() >= interval_seconds
        ]
        due = sorted(
            due_candidates,
            key=lambda underlying: (
                scheduled.get(underlying) is not None,
                scheduled.get(underlying) or datetime.min.replace(tzinfo=UTC),
                underlying,
            ),
        )[:max_underlyings]
        if not due:
            logger.debug("No underlyings due for institutional regime Gold")
            return []
        outcomes: list[dict[str, object]] = []
        for underlying in due:
            status = "FAILED"
            build_id: str | None = None
            error: str | None = None
            try:
                inputs, pins, market_as_of = assemble_regime_inputs(
                    conn,
                    underlying=underlying,
                    as_of=captured_at,
                    calendar=calendar,
                )
                receipt = medallion_regime_gold.publish(
                    conn,
                    underlying=underlying,
                    inputs=inputs,
                    source_pins=pins,
                    market_as_of=market_as_of,
                    knowledge_cutoff=captured_at,
                    evaluated_at=max(datetime.now(UTC), captured_at),
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                )
                if receipt.get("decision_eligibility_asserted") is not False:
                    raise RuntimeError("REGIME_GOLD_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")
                status = str(receipt.get("status", "FAILED"))
                build_id_value = receipt.get("build_id")
                build_id = str(build_id_value) if build_id_value else None
                outcome: dict[str, object] = {
                    "family": "institutional_regime",
                    "underlying": underlying,
                    **receipt,
                    "decision_eligibility_asserted": False,
                }
            except RegimeSourceUnavailable as exc:
                status = "BLOCKED"
                error = str(exc)[:512]
                outcome = {
                    "family": "institutional_regime",
                    "underlying": underlying,
                    "status": status,
                    "reason": error,
                    "decision_eligibility_asserted": False,
                }
            except Exception as exc:
                status = "FAILED"
                error = f"{type(exc).__name__}:{str(exc)[:480]}"
                outcome = {
                    "family": "institutional_regime",
                    "underlying": underlying,
                    "status": status,
                    "reason": error,
                    "decision_eligibility_asserted": False,
                }
            conn.execute(
                """
                INSERT INTO medallion_audit.institutional_regime_gold_schedule
                    (underlying, last_attempt_at, last_status, last_build_id, last_error)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (underlying) DO UPDATE SET
                    last_attempt_at = excluded.last_attempt_at,
                    last_status = excluded.last_status,
                    last_build_id = excluded.last_build_id,
                    last_error = excluded.last_error
                """,
                [underlying, captured_at, status, build_id, error],
            )
            outcomes.append(outcome)
        logger.info(
            "Institutional regime Gold cycle due=%d statuses=%s",
            len(due),
            _summarize_outcome_statuses(outcomes),
        )
        return outcomes

    def _run_india_vix_history_import_cycle(self, conn: duckdb.DuckDBPyConnection) -> dict[str, object] | None:
        """Import the configured immutable historical VIX file through the owner."""
        source = self.india_vix_history_path
        if source is None:
            return None
        if not source.is_file():
            logger.warning("India VIX history file unavailable path=%s", source)
            return {
                "status": "BLOCKED",
                "family": "india_vix_history",
                "reason": "configured_source_file_unavailable",
                "source_path": str(source),
                "decision_eligibility_asserted": False,
            }
        try:
            result = medallion_india_vix_history.import_csv(
                conn,
                path=source,
                actor_id=self.actor,
                code_revision=self.code_revision,
            )
            logger.debug("India VIX history import status=%s", result.get("status"))
            return {"family": "india_vix_history", **result}
        except Exception as exc:
            logger.error(
                "India VIX history import failed error=%s: %s",
                type(exc).__name__,
                str(exc)[:240],
            )
            return {
                "status": "FAILED",
                "family": "india_vix_history",
                "error_type": type(exc).__name__,
                "reason": str(exc)[:512],
                "decision_eligibility_asserted": False,
            }

    def _run_spot_features_gold_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
        max_instruments: int = 10,
        interval_seconds: int = 900,
    ) -> list[dict[str, object]]:
        """Publish due native spot-feature Gold builds from canonical Silver candles."""
        calendar = self.trading_calendar
        if calendar is None:
            return []
        if max_instruments <= 0 or interval_seconds <= 0:
            raise ValueError("SPOT_FEATURE_GOLD_SCHEDULE_BOUNDS_INVALID")
        captured_at = now or datetime.now(UTC)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("SPOT_FEATURE_GOLD_OWNER_CLOCK_MUST_BE_AWARE")
        initialize_market_candles_silver(conn)
        initialize_spot_features_gold(conn)
        due = select_due_active_instruments(
            conn,
            schedule="spot_features",
            as_of=captured_at,
            interval_seconds=interval_seconds,
            limit=max_instruments,
        )
        if not due:
            logger.debug("No active instruments due for spot_features Gold")
            return []
        outcomes: list[dict[str, object]] = []
        for instrument in due:
            symbol = instrument.symbol
            token = instrument.instrument_token
            try:
                result = publish_spot_features_gold(
                    conn,
                    symbol=symbol,
                    instrument_token=token,
                    as_of=captured_at,
                    evaluated_at=datetime.now(UTC),
                    calendar=calendar,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                )
                status = str(result.get("status", "FAILED"))
                build_id = result.get("build_id")
                error = result.get("reason")
                outcome: dict[str, object] = {
                    "family": "spot_features",
                    "symbol": symbol,
                    "instrument_token": token,
                    **result,
                }
            except Exception as exc:
                status = "FAILED"
                build_id = None
                error = f"{type(exc).__name__}:{str(exc)[:512]}"
                outcome = {
                    "family": "spot_features",
                    "symbol": symbol,
                    "instrument_token": token,
                    "status": status,
                    "reason": error,
                    "decision_eligibility_asserted": False,
                }
            conn.execute(
                """
                INSERT INTO medallion_audit.spot_features_gold_schedule
                    (symbol, instrument_token, last_attempt_at, last_status, last_build_id, last_error)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (symbol, instrument_token) DO UPDATE SET
                    last_attempt_at = excluded.last_attempt_at,
                    last_status = excluded.last_status,
                    last_build_id = excluded.last_build_id,
                    last_error = excluded.last_error
                """,
                [symbol, token, captured_at, status, build_id, error],
            )
            outcomes.append(outcome)
        logger.info(
            "Spot features Gold cycle due=%d statuses=%s",
            len(due),
            _summarize_outcome_statuses(outcomes),
        )
        return outcomes

    def _run_multi_timeframe_gold_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
    ) -> list[dict[str, object]]:
        """Publish bounded native MTF Gold builds for explicitly configured intervals."""
        if self.warmup_settings is None:
            return []
        # MTF Gold publication is independent of the warmup evaluator switch.
        # The registered timeframe policies still define the Gold build scope.
        schedule_settings = cast(MedallionWarmupSettings, self.warmup_settings)
        calendar = self.trading_calendar
        if calendar is None:
            raise RuntimeError("MULTI_TIMEFRAME_GOLD_GOVERNED_CALENDAR_UNAVAILABLE")
        captured_at = now or datetime.now(UTC)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("MULTI_TIMEFRAME_GOLD_OWNER_CLOCK_MUST_BE_AWARE")
        policy_settings = list(schedule_settings.policies)
        timeframes = tuple(
            dict.fromkeys(
                str(item.timeframe) for item in policy_settings if item.analytics_family == "multi_timeframe_trend"
            )
        )
        if not timeframes:
            return []
        interval_seconds = schedule_settings.evaluation_interval_seconds
        max_instruments = schedule_settings.max_instruments_per_cycle
        if interval_seconds <= 0 or max_instruments <= 0:
            raise ValueError("MULTI_TIMEFRAME_GOLD_SCHEDULE_BOUNDS_INVALID")
        timeframe_key = ",".join(timeframes)
        due = select_due_active_instruments(
            conn,
            schedule="multi_timeframe",
            as_of=captured_at,
            interval_seconds=interval_seconds,
            limit=max_instruments,
            timeframe_key=timeframe_key,
        )
        if not due:
            logger.debug("No active instruments due for multi_timeframe Gold")
            return []
        outcomes: list[dict[str, object]] = []
        for instrument in due:
            symbol = str(instrument.symbol)
            token = int(instrument.instrument_token)
            try:
                result = publish_multi_timeframe_gold(
                    conn,
                    symbol=symbol,
                    instrument_token=token,
                    timeframes=timeframes,
                    as_of=captured_at,
                    evaluated_at=datetime.now(UTC),
                    calendar=calendar,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                )
                status = str(result.get("status", "FAILED"))
                build_id = result.get("build_id")
                error = result.get("reason")
                outcome: dict[str, object] = {
                    "family": "multi_timeframe",
                    "symbol": symbol,
                    "instrument_token": token,
                    "timeframes": list(timeframes),
                    **result,
                }
            except Exception as exc:
                status = "FAILED"
                build_id = None
                error = f"{type(exc).__name__}:{str(exc)[:512]}"
                outcome = {
                    "family": "multi_timeframe",
                    "symbol": symbol,
                    "instrument_token": token,
                    "timeframes": list(timeframes),
                    "status": status,
                    "reason": error,
                    "decision_eligibility_asserted": False,
                }
            conn.execute(
                """
                INSERT INTO medallion_audit.multi_timeframe_gold_schedule
                    (symbol, instrument_token, timeframe_key, last_attempt_at,
                     last_status, last_build_id, last_error)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (symbol, instrument_token, timeframe_key) DO UPDATE SET
                    last_attempt_at = excluded.last_attempt_at,
                    last_status = excluded.last_status,
                    last_build_id = excluded.last_build_id,
                    last_error = excluded.last_error
                """,
                [symbol, token, timeframe_key, captured_at, status, build_id, error],
            )
            outcomes.append(outcome)
        logger.info(
            "Multi-timeframe Gold cycle due=%d timeframes=%s statuses=%s",
            len(due),
            timeframe_key,
            _summarize_outcome_statuses(outcomes),
        )
        return outcomes

    def _run_har_rv_gold_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
    ) -> list[dict[str, object]]:
        """Publish bounded native daily-RV/HAR-RV Gold builds from canonical Silver."""
        if self.warmup_settings is None:
            return []
        # HAR-RV Gold publication is independent of warmup evaluation.
        schedule_settings = cast(MedallionWarmupSettings, self.warmup_settings)
        policies = [
            item
            for item in schedule_settings.policies
            if item.analytics_family == "realized_volatility" and item.timeframe == "1d"
        ]
        if not policies:
            return []
        calendar = self.trading_calendar
        if calendar is None:
            raise RuntimeError("HAR_RV_GOLD_GOVERNED_CALENDAR_UNAVAILABLE")
        captured_at = now or datetime.now(UTC)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("HAR_RV_GOLD_OWNER_CLOCK_MUST_BE_AWARE")
        interval_seconds = schedule_settings.evaluation_interval_seconds
        max_instruments = schedule_settings.max_instruments_per_cycle
        if interval_seconds <= 0 or max_instruments <= 0:
            raise ValueError("HAR_RV_GOLD_SCHEDULE_BOUNDS_INVALID")
        initialize_har_rv_gold(conn)
        due = select_due_active_instruments(
            conn,
            schedule="har_rv",
            as_of=captured_at,
            interval_seconds=interval_seconds,
            limit=max_instruments,
        )
        if not due:
            logger.debug("No active instruments due for har_rv Gold")
            return []
        outcomes: list[dict[str, object]] = []
        for instrument in due:
            symbol = str(instrument.symbol)
            token = int(instrument.instrument_token)
            try:
                result = publish_har_rv_gold(
                    conn,
                    symbol=symbol,
                    instrument_token=token,
                    as_of=captured_at,
                    evaluated_at=datetime.now(UTC),
                    calendar=calendar,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                )
                status = str(result.get("status", "FAILED"))
                build_id = result.get("build_id")
                error = result.get("reason")
                outcome: dict[str, object] = {
                    "family": "har_rv",
                    "symbol": symbol,
                    "instrument_token": token,
                    **result,
                }
            except Exception as exc:
                status = "FAILED"
                build_id = None
                error = f"{type(exc).__name__}:{str(exc)[:512]}"
                outcome = {
                    "family": "har_rv",
                    "symbol": symbol,
                    "instrument_token": token,
                    "status": status,
                    "reason": error,
                    "decision_eligibility_asserted": False,
                }
            conn.execute(
                """
                INSERT INTO medallion_audit.har_rv_gold_schedule
                    (symbol, instrument_token, last_attempt_at, last_status, last_build_id, last_error)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (symbol, instrument_token) DO UPDATE SET
                    last_attempt_at = excluded.last_attempt_at,
                    last_status = excluded.last_status,
                    last_build_id = excluded.last_build_id,
                    last_error = excluded.last_error
                """,
                [symbol, token, captured_at, status, build_id, error],
            )
            outcomes.append(outcome)
        logger.info(
            "HAR-RV Gold cycle due=%d statuses=%s",
            len(due),
            _summarize_outcome_statuses(outcomes),
        )
        return outcomes

    def _run_vrp_gold_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
        interval_seconds: int = 300,
        max_underlyings: int = 5,
    ) -> list[dict[str, object]]:
        """Publish due VRP Gold from exact persisted S2 and HAR-RV build pins."""
        if not self.native_surface_underlyings or self.warmup_settings is None:
            return []
        # Native VRP publication is not gated by the warmup evaluator.
        if interval_seconds <= 0 or max_underlyings <= 0:
            raise ValueError("VRP_GOLD_SCHEDULE_BOUNDS_INVALID")
        captured_at = now or datetime.now(UTC)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("VRP_GOLD_OWNER_CLOCK_MUST_BE_AWARE")
        instruments = {
            item.symbol: item.instrument_token
            for item in read_active_instruments(conn, symbols=self.native_surface_underlyings)
        }
        candidates = [symbol for symbol in self.native_surface_underlyings if symbol in instruments][:max_underlyings]
        if not candidates:
            return []
        outcomes: list[dict[str, object]] = []
        for symbol in candidates:
            policy_minimum = self.vrp_minimum_by_underlying.get(symbol)
            if policy_minimum is None:
                outcomes.append(
                    {
                        "family": "vrp",
                        "underlying": symbol,
                        "status": "BLOCKED",
                        "reason": "VRP_MINIMUM_POLICY_NOT_CONFIGURED",
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            surface = conn.execute(
                """
                SELECT observation_id, surface_sha256, market_as_of
                FROM medallion_audit.native_iv30_surface_schedule
                WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            har = conn.execute(
                """
                SELECT last_build_id, last_status
                FROM medallion_audit.har_rv_gold_schedule
                WHERE symbol=? AND instrument_token=?
                """,
                [symbol, instruments[symbol]],
            ).fetchone()
            if surface is None or har is None or not har[0] or har[1] not in {"PUBLISHED", "ALREADY_PUBLISHED"}:
                outcomes.append(
                    {
                        "family": "vrp",
                        "underlying": symbol,
                        "status": "BLOCKED",
                        "reason": "VRP_EXACT_IV30_OR_CALIBRATED_HAR_RV_PIN_UNAVAILABLE",
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            observation_id, surface_sha256, _surface_market_as_of = surface
            har_build_id = str(har[0])
            previous = conn.execute(
                """
                SELECT last_attempt_at,last_status,iv30_observation_id,
                       iv30_surface_sha256,har_rv_build_id,configured_minimum_vrp
                FROM medallion_audit.vrp_gold_schedule
                WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            same_inputs = (
                previous is not None
                and previous[2:5] == (observation_id, surface_sha256, har_build_id)
                and float(previous[5]) == float(policy_minimum)
            )
            if previous is not None and same_inputs and previous[1] in {"PUBLISHED", "ALREADY_PUBLISHED"}:
                outcomes.append(
                    {
                        "family": "vrp",
                        "underlying": symbol,
                        "status": "UNCHANGED_INPUTS",
                        "build_id": None,
                        "iv30_observation_id": observation_id,
                        "har_rv_build_id": har_build_id,
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            if same_inputs and previous is not None and (captured_at - previous[0]).total_seconds() < interval_seconds:
                outcomes.append(
                    {
                        "family": "vrp",
                        "underlying": symbol,
                        "status": "RETRY_DEFERRED",
                        "iv30_observation_id": observation_id,
                        "har_rv_build_id": har_build_id,
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            error: str | None = None
            build_id: str | None = None
            try:
                receipt = publish_vrp_gold(
                    conn,
                    underlying=symbol,
                    iv30_observation_id=str(observation_id),
                    iv30_surface_sha256=str(surface_sha256),
                    har_rv_build_id=har_build_id,
                    as_of=captured_at,
                    evaluated_at=datetime.now(UTC),
                    configured_minimum_vrp=float(policy_minimum),
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                    max_iv30_age_seconds=300.0,
                    max_daily_close_age_days=5,
                )
                if receipt.get("decision_eligibility_asserted") is not False:
                    raise RuntimeError("VRP_GOLD_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")
                status = str(receipt.get("status", "FAILED"))
                build_value = receipt.get("build_id")
                build_id = str(build_value) if build_value else None
                outcome: dict[str, object] = {
                    "family": "vrp",
                    "underlying": symbol,
                    **receipt,
                    "iv30_observation_id": observation_id,
                    "iv30_surface_sha256": surface_sha256,
                    "har_rv_build_id": har_build_id,
                    "decision_eligibility_asserted": False,
                }
            except Exception as exc:
                status = "FAILED"
                error = f"{type(exc).__name__}:{str(exc)[:480]}"
                outcome = {
                    "family": "vrp",
                    "underlying": symbol,
                    "status": status,
                    "reason": error,
                    "iv30_observation_id": observation_id,
                    "har_rv_build_id": har_build_id,
                    "decision_eligibility_asserted": False,
                }
            conn.execute(
                """
                INSERT INTO medallion_audit.vrp_gold_schedule
                    (underlying,last_attempt_at,last_status,last_build_id,last_error,
                     iv30_observation_id,iv30_surface_sha256,har_rv_build_id,configured_minimum_vrp)
                VALUES (?,?,?,?,?,?,?,?,?)
                ON CONFLICT (underlying) DO UPDATE SET
                    last_attempt_at=excluded.last_attempt_at,
                    last_status=excluded.last_status,
                    last_build_id=excluded.last_build_id,
                    last_error=excluded.last_error,
                    iv30_observation_id=excluded.iv30_observation_id,
                    iv30_surface_sha256=excluded.iv30_surface_sha256,
                    har_rv_build_id=excluded.har_rv_build_id,
                    configured_minimum_vrp=excluded.configured_minimum_vrp
                """,
                [
                    symbol,
                    captured_at,
                    status,
                    build_id,
                    error,
                    observation_id,
                    surface_sha256,
                    har_build_id,
                    float(policy_minimum),
                ],
            )
            outcomes.append(outcome)
        logger.info(
            "VRP Gold cycle candidates=%d statuses=%s",
            len(candidates),
            _summarize_outcome_statuses(outcomes),
        )
        return outcomes

    def _run_rbi_reference_data_cycle(
        self,
        bronze: duckdb.DuckDBPyConnection,
        silver: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
    ) -> dict[str, object]:
        """Acquire and normalize the RBI reference observation for one NSE date."""
        captured_at = now or datetime.now(IST)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("RBI_REFERENCE_OWNER_CLOCK_MUST_BE_AWARE")
        session_day = captured_at.astimezone(IST).date()
        try:
            result = rbi_reference_pipeline.acquire_and_normalize_rbi_reference(
                bronze,
                silver,
                session_day=session_day,
                actor_id=self.actor,
                code_revision=self.code_revision,
            )
            acquisition = result.get("acquisition")
            if isinstance(acquisition, dict) and "records" in acquisition:
                acquisition = {key: value for key, value in acquisition.items() if key != "records"}
                result = {**result, "acquisition": acquisition}
            logger.info(
                "RBI reference cycle session_day=%s status=%s",
                session_day.isoformat(),
                result.get("status"),
            )
            return result
        except Exception as exc:
            logger.error(
                "RBI reference cycle failed session_day=%s error=%s: %s",
                session_day.isoformat(),
                type(exc).__name__,
                str(exc)[:240],
            )
            return {
                "status": "FAILED",
                "provider_id": rbi_reference_pipeline.PROVIDER_ID,
                "dataset": rbi_reference_pipeline.DATASET,
                "session_day": session_day.isoformat(),
                "error_type": type(exc).__name__,
                "reason": str(exc),
                "decision_eligibility_asserted": False,
            }

    def _run_native_surface_reference_cycle(
        self,
        bronze: duckdb.DuckDBPyConnection,
        silver: duckdb.DuckDBPyConnection,
        *,
        underlying: str,
        session_day: date,
        rbi_outcome: dict[str, object],
    ) -> dict[str, object]:
        """Resolve exact owner-held reference pins and persist one session freeze."""
        session_id = session_day.isoformat()
        try:
            replayed = self._replay_rbi_session_rate_freeze_on_owner_connection(
                bronze, underlying=underlying, session_id=session_id
            )
        except ValueError as exc:
            if str(exc) != "RBI_SESSION_FREEZE_MISSING_OR_CONFLICTED":
                raise
        else:
            metadata_value = replayed.get("metadata")
            if not isinstance(metadata_value, dict):
                raise ValueError("RBI_SESSION_FREEZE_METADATA_INVALID")
            metadata = cast(dict[str, object], metadata_value)
            return {
                "status": "SESSION_RATE_REPLAYED",
                "underlying": underlying,
                "session_id": session_id,
                "session_freeze": {
                    "session_freeze_id": replayed["session_freeze_id"],
                    "record_sha256": replayed["record_sha256"],
                    "rate_artifact_sha256": metadata["rate_artifact_sha256"],
                    "methodology_id": metadata["rate_methodology_id"],
                    "session_frozen_at": metadata["session_frozen_at"],
                },
                "decision_eligibility_asserted": False,
            }

        pin_value = rbi_outcome.get("assessment_pin")
        forward_provider = self.kite_forward_provider
        if forward_provider is None:
            raise ValueError("NATIVE_SURFACE_OWNER_KITE_PROVIDER_UNAVAILABLE")
        if not isinstance(pin_value, dict):
            raise ValueError("NATIVE_SURFACE_OWNER_RBI_ASSESSMENT_PIN_MISSING")
        pin_value = cast(dict[str, object], pin_value)
        contract_master_day = session_day
        if self.trading_calendar is not None:
            active_session = self.trading_calendar.session_for_date(session_day, include_special=True)
            if active_session is not None and datetime.now(IST) < active_session.closes_at:
                prior_sessions = self.trading_calendar.sessions_between(
                    session_day - timedelta(days=15),
                    session_day - timedelta(days=1),
                    include_special=False,
                )
                if prior_sessions:
                    contract_master_day = prior_sessions[-1].session_date
        result = native_surface_reference_owner.acquire_resolve_and_freeze_native_surface_references(
            bronze,
            silver,
            calendar_provider=build_nse_expiry_calendar_provider(contract_master_day),
            forward_provider=forward_provider,
            underlying=underlying,
            session_id=session_id,
            session_date=session_day,
            rbi_assessment_pin=SilverAssessmentPin(
                revision_id=str(pin_value["revision_id"]),
                context_sha256=str(pin_value["context_sha256"]),
            ),
            freeze_writer=lambda **kwargs: self._persist_rbi_session_rate_freeze_on_owner_connection(bronze, **kwargs),
            actor_id=self.actor,
            code_revision=self.code_revision,
        )
        return result

    def _verify_native_silver_projection(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        pin: dict[str, str],
        payload: bytes,
        snapshot: dict[str, Any],
        recording_fingerprint: str,
    ) -> tuple[str, str]:
        """Require the exact Bronze snapshot to have a successful source-linked Silver projection."""
        rows = conn.execute(
            """
            SELECT revision_id, payload_hash, recording_fingerprint, source_label,
                   source_payload, capture_session_id, snapshot_ts, underlying,
                   expiry, job_id, publication_asserted, decision_eligibility_asserted
            FROM silver.native_option_chain_snapshots
            WHERE capture_event_id=? AND envelope_hash=?
            """,
            [pin["capture_event_id"], pin["envelope_hash"]],
        ).fetchall()
        if len(rows) != 1:
            raise ValueError("BLACK76_NATIVE_SILVER_SNAPSHOT_MISSING_OR_AMBIGUOUS")
        (
            revision_id,
            payload_hash,
            silver_fingerprint,
            source_label,
            silver_payload,
            capture_session_id,
            snapshot_ts,
            underlying,
            expiry,
            job_id,
            publication_asserted,
            decision_eligibility_asserted,
        ) = rows[0]
        source_clock = datetime.fromisoformat(str(snapshot["ts"])).astimezone(UTC)
        if (
            payload_hash != pin["snapshot_id"]
            or silver_fingerprint != recording_fingerprint
            or source_label != pin["source_label"]
            or bytes(silver_payload) != payload
            or snapshot_ts != source_clock
            or underlying != snapshot["underlying"]
            or str(expiry) != str(snapshot["expiry"])
            or publication_asserted is not False
            or decision_eligibility_asserted is not False
        ):
            raise ValueError("BLACK76_NATIVE_SILVER_SNAPSHOT_LINEAGE_MISMATCH")

        quote_rows = conn.execute(
            """
            SELECT source_ordinal, revision_id, underlying, expiry, snapshot_ts,
                   tradingsymbol, instrument_token, strike, option_type, lot_size,
                   ltp, bid, ask, volume, oi, exchange_ts, trade_ts, quote_received_at,
                   publication_asserted, decision_eligibility_asserted
            FROM silver.native_option_quotes
            WHERE capture_event_id=? AND envelope_hash=?
            ORDER BY source_ordinal
            """,
            [pin["capture_event_id"], pin["envelope_hash"]],
        ).fetchall()
        if (
            len(quote_rows) != len(snapshot["quotes"])
            or len({row[1] for row in quote_rows}) != 1
            or any(row[18] or row[19] for row in quote_rows)
        ):
            raise ValueError("BLACK76_NATIVE_SILVER_QUOTES_INCOMPLETE_OR_UNSAFE")

        for ordinal, (row, quote) in enumerate(zip(quote_rows, snapshot["quotes"], strict=True)):
            instrument = quote["instrument"]
            exchange_ts = (
                datetime.fromisoformat(str(quote["exchange_ts"])).astimezone(UTC)
                if quote["exchange_ts"] is not None
                else None
            )
            trade_ts = (
                datetime.fromisoformat(str(quote["trade_ts"])).astimezone(UTC)
                if quote["trade_ts"] is not None
                else None
            )
            quote_received_at = datetime.fromisoformat(str(quote["received_at"])).astimezone(UTC)
            expected_quote_revision_id = medallion_native_option_chain_silver._sha(
                medallion_native_option_chain_silver._canonical(
                    [
                        medallion_native_option_chain_silver.PREVIOUS_VERSION,
                        pin["capture_event_id"],
                        pin["envelope_hash"],
                        pin["snapshot_id"],
                        ordinal,
                    ]
                )
            )
            if (
                row[0] != ordinal
                or row[1] != expected_quote_revision_id
                or row[2] != snapshot["underlying"]
                or str(row[3]) != str(snapshot["expiry"])
                or row[4] != source_clock
                or row[5] != instrument["tradingsymbol"]
                or row[6] != instrument["instrument_token"]
                or row[7] != instrument["strike"]
                or row[8] != instrument["option_type"]
                or row[9] != instrument["lot_size"]
                or row[10] != quote["ltp"]
                or row[11] != quote["bid"]
                or row[12] != quote["ask"]
                or row[13] != quote["volume"]
                or row[14] != quote["oi"]
                or row[15] != exchange_ts
                or row[16] != trade_ts
                or row[17] != quote_received_at
                or row[18] is not False
                or row[19] is not False
            ):
                raise ValueError("BLACK76_NATIVE_SILVER_QUOTE_SOURCE_MISMATCH")

        receipts = conn.execute(
            """
            SELECT parent_job_id, job_id, lineage_sha256, source_snapshots,
                   source_observations, publication_asserted, decision_eligibility_asserted
            FROM silver.native_option_chain_session_receipts
            WHERE capture_session_id=?
            """,
            [capture_session_id],
        ).fetchall()
        if len(receipts) != 1:
            raise ValueError("BLACK76_NATIVE_SILVER_SESSION_RECEIPT_MISSING")
        parent_job_id, receipt_job_id, lineage_sha256, source_snapshots, source_observations, published, eligible = (
            receipts[0]
        )
        if (
            receipt_job_id != job_id
            or type(source_snapshots) is not int
            or source_snapshots < 1
            or type(source_observations) is not int
            or source_observations < len(snapshot["quotes"])
            or published is not False
            or eligible is not False
        ):
            raise ValueError("BLACK76_NATIVE_SILVER_SESSION_RECEIPT_INVALID")
        jobs = conn.execute(
            """
            SELECT command_name, parent_job_id, config_hash
            FROM medallion_audit.jobs WHERE job_id=? LIMIT 2
            """,
            [job_id],
        ).fetchall()
        events = conn.execute(
            """
            SELECT event_index, state
            FROM medallion_audit.job_events
            WHERE job_id=? ORDER BY event_index
            """,
            [job_id],
        ).fetchall()
        if (
            len(jobs) != 1
            or jobs[0] != ("medallion.normalize_native_option_chain@2", parent_job_id, lineage_sha256)
            or [(row[0], row[1]) for row in events] != [(1, "PLANNED"), (2, "RUNNING"), (3, "SUCCEEDED")]
        ):
            raise ValueError("BLACK76_NATIVE_SILVER_AUDIT_INVALID")
        return str(revision_id), str(job_id)

    def _build_native_research_source_artifact(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        cohort: dict[str, object],
        valuation_as_of: datetime,
    ) -> tuple[dict[str, Any], str]:
        """Create a source-pinned Research Gold input from exact native Bronze snapshots."""
        underlying = cohort.get("underlying")
        source_as_of = datetime.fromisoformat(str(cohort["as_of"]))
        if (
            not isinstance(underlying, str)
            or not underlying
            or source_as_of.tzinfo is None
            or source_as_of.utcoffset() is None
            or valuation_as_of.tzinfo is None
            or valuation_as_of.utcoffset() is None
            or source_as_of.astimezone(UTC) > valuation_as_of.astimezone(UTC)
        ):
            raise ValueError("BLACK76_NATIVE_SOURCE_COHORT_CLOCK_INVALID")
        raw_pins = cohort.get("pins")
        if not isinstance(raw_pins, list) or not raw_pins:
            raise ValueError("BLACK76_NATIVE_SOURCE_PINS_REQUIRED")

        started = time.perf_counter()
        validation_cache: dict[str, Any] = {}
        observations: list[dict[str, Any]] = []
        retained_pins: list[dict[str, Any]] = []
        source_quote_count = 0
        excluded_quote_count = 0
        for raw_pin in raw_pins:
            if not isinstance(raw_pin, dict):
                raise ValueError("BLACK76_NATIVE_SOURCE_PIN_INVALID")
            pin = cast(dict[str, str], raw_pin)
            fingerprint, payload = medallion_native_option_chain_bronze.read_recording_owner(
                conn,
                source_label=pin["source_label"],
                snapshot_id=pin["snapshot_id"],
                capture_event_id=pin["capture_event_id"],
                envelope_hash=pin["envelope_hash"],
                validation_cache=validation_cache,
            )
            if fingerprint != pin["expected_recording_fingerprint"]:
                raise ValueError("BLACK76_NATIVE_SOURCE_RECORDING_FINGERPRINT_MISMATCH")
            decoded = replay_snapshot(payload, expected_snapshot_id=pin["snapshot_id"])
            snapshot = decoded.get("snapshot")
            if (
                not isinstance(snapshot, dict)
                or snapshot.get("underlying") != underlying
                or datetime.fromisoformat(str(snapshot["ts"])).astimezone(UTC) != source_as_of.astimezone(UTC)
                or snapshot.get("is_market_open") is not True
                or not isinstance(snapshot.get("quotes"), list)
            ):
                raise ValueError("BLACK76_NATIVE_SOURCE_SNAPSHOT_MISMATCH")
            silver_revision_id, silver_job_id = self._verify_native_silver_projection(
                conn,
                pin=pin,
                payload=payload,
                snapshot=snapshot,
                recording_fingerprint=fingerprint,
            )
            snapshot_tokens = [
                quote.get("instrument", {}).get("instrument_token")
                for quote in snapshot["quotes"]
                if isinstance(quote, dict) and isinstance(quote.get("instrument"), dict)
            ]
            if (
                len(snapshot_tokens) != len(snapshot["quotes"])
                or any(type(token) is not int or token <= 0 for token in snapshot_tokens)
                or len(set(snapshot_tokens)) != len(snapshot_tokens)
            ):
                raise ValueError("BLACK76_NATIVE_SOURCE_SNAPSHOT_TOKEN_SET_INVALID")
            retained_pins.append(
                {
                    "source_label": pin["source_label"],
                    "snapshot_id": pin["snapshot_id"],
                    "capture_event_id": pin["capture_event_id"],
                    "envelope_hash": pin["envelope_hash"],
                    "recording_fingerprint": fingerprint,
                    "expiry": str(snapshot["expiry"]),
                    "silver_revision_id": silver_revision_id,
                    "silver_job_id": silver_job_id,
                    "instrument_tokens": sorted(snapshot_tokens),
                }
            )
            for quote in snapshot["quotes"]:
                source_quote_count += 1
                if not isinstance(quote, dict) or not isinstance(quote.get("instrument"), dict):
                    raise ValueError("BLACK76_NATIVE_SOURCE_QUOTE_SCHEMA_INVALID")
                instrument = quote["instrument"]
                if (
                    instrument.get("underlying") != underlying
                    or instrument.get("expiry") != snapshot.get("expiry")
                    or type(instrument.get("instrument_token")) is not int
                    or instrument["instrument_token"] <= 0
                ):
                    raise ValueError("BLACK76_NATIVE_SOURCE_INSTRUMENT_IDENTITY_MISMATCH")
                bid = quote.get("bid")
                ask = quote.get("ask")
                if (
                    not isinstance(bid, (int, float))
                    or isinstance(bid, bool)
                    or not isinstance(ask, (int, float))
                    or isinstance(ask, bool)
                    or bid <= 0
                    or ask <= 0
                ):
                    excluded_quote_count += 1
                    continue
                payload_json = json.dumps(
                    quote,
                    sort_keys=True,
                    separators=(",", ":"),
                    allow_nan=False,
                )
                observations.append(
                    {
                        "ts": source_as_of.isoformat(),
                        "underlying": underlying,
                        "expiry": str(instrument["expiry"]),
                        "instrument_token": int(instrument["instrument_token"]),
                        "strike": float(instrument["strike"]),
                        "option_type": str(instrument["option_type"]),
                        "bid": bid,
                        "ask": ask,
                        "quality_status": "VALID",
                        "payload_json": payload_json,
                    }
                )
        if not observations:
            raise ValueError("BLACK76_NATIVE_SOURCE_HAS_NO_TWO_SIDED_QUOTES")
        source_pins = {
            "version": "native-option-chain-snapshot@1",
            "underlying": underlying,
            "source_as_of": source_as_of.astimezone(UTC).isoformat(),
            "snapshots": retained_pins,
        }
        source_version = research_gold_black76.SOURCE_VERSION
        artifact_id = research_gold_black76._sha(research_gold_black76._canonical([source_version, source_pins]))
        artifact: dict[str, Any] = {
            "version": source_version,
            "artifact_id": artifact_id,
            "available_at": source_as_of.astimezone(UTC).isoformat(),
            "underlying": underlying,
            "observations": observations,
            "source_pins": source_pins,
            "source_quote_count": source_quote_count,
            "included_quote_count": len(observations),
            "excluded_quote_count": excluded_quote_count,
            "decision_eligibility_asserted": False,
        }
        digest = research_gold_black76._sha(research_gold_black76._canonical(artifact))
        logger.debug(
            "Built native research source artifact underlying=%s pins=%d included_quotes=%d "
            "excluded_quotes=%d cache_stats=%s duration_ms=%.2f",
            underlying,
            len(retained_pins),
            len(observations),
            excluded_quote_count,
            validation_cache.get("stats"),
            (time.perf_counter() - started) * 1000,
        )
        return artifact, digest

    def _publish_native_research_gold_black76_on_connection(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        underlying: str,
        cohort: dict[str, object],
        artifacts: dict[str, tuple[bytes, str]],
        policy: dict[str, Any],
    ) -> dict[str, Any]:
        """Build, replay and publish Black-76 Gold from exact owner-verified source pins."""
        source_snapshot_ts = datetime.fromisoformat(str(cohort["as_of"])).astimezone(UTC)
        source_artifact, source_digest = self._build_native_research_source_artifact(
            conn,
            cohort=cohort,
            valuation_as_of=source_snapshot_ts,
        )
        schedule = conn.execute(
            """
            SELECT status, source_artifact_id, source_artifact_sha256,
                   artifact_id, artifact_sha256
            FROM medallion_audit.research_gold_black76_schedule
            WHERE underlying=? AND source_snapshot_ts=?
            """,
            [underlying, source_snapshot_ts],
        ).fetchall()
        if len(schedule) > 1:
            raise ValueError("BLACK76_GOLD_SCHEDULE_IDENTITY_CONFLICT")
        if (
            schedule
            and schedule[0][0] in {"PUBLISHED", "EXACT_RETRY", "BLOCKED"}
            and schedule[0][1] == source_artifact["artifact_id"]
            and schedule[0][2] == source_digest
        ):
            if schedule[0][0] in {"PUBLISHED", "EXACT_RETRY"}:
                owner_receipt = retrieve_research_gold_black76_owner(
                    conn,
                    artifact_id=str(schedule[0][3]),
                    expected_sha256=str(schedule[0][4]),
                    as_of=datetime.now(UTC),
                )
                native_market_as_of = datetime.fromisoformat(str(owner_receipt["available_at"])).astimezone(UTC)
                conn.execute(
                    """
                    INSERT INTO medallion_audit.option_chain_gold_schedule
                        (underlying, feature_revision_id, market_as_of, recorded_at,
                         last_status, last_error)
                    VALUES (?, ?, ?, ?, 'PUBLISHED', NULL)
                    ON CONFLICT (underlying) DO UPDATE SET
                        feature_revision_id=excluded.feature_revision_id,
                        market_as_of=excluded.market_as_of,
                        recorded_at=excluded.recorded_at,
                        last_status=excluded.last_status,
                        last_error=NULL
                    """,
                    [underlying, schedule[0][3], native_market_as_of, datetime.now(UTC)],
                )
            return {
                "status": "ALREADY_" + str(schedule[0][0]),
                "artifact_id": schedule[0][3],
                "artifact_sha256": schedule[0][4],
                "decision_eligibility_asserted": False,
            }

        attempted_at = datetime.now(UTC)
        try:
            candidate = research_gold_black76.build_research_gold_black76_bundle(
                source_artifact,
                expected_source_sha256=source_digest,
                snapshot_ts=datetime.fromisoformat(str(policy["as_of"])),
                calendar_artifact=artifacts["calendar"][0],
                calendar_sha256=artifacts["calendar"][1],
                forward_artifact=artifacts["forward"][0],
                forward_sha256=artifacts["forward"][1],
                rate_artifact=artifacts["rate"][0],
                rate_sha256=artifacts["rate"][1],
                policy=policy,
            )
            receipt = publish_research_gold_black76(
                conn,
                candidate,
                source_artifact=source_artifact,
                expected_source_sha256=source_digest,
                actor_id=self.actor,
                code_revision=self.code_revision,
            )
            status = str(receipt["status"])
            if status not in {"PUBLISHED", "EXACT_RETRY"}:
                raise ValueError("BLACK76_GOLD_PUBLICATION_STATUS_INVALID")
            if receipt.get("decision_eligibility_asserted") is not False:
                raise ValueError("BLACK76_GOLD_DECISION_ELIGIBILITY_MUST_REMAIN_FALSE")
            completed_at = datetime.now(UTC)
            conn.execute(
                """
                INSERT INTO medallion_audit.research_gold_black76_schedule
                    (underlying, source_snapshot_ts, source_artifact_id, source_artifact_sha256,
                     artifact_id, artifact_sha256, status, attempted_at, completed_at,
                     error_type, error_message)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL)
                ON CONFLICT (underlying, source_snapshot_ts) DO UPDATE SET
                    source_artifact_id=excluded.source_artifact_id,
                    source_artifact_sha256=excluded.source_artifact_sha256,
                    artifact_id=excluded.artifact_id,
                    artifact_sha256=excluded.artifact_sha256,
                    status=excluded.status,
                    attempted_at=excluded.attempted_at,
                    completed_at=excluded.completed_at,
                    error_type=NULL,
                    error_message=NULL
                """,
                [
                    underlying,
                    source_snapshot_ts,
                    source_artifact["artifact_id"],
                    source_digest,
                    receipt["artifact_id"],
                    receipt["artifact_sha256"],
                    status,
                    attempted_at,
                    completed_at,
                ],
            )
            native_market_as_of = datetime.fromisoformat(str(candidate["evidence_pins"]["snapshot_ts"])).astimezone(UTC)
            conn.execute(
                """
                INSERT INTO medallion_audit.option_chain_gold_schedule
                    (underlying, feature_revision_id, market_as_of, recorded_at,
                     last_status, last_error)
                VALUES (?, ?, ?, ?, 'PUBLISHED', NULL)
                ON CONFLICT (underlying) DO UPDATE SET
                    feature_revision_id=excluded.feature_revision_id,
                    market_as_of=excluded.market_as_of,
                    recorded_at=excluded.recorded_at,
                    last_status=excluded.last_status,
                    last_error=NULL
                """,
                [underlying, receipt["artifact_id"], native_market_as_of, completed_at],
            )
            return {
                **receipt,
                "source_artifact_id": source_artifact["artifact_id"],
                "source_artifact_sha256": source_digest,
                "owner_managed": True,
                "decision_eligibility_asserted": False,
            }
        except (ValueError, TypeError, KeyError) as exc:
            status = "BLOCKED"
            error_type = type(exc).__name__
            error_message = str(exc)[:512]
        except Exception as exc:
            status = "FAILED"
            error_type = type(exc).__name__
            error_message = str(exc)[:512]

        failure_completed_at = datetime.now(UTC) if status == "BLOCKED" else None
        source_artifact_id = str(source_artifact["artifact_id"]) if source_artifact is not None else None
        conn.execute(
            """
            INSERT INTO medallion_audit.research_gold_black76_schedule
                (underlying, source_snapshot_ts, source_artifact_id, source_artifact_sha256,
                 artifact_id, artifact_sha256, status, attempted_at, completed_at,
                 error_type, error_message)
            VALUES (?, ?, ?, ?, NULL, NULL, ?, ?, ?, ?, ?)
            ON CONFLICT (underlying, source_snapshot_ts) DO UPDATE SET
                source_artifact_id=excluded.source_artifact_id,
                source_artifact_sha256=excluded.source_artifact_sha256,
                status=excluded.status,
                attempted_at=excluded.attempted_at,
                completed_at=excluded.completed_at,
                error_type=excluded.error_type,
                error_message=excluded.error_message
            """,
            [
                underlying,
                source_snapshot_ts,
                source_artifact_id,
                source_digest,
                status,
                attempted_at,
                failure_completed_at,
                error_type,
                error_message,
            ],
        )
        return {
            "status": status,
            "error_type": error_type,
            "reason": error_message,
            "decision_eligibility_asserted": False,
        }

    def _run_native_surface_recording_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
        silver: duckdb.DuckDBPyConnection,
        *,
        underlying: str,
        session_day: date,
        rbi_outcome: dict[str, object],
        last_snapshot_at: str | None = None,
        quack_publisher: NativeSurfaceSnapshotPublisher | None = None,
    ) -> dict[str, object]:
        """Record the newest audited native snapshot cohort with fresh forwards and frozen RBI rate."""
        cohort = medallion_native_option_chain_bronze.latest_snapshot_cohort_pins_owner(
            conn,
            underlying=underlying,
            session_day=session_day,
        )
        if cohort is None:
            return {
                "status": "NO_NATIVE_OPTION_CHAIN_SNAPSHOT",
                "underlying": underlying,
                "session_id": session_day.isoformat(),
                "decision_eligibility_asserted": False,
            }
        snapshot_at = str(cohort["as_of"])
        snapshot_clock = datetime.fromisoformat(snapshot_at)
        if snapshot_clock.tzinfo is None or snapshot_clock.utcoffset() is None:
            raise ValueError("NATIVE_SURFACE_OWNER_SNAPSHOT_CLOCK_INVALID")
        calendar = self.trading_calendar
        if calendar is None:
            raise RuntimeError("NATIVE_SURFACE_OWNER_GOVERNED_CALENDAR_UNAVAILABLE")
        governed_session = calendar.session_for_date(session_day, include_special=True)
        if (
            cohort.get("is_market_open") is not True
            or governed_session is None
            or not governed_session.contains(snapshot_clock.astimezone(IST))
        ):
            return {
                "status": "SNAPSHOT_OUTSIDE_GOVERNED_SESSION",
                "underlying": underlying,
                "session_id": session_day.isoformat(),
                "snapshot_as_of": snapshot_at,
                "decision_eligibility_asserted": False,
            }
        if last_snapshot_at == snapshot_at:
            return {
                "status": "NO_NEW_NATIVE_SNAPSHOT",
                "underlying": underlying,
                "session_id": session_day.isoformat(),
                "snapshot_as_of": snapshot_at,
                "decision_eligibility_asserted": False,
            }

        try:
            frozen = self._replay_rbi_session_rate_freeze_on_owner_connection(
                conn,
                underlying=underlying,
                session_id=session_day.isoformat(),
            )
        except ValueError as exc:
            if str(exc) == "RBI_SESSION_FREEZE_MISSING_OR_CONFLICTED":
                return {
                    "status": "WAITING_FOR_SESSION_RATE_FREEZE",
                    "underlying": underlying,
                    "session_id": session_day.isoformat(),
                    "snapshot_as_of": snapshot_at,
                    "decision_eligibility_asserted": False,
                }
            raise
        metadata = frozen.get("metadata")
        if not isinstance(metadata, dict):
            raise ValueError("NATIVE_SURFACE_OWNER_FROZEN_RATE_METADATA_INVALID")
        frozen_metadata = cast(dict[str, object], metadata)
        freeze_clock = datetime.fromisoformat(str(frozen_metadata["session_frozen_at"]))
        if freeze_clock.tzinfo is None or freeze_clock.utcoffset() is None:
            raise ValueError("NATIVE_SURFACE_OWNER_FROZEN_RATE_CLOCK_INVALID")

        pin_value = rbi_outcome.get("assessment_pin")
        if not isinstance(pin_value, dict):
            raise ValueError("NATIVE_SURFACE_OWNER_RBI_ASSESSMENT_PIN_MISSING")
        pin_value = cast(dict[str, object], pin_value)
        forward_provider = self.kite_forward_provider
        if forward_provider is None:
            raise ValueError("NATIVE_SURFACE_OWNER_KITE_PROVIDER_UNAVAILABLE")

        snapshot_clock = snapshot_clock.astimezone(UTC)
        cycle_id = snapshot_clock.strftime("%Y%m%dT%H%M%S%fZ")
        resolved = native_surface_reference_owner.acquire_resolve_and_freeze_native_surface_references(
            conn,
            silver,
            calendar_provider=build_nse_expiry_calendar_provider(session_day),
            forward_provider=forward_provider,
            underlying=underlying,
            session_id=session_day.isoformat(),
            session_date=session_day,
            rbi_assessment_pin=SilverAssessmentPin(
                revision_id=str(pin_value["revision_id"]),
                context_sha256=str(pin_value["context_sha256"]),
            ),
            freeze_writer=lambda **kwargs: self._persist_rbi_session_rate_freeze_on_owner_connection(conn, **kwargs),
            actor_id=self.actor,
            code_revision=self.code_revision,
            cycle_id=cycle_id,
            session_freeze_at=freeze_clock,
            include_artifacts=True,
        )
        artifacts_value = resolved.get("artifacts")
        if not isinstance(artifacts_value, dict) or set(artifacts_value) != {"calendar", "forward", "rate"}:
            raise ValueError("NATIVE_SURFACE_OWNER_ARTIFACT_SET_INVALID")
        artifacts = cast(dict[str, tuple[bytes, str]], artifacts_value)
        if artifacts["rate"] != frozen.get("rate"):
            raise ValueError("NATIVE_SURFACE_OWNER_SESSION_RATE_ARTIFACT_CHANGED")

        as_of = datetime.fromisoformat(str(resolved["as_of"])).astimezone(UTC)
        if as_of < snapshot_clock:
            raise ValueError("NATIVE_SURFACE_OWNER_FORWARD_AS_OF_BEFORE_SNAPSHOT")
        policy = {
            "as_of": as_of.isoformat(),
            "max_age_seconds": 300,
            "max_source_gap_seconds": 30,
            "kernel": cm.VERSION,
            "delta": cm.DELTA_CONVENTION,
        }
        session_freeze_provenance: dict[str, Any] = {
            "session_freeze_id": str(frozen["session_freeze_id"]),
            "record_sha256": str(frozen["record_sha256"]),
            "underlying": underlying,
            "session_id": session_day.isoformat(),
            "rate_artifact_sha256": str(frozen_metadata["rate_artifact_sha256"]),
            "rate_methodology_id": str(frozen_metadata["rate_methodology_id"]),
            "quality_status": str(frozen_metadata["quality_status"]),
            "session_frozen_at": str(frozen_metadata["session_frozen_at"]),
            "rbi_source_record_id": str(frozen_metadata["source_record_id"]),
            "rbi_source_release_id": str(frozen_metadata["source_release_id"]),
            "decision_eligibility_asserted": False,
        }
        snapshots = cast(list[dict[str, str]], cohort["pins"])
        expected = native_surface_recording.assemble(
            conn,
            snapshots=snapshots,
            artifacts=artifacts,
            policy=policy,
            owner_connection=True,
            session_freeze=session_freeze_provenance,
        )
        expected_sha256 = native_surface_recording.bundle.sha256(expected)
        identity = {
            "version": native_surface_recording.VERSION,
            "underlying": underlying,
            "session_id": session_day.isoformat(),
            "snapshot_as_of": snapshot_at,
            "snapshot_ids": [item["snapshot_id"] for item in snapshots],
            "artifact_sha256": {key: value[1] for key, value in artifacts.items()},
            "policy": policy,
        }
        observation_id = sha256_hex(
            json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        )
        receipt = native_surface_recording.persist_medallion(
            conn,
            observation_id=observation_id,
            expected_sha256=expected_sha256,
            actor_id=self.actor,
            code_revision=self.code_revision,
            snapshots=snapshots,
            artifacts=artifacts,
            policy=policy,
            session_freeze=session_freeze_provenance,
        )
        if receipt.get("conflicted") is not False:
            raise ValueError("NATIVE_SURFACE_RECORDING_CONFLICTED")
        existing_surface = conn.execute(
            "SELECT market_as_of FROM medallion_audit.native_iv30_surface_schedule WHERE underlying=?",
            [underlying],
        ).fetchone()
        if existing_surface is None or as_of >= existing_surface[0]:
            conn.execute(
                """
                INSERT INTO medallion_audit.native_iv30_surface_schedule
                    (underlying, observation_id, surface_sha256, market_as_of, recorded_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT (underlying) DO UPDATE SET
                    observation_id = excluded.observation_id,
                    surface_sha256 = excluded.surface_sha256,
                    market_as_of = excluded.market_as_of,
                    recorded_at = excluded.recorded_at
                """,
                [underlying, observation_id, expected_sha256, as_of, datetime.now(UTC)],
            )
        quack_receipt_sha256: str | None = None
        if quack_publisher is not None:
            quack_receipt_sha256 = quack_publisher.publish_medallion(
                conn,
                observation_id=observation_id,
                expected_sha256=expected_sha256,
            )
        black76_outcome = self._publish_native_research_gold_black76_on_connection(
            conn,
            underlying=underlying,
            cohort=cohort,
            artifacts=artifacts,
            policy=policy,
        )
        document = orjson.loads(expected)
        surface_result = document["bundle"]["result"]
        if surface_result.get("decision_eligibility_asserted") is not False:
            raise ValueError("NATIVE_SURFACE_RECORDING_ELIGIBILITY_MUST_REMAIN_FALSE")
        logger.info(
            "Recorded native surface underlying=%s snapshot_as_of=%s iv30=%s black76=%s",
            underlying,
            snapshot_at,
            surface_result.get("iv30"),
            black76_outcome.get("status"),
        )
        return {
            "status": "SURFACE_RECORDED",
            "underlying": underlying,
            "session_id": session_day.isoformat(),
            "snapshot_as_of": snapshot_at,
            "surface_as_of": as_of.isoformat(),
            "observation_id": observation_id,
            "surface_sha256": expected_sha256,
            "session_freeze_id": session_freeze_provenance["session_freeze_id"],
            "rate_methodology_id": session_freeze_provenance["rate_methodology_id"],
            "quality_status": session_freeze_provenance["quality_status"],
            "rate_artifact_sha256": session_freeze_provenance["rate_artifact_sha256"],
            "iv30": surface_result.get("iv30"),
            "iv90": surface_result.get("iv90"),
            "rr25": surface_result.get("rr25"),
            "exact_retry": receipt["exact_retry"],
            "conflicted": receipt["conflicted"],
            "quack_published": quack_receipt_sha256 is not None,
            "quack_receipt_sha256": quack_receipt_sha256,
            "research_gold_black76": black76_outcome,
            "decision_eligibility_asserted": False,
        }

    @staticmethod
    def _load_gold_family_schedules(
        conn: duckdb.DuckDBPyConnection,
        *,
        instruments: dict[str, int],
        timeframe_key: str,
    ) -> dict[str, dict[str, tuple[Any, Any] | None]]:
        """Preload all six Gold family schedule rows across active symbols in bulk."""
        spot_map = {
            (str(row[0]), int(row[1])): (row[2], row[3])
            for row in conn.execute(
                """
                SELECT symbol, instrument_token, last_build_id, last_status
                FROM medallion_audit.spot_features_gold_schedule
                """
            ).fetchall()
        }
        multi_rows_by_key: dict[tuple[str, int, str], list[tuple[Any, Any]]] = {}
        if timeframe_key:
            for row in conn.execute(
                """
                SELECT symbol, instrument_token, timeframe_key, last_build_id, last_status
                FROM medallion_audit.multi_timeframe_gold_schedule
                WHERE timeframe_key=?
                """,
                [timeframe_key],
            ).fetchall():
                multi_rows_by_key.setdefault((str(row[0]), int(row[1]), str(row[2])), []).append((row[3], row[4]))
        har_map = {
            (str(row[0]), int(row[1])): (row[2], row[3])
            for row in conn.execute(
                """
                SELECT symbol, instrument_token, last_build_id, last_status
                FROM medallion_audit.har_rv_gold_schedule
                """
            ).fetchall()
        }
        vrp_map = {
            str(row[0]): (row[1], row[2])
            for row in conn.execute(
                """
                SELECT underlying, last_build_id, last_status
                FROM medallion_audit.vrp_gold_schedule
                """
            ).fetchall()
        }
        regime_map = {
            str(row[0]): (row[1], row[2])
            for row in conn.execute(
                """
                SELECT underlying, last_build_id, last_status
                FROM medallion_audit.institutional_regime_gold_schedule
                """
            ).fetchall()
        }
        option_map = {
            str(row[0]): (row[1], row[2])
            for row in conn.execute(
                """
                SELECT underlying, feature_revision_id, last_status
                FROM medallion_audit.option_chain_gold_schedule
                """
            ).fetchall()
        }
        schedules_by_symbol: dict[str, dict[str, tuple[Any, Any] | None]] = {}
        for symbol, token in instruments.items():
            multi_matches = multi_rows_by_key.get((symbol, token, timeframe_key), []) if timeframe_key else []
            schedules_by_symbol[symbol] = {
                "spot_features": spot_map.get((symbol, token)),
                "multi_timeframe": multi_matches[0] if len(multi_matches) == 1 else None,
                "har_rv": har_map.get((symbol, token)),
                "vrp": vrp_map.get(symbol),
                "institutional_regime": regime_map.get(symbol),
                "option_chain": option_map.get(symbol),
            }
        return schedules_by_symbol

    def _run_decision_context_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
        interval_seconds: int = 60,
    ) -> list[dict[str, object]]:
        """Select exact owner-scheduled Gold pins and atomically publish complete contexts."""
        captured_at = now or datetime.now(UTC)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("DECISION_CONTEXT_OWNER_CLOCK_MUST_BE_AWARE")
        if interval_seconds <= 0:
            raise ValueError("DECISION_CONTEXT_SCHEDULE_INTERVAL_INVALID")
        if self.warmup_settings is None:
            return []
        # Decision-context publication is independent of warmup evaluation.
        # The retained policy registry supplies the configured MTF member scopes.
        schedule_settings = cast(MedallionWarmupSettings, self.warmup_settings)
        instruments = {
            item.symbol: item.instrument_token
            for item in read_active_instruments(conn, symbols=self.decision_context_underlyings)
        }
        # Active processing scope may be wider than the six-family decision-context
        # scope. Only enabled strategy underlyings may receive context bundles.
        symbols = sorted(instruments)
        if not symbols:
            return []
        configured_timeframes = tuple(
            dict.fromkeys(
                str(item.timeframe)
                for item in schedule_settings.policies
                if item.analytics_family == "multi_timeframe_trend"
            )
        )
        timeframe_key = ",".join(configured_timeframes)
        schedules_by_symbol = self._load_gold_family_schedules(
            conn,
            instruments=instruments,
            timeframe_key=timeframe_key,
        )
        previous_by_symbol = {
            str(row[0]): (row[1], row[2], row[3], row[4])
            for row in conn.execute(
                """
                SELECT symbol, last_attempt_at, last_status, member_pins, last_bundle_id
                FROM medallion_audit.decision_context_schedule
                """
            ).fetchall()
        }

        outcomes: list[dict[str, object]] = []
        freshness_settings = self.decision_context_freshness_settings
        freshness_enabled = freshness_settings is not None and freshness_settings.enabled
        if freshness_enabled:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS medallion_audit.decision_context_freshness_audit (
                    audit_id VARCHAR PRIMARY KEY,
                    symbol VARCHAR NOT NULL,
                    evaluated_at TIMESTAMPTZ NOT NULL,
                    policy_id VARCHAR NOT NULL,
                    policy_version VARCHAR NOT NULL,
                    policy_sha256 VARCHAR NOT NULL,
                    member_pins VARCHAR NOT NULL,
                    assessment BLOB NOT NULL,
                    outcome_status VARCHAR NOT NULL,
                    bundle_id VARCHAR
                )
                """
            )
        for symbol in symbols:
            token = instruments[symbol]
            symbol_schedules = schedules_by_symbol[symbol]
            pins: dict[str, str] = {}
            reasons: list[str] = []

            spot = symbol_schedules["spot_features"]
            if spot is not None and spot[0] and spot[1] in _SUCCESS_GOLD_STATES:
                pins["spot_features"] = str(spot[0])
            else:
                reasons.append("SPOT_FEATURES_PIN_UNAVAILABLE")

            multi = symbol_schedules["multi_timeframe"]
            if multi is not None and multi[0] and multi[1] in _SUCCESS_GOLD_STATES:
                pins["multi_timeframe"] = str(multi[0])
            else:
                reasons.append("MULTI_TIMEFRAME_PIN_MISSING_OR_AMBIGUOUS")

            har = symbol_schedules["har_rv"]
            if har is not None and har[0] and har[1] in _SUCCESS_GOLD_STATES:
                pins["har_rv"] = str(har[0])
            else:
                reasons.append("HAR_RV_PIN_UNAVAILABLE")

            vrp = symbol_schedules["vrp"]
            if vrp is not None and vrp[0] and vrp[1] in _SUCCESS_GOLD_STATES:
                pins["vrp"] = str(vrp[0])
            else:
                reasons.append("VRP_PIN_UNAVAILABLE")

            regime = symbol_schedules["institutional_regime"]
            if regime is not None and regime[0] and regime[1] in _SUCCESS_GOLD_STATES:
                pins["institutional_regime"] = str(regime[0])
            else:
                reasons.append("INSTITUTIONAL_REGIME_PIN_UNAVAILABLE")

            option = symbol_schedules["option_chain"]
            if option is not None and option[0] and option[1] == "PUBLISHED":
                pins["option_chain"] = str(option[0])
            else:
                reasons.append("OPTION_CHAIN_PIN_UNAVAILABLE")

            pin_document = orjson.dumps(pins, option=orjson.OPT_SORT_KEYS).decode("utf-8")
            previous = previous_by_symbol.get(symbol)
            freshness_assessment: dict[str, object] | None = None
            previous_policy_hash: str | None = None
            if freshness_enabled:
                assert freshness_settings is not None
                member_metadata: dict[str, dict[str, object]] = {}
                invalid_families: dict[str, str] = {}
                for family, build_id in pins.items():
                    try:
                        member_metadata[family] = medallion_decision_context.verify_member(
                            conn,
                            family=family,
                            build_id=build_id,
                            symbol=symbol,
                            instrument_token=token,
                            market_as_of=captured_at,
                            knowledge_cutoff=captured_at,
                        )
                    except Exception as exc:
                        invalid_families[family] = f"{type(exc).__name__}:{str(exc)[:240]}"
                freshness_assessment = medallion_freshness.evaluate(
                    freshness_settings,
                    member_metadata=member_metadata,
                    member_pins=pins,
                    invalid_families=invalid_families,
                    market_as_of=captured_at,
                    knowledge_cutoff=captured_at,
                    calendar=cast(NSETradingCalendar, self.trading_calendar),
                    timeframes=configured_timeframes,
                )
                latest_assessment = conn.execute(
                    """
                    SELECT policy_sha256 FROM medallion_audit.decision_context_freshness_audit
                    WHERE symbol=? ORDER BY evaluated_at DESC LIMIT 1
                    """,
                    [symbol],
                ).fetchone()
                previous_policy_hash = str(latest_assessment[0]) if latest_assessment else None
                if freshness_assessment["publication_allowed"] is not True:
                    reasons.append("DECISION_CONTEXT_FRESHNESS_POLICY_BLOCKED")
            policy_changed = (
                freshness_enabled
                and freshness_assessment is not None
                and previous_policy_hash != freshness_assessment["policy_sha256"]
            )
            evidence_policy_changed = False
            if previous is not None and previous[3]:
                current_evidence_policy_id = None
                if self.decision_context_evidence_policy is not None:
                    from nse_quant.data_platform import medallion_evidence_registry

                    current_evidence_policy_id = medallion_evidence_registry.normalize_policy_snapshot(
                        self.decision_context_evidence_policy
                    )["snapshot_id"]
                has_context_table = conn.execute(
                    """
                    SELECT 1 FROM information_schema.tables
                    WHERE table_schema='gold' AND table_name='decision_context_bundles'
                    LIMIT 1
                    """
                ).fetchone()
                if has_context_table is not None:
                    prior_bundle = conn.execute(
                        'SELECT payload FROM "gold"."decision_context_bundles" WHERE bundle_id=?',
                        [previous[3]],
                    ).fetchone()
                    prior_evidence_policy_id = None
                    if prior_bundle is not None:
                        try:
                            prior_payload = orjson.loads(bytes(prior_bundle[0]))
                        except (TypeError, orjson.JSONDecodeError):
                            prior_payload = {}
                        prior_evidence = prior_payload.get("evidence") if isinstance(prior_payload, dict) else None
                        if isinstance(prior_evidence, dict):
                            prior_evidence_policy_id = prior_evidence.get("policy_snapshot_id")
                    evidence_policy_changed = prior_evidence_policy_id != current_evidence_policy_id
                else:
                    evidence_policy_changed = current_evidence_policy_id is not None
            freshness_allows_unchanged = not freshness_enabled or (
                freshness_assessment is not None and freshness_assessment["all_fresh"] is True and not policy_changed
            )
            if (
                previous is not None
                and previous[2] == pin_document
                and freshness_allows_unchanged
                and not evidence_policy_changed
            ):
                if previous[1] in _SUCCESS_GOLD_STATES:
                    outcomes.append(
                        {
                            "family": "decision_context",
                            "symbol": symbol,
                            "status": "UNCHANGED_INPUTS",
                            "bundle_id": previous[3],
                            "freshness_policy_sha256": (
                                freshness_assessment["policy_sha256"] if freshness_assessment else None
                            ),
                            "decision_eligibility_asserted": False,
                        }
                    )
                    if freshness_assessment is not None:
                        assert freshness_settings is not None
                        audit_id = sha256_hex(
                            f"{symbol}|{captured_at.isoformat()}|"
                            f"{freshness_assessment['policy_sha256']}|{pin_document}".encode()
                        )
                        conn.execute(
                            """
                            INSERT INTO medallion_audit.decision_context_freshness_audit
                            VALUES (?,?,?,?,?,?,?,?,?,?)
                            ON CONFLICT (audit_id) DO NOTHING
                            """,
                            [
                                audit_id,
                                symbol,
                                captured_at,
                                freshness_settings.policy_id,
                                freshness_settings.policy_version,
                                freshness_assessment["policy_sha256"],
                                pin_document,
                                orjson.dumps(freshness_assessment, option=orjson.OPT_SORT_KEYS),
                                "UNCHANGED_INPUTS",
                                previous[3],
                            ],
                        )
                    continue
                if (
                    (captured_at - previous[0]).total_seconds() < interval_seconds
                    and not policy_changed
                    and not evidence_policy_changed
                    and freshness_allows_unchanged
                ):
                    outcomes.append(
                        {
                            "family": "decision_context",
                            "symbol": symbol,
                            "status": "RETRY_DEFERRED",
                            "reason": previous[1],
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue
            if reasons or set(pins) != set(medallion_decision_context.MEMBER_KEYS):
                status = "BLOCKED"
                bundle_id = None
                error = ",".join(reasons) or "DECISION_CONTEXT_EXACT_MEMBER_SET_INCOMPLETE"
                outcome: dict[str, object] = {
                    "family": "decision_context",
                    "symbol": symbol,
                    "status": status,
                    "reason": error,
                    "available_member_families": sorted(pins),
                    "missing_member_families": sorted(set(medallion_decision_context.MEMBER_KEYS) - set(pins)),
                    "decision_eligibility_asserted": False,
                }
            else:
                try:
                    receipt = medallion_decision_context.publish(
                        conn,
                        symbol=symbol,
                        instrument_token=token,
                        market_as_of=captured_at,
                        knowledge_cutoff=captured_at,
                        feature_set_version="nse-decision-context-v1",
                        member_build_ids=pins,
                        freshness_assessment=freshness_assessment,
                        require_freshness_assessment=freshness_enabled,
                        evidence_policy=self.decision_context_evidence_policy,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                    )
                    if receipt.get("decision_eligibility_asserted") is not False:
                        raise RuntimeError("DECISION_CONTEXT_ELIGIBILITY_MUST_REMAIN_FALSE")
                    status = str(receipt.get("status", "FAILED"))
                    bundle_value = receipt.get("bundle_id")
                    bundle_id = str(bundle_value) if bundle_value else None
                    error = None
                    outcome = {
                        "family": "decision_context",
                        "symbol": symbol,
                        **receipt,
                        "decision_eligibility_asserted": False,
                    }
                except Exception as exc:
                    status = "BLOCKED"
                    bundle_id = None
                    error = f"{type(exc).__name__}:{str(exc)[:480]}"
                    outcome = {
                        "family": "decision_context",
                        "symbol": symbol,
                        "status": status,
                        "reason": error,
                        "member_pins": pins,
                        "decision_eligibility_asserted": False,
                    }
            conn.execute(
                """
                INSERT INTO medallion_audit.decision_context_schedule
                    (symbol,last_attempt_at,last_status,member_pins,last_bundle_id,last_error)
                VALUES (?,?,?,?,?,?)
                ON CONFLICT (symbol) DO UPDATE SET
                    last_attempt_at=excluded.last_attempt_at,
                    last_status=excluded.last_status,
                    member_pins=excluded.member_pins,
                    last_bundle_id=excluded.last_bundle_id,
                    last_error=excluded.last_error
                """,
                [symbol, captured_at, status, pin_document, bundle_id, error],
            )
            if freshness_assessment is not None:
                assert freshness_settings is not None
                audit_id = sha256_hex(
                    f"{symbol}|{captured_at.isoformat()}|"
                    f"{freshness_assessment['policy_sha256']}|{pin_document}".encode()
                )
                conn.execute(
                    """
                    INSERT INTO medallion_audit.decision_context_freshness_audit
                    VALUES (?,?,?,?,?,?,?,?,?,?)
                    ON CONFLICT (audit_id) DO NOTHING
                    """,
                    [
                        audit_id,
                        symbol,
                        captured_at,
                        freshness_settings.policy_id,
                        freshness_settings.policy_version,
                        freshness_assessment["policy_sha256"],
                        pin_document,
                        orjson.dumps(freshness_assessment, option=orjson.OPT_SORT_KEYS),
                        status,
                        bundle_id,
                    ],
                )
                outcome["freshness"] = freshness_assessment
                outcome["freshness_policy_sha256"] = freshness_assessment["policy_sha256"]
            outcomes.append(outcome)
        logger.info(
            "Decision context cycle symbols=%d statuses=%s",
            len(symbols),
            _summarize_outcome_statuses(outcomes),
        )
        return outcomes

    def _run_gold_coverage_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
        interval_seconds: int = 60,
    ) -> list[dict[str, object]]:
        """Continuously verify exact scheduled builds across all six Gold families."""
        checked_at = now or datetime.now(UTC)
        if checked_at.tzinfo is None or checked_at.utcoffset() is None:
            raise ValueError("GOLD_COVERAGE_CLOCK_MUST_BE_AWARE")
        if interval_seconds <= 0:
            raise ValueError("GOLD_COVERAGE_INTERVAL_INVALID")
        if self.warmup_settings is None:
            return []
        # Gold coverage checks continue while warmup evaluation is disabled.
        schedule_settings = cast(MedallionWarmupSettings, self.warmup_settings)
        instruments = {
            item.symbol: item.instrument_token
            for item in read_active_instruments(conn, symbols=self.decision_context_underlyings)
        }
        symbols = sorted(instruments)
        if not symbols:
            return []
        timeframes = tuple(
            dict.fromkeys(
                str(item.timeframe)
                for item in schedule_settings.policies
                if item.analytics_family == "multi_timeframe_trend"
            )
        )
        timeframe_key = ",".join(timeframes)
        schedules_by_symbol = self._load_gold_family_schedules(
            conn,
            instruments=instruments,
            timeframe_key=timeframe_key,
        )
        previous_checks = {
            str(row[0]): (row[1], row[2], row[3])
            for row in conn.execute(
                """
                SELECT symbol, last_checked_at, last_coverage_id, last_status
                FROM medallion_audit.gold_coverage_schedule
                """
            ).fetchall()
        }
        outcomes: list[dict[str, object]] = []
        for symbol in symbols:
            previous = previous_checks.get(symbol)
            if previous is not None and (checked_at - previous[0]).total_seconds() < interval_seconds:
                outcomes.append(
                    {
                        "family": "gold_coverage",
                        "symbol": symbol,
                        "status": "CHECK_DEFERRED",
                        "last_checked_at": previous[0].isoformat(),
                        "decision_eligibility_asserted": False,
                    }
                )
                continue
            token = instruments[symbol]
            schedules = schedules_by_symbol[symbol]
            verified: dict[str, dict[str, Any]] = {}
            family_status: dict[str, dict[str, str]] = {}
            for family in medallion_decision_context.MEMBER_KEYS:
                row = schedules[family]
                build_value = row[0] if row is not None else None
                state_value = row[1] if row is not None else None
                build_id = str(build_value) if build_value else ""
                state = str(state_value) if state_value is not None else "MISSING"
                accepted = {"PUBLISHED"} if family == "option_chain" else _SUCCESS_GOLD_STATES
                if not build_id or state not in accepted:
                    family_status[family] = {
                        "status": "MISSING",
                        "reason": f"SCHEDULE_{state}",
                    }
                    continue
                try:
                    member = medallion_decision_context.verify_member(
                        conn,
                        family=family,
                        build_id=build_id,
                        symbol=symbol,
                        instrument_token=token,
                        market_as_of=checked_at,
                        knowledge_cutoff=checked_at,
                    )
                    verified[family] = member
                    family_status[family] = {"status": "VERIFIED", "reason": ""}
                except Exception as exc:
                    family_status[family] = {
                        "status": "INVALID",
                        "reason": f"{type(exc).__name__}:{str(exc)[:240]}",
                    }
            pins = {family: member["build_id"] for family, member in verified.items()}
            complete = set(verified) == set(medallion_decision_context.MEMBER_KEYS)
            status = "COMPLETE" if complete else "INCOMPLETE"
            family_json = orjson.dumps(family_status, option=orjson.OPT_SORT_KEYS).decode("utf-8")
            pins_json = orjson.dumps(pins, option=orjson.OPT_SORT_KEYS).decode("utf-8")
            document = json.dumps(
                {
                    "symbol": symbol,
                    "checked_at": checked_at.astimezone(UTC).isoformat(),
                    "status": status,
                    "families": family_status,
                    "member_pins": pins,
                },
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            )
            coverage_id = sha256_hex(document.encode("utf-8"))
            conn.execute("BEGIN TRANSACTION")
            try:
                conn.execute(
                    """
                    INSERT INTO medallion_audit.gold_coverage_checks
                        (coverage_id,symbol,checked_at,status,family_status_json,
                         member_pins_json,decision_eligibility_asserted)
                    VALUES (?,?,?,?,?,?,FALSE)
                    ON CONFLICT (coverage_id) DO NOTHING
                    """,
                    [coverage_id, symbol, checked_at, status, family_json, pins_json],
                )
                conn.execute(
                    """
                    INSERT INTO medallion_audit.gold_coverage_schedule
                        (symbol,last_checked_at,last_coverage_id,last_status)
                    VALUES (?,?,?,?)
                    ON CONFLICT (symbol) DO UPDATE SET
                        last_checked_at=excluded.last_checked_at,
                        last_coverage_id=excluded.last_coverage_id,
                        last_status=excluded.last_status
                    """,
                    [symbol, checked_at, coverage_id, status],
                )
                conn.execute("COMMIT")
            except BaseException:
                conn.execute("ROLLBACK")
                raise
            outcomes.append(
                {
                    "family": "gold_coverage",
                    "symbol": symbol,
                    "status": status,
                    "coverage_id": coverage_id,
                    "verified_member_families": sorted(verified),
                    "missing_or_invalid_families": sorted(set(medallion_decision_context.MEMBER_KEYS) - set(verified)),
                    "decision_eligibility_asserted": False,
                }
            )
        logger.info(
            "Gold coverage cycle symbols=%d statuses=%s",
            len(symbols),
            _summarize_outcome_statuses(outcomes),
        )
        return outcomes

    def _run_decision_context_outbox_cycle(
        self,
        conn: duckdb.DuckDBPyConnection,
    ) -> list[dict[str, object]]:
        """Reconcile paper_loop receipts, then export pending immutable context events."""
        reconciled = medallion_decision_context_relay.reconcile_receipts(
            conn,
            relay_root=self.decision_context_relay_root,
        )
        exported = medallion_decision_context_relay.publish_pending(
            conn,
            relay_root=self.decision_context_relay_root,
        )
        retention = self.decision_context_relay_retention_settings
        compacted: list[dict[str, object]] = []
        if retention is not None and retention.enabled:
            now_monotonic = time.monotonic()
            due = (
                self._last_decision_context_relay_compaction_at is None
                or now_monotonic - self._last_decision_context_relay_compaction_at >= retention.interval_seconds
            )
            if due:
                # Throttle repeated failures as well as successful sweeps; a
                # restart resets the cadence and retries any recoverable work.
                self._last_decision_context_relay_compaction_at = now_monotonic
                compacted = medallion_decision_context_retention.archive_and_compact(
                    conn,
                    relay_root=self.decision_context_relay_root,
                    hot_retention_days=retention.hot_retention_days,
                    limit=retention.max_events_per_cycle,
                )
        combined = reconciled + exported + compacted
        if combined:
            logger.info(
                "Decision context outbox reconciled=%d exported=%d compacted=%d",
                len(reconciled),
                len(exported),
                len(compacted),
            )
        return [{"family": "decision_context_outbox", **item} for item in combined]

    def _run_native_surface_inputs_once(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
    ) -> list[dict[str, object]]:
        """Acquire this session's governed RBI, native reference and IV30 inputs once."""
        if not self.native_surface_underlyings:
            logger.debug("Native surface underlyings empty; skipping native surface inputs")
            return []
        calendar = self.trading_calendar
        if calendar is None:
            return [
                {
                    "family": "native_surface",
                    "status": "BLOCKED",
                    "reason": "NATIVE_SURFACE_OWNER_GOVERNED_CALENDAR_UNAVAILABLE",
                    "decision_eligibility_asserted": False,
                }
            ]
        captured_at = now or datetime.now(IST)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("NATIVE_SURFACE_ONE_SHOT_CLOCK_MUST_BE_AWARE")
        session_day = captured_at.astimezone(IST).date()
        session = calendar.session_for_date(session_day, include_special=True)
        if session is None or not session.contains(captured_at.astimezone(IST)):
            logger.debug(
                "Skipping native surface inputs outside governed session session_day=%s",
                session_day.isoformat(),
            )
            return []
        silver = self._open_reference_silver(conn)
        outcomes: list[dict[str, object]] = []
        try:
            rbi_outcome = self._run_rbi_reference_data_cycle(conn, silver, now=captured_at)
            outcomes.append(rbi_outcome)
            for underlying in self.native_surface_underlyings:
                try:
                    reference_outcome = self._run_native_surface_reference_cycle(
                        conn,
                        silver,
                        underlying=underlying,
                        session_day=session_day,
                        rbi_outcome=rbi_outcome,
                    )
                except Exception as exc:
                    outcomes.append(
                        {
                            "family": "native_surface_reference",
                            "underlying": underlying,
                            "status": "FAILED",
                            "error_type": type(exc).__name__,
                            "reason": str(exc)[:512],
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue
                outcomes.append(reference_outcome)
                if reference_outcome.get("status") not in {
                    "SESSION_RATE_FROZEN",
                    "SESSION_RATE_REPLAYED",
                } or not isinstance(rbi_outcome.get("assessment_pin"), dict):
                    continue
                try:
                    surface_outcome = self._run_native_surface_recording_cycle(
                        conn,
                        silver,
                        underlying=underlying,
                        session_day=session_day,
                        rbi_outcome=rbi_outcome,
                        quack_publisher=None,
                    )
                    outcomes.append(surface_outcome)
                except Exception as exc:
                    outcomes.append(
                        {
                            "family": "native_surface_recording",
                            "underlying": underlying,
                            "status": "FAILED",
                            "error_type": type(exc).__name__,
                            "reason": str(exc)[:512],
                            "decision_eligibility_asserted": False,
                        }
                    )
        finally:
            if silver is not conn:
                silver.close()
        return outcomes

    def import_native_option_chain_handoff(self, manifest_path: Path) -> dict[str, object]:
        """Import immutable native option-chain artifacts under the exclusive Medallion owner lock."""
        from nse_quant.data_platform.native_option_chain_handoff import (
            import_native_option_chain_handoff,
        )

        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                return import_native_option_chain_handoff(
                    conn,
                    manifest_path=manifest_path,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                )
            finally:
                conn.close()

    def run_once(self) -> list[dict[str, object]]:
        """Run one bounded owner pass, isolating family failures and always reconciling outputs."""
        pass_started = time.perf_counter()
        with self._owner_lock():
            conn, store, ledger = self._open_store()
            outcomes: list[dict[str, object]] = []
            stage_timings: dict[str, dict[str, object]] = {}

            def emit_stage_timing(stage: str, stage_outcomes: list[dict[str, object]]) -> None:
                timing = stage_timings.get(stage, {})
                elapsed_seconds = float(cast(float, timing.get("elapsed_seconds", 0.0)))
                _emit_consumer_event(
                    "OWNER_ONCE_STAGE_TIMING",
                    stage=stage,
                    status=timing.get("status", "UNKNOWN"),
                    elapsed_seconds=elapsed_seconds,
                    duration_ms=round(elapsed_seconds * 1000, 2),
                    outcome_count=len(stage_outcomes),
                    status_counts=_summarize_outcome_statuses(stage_outcomes),
                )

            def run_cycle(label: str, operation: Callable[[], Any]) -> bool:
                stage_outcomes: list[dict[str, object]] = []
                try:
                    result = self._run_timed_owner_stage(label, operation, stage_timings)
                    if isinstance(result, list):
                        stage_outcomes.extend(result)
                    elif isinstance(result, dict):
                        stage_outcomes.append(result)
                    outcomes.extend(stage_outcomes)
                    emit_stage_timing(label, stage_outcomes)
                    return True
                except Exception as exc:
                    failure_outcome: dict[str, object] = {
                        "family": label,
                        "status": f"{label.upper()}_FAILED",
                        "error_type": type(exc).__name__,
                        "reason": str(exc)[:512],
                        "decision_eligibility_asserted": False,
                    }
                    stage_outcomes.append(failure_outcome)
                    outcomes.extend(stage_outcomes)
                    emit_stage_timing(label, stage_outcomes)
                    return False

            try:
                manifests = ManifestStore(self.manifest_root)
                # Capture segment commits are deliberately recoverable at the
                # session boundary. Propagate ingestion failures to the caller
                # so operators and tests can distinguish an interrupted
                # partial commit from a completed owner pass; later Gold
                # stages must not run against a partially ingested session.
                try:
                    capture_outcomes = self._run_timed_owner_stage(
                        "capture_ingestion",
                        lambda: self._consume_ready_sessions(conn, store, ledger, manifests),
                        stage_timings,
                    )
                except Exception:
                    emit_stage_timing("capture_ingestion", [])
                    raise
                outcomes.extend(capture_outcomes)
                emit_stage_timing("capture_ingestion", capture_outcomes)

                registry_stage_outcomes: list[dict[str, object]] = []
                try:
                    registry_outcome = self._run_timed_owner_stage(
                        "instrument_registry",
                        lambda: self._refresh_instrument_processing_registry(conn),
                        stage_timings,
                    )
                    registry_status = registry_outcome.get("status")
                    self._instrument_registry_initialized = registry_status != "BLOCKED"
                    # A missing governed calendar is an expected fail-closed
                    # state, not a capture-consumer outcome. The registry
                    # refresh still runs so stale active scope is deactivated,
                    # but unrelated callers retain their historical outcome
                    # contract (e.g. EMPTY_SESSION and no-op/restart passes).
                    if registry_status != "BLOCKED":
                        registry_stage_outcomes.append(registry_outcome)
                        outcomes.extend(registry_stage_outcomes)
                except Exception as exc:
                    self._instrument_registry_initialized = False
                    registry_stage_outcomes.append(
                        {
                            "family": "instrument_registry",
                            "status": "INSTRUMENT_REGISTRY_FAILED",
                            "error_type": type(exc).__name__,
                            "reason": str(exc)[:512],
                            "decision_eligibility_asserted": False,
                        }
                    )
                    outcomes.extend(registry_stage_outcomes)
                emit_stage_timing("instrument_registry", registry_stage_outcomes)

                run_cycle("india_vix_history", lambda: self._run_india_vix_history_import_cycle(conn))
                run_cycle("analytics_warmup", lambda: self._run_warmup_cycle(conn))
                run_cycle("spot_features", lambda: self._run_spot_features_gold_cycle(conn))
                run_cycle("multi_timeframe", lambda: self._run_multi_timeframe_gold_cycle(conn))
                run_cycle("har_rv", lambda: self._run_har_rv_gold_cycle(conn))
                run_cycle(
                    "native_surface_inputs",
                    lambda: self._run_native_surface_inputs_once(conn),
                )
                run_cycle("institutional_regime", lambda: self._run_institutional_regime_gold_cycle(conn))
                run_cycle("vrp", lambda: self._run_vrp_gold_cycle(conn))
                run_cycle("decision_context", lambda: self._run_decision_context_cycle(conn))
                run_cycle("gold_coverage", lambda: self._run_gold_coverage_cycle(conn))
                run_cycle("decision_context_outbox", lambda: self._run_decision_context_outbox_cycle(conn))

                total_elapsed = round(time.perf_counter() - pass_started, 6)
                _emit_consumer_event(
                    "OWNER_ONCE_COMPLETED",
                    total_elapsed_seconds=total_elapsed,
                    total_duration_ms=round(total_elapsed * 1000, 2),
                    total_outcomes=len(outcomes),
                    status_counts=_summarize_outcome_statuses(outcomes),
                    stage_timings=stage_timings,
                )
                return outcomes
            finally:
                conn.close()

    def _run_timed_owner_stage(
        self,
        name: str,
        operation: Callable[[], Any],
        timings: dict[str, dict[str, object]],
    ) -> Any:
        """Measure an owner stage without changing its result or failure semantics."""
        started = time.perf_counter()
        try:
            result = operation()
        except Exception as exc:
            timings[name] = {
                "elapsed_seconds": round(time.perf_counter() - started, 6),
                "status": "ERROR",
                "error_type": type(exc).__name__,
            }
            raise
        timings[name] = {
            "elapsed_seconds": round(time.perf_counter() - started, 6),
            "status": "COMPLETED",
        }
        return result

    def run_forever(self) -> None:
        """Hold both governed stores under the exclusive owner process lock."""
        with self._owner_lock():
            conn, store, ledger = self._open_store()
            silver: duckdb.DuckDBPyConnection | None = None
            quack_publisher: NativeSurfaceSnapshotPublisher | None = None
            try:
                quack_settings = self.native_surface_quack_settings
                if quack_settings is not None and quack_settings.enabled:
                    token = quack_settings.token
                    if not token:
                        raise RuntimeError("NATIVE_SURFACE_QUACK_TOKEN_REQUIRED")
                    quack_publisher = NativeSurfaceSnapshotPublisher(conn)
                    quack_publisher.initialize()
                    serve_native_surface_snapshot(
                        conn,
                        port=quack_settings.port,
                        memory_limit=quack_settings.memory_limit,
                        threads=quack_settings.threads,
                        token=token,
                    )
                silver = self._open_reference_silver(conn)
                self._active_owner_connection = conn
                manifests = ManifestStore(self.manifest_root)
                reported: dict[str, str] = {}
                last_reference_success_day: date | None = None
                next_reference_retry_at = 0.0
                next_native_retry_at = 0.0
                next_surface_retry_at = 0.0
                native_retry_day: date | None = None
                last_surface_snapshot_at: dict[str, str] = {}
                last_reference_outcome: dict[str, object] | None = None
                completed_native_sessions: set[tuple[str, date]] = set()
                while True:
                    cycle_started = time.perf_counter()
                    stage_timings: dict[str, dict[str, object]] = {}
                    try:
                        outcomes = self._run_timed_owner_stage(
                            "capture_ingestion",
                            lambda: self._consume_ready_sessions(conn, store, ledger, manifests),
                            stage_timings,
                        )
                    except Exception as exc:
                        outcomes = [
                            {
                                "family": "capture_ingestion",
                                "status": "CAPTURE_INGESTION_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        ]
                    latest_registry_session = (
                        latest_completed_regular_session_date(self.trading_calendar, datetime.now(UTC))
                        if self.trading_calendar is not None
                        else None
                    )
                    if (
                        not self._instrument_registry_initialized
                        or (
                            latest_registry_session is not None
                            and self._instrument_registry_session_date != latest_registry_session.isoformat()
                        )
                        or any(
                            item.get("status") == "INGESTED"
                            and isinstance(silver_outcome := item.get("silver"), dict)
                            and silver_outcome.get("status") == "NORMALIZED"
                            for item in outcomes
                        )
                    ):
                        try:
                            registry_outcome = self._run_timed_owner_stage(
                                "instrument_registry",
                                lambda: self._refresh_instrument_processing_registry(conn),
                                stage_timings,
                            )
                            outcomes.append(registry_outcome)
                            self._instrument_registry_initialized = registry_outcome.get("status") != "BLOCKED"
                        except Exception as exc:
                            self._instrument_registry_initialized = False
                            outcomes.append(
                                {
                                    "family": "instrument_registry",
                                    "status": "INSTRUMENT_REGISTRY_FAILED",
                                    "error_type": type(exc).__name__,
                                    "reason": str(exc)[:512],
                                    "decision_eligibility_asserted": False,
                                }
                            )
                    vix_outcome = self._run_timed_owner_stage(
                        "india_vix_history",
                        lambda: self._run_india_vix_history_import_cycle(conn),
                        stage_timings,
                    )
                    if vix_outcome is not None and vix_outcome.get("status") != "EXACT_RETRY":
                        outcomes.append(vix_outcome)
                    outcomes.extend(
                        self._run_timed_owner_stage(
                            "analytics_warmup", lambda: self._run_warmup_cycle(conn), stage_timings
                        )
                    )
                    try:
                        outcomes.extend(
                            self._run_timed_owner_stage(
                                "spot_features_gold",
                                lambda: self._run_spot_features_gold_cycle(conn),
                                stage_timings,
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "SPOT_FEATURES_GOLD_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    try:
                        outcomes.extend(
                            self._run_timed_owner_stage(
                                "multi_timeframe_gold",
                                lambda: self._run_multi_timeframe_gold_cycle(conn),
                                stage_timings,
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "MULTI_TIMEFRAME_GOLD_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    try:
                        outcomes.extend(
                            self._run_timed_owner_stage(
                                "har_rv_gold", lambda: self._run_har_rv_gold_cycle(conn), stage_timings
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "HAR_RV_GOLD_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    current_day = datetime.now(IST).date()
                    if native_retry_day != current_day:
                        native_retry_day = current_day
                        next_native_retry_at = 0.0
                        next_surface_retry_at = 0.0
                    if last_reference_success_day != current_day and time.monotonic() >= next_reference_retry_at:
                        reference_outcome = self._run_timed_owner_stage(
                            "rbi_reference",
                            lambda: self._run_rbi_reference_data_cycle(conn, silver),
                            stage_timings,
                        )
                        outcomes.append(reference_outcome)
                        last_reference_outcome = reference_outcome
                        if reference_outcome.get("status") == "NORMALIZED":
                            last_reference_success_day = current_day
                        else:
                            next_reference_retry_at = time.monotonic() + 900.0
                    if (
                        self.native_surface_underlyings
                        and last_reference_success_day == current_day
                        and last_reference_outcome is not None
                        and time.monotonic() >= next_native_retry_at
                    ):
                        calendar = self.trading_calendar
                        if calendar is None:
                            raise RuntimeError("NATIVE_SURFACE_OWNER_GOVERNED_CALENDAR_UNAVAILABLE")
                        session = calendar.session_for_date(current_day, include_special=True)
                        now_local = datetime.now(IST)
                        if session is not None and session.contains(now_local):
                            for underlying in self.native_surface_underlyings:
                                identity = (underlying, current_day)
                                if identity in completed_native_sessions:
                                    continue
                                try:
                                    native_outcome = self._run_timed_owner_stage(
                                        f"native_surface_reference:{underlying}",
                                        partial(
                                            self._run_native_surface_reference_cycle,
                                            conn,
                                            silver,
                                            underlying=underlying,
                                            session_day=current_day,
                                            rbi_outcome=last_reference_outcome,
                                        ),
                                        stage_timings,
                                    )
                                except Exception as exc:
                                    native_outcome = {
                                        "status": "FAILED",
                                        "underlying": underlying,
                                        "session_id": current_day.isoformat(),
                                        "error_type": type(exc).__name__,
                                        "reason": str(exc)[:512],
                                        "decision_eligibility_asserted": False,
                                    }
                                outcomes.append(native_outcome)
                                if native_outcome.get("status") in {
                                    "SESSION_RATE_FROZEN",
                                    "SESSION_RATE_REPLAYED",
                                }:
                                    completed_native_sessions.add(identity)
                                else:
                                    next_native_retry_at = time.monotonic() + 900.0
                    if (
                        self.native_surface_underlyings
                        and last_reference_success_day == current_day
                        and last_reference_outcome is not None
                        and time.monotonic() >= next_surface_retry_at
                    ):
                        calendar = self.trading_calendar
                        if calendar is None:
                            raise RuntimeError("NATIVE_SURFACE_OWNER_GOVERNED_CALENDAR_UNAVAILABLE")
                        session = calendar.session_for_date(current_day, include_special=True)
                        now_local = datetime.now(IST)
                        if session is not None and session.contains(now_local):
                            for underlying in self.native_surface_underlyings:
                                try:
                                    surface_outcome = self._run_timed_owner_stage(
                                        f"native_surface_recording:{underlying}",
                                        partial(
                                            self._run_native_surface_recording_cycle,
                                            conn,
                                            silver,
                                            underlying=underlying,
                                            session_day=current_day,
                                            rbi_outcome=last_reference_outcome,
                                            last_snapshot_at=last_surface_snapshot_at.get(underlying),
                                            quack_publisher=quack_publisher,
                                        ),
                                        stage_timings,
                                    )
                                except Exception as exc:
                                    surface_outcome = {
                                        "status": "FAILED",
                                        "underlying": underlying,
                                        "session_id": current_day.isoformat(),
                                        "error_type": type(exc).__name__,
                                        "reason": str(exc)[:512],
                                        "decision_eligibility_asserted": False,
                                    }
                                outcomes.append(surface_outcome)
                                if surface_outcome.get("status") == "SURFACE_RECORDED":
                                    gold_outcome = surface_outcome.get("research_gold_black76")
                                    if isinstance(gold_outcome, dict) and gold_outcome.get("status") in {
                                        "PUBLISHED",
                                        "EXACT_RETRY",
                                        "ALREADY_PUBLISHED",
                                        "ALREADY_EXACT_RETRY",
                                        "BLOCKED",
                                        "ALREADY_BLOCKED",
                                    }:
                                        last_surface_snapshot_at[underlying] = str(surface_outcome["snapshot_as_of"])
                            next_surface_retry_at = time.monotonic() + 30.0
                    try:
                        outcomes.extend(
                            self._run_timed_owner_stage(
                                "institutional_regime_gold",
                                lambda: self._run_institutional_regime_gold_cycle(conn),
                                stage_timings,
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "INSTITUTIONAL_REGIME_GOLD_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    try:
                        outcomes.extend(
                            self._run_timed_owner_stage(
                                "vrp_gold", lambda: self._run_vrp_gold_cycle(conn), stage_timings
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "VRP_GOLD_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    try:
                        outcomes.extend(
                            self._run_timed_owner_stage(
                                "decision_context",
                                lambda: self._run_decision_context_cycle(conn),
                                stage_timings,
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "DECISION_CONTEXT_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    try:
                        outcomes.extend(
                            self._run_timed_owner_stage(
                                "gold_coverage", lambda: self._run_gold_coverage_cycle(conn), stage_timings
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "GOLD_COVERAGE_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    try:
                        outcomes.extend(
                            self._run_timed_owner_stage(
                                "decision_context_outbox",
                                lambda: self._run_decision_context_outbox_cycle(conn),
                                stage_timings,
                            )
                        )
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "DECISION_CONTEXT_OUTBOX_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    for outcome in outcomes:
                        outcome_identity = str(
                            outcome.get(
                                "session_id",
                                outcome.get(
                                    "session",
                                    outcome.get("instrument", outcome.get("dataset", "unknown")),
                                ),
                            )
                        )
                        rendered = _orjson_dumps_str(outcome)
                        if reported.get(outcome_identity) != rendered:
                            print(rendered, flush=True)
                            reported[outcome_identity] = rendered
                    cycle_seconds = time.perf_counter() - cycle_started
                    if cycle_seconds >= max(2.0, self.poll_seconds * 2.0):
                        _emit_consumer_event(
                            "OWNER_CYCLE_TIMING",
                            cycle_seconds=round(cycle_seconds, 6),
                            poll_seconds=self.poll_seconds,
                            stage_timings=stage_timings,
                            decision_eligibility_asserted=False,
                        )
                    time.sleep(self.poll_seconds)
            finally:
                if silver is not None and silver is not conn:
                    silver.close()
                conn.close()


def configured_consumer(
    *,
    code_revision: str,
    actor: str,
    poll_seconds: float,
    enable_native_surface: bool = True,
    resource_profile: str = "live",
) -> MedallionCaptureConsumer:
    """Build the owner from canonical settings, optionally without Kite surface dependencies."""
    from nse_quant.core.settings import get_settings

    configured = get_settings()
    settings = configured.medallion
    if resource_profile not in {"live", "historical"}:
        raise ValueError("MEDALLION_RESOURCE_PROFILE_INVALID")
    if resource_profile == "historical":
        duckdb_memory_limit = settings.resources.historical.target_memory_limit
    else:
        duckdb_memory_limit = settings.resources.live.medallion_memory_limit
    historical_source_memory_limit = settings.resources.historical.source_memory_limit
    if not settings.enabled or not settings.bronze.enabled or not settings.silver.enabled:
        raise RuntimeError("Medallion, Bronze, and Silver must be enabled for the store owner")
    trading_calendar = NSETradingCalendar.from_settings(configured.trading_calendar)
    kite_forward_provider = None
    if enable_native_surface and settings.native_surface.enabled:
        from nse_quant.integrations.kite_session import get_cached_kite

        kite = get_cached_kite(settings=configured)
        kite_forward_provider = KiteMatchedFuturesForwardProvider(
            kite,
            max_quote_age=timedelta(seconds=settings.native_surface.max_forward_quote_age_seconds),
        )
    native_quack = configured.native_surface_quack if enable_native_surface else None
    vrp_minimum_by_underlying: dict[str, float] = {}
    for profile in configured.strategies.values():
        if not profile.enabled:
            continue
        minimum = float(profile.vrp_gate.minimum_vrp)
        for symbol in profile.underlyings:
            previous = vrp_minimum_by_underlying.get(symbol)
            if previous is not None and previous != minimum:
                raise ValueError(
                    f"Conflicting enabled strategy VRP minimums for {symbol}; "
                    "one shared VRP Gold policy cannot represent both"
                )
            vrp_minimum_by_underlying[symbol] = minimum
    if (
        native_quack is not None
        and native_quack.enabled
        and configured.quack.enabled
        and native_quack.port == configured.quack.port
    ):
        raise ValueError("Native surface and market-state Quack services require distinct loopback ports")
    active_strategy_ids = [
        strategy_id
        for strategy_id in configured.safety.allowed_strategies
        if strategy_id in configured.strategies and configured.strategies[strategy_id].enabled
    ]
    decision_context_underlyings = tuple(
        sorted(
            {symbol for strategy_id in active_strategy_ids for symbol in configured.strategies[strategy_id].underlyings}
        )
    )
    if settings.evidence_policy.enabled and len(active_strategy_ids) > 1:
        raise ValueError("Evidence policy snapshot requires one active strategy, matching paper-loop selection")
    evidence_policy = None
    if settings.evidence_policy.enabled and active_strategy_ids:
        strategy_id = active_strategy_ids[0]
        evidence_policy = {
            "strategy_id": strategy_id,
            "strategy_config": configured.strategies[strategy_id].model_dump(mode="json"),
            "policy_id": settings.evidence_policy.policy_id,
            "policy_version": settings.evidence_policy.policy_version,
            "family_roles": dict(settings.evidence_policy.family_roles),
        }
    return MedallionCaptureConsumer(
        journal_root=settings.bronze.root_path / "journals",
        medallion_db=settings.root_path / "medallion.duckdb",
        manifest_root=settings.root_path / "manifests" / "capture_ingestion",
        reference_silver_db=settings.root_path / "medallion.duckdb",
        actor=actor,
        code_revision=code_revision,
        poll_seconds=poll_seconds,
        segment_prepare_workers=settings.ingestion.segment_prepare_workers,
        duckdb_memory_limit=duckdb_memory_limit,
        historical_source_memory_limit=historical_source_memory_limit,
        warmup_settings=settings.warmup,
        decision_context_freshness_settings=settings.decision_context_freshness,
        decision_context_relay_retention_settings=settings.decision_context_relay_retention,
        decision_context_evidence_policy=evidence_policy,
        decision_context_underlyings=decision_context_underlyings,
        vrp_minimum_by_underlying=vrp_minimum_by_underlying,
        trading_calendar=trading_calendar,
        native_surface_underlyings=(
            tuple(settings.native_surface.underlyings)
            if enable_native_surface and settings.native_surface.enabled
            else ()
        ),
        kite_forward_provider=kite_forward_provider,
        native_surface_quack_settings=native_quack,
        india_vix_history_path=(
            configured.india_vix_history_csv.expanduser() if configured.india_vix_history_csv is not None else None
        ),
    )


def _is_duckdb_interrupt(exc: BaseException) -> bool:
    return isinstance(exc, duckdb.InterruptException) or "Query interrupted" in str(exc)

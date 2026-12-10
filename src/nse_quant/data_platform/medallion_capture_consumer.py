"""Single-writer continuous consumer for acknowledged Kite capture sessions.

The capture process owns the append-only journal. This process alone opens the
unified Medallion DuckDB for writes and imports only clean, audited, sealed sessions.
"""

from __future__ import annotations

import errno
import hashlib
import json
import math
import os
import time
from collections import deque
from collections.abc import Iterator
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, cast

import duckdb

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
from nse_quant.data_platform.option_stream_gold import (
    initialize_option_chain_gold,
    register_option_chain_gold_contract,
)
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

_CAPTURE_COMMANDS = {
    "capture.kite_raw@1",
    "capture.kite_decoded_ticks@1",
    "capture.kite_source_observations@1",
}
_INGEST_CONFIG_HASH = hashlib.sha256(b"medallion-kite-segment-ingest-v1").hexdigest()
CAPTURED_RV_MAX_SNAPSHOT_BYTES = 16 * 1024 * 1024
CAPTURED_RV_MAX_BATCH_BYTES = 512 * 1024 * 1024


class MedallionOwnerAlreadyRunning(RuntimeError):
    """Another process currently owns the Medallion write lock."""


class MedallionCaptureConsumer:
    """Consume completed capture sessions into one unified Medallion database."""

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
        option_stream_bronze_db: Path | None = None,
        india_vix_history_path: Path | None = None,
        vrp_minimum_by_underlying: dict[str, float] | None = None,
        decision_context_freshness_settings: MedallionDecisionContextFreshnessSettings | None = None,
        decision_context_relay_retention_settings: MedallionDecisionContextRelayRetentionSettings | None = None,
        decision_context_evidence_policy: dict[str, object] | None = None,
        decision_context_underlyings: tuple[str, ...] = (),
        segment_prepare_workers: int = 2,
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
        option_stream_path = option_stream_bronze_db
        if option_stream_path is not None and option_stream_path.is_symlink():
            raise ValueError("Option-stream Bronze path must not be a symlink")
        self.option_stream_bronze_db = option_stream_path.resolve() if option_stream_path is not None else None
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
        self._instrument_registry_initialized = False
        self._instrument_registry_session_date: str | None = None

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
    def _capture_audit_succeeded(session_dir: Path, audit_job_id: str) -> bool:
        audit_path = session_dir / "audit.duckdb"
        if audit_path.is_symlink() or not audit_path.is_file():
            return False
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
            return row is not None and row[0] in _CAPTURE_COMMANDS and row[1] == "SUCCEEDED"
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
        with segment.path.open("rb") as handle:
            raw = handle.read(8_388_609)
        if len(raw) > 8_388_608 or hashlib.sha256(raw).hexdigest() != segment.sha256:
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

    @staticmethod
    def _preserve_acknowledgements(session_dir: Path, manifests: ManifestStore) -> list[dict[str, object]]:
        start = json.loads((session_dir / "session_start.json").read_text(encoding="utf-8"))
        if start.get("acknowledgement_version") != 1:
            return []
        preserved: list[dict[str, object]] = []
        for ack_path in sorted(session_dir.glob("ack-*.json")):
            if ack_path.is_symlink():
                raise CaptureFailure("Symlinked acknowledgement is not accepted")
            raw = ack_path.read_bytes()
            ack = json.loads(raw)
            manifest_path = manifests.put(raw)
            preserved.append(
                {
                    "file": ack_path.name,
                    "manifest_sha256": manifest_path.stem,
                    "ack_sequence": ack["ack_sequence"],
                    "first_record_id": ack["first_record_id"],
                    "last_record_id": ack["last_record_id"],
                    "record_count": ack["record_count"],
                    "segments": ack["segments"],
                    "data_durable_at": ack["data_durable_at"],
                }
            )
        return preserved

    def _committed_segment_receipt(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        session_id: str,
        segment: VerifiedSegment,
    ) -> tuple[str, BronzeReceipt] | None:
        """Return a validated durable receipt for an already committed segment."""
        batch_key = f"kite:{session_id}:{segment.path.name}:{segment.sha256}"
        prefix = f"kite:{session_id}:{segment.path.name}:"
        batches = qualified_bronze_name(conn, "ingest_batches")
        variants = qualified_bronze_name(conn, "event_variants")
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
            f"SELECT artifact_bytes FROM {artifacts} WHERE artifact_hash = ?",
            [input_file_hash],
        ).fetchone()
        if artifact is None or hashlib.sha256(bytes(artifact[0])).hexdigest() != segment.sha256:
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
        segment_bytes = json.dumps(segment_plan, sort_keys=True, separators=(",", ":")).encode()
        expected_scope = "sha256:" + hashlib.sha256(segment_bytes).hexdigest()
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
    ) -> dict[str, object]:
        final = json.loads((session_dir / "session_final.json").read_text(encoding="utf-8"))
        start = json.loads((session_dir / "session_start.json").read_text(encoding="utf-8"))
        session_id = final["capture_session_id"]
        session_source = start.get("source", "kite_websocket")
        session_origin = start.get("origin_kind", "live_provider")
        acknowledgement_refs = self._preserve_acknowledgements(session_dir, manifests)
        plan = {
            "command": "medallion.ingest_kite_session@1",
            "session_id": session_id,
            "acknowledgements": acknowledgement_refs,
            "segments": [{"file": item.path.name, "sha256": item.sha256, "records": item.records} for item in segments],
            "target_db": str(self.medallion_db),
            "actor": self.actor,
            "code_revision": self.code_revision,
        }
        plan_bytes = json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()
        plan_hash = hashlib.sha256(plan_bytes).hexdigest()
        manifests.put(plan_bytes)
        parent = ledger.plan_job(
            command_name="medallion.ingest_kite_session@1",
            actor_id=self.actor,
            scope_ref="sha256:" + plan_hash,
            code_revision=self.code_revision,
            config_hash=_INGEST_CONFIG_HASH,
        )
        print(
            json.dumps(
                {
                    "event": "CAPTURE_SESSION_INGESTION_STARTED",
                    "timestamp": datetime.now(UTC).isoformat(),
                    "session_id": session_id,
                    "source": session_source,
                    "segment_count": len(segments),
                    "record_count": sum(item.records for item in segments),
                },
                sort_keys=True,
            ),
            flush=True,
        )
        receipts: list[dict[str, object]] = []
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
            first_sequences: list[int] = []
            sequence = 1
            for item in segments:
                first_sequences.append(sequence)
                sequence += item.records
            with ThreadPoolExecutor(
                max_workers=self.segment_prepare_workers,
                thread_name_prefix="medallion-segment-prepare",
            ) as executor:
                while next_segment < len(segments) or pending:
                    while next_segment < len(segments) and len(pending) < self.segment_prepare_workers:
                        segment = segments[next_segment]
                        committed = self._committed_segment_receipt(
                            conn,
                            session_id=session_id,
                            segment=segment,
                        )
                        if committed is not None:
                            pending.append((segment, None, committed))
                        else:
                            prepare_future = executor.submit(
                                self._prepare_segment_events,
                                segment,
                                session_id=session_id,
                                first_sequence=first_sequences[next_segment],
                                expected_source=session_source,
                                expected_origin=session_origin,
                            )
                            pending.append((segment, prepare_future, None))
                        next_segment += 1
                    segment, prepared_future, committed = pending.popleft()
                    segment_plan = {
                        "session_id": session_id,
                        "segment": segment.path.name,
                        "sha256": segment.sha256,
                    }
                    segment_bytes = json.dumps(segment_plan, sort_keys=True, separators=(",", ":")).encode()
                    manifests.put(segment_bytes)
                    if committed is not None:
                        child, receipt = committed
                        print(
                            json.dumps(
                                {
                                    "event": "CAPTURE_SEGMENT_RECEIPT_REUSED",
                                    "timestamp": datetime.now(UTC).isoformat(),
                                    "session_id": session_id,
                                    "segment": segment.path.name,
                                    "inserted": receipt.inserted_variants,
                                    "exact_retries": receipt.exact_retries,
                                    "conflicts": receipt.conflict_variants,
                                },
                                sort_keys=True,
                            ),
                            flush=True,
                        )
                    else:
                        if prepared_future is None:
                            raise RuntimeError("Capture segment preparation future is missing")
                        raw, events = prepared_future.result()
                        child = ledger.plan_job(
                            command_name="medallion.ingest_kite_segment@1",
                            actor_id=self.actor,
                            scope_ref="sha256:" + hashlib.sha256(segment_bytes).hexdigest(),
                            code_revision=self.code_revision,
                            parent_job_id=parent,
                            config_hash=_INGEST_CONFIG_HASH,
                        )
                        with ledger.execution(child):
                            batch_key = f"kite:{session_id}:{segment.path.name}:{segment.sha256}"
                            segment_started = time.monotonic()
                            print(
                                json.dumps(
                                    {
                                        "event": "CAPTURE_SEGMENT_INGESTION_STARTED",
                                        "timestamp": datetime.now(UTC).isoformat(),
                                        "session_id": session_id,
                                        "segment": segment.path.name,
                                        "records": len(events),
                                        "payload_bytes": len(raw),
                                    },
                                    sort_keys=True,
                                ),
                                flush=True,
                            )
                            receipt = store.append_batch(
                                events,
                                batch_key=batch_key,
                                input_artifact=raw,
                                job_id=child,
                            )
                            print(
                                json.dumps(
                                    {
                                        "event": "CAPTURE_SEGMENT_INGESTED",
                                        "timestamp": datetime.now(UTC).isoformat(),
                                        "session_id": session_id,
                                        "segment": segment.path.name,
                                        "inserted": receipt.inserted_variants,
                                        "exact_retries": receipt.exact_retries,
                                        "conflicts": receipt.conflict_variants,
                                        "elapsed_seconds": round(time.monotonic() - segment_started, 3),
                                    },
                                    sort_keys=True,
                                ),
                                flush=True,
                            )
                    session_item: dict[str, object] = {
                        "child_job_id": child,
                        "segment": segment.path.name,
                        "receipt": asdict(receipt),
                    }
                    receipts.append(session_item)
                    manifests.put(json.dumps(session_item, sort_keys=True, separators=(",", ":")).encode())
            table = qualified_bronze_name(conn, "event_variants")
            conflicts = conn.execute(
                f"SELECT count(*) FROM (SELECT capture_event_id FROM {table} "
                "WHERE source = ? AND capture_session_id = ? "
                "GROUP BY capture_event_id HAVING count(*) > 1)",
                [session_source, session_id],
            ).fetchone()
            if conflicts is None:
                raise RuntimeError("Capture conflict reconciliation returned no result")
            status = "COMMITTED_WITH_CONFLICTS" if conflicts[0] else "INGESTED"
            silver_result: dict[str, object] | None = None
            if conflicts[0] == 0 and session_source == "kite_websocket":
                silver_result = normalize_kite_session(
                    conn,
                    capture_session_id=session_id,
                    parent_job_id=parent,
                    actor_id=self.actor,
                    code_revision=self.code_revision,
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
                "record_count": sum(item.records for item in segments),
                "conflicting_capture_id_count": conflicts[0],
                "receipts": receipts,
                "silver": silver_result,
            }
            manifests.put(json.dumps(result, sort_keys=True, separators=(",", ":")).encode())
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
                    sum(item.records for item in segments),
                    datetime.now(UTC),
                ],
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise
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

    def _consume_ready_sessions(
        self,
        conn: duckdb.DuckDBPyConnection,
        store: BronzeEventStore,
        ledger: AuditLedger,
        manifests: ManifestStore,
    ) -> list[dict[str, object]]:
        outcomes: list[dict[str, object]] = []
        if not self.journal_root.exists():
            return outcomes
        if self.journal_root.is_symlink():
            raise CaptureFailure("Capture journal root must not be a symlink")
        for session_dir in sorted(self.journal_root.iterdir()):
            if session_dir.is_symlink() or not session_dir.is_dir():
                continue
            final_path = session_dir / "session_final.json"
            if final_path.is_symlink() or not final_path.is_file():
                # Active/incomplete sessions are intentionally left untouched.
                continue
            try:
                final = json.loads(final_path.read_text(encoding="utf-8"))
                if final.get("status") != "CLOSED":
                    outcomes.append(
                        {"status": "NOT_INGESTED", "session": session_dir.name, "reason": "SESSION_NOT_CLOSED"}
                    )
                    continue
                session_id = final.get("capture_session_id")
                if not isinstance(session_id, str) or not session_id.strip():
                    raise CaptureFailure("Capture session identity is missing")
                if session_dir.name != session_id:
                    raise CaptureFailure("Capture session directory identity mismatch")
                if session_id in self._completed_session_ids:
                    continue
                if self._session_receipt_exists(conn, session_id):
                    receipt_row = conn.execute(
                        """
                        SELECT ingestion_job_id
                        FROM medallion_audit.capture_session_receipts
                        WHERE capture_session_id=?
                        """,
                        [session_id],
                    ).fetchone()
                    if receipt_row is None or not isinstance(receipt_row[0], str):
                        raise CaptureFailure("Capture session receipt parent job is missing")
                    if medallion_native_option_chain_silver.native_option_chain_session_normalized(
                        conn,
                        capture_session_id=session_id,
                        parent_job_id=receipt_row[0],
                    ):
                        self._completed_session_ids.add(session_id)
                        continue
                    native_silver = self._normalize_native_option_chain_silver(
                        conn,
                        capture_session_id=session_id,
                        parent_job_id=receipt_row[0],
                    )
                    replay_status = (
                        "SILVER_REPLAYED" if native_silver.get("status") != "FAILED" else "SILVER_RETRY_PENDING"
                    )
                    outcomes.append(
                        {
                            "status": replay_status,
                            "session_id": session_id,
                            "native_option_chain_silver": native_silver,
                            "decision_eligibility_asserted": False,
                        }
                    )
                    if native_silver.get("status") != "FAILED":
                        self._completed_session_ids.add(session_id)
                    continue
                segments = verify_sealed_session(
                    session_dir,
                    trusted_segment_receipt=lambda segment, session_id=session_id: self._committed_segment_receipt(
                        conn,
                        session_id=session_id,
                        segment=segment,
                    )
                    is not None,
                    acknowledgement_manifest_root=manifests.root,
                )
                if not segments:
                    outcomes.append({"status": "EMPTY_SESSION", "session": session_dir.name})
                    continue
                audit_job_id = final.get("audit_job_id")
                if not isinstance(audit_job_id, str) or not self._capture_audit_succeeded(session_dir, audit_job_id):
                    outcomes.append(
                        {"status": "NOT_INGESTED", "session": session_dir.name, "reason": "CAPTURE_AUDIT_NOT_SUCCEEDED"}
                    )
                    continue
            except (CaptureFailure, OSError, ValueError, KeyError, TypeError, AttributeError) as exc:
                outcomes.append(
                    {
                        "status": "REJECTED",
                        "session": session_dir.name,
                        "reason": type(exc).__name__,
                    }
                )
                continue
            try:
                outcome = self._ingest_session(conn, store, ledger, manifests, session_dir, segments)
            except Exception as exc:
                # A failed session may have committed earlier segment batches.
                # Keep its deterministic batch identities for replay, but do
                # not let one large/backlogged session starve later sessions.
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
        return {"family": "instrument_processing_registry", **result}

    def _run_warmup_cycle(self, conn: duckdb.DuckDBPyConnection) -> list[dict[str, object]]:
        """Run bounded, due instrument warmups inside the existing owner connection."""
        if self.warmup_settings is None:
            return []
        warmup = cast(MedallionWarmupSettings, self.warmup_settings)
        if not warmup.enabled:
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
        outcomes: list[dict[str, object]] = []
        for instrument in due:
            instrument_outcome: dict[str, object] = {
                "status": "WARMUP_EVALUATED",
                "instrument": instrument.symbol,
                "decision_eligible": False,
                "families": {},
            }
            try:
                rv_policies = [item for item in policies if item.analytics_family == "realized_volatility"]
                mtf_policies = [item for item in policies if item.analytics_family == "multi_timeframe_trend"]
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
                    timeframe_policies = {
                        configured.timeframe: policy
                        for configured, policy in zip(policy_settings, policies, strict=True)
                        if policy.analytics_family == "multi_timeframe_trend"
                    }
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
            except Exception as exc:
                print(f"{type(exc).__name__}:{str(exc)[:240]}")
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
        return outcomes

    def _open_store(self) -> tuple[duckdb.DuckDBPyConnection, BronzeEventStore, AuditLedger]:
        self.medallion_db.parent.mkdir(parents=True, exist_ok=True)
        conn = duckdb.connect(str(self.medallion_db))
        try:
            store = BronzeEventStore(conn)
            store.initialize()
            store.verify_target()
            ledger = AuditLedger(conn)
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
            # Option-stream Silver and feature Gold are now initialized in the
            # same database owned by this process. Source Bronze remains a
            # separate append-only input and is read-only during each batch.
            from nse_quant.data_platform.option_stream_silver import ensure_silver

            ensure_silver(conn)
            initialize_option_chain_gold(conn)
            register_option_chain_gold_contract(conn)
            existing_option_revisions = [
                str(row[0])
                for row in conn.execute(
                    """
                    SELECT silver_revision_id
                    FROM gold.option_chain_feature_sets
                    ORDER BY recorded_at DESC, feature_revision_id DESC
                    LIMIT 5000
                    """
                ).fetchall()
            ]
            self._record_option_chain_feature_schedule(
                conn,
                silver_revision_ids=existing_option_revisions,
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS medallion_audit.option_stream_bronze_migrations (
                    source_capture_event_id VARCHAR NOT NULL,
                    source_envelope_hash VARCHAR NOT NULL,
                    source_batch_key VARCHAR NOT NULL,
                    source_batch_fingerprint VARCHAR NOT NULL,
                    source_first_job_id VARCHAR NOT NULL,
                    source_recorded_at TIMESTAMPTZ NOT NULL,
                    source_ingest_sequence BIGINT,
                    source_batch_committed_at TIMESTAMPTZ,
                    target_batch_key VARCHAR NOT NULL,
                    target_batch_fingerprint VARCHAR NOT NULL,
                    target_first_job_id VARCHAR NOT NULL,
                    migration_job_id VARCHAR NOT NULL,
                    status VARCHAR NOT NULL,
                    migrated_at TIMESTAMPTZ NOT NULL,
                    PRIMARY KEY (source_capture_event_id, source_envelope_hash)
                )
                """
            )
            conn.execute(
                "ALTER TABLE medallion_audit.option_stream_bronze_migrations "
                "ADD COLUMN IF NOT EXISTS source_ingest_sequence BIGINT"
            )
            conn.execute(
                "ALTER TABLE medallion_audit.option_stream_bronze_migrations "
                "ADD COLUMN IF NOT EXISTS source_batch_committed_at TIMESTAMPTZ"
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS medallion_audit.option_stream_historical_bronze_migrations (
                    source_capture_event_id VARCHAR NOT NULL,
                    source_envelope_hash VARCHAR NOT NULL,
                    source_batch_key VARCHAR NOT NULL,
                    source_batch_fingerprint VARCHAR NOT NULL,
                    source_first_job_id VARCHAR NOT NULL,
                    source_recorded_at TIMESTAMPTZ NOT NULL,
                    source_ingest_sequence BIGINT,
                    source_batch_committed_at TIMESTAMPTZ,
                    target_batch_key VARCHAR NOT NULL,
                    target_batch_fingerprint VARCHAR NOT NULL,
                    target_first_job_id VARCHAR NOT NULL,
                    migration_job_id VARCHAR NOT NULL,
                    status VARCHAR NOT NULL,
                    migrated_at TIMESTAMPTZ NOT NULL,
                    PRIMARY KEY (source_capture_event_id, source_envelope_hash)
                )
                """
            )
            conn.execute(
                "ALTER TABLE medallion_audit.option_stream_historical_bronze_migrations "
                "ADD COLUMN IF NOT EXISTS source_ingest_sequence BIGINT"
            )
            conn.execute(
                "ALTER TABLE medallion_audit.option_stream_historical_bronze_migrations "
                "ADD COLUMN IF NOT EXISTS source_batch_committed_at TIMESTAMPTZ"
            )
            initialize_analytics_warmup_store(conn)
            rbi_session_freeze_store.initialize(conn)
            rbi_session_freeze_store.verify_all(conn)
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
            self._register_contract(ledger)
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
        rbi_reference_pipeline.initialize_rbi_reference_silver(
            owner_connection, allow_shared_catalog=True
        )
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
        return outcomes

    def _run_india_vix_history_import_cycle(self, conn: duckdb.DuckDBPyConnection) -> dict[str, object] | None:
        """Import the configured immutable historical VIX file through the owner."""
        source = self.india_vix_history_path
        if source is None:
            return None
        if not source.is_file():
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
            return {"family": "india_vix_history", **result}
        except Exception as exc:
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
        warmup = cast(MedallionWarmupSettings, self.warmup_settings)
        if not warmup.enabled:
            return []
        calendar = self.trading_calendar
        if calendar is None:
            raise RuntimeError("MULTI_TIMEFRAME_GOLD_GOVERNED_CALENDAR_UNAVAILABLE")
        captured_at = now or datetime.now(UTC)
        if captured_at.tzinfo is None or captured_at.utcoffset() is None:
            raise ValueError("MULTI_TIMEFRAME_GOLD_OWNER_CLOCK_MUST_BE_AWARE")
        policy_settings = list(warmup.policies)
        timeframes = tuple(
            dict.fromkeys(
                str(item.timeframe) for item in policy_settings if item.analytics_family == "multi_timeframe_trend"
            )
        )
        if not timeframes:
            return []
        interval_seconds = warmup.evaluation_interval_seconds
        max_instruments = warmup.max_instruments_per_cycle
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
        warmup = cast(MedallionWarmupSettings, self.warmup_settings)
        if not warmup.enabled:
            return []
        policies = [
            item
            for item in warmup.policies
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
        interval_seconds = warmup.evaluation_interval_seconds
        max_instruments = warmup.max_instruments_per_cycle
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
        warmup = cast(MedallionWarmupSettings, self.warmup_settings)
        if not warmup.enabled:
            return []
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
            return result
        except Exception as exc:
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
        result = native_surface_reference_owner.acquire_resolve_and_freeze_native_surface_references(
            bronze,
            silver,
            calendar_provider=build_nse_expiry_calendar_provider(session_day),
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

        quote_counts = conn.execute(
            """
            SELECT count(*), count(DISTINCT revision_id),
                   sum(CASE WHEN publication_asserted OR decision_eligibility_asserted THEN 1 ELSE 0 END)
            FROM silver.native_option_quotes
            WHERE capture_event_id=? AND envelope_hash=?
            """,
            [pin["capture_event_id"], pin["envelope_hash"]],
        ).fetchone()
        if (
            quote_counts is None
            or quote_counts[0] != len(snapshot["quotes"])
            or quote_counts[1] != 1
            or (quote_counts[2] or 0) != 0
        ):
            raise ValueError("BLACK76_NATIVE_SILVER_QUOTES_INCOMPLETE_OR_UNSAFE")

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
        if len(quote_rows) != len(snapshot["quotes"]):
            raise ValueError("BLACK76_NATIVE_SILVER_QUOTE_ROWS_MISSING")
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
        observation_id = hashlib.sha256(
            json.dumps(identity, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
        ).hexdigest()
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
        document = json.loads(expected)
        surface_result = document["bundle"]["result"]
        if surface_result.get("decision_eligibility_asserted") is not False:
            raise ValueError("NATIVE_SURFACE_RECORDING_ELIGIBILITY_MUST_REMAIN_FALSE")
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

    def _record_option_chain_feature_schedule(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        silver_revision_ids: list[str],
    ) -> list[dict[str, object]]:
        """Schedule one immutable multi-expiry cohort per underlying/market timestamp."""
        if not silver_revision_ids:
            return []
        conn.execute(
            "ALTER TABLE medallion_audit.option_chain_gold_schedule "
            "ADD COLUMN IF NOT EXISTS source_feature_revision_ids VARCHAR DEFAULT '[]'"
        )
        placeholders = ",".join("?" for _ in silver_revision_ids)
        rows = conn.execute(
            f"""
            SELECT feature_revision_id, feature_context, recorded_at
            FROM gold.option_chain_feature_sets
            WHERE silver_revision_id IN ({placeholders})
            ORDER BY recorded_at, feature_revision_id
            """,
            silver_revision_ids,
        ).fetchall()
        by_symbol: dict[str, list[tuple[str, datetime, datetime, str, str]]] = {}
        for feature_revision_id, raw_context, recorded_at in rows:
            if not isinstance(feature_revision_id, str) or len(feature_revision_id) != 64:
                continue
            try:
                document = json.loads(bytes(raw_context))
                feature = document.get("feature")
                if not isinstance(feature, dict):
                    continue
                symbol = feature.get("underlying")
                event_value = feature.get("ts")
                expiry_value = feature.get("expiry")
                if (
                    not isinstance(symbol, str)
                    or not symbol
                    or symbol != symbol.strip()
                    or symbol != symbol.upper()
                    or not isinstance(event_value, str)
                    or not isinstance(expiry_value, str)
                    or not isinstance(recorded_at, datetime)
                    or recorded_at.tzinfo is None
                ):
                    continue
                event_at = datetime.fromisoformat(event_value)
                if event_at.tzinfo is None or event_at.utcoffset() is None:
                    continue
                expiry = date.fromisoformat(expiry_value).isoformat()
            except (TypeError, ValueError, UnicodeDecodeError, json.JSONDecodeError):
                continue
            quality_status = str(feature.get("quality_status", "MISSING"))
            by_symbol.setdefault(symbol, []).append(
                (
                    feature_revision_id,
                    event_at.astimezone(UTC),
                    recorded_at.astimezone(UTC),
                    expiry,
                    quality_status,
                )
            )

        outcomes: list[dict[str, object]] = []
        for symbol, candidates in sorted(by_symbol.items()):
            newest_market = max(item[1] for item in candidates)
            newest = [item for item in candidates if item[1] == newest_market]
            by_expiry: dict[str, list[tuple[str, datetime, datetime, str, str]]] = {}
            for item in newest:
                by_expiry.setdefault(item[3], []).append(item)
            duplicate_expiries = sorted(
                expiry for expiry, revisions in by_expiry.items() if len({item[0] for item in revisions}) > 1
            )
            recorded_at = max(item[2] for item in newest)
            cohort_id: str | None = None
            cohort_source_ids: set[str] = set()
            if duplicate_expiries:
                status = "AMBIGUOUS"
                error = "MULTIPLE_OPTION_CHAIN_REVISIONS_WITHIN_EXPIRY:" + ",".join(duplicate_expiries)
            else:
                invalid = sorted(
                    (expiry, revisions[0][4]) for expiry, revisions in by_expiry.items() if revisions[0][4] != "VALID"
                )
                if invalid:
                    status = "BLOCKED"
                    error = "OPTION_CHAIN_FEATURE_QUALITY_NOT_VALID:" + ",".join(
                        f"{expiry}:{quality}" for expiry, quality in invalid
                    )
                else:
                    try:
                        cohort = medallion_decision_context.build_option_chain_cohort_member(
                            conn,
                            symbol=symbol,
                            market_as_of=newest_market,
                            knowledge_cutoff=datetime.now(UTC),
                        )
                        cohort_id = str(cohort["build_id"])
                        source_pins = cohort.get("source_pins")
                        if isinstance(source_pins, dict):
                            raw_source_ids = source_pins.get("source_feature_revision_ids")
                            if isinstance(raw_source_ids, list):
                                cohort_source_ids = {value for value in raw_source_ids if isinstance(value, str)}
                        recorded_at = max(recorded_at, cohort["published_at"])
                        status = "PUBLISHED"
                        error = None
                    except Exception as exc:
                        reason = str(exc)
                        if "DUPLICATE_EXPIRY" in reason:
                            status = "AMBIGUOUS"
                            error = "MULTIPLE_OPTION_CHAIN_REVISIONS_WITHIN_EXPIRY"
                        else:
                            status = "BLOCKED"
                            error = f"OPTION_CHAIN_COHORT_REJECTED:{type(exc).__name__}:{reason[:180]}"

            previous = conn.execute(
                """
                SELECT feature_revision_id, market_as_of, source_feature_revision_ids
                FROM medallion_audit.option_chain_gold_schedule
                WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            previous_source_ids: set[str] = set()
            if previous is not None:
                try:
                    previous_source_ids_raw = json.loads(str(previous[2] or "[]"))
                except (TypeError, json.JSONDecodeError):
                    previous_source_ids_raw = []
                if isinstance(previous_source_ids_raw, list):
                    previous_source_ids = {value for value in previous_source_ids_raw if isinstance(value, str)}
            # Failed legacy schedule rows have no cohort identity or source pins.
            # They are retryable state, not a published head that can conflict
            # with a newly verified cohort at the same market timestamp.
            previous_is_unpublished_failure = previous is not None and previous[0] is None and not previous_source_ids
            if previous is not None and previous[1] is not None:
                if previous[1] > newest_market:
                    outcomes.append(
                        {
                            "family": "option_chain",
                            "symbol": symbol,
                            "status": "OLDER_REVISION_IGNORED",
                            "cohort_id": previous[0],
                            "feature_revision_id": previous[0],
                            "decision_eligibility_asserted": False,
                        }
                    )
                    continue
                if (
                    cohort_id is not None
                    and previous[1] == newest_market
                    and previous[0] != cohort_id
                    and not previous_is_unpublished_failure
                ):
                    is_legacy_source_pin = previous[0] in cohort_source_ids
                    is_expiry_cohort_expansion = bool(previous_source_ids) and previous_source_ids < cohort_source_ids
                    if not is_legacy_source_pin and not is_expiry_cohort_expansion:
                        status = "AMBIGUOUS"
                        cohort_id = None
                        error = "OPTION_CHAIN_SCHEDULE_HEAD_CONFLICT"

            conn.execute(
                """
                INSERT INTO medallion_audit.option_chain_gold_schedule
                    (underlying, feature_revision_id, market_as_of, recorded_at,
                     last_status, last_error, source_feature_revision_ids)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (underlying) DO UPDATE SET
                    feature_revision_id=excluded.feature_revision_id,
                    market_as_of=excluded.market_as_of,
                    recorded_at=excluded.recorded_at,
                    last_status=excluded.last_status,
                    last_error=excluded.last_error,
                    source_feature_revision_ids=excluded.source_feature_revision_ids
                """,
                [
                    symbol,
                    cohort_id,
                    newest_market,
                    recorded_at,
                    status,
                    error,
                    json.dumps(sorted(cohort_source_ids), separators=(",", ":")),
                ],
            )
            outcomes.append(
                {
                    "family": "option_chain",
                    "symbol": symbol,
                    "status": status,
                    "cohort_id": cohort_id,
                    "feature_revision_id": cohort_id,
                    "market_as_of": newest_market.isoformat(),
                    "expiry_count": len(by_expiry),
                    "reason": error,
                    "decision_eligibility_asserted": False,
                }
            )
        return outcomes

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
        warmup = cast(MedallionWarmupSettings, self.warmup_settings)
        if not warmup.enabled:
            return []
        instruments = {
            item.symbol: item.instrument_token
            for item in read_active_instruments(conn, symbols=self.decision_context_underlyings)
        }
        # Analytics warmup scope is wider than the six-family decision-context
        # scope. Only enabled strategy underlyings may receive context bundles.
        symbols = sorted(instruments)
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
        success_states = {
            "PUBLISHED",
            "ALREADY_PUBLISHED",
            "EXACT_RETRY",
            "ALREADY_EXACT_RETRY",
        }
        for symbol in symbols:
            token = instruments[symbol]
            pins: dict[str, str] = {}
            reasons: list[str] = []
            spot = conn.execute(
                """
                SELECT last_build_id,last_status FROM medallion_audit.spot_features_gold_schedule
                WHERE symbol=? AND instrument_token=?
                """,
                [symbol, token],
            ).fetchone()
            if spot is not None and spot[0] and spot[1] in success_states:
                pins["spot_features"] = str(spot[0])
            else:
                reasons.append("SPOT_FEATURES_PIN_UNAVAILABLE")
            configured_timeframes = tuple(
                dict.fromkeys(
                    str(item.timeframe) for item in warmup.policies if item.analytics_family == "multi_timeframe_trend"
                )
            )
            timeframe_key = ",".join(configured_timeframes)
            multi_rows = (
                conn.execute(
                    """
                    SELECT last_build_id,last_status
                    FROM medallion_audit.multi_timeframe_gold_schedule
                    WHERE symbol=? AND instrument_token=? AND timeframe_key=?
                    """,
                    [symbol, token, timeframe_key],
                ).fetchall()
                if timeframe_key
                else []
            )
            if len(multi_rows) == 1 and multi_rows[0][0] and multi_rows[0][1] in success_states:
                pins["multi_timeframe"] = str(multi_rows[0][0])
            else:
                reasons.append("MULTI_TIMEFRAME_PIN_MISSING_OR_AMBIGUOUS")
            har = conn.execute(
                """
                SELECT last_build_id,last_status FROM medallion_audit.har_rv_gold_schedule
                WHERE symbol=? AND instrument_token=?
                """,
                [symbol, token],
            ).fetchone()
            if har is not None and har[0] and har[1] in success_states:
                pins["har_rv"] = str(har[0])
            else:
                reasons.append("HAR_RV_PIN_UNAVAILABLE")
            vrp = conn.execute(
                """
                SELECT last_build_id,last_status FROM medallion_audit.vrp_gold_schedule
                WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            if vrp is not None and vrp[0] and vrp[1] in success_states:
                pins["vrp"] = str(vrp[0])
            else:
                reasons.append("VRP_PIN_UNAVAILABLE")
            regime = conn.execute(
                """
                SELECT last_build_id,last_status FROM medallion_audit.institutional_regime_gold_schedule
                WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            if regime is not None and regime[0] and regime[1] in success_states:
                pins["institutional_regime"] = str(regime[0])
            else:
                reasons.append("INSTITUTIONAL_REGIME_PIN_UNAVAILABLE")
            option = conn.execute(
                """
                SELECT feature_revision_id,last_status FROM medallion_audit.option_chain_gold_schedule
                WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            if option is not None and option[0] and option[1] == "PUBLISHED":
                pins["option_chain"] = str(option[0])
            else:
                reasons.append("OPTION_CHAIN_PIN_UNAVAILABLE")
            pin_document = json.dumps(pins, sort_keys=True, separators=(",", ":"))
            previous = conn.execute(
                """
                SELECT last_attempt_at,last_status,member_pins,last_bundle_id
                FROM medallion_audit.decision_context_schedule WHERE symbol=?
                """,
                [symbol],
            ).fetchone()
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
                            prior_payload = json.loads(bytes(prior_bundle[0]))
                        except (TypeError, UnicodeDecodeError, json.JSONDecodeError):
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
                if previous[1] in {"PUBLISHED", "ALREADY_PUBLISHED", "EXACT_RETRY", "ALREADY_EXACT_RETRY"}:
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
                        audit_id = hashlib.sha256(
                            f"{symbol}|{captured_at.isoformat()}|{freshness_assessment['policy_sha256']}|{pin_document}".encode()
                        ).hexdigest()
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
                                json.dumps(freshness_assessment, sort_keys=True).encode(),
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
                audit_id = hashlib.sha256(
                    f"{symbol}|{captured_at.isoformat()}|{freshness_assessment['policy_sha256']}|{pin_document}".encode()
                ).hexdigest()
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
                        json.dumps(freshness_assessment, sort_keys=True).encode(),
                        status,
                        bundle_id,
                    ],
                )
                outcome["freshness"] = freshness_assessment
                outcome["freshness_policy_sha256"] = freshness_assessment["policy_sha256"]
            outcomes.append(outcome)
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
        warmup = cast(MedallionWarmupSettings, self.warmup_settings)
        if not warmup.enabled:
            return []
        instruments = {
            item.symbol: item.instrument_token
            for item in read_active_instruments(conn, symbols=self.decision_context_underlyings)
        }
        symbols = sorted(instruments)
        outcomes: list[dict[str, object]] = []
        success_states = {"PUBLISHED", "ALREADY_PUBLISHED", "EXACT_RETRY", "ALREADY_EXACT_RETRY"}
        for symbol in symbols:
            previous = conn.execute(
                "SELECT last_checked_at,last_coverage_id,last_status "
                "FROM medallion_audit.gold_coverage_schedule WHERE symbol=?",
                [symbol],
            ).fetchone()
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
            timeframes = tuple(
                dict.fromkeys(
                    str(item.timeframe) for item in warmup.policies if item.analytics_family == "multi_timeframe_trend"
                )
            )
            timeframe_key = ",".join(timeframes)
            spot = conn.execute(
                """
                SELECT last_build_id,last_status
                FROM medallion_audit.spot_features_gold_schedule
                WHERE symbol=? AND instrument_token=?
                """,
                [symbol, token],
            ).fetchone()
            multi = (
                conn.execute(
                    """
                    SELECT last_build_id,last_status
                    FROM medallion_audit.multi_timeframe_gold_schedule
                    WHERE symbol=? AND instrument_token=? AND timeframe_key=?
                    """,
                    [symbol, token, timeframe_key],
                ).fetchone()
                if timeframe_key
                else None
            )
            har = conn.execute(
                """
                SELECT last_build_id,last_status
                FROM medallion_audit.har_rv_gold_schedule
                WHERE symbol=? AND instrument_token=?
                """,
                [symbol, token],
            ).fetchone()
            vrp = conn.execute(
                """
                SELECT last_build_id,last_status
                FROM medallion_audit.vrp_gold_schedule WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            regime = conn.execute(
                """
                SELECT last_build_id,last_status
                FROM medallion_audit.institutional_regime_gold_schedule
                WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            option = conn.execute(
                """
                SELECT feature_revision_id,last_status
                FROM medallion_audit.option_chain_gold_schedule
                WHERE underlying=?
                """,
                [symbol],
            ).fetchone()
            schedules = {
                "spot_features": spot,
                "multi_timeframe": multi,
                "har_rv": har,
                "vrp": vrp,
                "institutional_regime": regime,
                "option_chain": option,
            }
            verified: dict[str, dict[str, Any]] = {}
            family_status: dict[str, dict[str, str]] = {}
            for family in medallion_decision_context.MEMBER_KEYS:
                row = schedules[family]
                build_value = row[0] if row is not None else None
                state_value = row[1] if row is not None else None
                build_id = str(build_value) if build_value else ""
                state = str(state_value) if state_value is not None else "MISSING"
                accepted = {"PUBLISHED"} if family == "option_chain" else success_states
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
            family_json = json.dumps(family_status, sort_keys=True, separators=(",", ":"))
            pins_json = json.dumps(pins, sort_keys=True, separators=(",", ":"))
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
            coverage_id = hashlib.sha256(document.encode("utf-8")).hexdigest()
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
        return outcomes

    def _process_live_option_stream_bronze_on_connection(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        bronze_path: Path,
        max_silver_batch: int = 100,
    ) -> dict[str, int]:
        """Migrate exact sidecar events into unified Bronze, then build Silver/Gold."""
        if not 1 <= max_silver_batch <= 500:
            raise ValueError("OPTION_STREAM_OWNER_BATCH_BOUND")
        requested_path = bronze_path.expanduser()
        if requested_path.is_symlink():
            raise ValueError("OPTION_STREAM_BRONZE_PATH_INVALID")
        source_path = requested_path.resolve()
        if source_path == self.medallion_db:
            raise ValueError("OPTION_STREAM_BRONZE_PATH_INVALID")

        try:
            from migration.build_option_stream_silver import (
                build_silver_snapshot,
                live_bronze_snapshot_ids,
                read_bronze_payload,
                revision_id_for,
            )
        except ModuleNotFoundError:
            from scripts.migration.build_option_stream_silver import (
                build_silver_snapshot,
                live_bronze_snapshot_ids,
                read_bronze_payload,
                revision_id_for,
            )

        bronze_migrated = 0
        bronze_skipped = 0
        bronze_conflicted = 0
        silver_built = 0
        silver_skipped = 0
        gold_built = 0
        batch_count = 0
        processed_revision_ids: list[str] = []

        source_candidates: list[tuple[tuple[str, str, str, str, str], bytes, tuple[Any, ...]]] = []
        candidate_count = 0
        if source_path.is_file():
            with duckdb.connect(str(source_path), read_only=True) as source:
                BronzeEventStore(source).verify_target()
                pins_list = live_bronze_snapshot_ids(source)
                candidate_count = len(pins_list)
                for pins in pins_list:
                    source_label, snapshot_id, capture_event_id, envelope_hash, source_fingerprint = pins
                    revision_id = revision_id_for(
                        snapshot_id=snapshot_id,
                        capture_event_id=capture_event_id,
                        envelope_hash=envelope_hash,
                        recording_fingerprint=source_fingerprint,
                    )
                    existing_receipt = conn.execute(
                        """
                        SELECT status, target_batch_key, target_batch_fingerprint,
                               target_first_job_id
                        FROM medallion_audit.option_stream_bronze_migrations
                        WHERE source_capture_event_id=? AND source_envelope_hash=?
                        """,
                        [capture_event_id, envelope_hash],
                    ).fetchone()
                    if existing_receipt is not None:
                        if existing_receipt[0] == "CONFLICTED":
                            bronze_conflicted += 1
                            continue
                        if existing_receipt[0] not in {"MIGRATED", "EXACT_RETRY"}:
                            raise ValueError("OPTION_STREAM_BRONZE_MIGRATION_STATUS_INVALID")
                        target_pin = conn.execute(
                            """
                            SELECT e.payload_hash, e.envelope_hash, e.envelope_json,
                                   e.first_batch_key, e.first_job_id, b.batch_fingerprint
                            FROM bronze.event_variants e
                            JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
                            WHERE e.capture_event_id=? AND e.envelope_hash=?
                            LIMIT 2
                            """,
                            [capture_event_id, envelope_hash],
                        ).fetchall()
                        if (
                            len(target_pin) != 1
                            or target_pin[0][0] != snapshot_id
                            or target_pin[0][1] != envelope_hash
                            or native_snapshot_sha256(target_pin[0][2].encode()) != envelope_hash
                            or target_pin[0][3] != existing_receipt[1]
                            or target_pin[0][4] != existing_receipt[3]
                            or target_pin[0][5] != existing_receipt[2]
                        ):
                            raise ValueError("OPTION_STREAM_UNIFIED_BRONZE_RECEIPT_REPLAY_MISMATCH")
                        silver_exists = (
                            conn.execute(
                                "SELECT 1 FROM silver.option_stream_revisions WHERE revision_id=? LIMIT 1",
                                [revision_id],
                            ).fetchone()
                            is not None
                        )
                        gold_exists = (
                            conn.execute(
                                "SELECT 1 FROM gold.option_chain_feature_sets WHERE silver_revision_id=? LIMIT 1",
                                [revision_id],
                            ).fetchone()
                            is not None
                        )
                        if silver_exists and gold_exists:
                            continue
                    payload = read_bronze_payload(
                        source,
                        source_label=source_label,
                        snapshot_id=snapshot_id,
                        capture_event_id=capture_event_id,
                        envelope_hash=envelope_hash,
                        expected_recording_fingerprint=source_fingerprint,
                    )
                    metadata_rows = source.execute(
                        """
                        SELECT e.source, e.capture_session_id, e.source_record_id,
                               e.received_at, e.exchange_ts, e.payload_format,
                               e.origin_kind, e.envelope_json, e.first_batch_key,
                               e.first_job_id, e.recorded_at, e.ingest_sequence,
                               b.job_id, b.committed_at, b.input_file_hash,
                               b.input_events, b.inserted_variants, b.exact_retries,
                               b.conflict_variants
                        FROM bronze.event_variants e
                        JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
                        WHERE e.capture_event_id=? AND e.envelope_hash=?
                        LIMIT 2
                        """,
                        [capture_event_id, envelope_hash],
                    ).fetchall()
                    if len(metadata_rows) != 1:
                        raise ValueError("OPTION_STREAM_SOURCE_EVENT_METADATA_AMBIGUOUS")
                    metadata = metadata_rows[0]
                    if (
                        metadata[0] != "kite_live_option_stream"
                        or metadata[2] != snapshot_id
                        or metadata[6] != "live_provider"
                        or metadata[8] == ""
                        or metadata[9] != metadata[12]
                        or metadata[14] != snapshot_id
                        or metadata[15:19] != (1, 1, 0, 0)
                    ):
                        raise ValueError("OPTION_STREAM_SOURCE_BRONZE_LINEAGE_INVALID")
                    source_candidates.append((pins, payload, metadata))
                    if len(source_candidates) >= max_silver_batch:
                        break

        target_store = BronzeEventStore(conn)
        target_ledger = AuditLedger(conn)

        for pins, payload, metadata in source_candidates:
            source_label, snapshot_id, capture_event_id, envelope_hash, source_fingerprint = pins
            (
                source_name,
                capture_session_id,
                source_record_id,
                received_at,
                exchange_ts,
                payload_format,
                origin_kind,
                envelope_json,
                source_batch_key,
                source_first_job_id,
                source_recorded_at,
                source_sequence,
                source_batch_job_id,
                source_batch_committed_at,
                source_input_hash,
                source_input_events,
                source_inserted,
                source_retries,
                source_conflicts,
            ) = metadata
            existing_migration = conn.execute(
                """
                SELECT source_batch_key, source_batch_fingerprint, source_first_job_id,
                       target_batch_key, target_batch_fingerprint, target_first_job_id, status
                FROM medallion_audit.option_stream_bronze_migrations
                WHERE source_capture_event_id=? AND source_envelope_hash=?
                """,
                [capture_event_id, envelope_hash],
            ).fetchone()
            migration_scope = native_snapshot_sha256(
                json.dumps(
                    [capture_event_id, envelope_hash, source_batch_key, source_fingerprint],
                    separators=(",", ":"),
                ).encode()
            )
            target_batch_key = native_snapshot_sha256(
                json.dumps(
                    ["option-stream-sidecar-to-unified@1", source_batch_key, capture_event_id, envelope_hash],
                    separators=(",", ":"),
                ).encode()
            )
            event_document = json.loads(envelope_json)
            event = BronzeEvent(
                source=source_name,
                capture_session_id=capture_session_id,
                source_record_id=source_record_id,
                received_at=received_at,
                payload=payload,
                payload_format=payload_format,
                origin_kind=origin_kind,
                exchange_ts=exchange_ts,
                provider_event_id=event_document.get("provider_event_id"),
                instrument_ref=event_document.get("instrument_ref"),
            )
            if (
                event.capture_event_id != capture_event_id
                or event.envelope_hash != envelope_hash
                or event.envelope_json != envelope_json
            ):
                raise ValueError("OPTION_STREAM_SOURCE_EVENT_ENVELOPE_RECONSTRUCTION_FAILED")
            if existing_migration is not None:
                if (
                    existing_migration[0] != source_batch_key
                    or existing_migration[1] != source_fingerprint
                    or existing_migration[2] != source_first_job_id
                    or existing_migration[3] != target_batch_key
                    or existing_migration[4] != source_fingerprint
                    or existing_migration[6] not in {"MIGRATED", "EXACT_RETRY", "CONFLICTED"}
                ):
                    raise ValueError("OPTION_STREAM_BRONZE_MIGRATION_RECEIPT_CONFLICT")
                target_row = conn.execute(
                    """
                    SELECT e.payload, e.envelope_json, e.first_batch_key, e.first_job_id,
                           b.batch_fingerprint
                    FROM bronze.event_variants e
                    JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
                    WHERE e.capture_event_id=? AND e.envelope_hash=?
                    LIMIT 2
                    """,
                    [capture_event_id, envelope_hash],
                ).fetchall()
                if (
                    len(target_row) != 1
                    or bytes(target_row[0][0]) != payload
                    or target_row[0][1] != envelope_json
                    or target_row[0][2] != existing_migration[3]
                    or target_row[0][3] != existing_migration[5]
                    or target_row[0][4] != source_fingerprint
                ):
                    raise ValueError("OPTION_STREAM_UNIFIED_BRONZE_REPLAY_MISMATCH")
                bronze_skipped += 1
            else:
                migration_job_id = target_ledger.plan_job(
                    command_name="medallion.migrate_option_stream_bronze@1",
                    actor_id=self.actor,
                    code_revision=self.code_revision,
                    scope_ref="sha256:" + migration_scope,
                    config_hash=native_snapshot_sha256(
                        json.dumps(
                            [
                                source_batch_key,
                                source_fingerprint,
                                source_first_job_id,
                                source_recorded_at.isoformat(),
                                source_sequence,
                                source_batch_committed_at.isoformat(),
                            ],
                            separators=(",", ":"),
                        ).encode()
                    ),
                )
                with target_ledger.execution(migration_job_id):
                    receipt = target_store.append_batch(
                        (event,),
                        batch_key=target_batch_key,
                        input_artifact=payload,
                        job_id=migration_job_id,
                        max_events=1,
                    )
                    if receipt.conflict_variants:
                        status = "CONFLICTED"
                    elif receipt.inserted_variants == 1:
                        status = "MIGRATED"
                        bronze_migrated += 1
                    else:
                        status = "EXACT_RETRY"
                        bronze_skipped += 1
                    target_event = conn.execute(
                        """
                        SELECT e.first_job_id, b.batch_fingerprint, e.first_batch_key
                        FROM bronze.event_variants e
                        JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
                        WHERE e.capture_event_id=? AND e.envelope_hash=?
                        LIMIT 2
                        """,
                        [capture_event_id, envelope_hash],
                    ).fetchall()
                    if len(target_event) != 1 or target_event[0][1] != source_fingerprint:
                        raise ValueError("OPTION_STREAM_UNIFIED_BRONZE_EVENT_OR_FINGERPRINT_MISMATCH")
                    target_variant_row = conn.execute(
                        "SELECT count(*) FROM bronze.event_variants WHERE capture_event_id=?",
                        [capture_event_id],
                    ).fetchone()
                    if target_variant_row is None:
                        raise RuntimeError("OPTION_STREAM_TARGET_VARIANT_COUNT_UNAVAILABLE")
                    target_variant_count = int(target_variant_row[0])
                    if target_variant_count > 1:
                        status = "CONFLICTED"
                    conn.execute(
                        """
                        INSERT INTO medallion_audit.option_stream_bronze_migrations (
                            source_capture_event_id, source_envelope_hash, source_batch_key,
                            source_batch_fingerprint, source_first_job_id, source_recorded_at,
                            source_ingest_sequence, source_batch_committed_at, target_batch_key,
                            target_batch_fingerprint, target_first_job_id, migration_job_id,
                            status, migrated_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        [
                            capture_event_id,
                            envelope_hash,
                            source_batch_key,
                            source_fingerprint,
                            source_first_job_id,
                            source_recorded_at,
                            source_sequence,
                            source_batch_committed_at,
                            target_event[0][2],
                            target_event[0][1],
                            target_event[0][0],
                            migration_job_id,
                            status,
                            datetime.now(UTC),
                        ],
                    )
                if status == "CONFLICTED":
                    bronze_conflicted += 1
                    continue

            target_variant_row = conn.execute(
                "SELECT count(*) FROM bronze.event_variants WHERE capture_event_id=?",
                [capture_event_id],
            ).fetchone()
            if target_variant_row is None:
                raise RuntimeError("OPTION_STREAM_TARGET_VARIANT_COUNT_UNAVAILABLE")
            if int(target_variant_row[0]) != 1:
                # Preserve conflict variants in Bronze but never normalize an
                # ambiguous source identity into Silver.
                continue
            revision_id = revision_id_for(
                snapshot_id=snapshot_id,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
                recording_fingerprint=source_fingerprint,
            )
            silver_exists = (
                conn.execute(
                    "SELECT 1 FROM silver.option_stream_revisions WHERE revision_id=? LIMIT 1",
                    [revision_id],
                ).fetchone()
                is not None
            )
            gold_exists = (
                conn.execute(
                    "SELECT 1 FROM gold.option_chain_feature_sets WHERE silver_revision_id=? LIMIT 1",
                    [revision_id],
                ).fetchone()
                is not None
            )
            if silver_exists and gold_exists:
                continue
            result = build_silver_snapshot(
                None,
                conn,
                source_label=source_label,
                snapshot_id=snapshot_id,
                capture_event_id=capture_event_id,
                envelope_hash=envelope_hash,
                recording_fingerprint=source_fingerprint,
                actor_id=self.actor,
                code_revision=self.code_revision,
                payload=payload,
            )
            processed_revision_ids.append(str(result["revision_id"]))
            if result["status"] == "SKIPPED":
                silver_skipped += 1
            else:
                silver_built += 1
            batch_count += 1
            if batch_count >= max_silver_batch:
                break

        if processed_revision_ids:
            from nse_quant.data_platform.option_stream_gold import build_option_chain_features

            gold_receipt = build_option_chain_features(
                conn,
                conn,
                actor_id=self.actor,
                code_revision=self.code_revision,
                revision_ids=processed_revision_ids,
            )
            gold_built = int(gold_receipt["built"])
            self._record_option_chain_feature_schedule(
                conn,
                silver_revision_ids=processed_revision_ids,
            )
        return {
            "bronze_candidates": candidate_count,
            "bronze_migrated": bronze_migrated,
            "bronze_skipped": bronze_skipped,
            "bronze_conflicted": bronze_conflicted,
            "silver_batch": batch_count,
            "silver_built": silver_built,
            "silver_skipped": silver_skipped,
            "gold_built": gold_built,
        }

    def _process_historical_option_stream_bronze_on_connection(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        bronze_path: Path,
        underlying: str,
        start_date: date,
        end_date: date,
        max_silver_batch: int = 100,
    ) -> dict[str, int]:
        """Import exact historical-import Bronze events through the unified owner."""
        if not 1 <= max_silver_batch <= 500 or start_date > end_date:
            raise ValueError("OPTION_STREAM_HISTORICAL_MIGRATION_RANGE_OR_BATCH_INVALID")
        if not underlying or underlying != underlying.strip() or underlying != underlying.upper():
            raise ValueError("OPTION_STREAM_HISTORICAL_UNDERLYING_INVALID")
        requested_path = bronze_path.expanduser()
        if requested_path.is_symlink():
            raise ValueError("OPTION_STREAM_HISTORICAL_BRONZE_PATH_INVALID")
        source_path = requested_path.resolve()
        if source_path == self.medallion_db:
            raise ValueError("OPTION_STREAM_HISTORICAL_BRONZE_PATH_INVALID")

        try:
            from migration.build_option_stream_silver import (
                BRONZE_PAYLOAD_FORMAT,
                bronze_snapshot_ids,
                build_silver_snapshot,
                read_bronze_payload,
                revision_id_for,
            )
        except ModuleNotFoundError:
            from scripts.migration.build_option_stream_silver import (
                BRONZE_PAYLOAD_FORMAT,
                bronze_snapshot_ids,
                build_silver_snapshot,
                read_bronze_payload,
                revision_id_for,
            )

        candidate_count = 0
        bronze_migrated = 0
        bronze_skipped = 0
        silver_built = 0
        silver_skipped = 0
        gold_built = 0
        processed_revision_ids: list[str] = []
        if source_path.is_file():
            with duckdb.connect(str(source_path), read_only=True) as source:
                BronzeEventStore(source).verify_target()
                ledger_table_row = source.execute(
                    "SELECT count(*) FROM information_schema.tables "
                    "WHERE table_schema='medallion_audit' AND table_name='option_stream_migration'"
                ).fetchone()
                if ledger_table_row is None or not ledger_table_row[0]:
                    raise ValueError("OPTION_STREAM_HISTORICAL_MIGRATION_LEDGER_MISSING")
                pins_list = bronze_snapshot_ids(
                    source,
                    underlying=underlying,
                    start_date=start_date,
                    end_date=end_date,
                )
                candidate_count = len(pins_list)
                target_store = BronzeEventStore(conn)
                target_ledger = AuditLedger(conn)
                for pins in pins_list:
                    source_label, snapshot_id, capture_event_id, envelope_hash, source_fingerprint = pins
                    payload = read_bronze_payload(
                        source,
                        source_label=source_label,
                        snapshot_id=snapshot_id,
                        capture_event_id=capture_event_id,
                        envelope_hash=envelope_hash,
                        expected_recording_fingerprint=source_fingerprint,
                    )
                    metadata_rows = source.execute(
                        """
                        SELECT e.source, e.capture_session_id, e.source_record_id,
                               e.received_at, e.exchange_ts, e.payload_format,
                               e.origin_kind, e.envelope_json, e.first_batch_key,
                               e.first_job_id, e.recorded_at, e.ingest_sequence, b.job_id,
                               b.batch_fingerprint, b.committed_at, b.input_file_hash,
                               b.input_events, b.inserted_variants, b.exact_retries,
                               b.conflict_variants
                        FROM bronze.event_variants e
                        JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
                        WHERE e.capture_event_id=? AND e.envelope_hash=?
                        LIMIT 2
                        """,
                        [capture_event_id, envelope_hash],
                    ).fetchall()
                    if len(metadata_rows) != 1:
                        raise ValueError("OPTION_STREAM_HISTORICAL_SOURCE_EVENT_AMBIGUOUS")
                    metadata = metadata_rows[0]
                    (
                        source_name,
                        capture_session_id,
                        source_record_id,
                        received_at,
                        exchange_ts,
                        payload_format,
                        origin_kind,
                        envelope_json,
                        source_batch_key,
                        source_first_job_id,
                        source_recorded_at,
                        source_sequence,
                        source_batch_job_id,
                        batch_fingerprint,
                        source_batch_committed_at,
                        input_file_hash,
                        input_events,
                        inserted_variants,
                        exact_retries,
                        conflict_variants,
                    ) = metadata
                    if (
                        source_name != "legacy_option_stream_historical_import"
                        or source_record_id != snapshot_id
                        or capture_session_id != source_label
                        or payload_format != BRONZE_PAYLOAD_FORMAT
                        or origin_kind != "historical_import"
                        or exchange_ts is not None
                        or source_first_job_id != source_batch_job_id
                        or batch_fingerprint != source_fingerprint
                        or input_file_hash != snapshot_id
                        or (input_events, inserted_variants, exact_retries, conflict_variants) != (1, 1, 0, 0)
                    ):
                        raise ValueError("OPTION_STREAM_HISTORICAL_SOURCE_LINEAGE_INVALID")
                    source_label_hash = source_label.partition(":")[2]
                    source_audit = source.execute(
                        """
                        SELECT command_name, scope_ref, config_hash, parent_job_id, code_revision, created_at
                        FROM medallion_audit.jobs WHERE job_id=? LIMIT 2
                        """,
                        [source_first_job_id],
                    ).fetchall()
                    source_history = source.execute(
                        """
                        SELECT event_index, state, recorded_at
                        FROM medallion_audit.job_events WHERE job_id=? ORDER BY event_index
                        """,
                        [source_first_job_id],
                    ).fetchall()
                    expected_config_hash = native_snapshot_sha256(
                        json.dumps(
                            [BRONZE_PAYLOAD_FORMAT, snapshot_id],
                            separators=(",", ":"),
                        ).encode()
                    )
                    migration_ledger = source.execute(
                        """
                        SELECT snapshot_id, bronze_capture_event_id, bronze_envelope_hash,
                               bronze_recording_fingerprint, status, error_code
                        FROM medallion_audit.option_stream_migration
                        WHERE underlying=? AND trading_date=? AND snapshot_ts=? AND source_label=?
                        LIMIT 2
                        """,
                        [
                            underlying,
                            date.fromisoformat(json.loads(payload)["snapshot"]["trading_date"]),
                            received_at,
                            source_label,
                        ],
                    ).fetchall()
                    if (
                        not source_label.startswith("legacy_option_stream_historical_import:")
                        or len(source_label_hash) != 64
                        or any(character not in "0123456789abcdef" for character in source_label_hash)
                        or len(source_audit) != 1
                        or source_audit[0][0] != "migrate.legacy_option_stream_to_bronze@1"
                        or source_audit[0][1] != "sha256:" + source_label_hash
                        or source_audit[0][2] != expected_config_hash
                        or source_audit[0][3] is not None
                        or not isinstance(source_audit[0][4], str)
                        or len(source_audit[0][4]) != 40
                        or any(character not in "0123456789abcdef" for character in source_audit[0][4])
                        or [(row[0], row[1]) for row in source_history]
                        != [(1, "PLANNED"), (2, "RUNNING"), (3, "SUCCEEDED")]
                        or not (
                            source_audit[0][5] <= source_history[0][2] <= source_history[1][2] <= source_history[2][2]
                            and received_at <= source_recorded_at <= source_batch_committed_at <= source_history[2][2]
                            and source_sequence is not None
                            and source_sequence > 0
                        )
                        or len(migration_ledger) != 1
                        or migration_ledger[0]
                        != (
                            snapshot_id,
                            capture_event_id,
                            envelope_hash,
                            source_fingerprint,
                            "SUCCEEDED",
                            None,
                        )
                    ):
                        raise ValueError("OPTION_STREAM_HISTORICAL_SOURCE_AUDIT_INVALID")

                    event_document = json.loads(envelope_json)
                    event = BronzeEvent(
                        source=source_name,
                        capture_session_id=capture_session_id,
                        source_record_id=source_record_id,
                        received_at=received_at,
                        payload=payload,
                        payload_format=payload_format,
                        origin_kind=origin_kind,
                        exchange_ts=exchange_ts,
                        provider_event_id=event_document.get("provider_event_id"),
                        instrument_ref=event_document.get("instrument_ref"),
                    )
                    if (
                        event.capture_event_id != capture_event_id
                        or event.envelope_hash != envelope_hash
                        or event.envelope_json != envelope_json
                    ):
                        raise ValueError("OPTION_STREAM_HISTORICAL_ENVELOPE_RECONSTRUCTION_FAILED")

                    revision_id = revision_id_for(
                        snapshot_id=snapshot_id,
                        capture_event_id=capture_event_id,
                        envelope_hash=envelope_hash,
                        recording_fingerprint=source_fingerprint,
                    )
                    existing = conn.execute(
                        """
                        SELECT source_batch_key, source_batch_fingerprint,
                               source_first_job_id, source_recorded_at,
                               source_ingest_sequence, source_batch_committed_at,
                               target_batch_key, target_batch_fingerprint,
                               target_first_job_id, migration_job_id, status
                        FROM medallion_audit.option_stream_historical_bronze_migrations
                        WHERE source_capture_event_id=? AND source_envelope_hash=?
                        """,
                        [capture_event_id, envelope_hash],
                    ).fetchone()
                    target_batch_key = native_snapshot_sha256(
                        json.dumps(
                            [
                                "option-stream-historical-sidecar-to-unified@1",
                                source_batch_key,
                                capture_event_id,
                                envelope_hash,
                            ],
                            separators=(",", ":"),
                        ).encode()
                    )
                    if existing is None:
                        migration_scope = native_snapshot_sha256(
                            json.dumps(
                                [capture_event_id, envelope_hash, source_batch_key, source_fingerprint],
                                separators=(",", ":"),
                            ).encode()
                        )
                        migration_job_id = target_ledger.plan_job(
                            command_name="medallion.migrate_historical_option_stream_bronze@1",
                            actor_id=self.actor,
                            code_revision=self.code_revision,
                            scope_ref="sha256:" + migration_scope,
                            config_hash=native_snapshot_sha256(
                                json.dumps(
                                    [source_batch_key, source_fingerprint, source_first_job_id],
                                    separators=(",", ":"),
                                ).encode()
                            ),
                        )
                        with target_ledger.execution(migration_job_id):
                            receipt = target_store.append_batch(
                                (event,),
                                batch_key=target_batch_key,
                                input_artifact=payload,
                                job_id=migration_job_id,
                                max_events=1,
                            )
                            target_rows = conn.execute(
                                """
                                SELECT e.first_job_id, e.first_batch_key, b.batch_fingerprint
                                FROM bronze.event_variants e
                                JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
                                WHERE e.capture_event_id=? AND e.envelope_hash=? LIMIT 2
                                """,
                                [capture_event_id, envelope_hash],
                            ).fetchall()
                            if (
                                len(target_rows) != 1
                                or target_rows[0][1] != target_batch_key
                                or target_rows[0][2] != source_fingerprint
                                or receipt.conflict_variants
                            ):
                                raise ValueError("OPTION_STREAM_HISTORICAL_TARGET_BRONZE_MISMATCH")
                            conn.execute(
                                """
                                INSERT INTO medallion_audit.option_stream_historical_bronze_migrations (
                                    source_capture_event_id, source_envelope_hash, source_batch_key,
                                    source_batch_fingerprint, source_first_job_id, source_recorded_at,
                                    source_ingest_sequence, source_batch_committed_at,
                                    target_batch_key, target_batch_fingerprint, target_first_job_id,
                                    migration_job_id, status, migrated_at
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                [
                                    capture_event_id,
                                    envelope_hash,
                                    source_batch_key,
                                    source_fingerprint,
                                    source_first_job_id,
                                    source_recorded_at,
                                    source_sequence,
                                    source_batch_committed_at,
                                    target_rows[0][1],
                                    target_rows[0][2],
                                    target_rows[0][0],
                                    migration_job_id,
                                    "MIGRATED",
                                    datetime.now(UTC),
                                ],
                            )
                        bronze_migrated += 1
                    else:
                        if (
                            existing[0] != source_batch_key
                            or existing[1] != source_fingerprint
                            or existing[2] != source_first_job_id
                            or existing[3] != source_recorded_at
                            or existing[4] != source_sequence
                            or existing[5] != source_batch_committed_at
                            or existing[6] != target_batch_key
                            or existing[7] != source_fingerprint
                            or existing[10] != "MIGRATED"
                        ):
                            raise ValueError("OPTION_STREAM_HISTORICAL_MIGRATION_RECEIPT_CONFLICT")
                        target_rows = conn.execute(
                            """
                            SELECT e.payload, e.envelope_json, e.first_batch_key,
                                   e.first_job_id, b.batch_fingerprint
                            FROM bronze.event_variants e
                            JOIN bronze.ingest_batches b ON b.batch_key=e.first_batch_key
                            WHERE e.capture_event_id=? AND e.envelope_hash=? LIMIT 2
                            """,
                            [capture_event_id, envelope_hash],
                        ).fetchall()
                        if (
                            len(target_rows) != 1
                            or bytes(target_rows[0][0]) != payload
                            or target_rows[0][1] != envelope_json
                            or target_rows[0][2] != existing[6]
                            or target_rows[0][3] != existing[8]
                            or target_rows[0][4] != existing[7]
                        ):
                            raise ValueError("OPTION_STREAM_HISTORICAL_TARGET_REPLAY_MISMATCH")
                        bronze_skipped += 1

                    silver_exists = (
                        conn.execute(
                            "SELECT 1 FROM silver.option_stream_revisions WHERE revision_id=? LIMIT 1",
                            [revision_id],
                        ).fetchone()
                        is not None
                    )
                    gold_exists = (
                        conn.execute(
                            "SELECT 1 FROM gold.option_chain_feature_sets WHERE silver_revision_id=? LIMIT 1",
                            [revision_id],
                        ).fetchone()
                        is not None
                    )
                    if silver_exists and gold_exists:
                        continue
                    result = build_silver_snapshot(
                        None,
                        conn,
                        source_label=source_label,
                        snapshot_id=snapshot_id,
                        capture_event_id=capture_event_id,
                        envelope_hash=envelope_hash,
                        recording_fingerprint=source_fingerprint,
                        actor_id=self.actor,
                        code_revision=self.code_revision,
                        payload=payload,
                    )
                    processed_revision_ids.append(str(result["revision_id"]))
                    if result["status"] == "SKIPPED":
                        silver_skipped += 1
                    else:
                        silver_built += 1
                    if len(processed_revision_ids) >= max_silver_batch:
                        break
        else:
            raise FileNotFoundError("OPTION_STREAM_HISTORICAL_BRONZE_SOURCE_NOT_FOUND")

        if processed_revision_ids:
            from nse_quant.data_platform.option_stream_gold import build_option_chain_features

            gold_receipt = build_option_chain_features(
                conn,
                conn,
                actor_id=self.actor,
                code_revision=self.code_revision,
                revision_ids=processed_revision_ids,
            )
            gold_built = int(gold_receipt["built"])
        return {
            "bronze_candidates": candidate_count,
            "bronze_migrated": bronze_migrated,
            "bronze_skipped": bronze_skipped,
            "silver_batch": len(processed_revision_ids),
            "silver_built": silver_built,
            "silver_skipped": silver_skipped,
            "gold_built": gold_built,
        }

    def import_captured_rv_market_state_batch(
        self,
        *,
        events: tuple[BronzeEvent, ...],
        input_artifact: bytes,
        batch_key: str,
        source_snapshot_count: int,
        captured_measurement_count: int,
        absent_measurement_count: int,
    ) -> dict[str, object]:
        """Import verified immutable market-state snapshots through the exclusive owner."""
        if not events or len(events) != source_snapshot_count:
            raise ValueError("CAPTURED_RV_SOURCE_EVENT_COUNT_MISMATCH")
        if captured_measurement_count + absent_measurement_count != source_snapshot_count:
            raise ValueError("CAPTURED_RV_MEASUREMENT_DISPOSITION_MISMATCH")
        if not input_artifact or len(input_artifact) > 16_777_216:
            raise ValueError("CAPTURED_RV_SOURCE_MANIFEST_BYTE_BOUND")
        if len({event.capture_event_id for event in events}) != len(events):
            raise ValueError("CAPTURED_RV_DUPLICATE_SOURCE_EVENT_ID")
        if any(
            event.source != "market_state_snapshot"
            or event.payload_format != "market-state-snapshot@1"
            or event.origin_kind != "legacy_snapshot"
            for event in events
        ):
            raise ValueError("CAPTURED_RV_SOURCE_EVENT_CONTRACT_MISMATCH")
        if any(len(event.payload) > CAPTURED_RV_MAX_SNAPSHOT_BYTES for event in events):
            raise ValueError("CAPTURED_RV_SNAPSHOT_PAYLOAD_BYTE_BOUND")
        if not batch_key or len(batch_key) > 128:
            raise ValueError("CAPTURED_RV_BATCH_KEY_INVALID")
        expected_batch_key = (
            "captured-rv-market-state-v1-"
            + hashlib.sha256(input_artifact).hexdigest()
        )
        if batch_key != expected_batch_key:
            raise ValueError("CAPTURED_RV_BATCH_KEY_SOURCE_MANIFEST_MISMATCH")
        source_manifest = json.loads(input_artifact)
        source_rows = source_manifest.get("source_files")
        if (
            source_manifest.get("schema_version")
            != "captured-rv-market-state-source-manifest@1"
            or source_manifest.get("snapshot_count") != source_snapshot_count
            or source_manifest.get("measurement_count") != captured_measurement_count
            or source_manifest.get("absent_measurement_count") != absent_measurement_count
            or source_manifest.get("decision_eligibility_asserted") is not False
            or not isinstance(source_rows, list)
            or len(source_rows) != len(events)
        ):
            raise ValueError("CAPTURED_RV_SOURCE_MANIFEST_CONTRACT_MISMATCH")
        source_snapshot_ids = [
            str(item.get("snapshot_id"))
            for item in source_rows
            if isinstance(item, dict)
        ]
        if len(source_snapshot_ids) != len(source_rows) or len(set(source_snapshot_ids)) != len(events):
            raise ValueError("CAPTURED_RV_SOURCE_MANIFEST_IDENTITY_MISMATCH")
        source_statuses = [item.get("measurement_status") for item in source_rows]
        if (
            source_statuses.count("REPLAY_VERIFIED") != captured_measurement_count
            or source_statuses.count("MISSING_CAPTURED_VALUE") != absent_measurement_count
        ):
            raise ValueError("CAPTURED_RV_SOURCE_MANIFEST_MEASUREMENT_COUNTS_MISMATCH")
        source_rows_by_id = {
            str(item["snapshot_id"]): item for item in source_rows
        }
        for event in events:
            item = source_rows_by_id.get(event.source_record_id)
            if (
                item is None
                or item.get("source_sha256") != event.payload_hash
                or item.get("decision_eligibility_asserted") is not False
                or item.get("measurement_name") != "spot.latest_feature.rv_1m_30"
            ):
                raise ValueError("CAPTURED_RV_EVENT_SOURCE_MANIFEST_BINDING_MISMATCH")
            status = item.get("measurement_status")
            value = item.get("measurement_value")
            source_document = json.loads(event.payload)
            if (
                not isinstance(source_document, dict)
                or source_document.get("snapshot_id") != event.source_record_id
                or source_document.get("run_id") != event.capture_session_id
                or source_document.get("source_ts") != item.get("source_ts")
                or source_document.get("published_at") != item.get("published_at")
                or source_document.get("decision_eligibility_asserted") is not False
            ):
                raise ValueError("CAPTURED_RV_EVENT_PAYLOAD_IDENTITY_MISMATCH")
            spot_document = source_document.get("spot") or {}
            feature_document = (
                spot_document.get("latest_feature") or {}
                if isinstance(spot_document, dict)
                else {}
            )
            if not isinstance(feature_document, dict):
                raise ValueError("CAPTURED_RV_EVENT_FEATURE_INVALID")
            payload_rv = feature_document.get("rv_1m_30")
            if status == "REPLAY_VERIFIED":
                if (
                    isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or not math.isfinite(float(value))
                    or float(value) < 0
                    or item.get("methodology_status") != "REPLAY_VERIFIED"
                    or payload_rv is None
                    or not math.isclose(
                        float(value),
                        float(payload_rv),
                        rel_tol=1e-12,
                        abs_tol=1e-14,
                    )
                ):
                    raise ValueError("CAPTURED_RV_MEASUREMENT_VALUE_INVALID")
            elif status == "MISSING_CAPTURED_VALUE":
                if (
                    value is not None
                    or payload_rv is not None
                    or item.get("methodology_status") != "NO_CAPTURED_VALUE"
                ):
                    raise ValueError("CAPTURED_RV_ABSENCE_RECORD_INVALID")
            else:
                raise ValueError("CAPTURED_RV_MEASUREMENT_STATUS_INVALID")

        plan = {
            "command": "migrate.captured_rv_market_state_snapshots@1",
            "batch_key": batch_key,
            "source_snapshot_count": source_snapshot_count,
            "captured_measurement_count": captured_measurement_count,
            "absent_measurement_count": absent_measurement_count,
            "input_artifact_sha256": hashlib.sha256(input_artifact).hexdigest(),
            "target_db": str(self.medallion_db),
            "actor": self.actor,
            "code_revision": self.code_revision,
            "decision_eligibility_asserted": False,
        }
        plan_bytes = json.dumps(plan, sort_keys=True, separators=(",", ":")).encode()
        plan_hash = hashlib.sha256(plan_bytes).hexdigest()

        with self._owner_lock():
            conn, store, ledger = self._open_store()
            try:
                manifests = ManifestStore(self.manifest_root)
                manifests.put(plan_bytes)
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
                variants = store.object_name("event_variants")
                for event in events:
                    existing = conn.execute(
                        f"SELECT envelope_hash FROM {variants} WHERE capture_event_id=?",
                        [event.capture_event_id],
                    ).fetchall()
                    if len(existing) > 1 or (
                        existing and existing[0][0] != event.envelope_hash
                    ):
                        raise ValueError("CAPTURED_RV_EXISTING_SOURCE_EVENT_CONFLICT")
                job = ledger.plan_job(
                    command_name="migrate.captured_rv_market_state_snapshots@1",
                    actor_id=self.actor,
                    scope_ref="sha256:" + plan_hash,
                    code_revision=self.code_revision,
                    config_hash=hashlib.sha256(
                        b"captured-rv-market-state-snapshot-v1;immutable-source;no-decision-eligibility"
                    ).hexdigest(),
                )
                with ledger.execution(job):
                    receipt = store.append_batch(
                        events,
                        batch_key=batch_key,
                        input_artifact=input_artifact,
                        job_id=job,
                        max_events=10_000,
                        max_payload_bytes=CAPTURED_RV_MAX_SNAPSHOT_BYTES,
                        max_batch_payload_bytes=CAPTURED_RV_MAX_BATCH_BYTES,
                    )
                    if receipt.conflict_variants:
                        raise ValueError("CAPTURED_RV_BRONZE_CONFLICT_VARIANTS")
                    if receipt.inserted_variants + receipt.exact_retries != len(events):
                        raise ValueError("CAPTURED_RV_BRONZE_RECEIPT_COUNT_MISMATCH")

                    batch_record = conn.execute(
                        f"SELECT job_id, committed_at FROM {store.object_name('ingest_batches')} "
                        "WHERE batch_key=?",
                        [batch_key],
                    ).fetchone()
                    if batch_record is None:
                        raise ValueError("CAPTURED_RV_BRONZE_BATCH_RECEIPT_MISSING")
                    first_job_id = str(batch_record[0])
                    imported_at = batch_record[1]
                    events_by_snapshot = {
                        event.source_record_id: event for event in events
                    }
                    if len(events_by_snapshot) != len(events):
                        raise ValueError("CAPTURED_RV_DUPLICATE_SNAPSHOT_ID")

                    source_table = "bronze.captured_rv_source_files"
                    measurement_table = "bronze.captured_rv_measurements"
                    conn.execute(
                        f"""
                        CREATE TABLE IF NOT EXISTS {source_table} (
                            relative_path VARCHAR PRIMARY KEY,
                            snapshot_id VARCHAR NOT NULL,
                            file_size_bytes BIGINT NOT NULL,
                            file_mtime_ns BIGINT NOT NULL,
                            source_sha256 VARCHAR NOT NULL,
                            capture_event_id VARCHAR NOT NULL,
                            envelope_hash VARCHAR NOT NULL,
                            first_job_id VARCHAR NOT NULL,
                            imported_at TIMESTAMPTZ NOT NULL
                        )
                        """
                    )
                    conn.execute(
                        f"""
                        CREATE TABLE IF NOT EXISTS {measurement_table} (
                            snapshot_id VARCHAR NOT NULL,
                            capture_event_id VARCHAR NOT NULL,
                            envelope_hash VARCHAR NOT NULL,
                            measurement_name VARCHAR NOT NULL,
                            measurement_value DOUBLE,
                            measurement_status VARCHAR NOT NULL,
                            measurement_ts TIMESTAMPTZ,
                            refreshed_at TIMESTAMPTZ,
                            source_ts TIMESTAMPTZ NOT NULL,
                            published_at TIMESTAMPTZ NOT NULL,
                            run_id VARCHAR NOT NULL,
                            method_id VARCHAR NOT NULL,
                            methodology_status VARCHAR NOT NULL,
                            source_sha256 VARCHAR NOT NULL,
                            first_job_id VARCHAR NOT NULL,
                            decision_eligibility_asserted BOOLEAN NOT NULL
                                CHECK (decision_eligibility_asserted = FALSE),
                            PRIMARY KEY (snapshot_id, measurement_name)
                        )
                        """
                    )
                    expected_source_columns = (
                        "relative_path", "snapshot_id", "file_size_bytes",
                        "file_mtime_ns", "source_sha256", "capture_event_id",
                        "envelope_hash", "first_job_id", "imported_at",
                    )
                    expected_measurement_columns = (
                        "snapshot_id", "capture_event_id", "envelope_hash",
                        "measurement_name", "measurement_value", "measurement_status",
                        "measurement_ts", "refreshed_at", "source_ts", "published_at",
                        "run_id", "method_id", "methodology_status", "source_sha256",
                        "first_job_id", "decision_eligibility_asserted",
                    )
                    if tuple(
                        str(row[0]) for row in conn.execute(
                            f"DESCRIBE {source_table}"
                        ).fetchall()
                    ) != expected_source_columns:
                        raise ValueError("CAPTURED_RV_SOURCE_FILES_SCHEMA_MISMATCH")
                    if tuple(
                        str(row[0]) for row in conn.execute(
                            f"DESCRIBE {measurement_table}"
                        ).fetchall()
                    ) != expected_measurement_columns:
                        raise ValueError("CAPTURED_RV_MEASUREMENTS_SCHEMA_MISMATCH")

                    def optional_clock(value: object) -> datetime | None:
                        if value is None or value == "":
                            return None
                        if not isinstance(value, str):
                            raise ValueError("CAPTURED_RV_OPTIONAL_CLOCK_INVALID")
                        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                        if parsed.tzinfo is None or parsed.utcoffset() is None:
                            raise ValueError("CAPTURED_RV_OPTIONAL_CLOCK_MUST_BE_AWARE")
                        return parsed

                    source_file_values: list[tuple[object, ...]] = []
                    measurement_values: list[tuple[object, ...]] = []
                    for item in source_rows:
                        if not isinstance(item, dict):
                            raise ValueError("CAPTURED_RV_SOURCE_FILE_ROW_INVALID")
                        snapshot_id = item.get("snapshot_id")
                        event = events_by_snapshot.get(str(snapshot_id))
                        if event is None or item.get("source_sha256") != event.payload_hash:
                            raise ValueError("CAPTURED_RV_SOURCE_FILE_EVENT_BINDING_MISMATCH")
                        if item.get("decision_eligibility_asserted") is not False:
                            raise ValueError("CAPTURED_RV_DECISION_ELIGIBILITY_ASSERTED")
                        source_file_values.append(
                            (
                                str(item["relative_path"]),
                                str(snapshot_id),
                                int(item["file_size_bytes"]),
                                int(item["file_mtime_ns"]),
                                str(item["source_sha256"]),
                                event.capture_event_id,
                                event.envelope_hash,
                                first_job_id,
                                imported_at,
                            )
                        )
                        measurement_values.append(
                            (
                                str(snapshot_id),
                                event.capture_event_id,
                                event.envelope_hash,
                                str(item["measurement_name"]),
                                (
                                    float(item["measurement_value"])
                                    if item.get("measurement_value") is not None
                                    else None
                                ),
                                str(item["measurement_status"]),
                                optional_clock(item.get("measurement_ts")),
                                optional_clock(item.get("refreshed_at")),
                                optional_clock(item.get("source_ts")),
                                optional_clock(item.get("published_at")),
                                str(item["run_id"]),
                                str(item["method_id"]),
                                str(item["methodology_status"]),
                                str(item["source_sha256"]),
                                first_job_id,
                                False,
                            )
                        )

                    conn.execute("BEGIN TRANSACTION")
                    try:
                        source_ids = [str(item["snapshot_id"]) for item in source_rows]
                        existing_source_rows = conn.execute(
                            f"SELECT relative_path, snapshot_id, file_size_bytes, file_mtime_ns, "
                            f"source_sha256, capture_event_id, envelope_hash, first_job_id, imported_at "
                            f"FROM {source_table} WHERE snapshot_id IN (SELECT unnest(?))",
                            [source_ids],
                        ).fetchall()
                        existing_sources = {str(row[1]): tuple(row) for row in existing_source_rows}
                        if len(existing_sources) != len(existing_source_rows):
                            raise ValueError("CAPTURED_RV_DUPLICATE_SOURCE_FILE_RECEIPT")
                        for values in source_file_values:
                            previous = existing_sources.get(str(values[1]))
                            if previous is not None and previous != values:
                                raise ValueError("CAPTURED_RV_SOURCE_FILE_RECEIPT_CONFLICT")
                        missing_sources = [
                            values for values in source_file_values
                            if str(values[1]) not in existing_sources
                        ]
                        if missing_sources:
                            conn.executemany(
                                f"INSERT INTO {source_table} VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                missing_sources,
                            )

                        existing_measurement_rows = conn.execute(
                            f"SELECT snapshot_id, capture_event_id, envelope_hash, measurement_name, "
                            f"measurement_value, measurement_status, measurement_ts, refreshed_at, "
                            f"source_ts, published_at, run_id, method_id, methodology_status, "
                            f"source_sha256, first_job_id, decision_eligibility_asserted "
                            f"FROM {measurement_table} WHERE snapshot_id IN (SELECT unnest(?)) "
                            f"AND measurement_name='spot.latest_feature.rv_1m_30'",
                            [source_ids],
                        ).fetchall()
                        existing_measurements = {
                            str(row[0]): tuple(row) for row in existing_measurement_rows
                        }
                        if len(existing_measurements) != len(existing_measurement_rows):
                            raise ValueError("CAPTURED_RV_DUPLICATE_MEASUREMENT_RECEIPT")
                        for values in measurement_values:
                            previous = existing_measurements.get(str(values[0]))
                            if previous is not None and previous != values:
                                raise ValueError("CAPTURED_RV_MEASUREMENT_RECEIPT_CONFLICT")
                        missing_measurements = [
                            values for values in measurement_values
                            if str(values[0]) not in existing_measurements
                        ]
                        if missing_measurements:
                            conn.executemany(
                                f"INSERT INTO {measurement_table} VALUES "
                                "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                                missing_measurements,
                            )
                        source_receipt_count = conn.execute(
                            f"SELECT count(*) FROM {source_table} "
                            "WHERE snapshot_id IN (SELECT unnest(?))",
                            [source_ids],
                        ).fetchone()
                        if (
                            source_receipt_count is None
                            or source_receipt_count[0] != len(source_file_values)
                        ):
                            raise ValueError("CAPTURED_RV_SOURCE_FILE_RECEIPT_COUNT_MISMATCH")
                        measurement_receipt_count = conn.execute(
                            f"SELECT count(*) FROM {measurement_table} "
                            "WHERE snapshot_id IN (SELECT unnest(?)) "
                            "AND measurement_name='spot.latest_feature.rv_1m_30'",
                            [source_ids],
                        ).fetchone()
                        if (
                            measurement_receipt_count is None
                            or measurement_receipt_count[0] != len(measurement_values)
                        ):
                            raise ValueError("CAPTURED_RV_MEASUREMENT_RECEIPT_COUNT_MISMATCH")
                        conn.execute("COMMIT")
                    except BaseException:
                        conn.execute("ROLLBACK")
                        raise
                result: dict[str, object] = {
                    **plan,
                    "job_id": job,
                    "receipt": asdict(receipt),
                    "source_file_rows": len(source_file_values),
                    "measurement_rows": len(measurement_values),
                    "captured_measurement_rows": captured_measurement_count,
                    "absent_measurement_rows": absent_measurement_count,
                    "status": "PASS",
                    "decision_eligibility_asserted": False,
                    "writer_cutover_authorized": False,
                    "sidecar_retirement_authorized": False,
                }
                result["report_sha256"] = hashlib.sha256(
                    json.dumps(result, sort_keys=True, separators=(",", ":")).encode()
                ).hexdigest()
                manifests.put(
                    json.dumps(result, sort_keys=True, separators=(",", ":")).encode()
                )
                return result
            finally:
                conn.close()

    def process_historical_option_stream_bronze(
        self,
        *,
        bronze_path: Path,
        underlying: str,
        start_date: date,
        end_date: date,
        max_silver_batch: int = 100,
    ) -> dict[str, int]:
        """Run one bounded historical Bronze migration under the owner lock."""
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                return self._process_historical_option_stream_bronze_on_connection(
                    conn,
                    bronze_path=bronze_path,
                    underlying=underlying,
                    start_date=start_date,
                    end_date=end_date,
                    max_silver_batch=max_silver_batch,
                )
            finally:
                conn.close()

    def process_live_option_stream_bronze(
        self,
        *,
        bronze_path: Path,
        max_silver_batch: int = 100,
    ) -> dict[str, int]:
        """Run one option-stream Bronze batch under the exclusive Medallion owner lock."""
        with self._owner_lock():
            conn, _store, _ledger = self._open_store()
            try:
                return self._process_live_option_stream_bronze_on_connection(
                    conn,
                    bronze_path=bronze_path,
                    max_silver_batch=max_silver_batch,
                )
            finally:
                conn.close()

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
        return [{"family": "decision_context_outbox", **item} for item in reconciled + exported + compacted]

    def _run_native_surface_inputs_once(
        self,
        conn: duckdb.DuckDBPyConnection,
        *,
        now: datetime | None = None,
    ) -> list[dict[str, object]]:
        """Acquire this session's governed RBI, native reference and IV30 inputs once."""
        if not self.native_surface_underlyings:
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

    def run_once(self) -> list[dict[str, object]]:
        """Run one bounded owner pass, isolating family failures and always reconciling outputs."""
        with self._owner_lock():
            conn, store, ledger = self._open_store()
            outcomes: list[dict[str, object]] = []

            def run_cycle(label: str, operation: Any) -> bool:
                try:
                    result = operation()
                    if isinstance(result, list):
                        outcomes.extend(result)
                    elif isinstance(result, dict):
                        outcomes.append(result)
                    return True
                except Exception as exc:
                    outcomes.append(
                        {
                            "family": label,
                            "status": f"{label.upper()}_FAILED",
                            "error_type": type(exc).__name__,
                            "reason": str(exc)[:512],
                            "decision_eligibility_asserted": False,
                        }
                    )
                    return False

            try:
                manifests = ManifestStore(self.manifest_root)
                # Capture segment commits are deliberately recoverable at the
                # session boundary. Propagate ingestion failures to the caller
                # so operators and tests can distinguish an interrupted
                # partial commit from a completed owner pass; later Gold
                # stages must not run against a partially ingested session.
                outcomes.extend(self._consume_ready_sessions(conn, store, ledger, manifests))
                try:
                    registry_outcome = self._refresh_instrument_processing_registry(conn)
                    registry_status = registry_outcome.get("status")
                    self._instrument_registry_initialized = registry_status != "BLOCKED"
                    # A missing governed calendar is an expected fail-closed
                    # state, not a capture-consumer outcome. The registry
                    # refresh still runs so stale active scope is deactivated,
                    # but unrelated callers retain their historical outcome
                    # contract (e.g. EMPTY_SESSION and no-op/restart passes).
                    if registry_status != "BLOCKED":
                        outcomes.append(registry_outcome)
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
                run_cycle("india_vix_history", lambda: self._run_india_vix_history_import_cycle(conn))
                run_cycle("analytics_warmup", lambda: self._run_warmup_cycle(conn))
                run_cycle("spot_features", lambda: self._run_spot_features_gold_cycle(conn))
                run_cycle("multi_timeframe", lambda: self._run_multi_timeframe_gold_cycle(conn))
                run_cycle("har_rv", lambda: self._run_har_rv_gold_cycle(conn))
                option_stream_bronze_db = self.option_stream_bronze_db

                if option_stream_bronze_db is not None:

                    def process_option_stream() -> dict[str, object] | None:
                        result = self._process_live_option_stream_bronze_on_connection(
                            conn,
                            bronze_path=option_stream_bronze_db,
                        )
                        if (
                            result["bronze_migrated"]
                            or result["bronze_conflicted"]
                            or result["silver_built"]
                            or result["gold_built"]
                        ):
                            return {"status": "OPTION_STREAM_PROCESSED", **result}
                        return None

                    run_cycle("option_stream", process_option_stream)
                run_cycle(
                    "native_surface_inputs",
                    lambda: self._run_native_surface_inputs_once(conn),
                )
                run_cycle("institutional_regime", lambda: self._run_institutional_regime_gold_cycle(conn))
                run_cycle("vrp", lambda: self._run_vrp_gold_cycle(conn))
                run_cycle("decision_context", lambda: self._run_decision_context_cycle(conn))
                run_cycle("gold_coverage", lambda: self._run_gold_coverage_cycle(conn))
                run_cycle("decision_context_outbox", lambda: self._run_decision_context_outbox_cycle(conn))
                return outcomes
            finally:
                conn.close()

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
                    try:
                        outcomes = self._consume_ready_sessions(conn, store, ledger, manifests)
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
                            registry_outcome = self._refresh_instrument_processing_registry(conn)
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
                    vix_outcome = self._run_india_vix_history_import_cycle(conn)
                    if vix_outcome is not None and vix_outcome.get("status") != "EXACT_RETRY":
                        outcomes.append(vix_outcome)
                    outcomes.extend(self._run_warmup_cycle(conn))
                    try:
                        outcomes.extend(self._run_spot_features_gold_cycle(conn))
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
                        outcomes.extend(self._run_multi_timeframe_gold_cycle(conn))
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
                        outcomes.extend(self._run_har_rv_gold_cycle(conn))
                    except Exception as exc:
                        outcomes.append(
                            {
                                "status": "HAR_RV_GOLD_FAILED",
                                "error_type": type(exc).__name__,
                                "reason": str(exc)[:512],
                                "decision_eligibility_asserted": False,
                            }
                        )
                    if self.option_stream_bronze_db is not None:
                        try:
                            option_stream_outcome = self._process_live_option_stream_bronze_on_connection(
                                conn,
                                bronze_path=self.option_stream_bronze_db,
                            )
                            if (
                                option_stream_outcome["bronze_migrated"]
                                or option_stream_outcome["bronze_conflicted"]
                                or option_stream_outcome["silver_built"]
                                or option_stream_outcome["gold_built"]
                            ):
                                outcomes.append({"status": "OPTION_STREAM_PROCESSED", **option_stream_outcome})
                        except Exception as exc:
                            outcomes.append(
                                {
                                    "status": "OPTION_STREAM_FAILED",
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
                        reference_outcome = self._run_rbi_reference_data_cycle(conn, silver)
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
                                    native_outcome = self._run_native_surface_reference_cycle(
                                        conn,
                                        silver,
                                        underlying=underlying,
                                        session_day=current_day,
                                        rbi_outcome=last_reference_outcome,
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
                                    surface_outcome = self._run_native_surface_recording_cycle(
                                        conn,
                                        silver,
                                        underlying=underlying,
                                        session_day=current_day,
                                        rbi_outcome=last_reference_outcome,
                                        last_snapshot_at=last_surface_snapshot_at.get(underlying),
                                        quack_publisher=quack_publisher,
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
                        outcomes.extend(self._run_institutional_regime_gold_cycle(conn))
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
                        outcomes.extend(self._run_vrp_gold_cycle(conn))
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
                        outcomes.extend(self._run_decision_context_cycle(conn))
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
                        outcomes.extend(self._run_gold_coverage_cycle(conn))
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
                        outcomes.extend(self._run_decision_context_outbox_cycle(conn))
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
                        rendered = json.dumps(outcome, sort_keys=True)
                        if reported.get(outcome_identity) != rendered:
                            print(rendered, flush=True)
                            reported[outcome_identity] = rendered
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
) -> MedallionCaptureConsumer:
    """Build the owner from canonical settings, optionally without Kite surface dependencies."""
    from nse_quant.core.settings import get_settings

    configured = get_settings()
    settings = configured.medallion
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
        option_stream_bronze_db=(
            Path(settings.bronze.root_path).expanduser() / "option_stream" / "option_stream_bronze.duckdb"
        ),
        india_vix_history_path=(
            configured.india_vix_history_csv.expanduser()
            if configured.india_vix_history_csv is not None
            else None
        ),
    )

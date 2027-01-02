"""Exercise real captures, owner ingestion, DuckDB, Parquet, and archived bytes in tmp_path only."""

from __future__ import annotations

import shutil
import tarfile
import tempfile
import threading
from datetime import UTC, datetime, timedelta
from io import BytesIO
from pathlib import Path

import duckdb
import pytest

from nse_quant.data_platform import bronze_lifecycle_evidence as evidence
from nse_quant.data_platform import bronze_lifecycle_runs as runs
from nse_quant.data_platform import bronze_parquet_offload as offload
from nse_quant.data_platform import bronze_parquet_reader as reader
from nse_quant.data_platform.audit import AuditLedger, JobState
from nse_quant.data_platform.bronze import BronzeEvent, BronzeEventStore
from nse_quant.data_platform.json_codec import dumps_bytes, dumps_str, loads, sha256_file, sha256_hex
from nse_quant.data_platform.native_kite_capture import RawFrameJournal, RawFrameJournalWorker
from nse_quant.data_platform.native_option_chain_snapshot import VERSION, make_snapshot
from nse_quant.ops.paper_loop_lock import OperationalProcessLock
from scripts.offloads.run_bronze_lifecycle import main
from tests.data_platform.test_medallion_capture_consumer import (
    _capture_historical_candle_session,
    _capture_historical_daily_candle_session,
    _capture_session,
    _consumer,
)

SID = "pilot"


def setup_store(tmp: Path, kind: str = "live") -> Path:
    root = tmp / "medallion"
    journals = root / "bronze/journals"
    journals.mkdir(parents=True)
    if kind == "live":
        _capture_session(journals, SID, records=3, max_segment_records=2)
    elif kind == "day":
        _capture_historical_daily_candle_session(journals, SID)
    else:
        _capture_historical_candle_session(journals, SID)
    outcome = _consumer(tmp, journals).run_once()
    assert any(r.get("status") == "INGESTED" for r in outcome), outcome
    return root


def invoke(root: Path, *args: str) -> int:
    return main(["--db-path", str(root / "medallion.duckdb"), "--minimum-free-gib", "1", *args])


def latest(root: Path) -> Path:
    return max(
        (root / "lifecycle_runs").iterdir(), key=lambda p: loads((p / "run_manifest.json").read_bytes())["started_at"]
    )


def plan_for(root: Path) -> Path:
    assert invoke(root, "--session-id", SID, "--minimum-archive-age-days", "0") == 0
    return latest(root) / "plan.json"


def cleanup(root: Path, plan: Path, *, digest: str = "", accept: bool = True) -> int:
    return invoke(
        root,
        "--mode",
        "cleanup",
        "--approved-plan",
        str(plan),
        "--plan-sha256",
        digest or sha256_file(plan),
        "--minimum-archive-age-days",
        "0",
        "--confirm-unlink",
        *(["--accept-no-independent-backup"] if accept else []),
    )


def physical(root: Path) -> int:
    with duckdb.connect(str(root / "medallion.duckdb"), read_only=True) as c:
        row = c.execute("SELECT count(*) FROM bronze.event_variants").fetchone()
        assert row
        return int(row[0])


@pytest.mark.parametrize("kind", ["live", "1m", "day"])
def test_native_cycle(tmp_path: Path, kind: str) -> None:
    root = setup_store(tmp_path, kind)
    journal = root / "bronze/journals" / SID
    controls = {p.name: sha256_file(p) for p in journal.iterdir() if not p.name.startswith("segment-")}
    plan = loads(plan_for(root).read_bytes())
    assert plan["sessions"][0]["action"] == "READY_TO_OFFLOAD", plan
    assert not (root / "bronze_parquet").exists()
    assert invoke(root, "--mode", "maintain", "--session-id", SID, "--confirm-prune", "--keep-originals") == 0
    assert physical(root) == 0
    archived = root / "archive/journals" / SID
    assert (archived / "segments.tar.gz").is_file()
    assert list(journal.glob("segment-*"))
    assert invoke(root, "--mode", "verify", "--session-id", SID) == 0
    verified = loads((latest(root) / "plan.json").read_bytes())["sessions"][0]
    assert verified["action"] == "ARCHIVED_RETAINED"
    assert verified["parity"]["compaction_safe"]
    assert invoke(root, "--mode", "maintain", "--confirm-prune") == 0
    assert not loads((latest(root) / "plan.json").read_bytes())["targets"]
    approval = plan_for(root)
    assert cleanup(root, approval, accept=False) == 2
    assert cleanup(root, approval, digest="f" * 64) == 2
    assert list(journal.glob("segment-*"))
    assert cleanup(root, approval) == 0
    assert not list(journal.glob("segment-*"))
    assert {p.name: sha256_file(p) for p in journal.iterdir()} == controls
    assert cleanup(root, approval) == 2
    assert loads(plan_for(root).read_bytes())["sessions"][0]["action"] == "DONE"
    with duckdb.connect(str(root / "medallion.duckdb"), read_only=True) as conn:
        assert _consumer(tmp_path, journal.parent)._is_session_pruned_and_archived(conn, journal)[0]


def test_resume_partial(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "maintain", "--confirm-prune", "--chunk-rows", "1", "--max-chunks", "1") == 2
    run = latest(root)
    assert physical(root) == 2
    copy = run / "sessions" / SID / "recovery" / "part-0000.parquet"
    original = copy.read_bytes()
    assert invoke(root, "--mode", "prune", "--confirm-prune") == 2
    copy.write_bytes(b"wrong recovery bytes")
    assert invoke(root, "--mode", "resume", "--run-id", run.name, "--confirm-prune") == 2
    assert physical(root) == 2
    copy.write_bytes(original)
    assert invoke(root, "--mode", "resume", "--run-id", run.name) == 2
    previous = (run / "plan.json").read_bytes()
    (run / "plan.json").write_bytes(previous + b" ")
    assert invoke(root, "--mode", "resume", "--run-id", run.name, "--confirm-prune") == 2
    (run / "plan.json").write_bytes(previous)
    assert invoke(root, "--mode", "resume", "--run-id", run.name, "--confirm-prune") == 0
    assert physical(root) == 0
    assert (root / "archive/journals" / SID / "segments.tar.gz").is_file()


def test_reconcile_metadata_only(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "offload") == 0
    with duckdb.connect(str(root / "medallion.duckdb")) as conn:
        conn.execute("DELETE FROM bronze.event_variants")
    assert invoke(root, "--mode", "refresh") == 0
    assert loads(plan_for(root).read_bytes())["sessions"][0]["action"] == "RECONCILE_PRUNE_METADATA"
    args = ("--mode", "reconcile", "--session-id", SID)
    assert invoke(root, *args) == 2
    assert invoke(root, *args, "--confirm-reconcile") == 0
    assert (latest(root) / "sessions" / SID / "original_offload.json").exists()
    assert invoke(root, "--mode", "archive") == 0
    folder = root / "archive/journals" / SID
    manifest = folder / "archive_manifest.json"
    digest = sha256_file(folder / "segments.tar.gz")
    m = loads(manifest.read_bytes())
    for key in ["members", "originals_deleted", "deleted_file_count"]:
        del m[key]
    manifest.write_text(dumps_str(m))
    assert invoke(root, *args, "--confirm-reconcile") == 0
    assert (latest(root) / "sessions" / SID / "original_archive.json").exists()
    assert sha256_file(folder / "segments.tar.gz") == digest
    assert loads(manifest.read_bytes())["originals_deleted"] is False


def test_no_mutation_on_tamper(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "maintain", "--confirm-prune") == 0
    plan = plan_for(root)
    j = root / "bronze/journals" / SID
    files = sorted(j.glob("segment-*"))
    archive = root / "archive/journals" / SID / "segments.tar.gz"
    original = archive.read_bytes()
    archive.write_bytes(original[:-1])
    assert cleanup(root, plan) == 2
    assert archive.read_bytes() == original[:-1]
    archive.write_bytes(original)
    files[0].write_bytes(b"x" * files[0].stat().st_size)
    assert cleanup(root, plan) == 2
    assert all(f.exists() for f in files)


def test_locks_and_confirmation(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    for name in ("prune", "maintain", "cleanup", "reconcile", "resume"):
        assert invoke(root, "--mode", name) == 2
    assert invoke(root, "--mode", "archive", "--confirm-unlink") == 2
    assert invoke(root, "--mode", "offload", "--session-id", "../pilot") == 2
    assert invoke(root, "--mode", "plan", "--max-sessions", "0") == 2
    with OperationalProcessLock(root / ".locks/medallion-store-owner.lock", role="owner"):
        assert invoke(root, "--mode", "offload") == 2
    with OperationalProcessLock(root.parent / "kite_stream.lock", role="kite"):
        assert invoke(root, "--mode", "offload") == 2
    with OperationalProcessLock(root.parent / "operational/paper_orders.lock", role="paper"):
        assert invoke(root, "--mode", "offload") == 2
    with OperationalProcessLock(root / ".locks/medallion-reconciliation.lock", role="reconciliation"):
        assert invoke(root, "--mode", "offload") == 2
    assert invoke(root, "--mode", "offload", "--minimum-free-gib", "999999") == 2
    assert not (root / "bronze_parquet").exists()
    assert physical(root) == 3


@pytest.mark.parametrize("bad", ["interrupted", "seal", "extra_file", "no_receipt", "wrong_parquet", "no_silver"])
def test_reject_untrusted_state(tmp_path: Path, bad: str) -> None:
    root = setup_store(tmp_path)
    journal = root / "bronze/journals" / SID
    if bad == "interrupted":
        final = journal / "session_final.json"
        data = loads(final.read_bytes())
        data["status"] = "INTERRUPTED"
        final.write_text(dumps_str(data))
    elif bad == "seal":
        next(journal.glob("*.seal.json")).write_text("{}")
    elif bad == "extra_file":
        (journal / "segment-999999.jsonl").write_bytes(b"test")
    elif bad == "wrong_parquet":
        assert invoke(root, "--mode", "offload") == 0
        next((root / "bronze_parquet").rglob("*.parquet")).write_bytes(b"bad")
    else:
        with duckdb.connect(str(root / "medallion.duckdb")) as conn:
            if bad == "no_receipt":
                conn.execute("DELETE FROM medallion_audit.capture_session_receipts")
            else:
                conn.execute("DELETE FROM silver.market_observations")
    assert invoke(root, "--mode", "maintain", "--session-id", SID, "--confirm-prune") == 2
    assert physical(root) == 3
    assert not (root / "archive").exists()


def test_fixed_cohort_and_smallest_first(tmp_path: Path) -> None:
    root = tmp_path / "medallion"
    journals = root / "bronze/journals"
    journals.mkdir(parents=True)
    _capture_session(journals, "a", records=5)
    _capture_session(journals, "b", records=2)
    _capture_historical_candle_session(journals, "not-named-by-suffix")
    owner = _consumer(tmp_path, journals)
    owner.run_once()
    owner.run_once()
    owner.run_once()
    start = physical(root)
    assert start > 7
    assert invoke(root) == 0
    assert physical(root) == start and not (root / "bronze_parquet").exists()
    assert invoke(root, "--mode", "offload", "--session-id", "a", "--session-id", "missing") == 2
    assert not (root / "bronze_parquet").exists()
    assert invoke(root, "--mode", "offload", "--session-type", "live", "--max-sessions", "1") == 0
    assert [r["session_id"] for r in loads((latest(root) / "plan.json").read_bytes())["targets"]] == ["b"]
    assert invoke(root, "--mode", "offload", "--session-id", "a") == 0
    assert physical(root) == start
    cohort = tmp_path / "old-plan.json"
    data = {
        "sessions": [
            {"session_id": sid, "action": "READY_TO_PRUNE", "bronze_rows": n, "silver_rows": n}
            for sid, n in (("a", 5), ("b", 2))
        ]
        + [{"session_id": "ignore", "action": "READY_TO_OFFLOAD"}]
    }
    cohort.write_text(dumps_str(data))
    verify = ("--mode", "verify", "--cohort-plan", str(cohort))
    assert invoke(root, *verify) == 0
    assert invoke(root, *verify, "--require-pruned") == 2
    assert invoke(root, "--mode", "prune", "--confirm-prune", "--cohort-plan", str(cohort)) == 2
    assert invoke(root, "--mode", "prune", "--session-type", "live", "--confirm-prune") == 0
    evidence = latest(root)
    assert physical(root) == start - 7
    assert loads((evidence / "summary.json").read_bytes())["pruned_rows"] == 7
    for line in (evidence / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        assert sha256_file(evidence / name) == digest
    assert invoke(root, *verify, "--require-pruned") == 0
    report = loads((latest(root) / "summary.json").read_bytes())["inventory"]
    assert report["physical_rows"] == 0 and report["unified_rows"] == report["silver_ticks"] == 7
    assert report["verified_sessions"] == 2
    data["sessions"][0]["bronze_rows"] = 9
    cohort.write_text(dumps_str(data))
    assert invoke(root, *verify) == 2
    assert invoke(root, "--mode", "archive", "--session-type", "live", "--keep-originals") == 0
    assert list((journals / "b").glob("segment-*"))
    assert not (root / "archive/journals/not-named-by-suffix").exists()


def test_expiry_retention_and_scope(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "maintain", "--confirm-prune") == 0
    assert invoke(root, "--mode", "plan", "--session-id", SID) == 0
    retained = latest(root) / "plan.json"
    assert cleanup(root, retained) == 2  # changed retention
    assert invoke(root, "--mode", "plan", "--minimum-archive-age-days", "0") == 0
    assert cleanup(root, latest(root) / "plan.json") == 2  # implicit all-session inventory
    plan = plan_for(root)
    payload = loads(plan.read_bytes())
    payload["created_at"] = (datetime.now(UTC) - timedelta(hours=25)).isoformat()
    plan.write_text(dumps_str(payload))
    assert cleanup(root, plan) == 2
    assert "PLAN_EXPIRED" in loads((latest(root) / "summary.json").read_bytes())["error"]
    plan = plan_for(root)
    m = root / "archive/journals" / SID / "archive_manifest.json"
    m.write_bytes(m.read_bytes() + b" ")
    assert cleanup(root, plan) == 2
    assert "APPROVED_EVIDENCE_CHANGED" in loads((latest(root) / "summary.json").read_bytes())["error"]
    assert list((root / "bronze/journals" / SID).glob("segment-*"))


def test_config_and_backup_guard(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    cfg = tmp_path / "invalid.toml"
    for value in ("allow_unsafe = true", "threads = true", "chunk_rows = 0", "plan_ttl_hours = 25"):
        cfg.write_text(value)
        assert invoke(root, "--policy", str(cfg)) == 2
    assert invoke(root, "--policy", str(Path(__file__).parents[2] / "scripts/offloads/lifecycle.example.toml")) == 0
    for path in (root, tmp_path / "same-disk"):
        path.mkdir(exist_ok=True)
        assert invoke(root, "--mode", "backup", "--session-id", SID, "--backup-root", str(path)) == 2
    assert physical(root) == 3


def test_independent_copy_must_still_match(tmp_path: Path) -> None:
    volume = Path("/dev/shm")
    if not volume.is_dir() or volume.stat().st_dev == tmp_path.stat().st_dev:
        pytest.skip("Requires a second temporary filesystem")
    root = setup_store(tmp_path)
    with tempfile.TemporaryDirectory(dir=volume) as backup:
        assert invoke(root, "--mode", "maintain", "--confirm-prune", "--backup-root", backup) == 0
        assert invoke(root, "--mode", "backup", "--session-id", SID, "--backup-root", backup) == 0
        plan = plan_for(root)
        args = (
            "--mode",
            "cleanup",
            "--approved-plan",
            str(plan),
            "--plan-sha256",
            sha256_file(plan),
            "--minimum-archive-age-days",
            "0",
            "--confirm-unlink",
            "--backup-root",
            backup,
        )
        copy = Path(backup) / "archive/journals" / SID / "segments.tar.gz"
        data = copy.read_bytes()
        copy.write_bytes(data[:-8])
        assert invoke(root, *args) == 2
        assert invoke(root, "--mode", "backup", "--session-id", SID, "--backup-root", backup) == 2
        assert copy.read_bytes() == data[:-8] and list((root / "bronze/journals" / SID).glob("segment-*"))
        copy.write_bytes(data)
        assert invoke(root, *args) == 0


@pytest.mark.parametrize("kind,table", [("1m", "market_candles_1m"), ("day", "market_candles_1d")])
def test_changed_normalized_value_blocks_cleanup(tmp_path: Path, kind: str, table: str) -> None:
    root = setup_store(tmp_path, kind)
    assert invoke(root, "--mode", "maintain", "--confirm-prune") == 0
    plan = plan_for(root)
    with duckdb.connect(str(root / "medallion.duckdb")) as conn:
        conn.execute(f"UPDATE silver.{table} SET close=close+1")
    assert cleanup(root, plan) == 2
    assert list((root / "bronze/journals" / SID).glob("segment-*"))


@pytest.mark.parametrize("already_unlinked", [False, True])
def test_rehashed_tar_does_not_replace_capture_proof(tmp_path: Path, already_unlinked: bool) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "maintain", "--confirm-prune") == 0
    if already_unlinked:
        assert cleanup(root, plan_for(root)) == 0
    archive = root / "archive/journals" / SID / "segments.tar.gz"
    original = archive.read_bytes()
    with tarfile.open(fileobj=BytesIO(original), mode="r:gz") as old, tarfile.open(archive, "w:gz") as new:
        for item in old:
            stream = old.extractfile(item)
            assert stream
            data = stream.read()
            if item.name.endswith(".jsonl"):
                data = b"!" + data[1:]
            new.addfile(item, BytesIO(data))
    manifest = archive.with_name("archive_manifest.json")
    m = loads(manifest.read_bytes())
    m.update(archive_sha256=sha256_file(archive), archive_bytes=archive.stat().st_size)
    manifest.write_text(dumps_str(m))
    assert invoke(root, "--mode", "verify", "--session-id", SID) == 2
    assert loads(plan_for(root).read_bytes())["sessions"][0]["action"] == "BLOCKED"


def test_full_row_comparison_and_cache_invalidation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "offload") == 0
    with duckdb.connect(str(root / "medallion.duckdb")) as conn:
        conn.execute("UPDATE bronze.event_variants SET received_at=received_at + INTERVAL 1 SECOND")
    assert invoke(root, "--mode", "prune", "--session-id", SID, "--confirm-prune") == 2
    assert "FULL_ROW_MISMATCH" in loads((latest(root) / "summary.json").read_bytes())["error"]
    assert physical(root) == 3
    cache = reader.RoutingCache()
    manifest = next((root / "bronze_parquet").rglob("_offload_manifest.json"))
    raw = manifest.read_bytes()
    cache.verify(manifest, raw, force=False)
    with monkeypatch.context() as patch:
        patch.setattr(reader, "verify_manifest_files", lambda *a, **k: (False, "FRESH_CHECK"))
        cache.verify(manifest, raw, force=False)
        with pytest.raises(ValueError, match="FRESH_CHECK"):
            cache.verify(manifest, raw, force=True)
        with pytest.raises(ValueError, match="FRESH_CHECK"):
            cache.verify(manifest, raw + b" ", force=False)
    next(manifest.parent.glob("*.parquet")).write_bytes(b"changed")
    with pytest.raises(ValueError, match="PARQUET_HASH_OR_SIZE_MISMATCH"):
        cache.verify(manifest, raw, force=False)


def test_live_mixed_payloads_require_native_receipt_and_quotes(tmp_path: Path) -> None:
    root = tmp_path / "medallion"
    journals = root / "bronze/journals"
    journals.mkdir(parents=True)
    journal = RawFrameJournal(journals / SID, SID)
    received = datetime(2026, 11, 30, 10, 0, tzinfo=UTC)
    ts = received.isoformat()
    snapshot = make_snapshot(
        f"kite_live_option_chain:{SID}:{ts}:2026-12-03",
        {
            "ts": ts,
            "underlying": "NIFTY",
            "spot": 25000.0,
            "expiry": "2026-12-03",
            "is_market_open": True,
            "quotes": [
                {
                    "instrument": {
                        "tradingsymbol": "NIFTY26DEC25000CE",
                        "instrument_token": 101,
                        "underlying": "NIFTY",
                        "expiry": "2026-12-03",
                        "strike": 25000.0,
                        "option_type": "CE",
                        "lot_size": 75,
                    },
                    "ltp": 100.0,
                    "bid": 99.0,
                    "ask": 101.0,
                    "volume": 100,
                    "oi": 1000,
                    "exchange_ts": ts,
                    "trade_ts": ts,
                    "received_at": ts,
                }
            ],
        },
    )
    with duckdb.connect(str(journals / SID / "audit.duckdb")) as conn:
        ledger = AuditLedger(conn)
        ledger.initialize()
        job = ledger.plan_job(
            command_name="capture.kite_source_observations@1",
            actor_id="kite_stream",
            scope_ref=SID,
            code_revision="test",
            config_hash="c" * 64,
        )
        ledger.transition(job, JobState.RUNNING)
        worker = RawFrameJournalWorker(journal, audit_job_id=job)
        assert worker.submit_tick({"instrument_token": 101, "last_price": 100.0}, received_at=received)
        assert worker.submit_observation(
            snapshot, payload_format=VERSION, received_at=received, instrument_ref="NIFTY:2026-12-03"
        )
        assert worker.close(clean=True)
        ledger.transition(job, JobState.SUCCEEDED)
    _consumer(tmp_path, journals).run_once()
    assert invoke(root, "--mode", "maintain", "--session-id", SID, "--confirm-prune") == 0
    item = loads(plan_for(root).read_bytes())["sessions"][0]
    assert item["parity"]["snapshot_rows"] == {VERSION: 1}
    assert item["source_records"] == 2 and item["parity"]["silver_market_observations"]["rows"] == 1
    with duckdb.connect(str(root / "medallion.duckdb")) as conn:
        conn.execute("DELETE FROM silver.native_option_quotes")
    assert invoke(root, "--mode", "verify", "--session-id", SID) == 2


def old_recovery(tmp: Path, root: Path) -> Path:
    batch = tmp / "backups/tierA_batch3_example"
    directory = batch / SID
    directory.mkdir(parents=True)
    (batch / "scope.json").write_text(dumps_str({"batch": 3, "execute": True, "targets": [SID]}))
    manifest = next((root / "bronze_parquet").rglob("_offload_manifest.json"))
    part = manifest.parent / "part-0000.parquet"
    shutil.copyfile(manifest, directory / manifest.name)
    shutil.copyfile(part, directory / part.name)
    (directory / "backup.json").write_text(
        dumps_str(
            {
                "rows": 3,
                "manifest_sha256": sha256_file(manifest),
                "parquet_sha256": sha256_file(part),
            }
        )
    )
    return batch


class _ProgressDenied(PermissionError):
    def __init__(self, code: int) -> None:
        super().__init__(f"injected Windows error {code}")
        self.winerror = code


def _report_only(tmp_path: Path) -> runs.Run:
    # Run only needs a size for the preflight report. No database is opened.
    placeholder = tmp_path / "empty"
    placeholder.touch()
    return runs.Run(evidence.Store(placeholder), runs.Policy(), "verify", None, None)


@pytest.mark.parametrize("code", [5, 32, 33])
def test_progress_retries_only_replace_on_the_same_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, code: int
) -> None:
    run = _report_only(tmp_path)
    progress = run.path / "progress.json"
    previous = progress.read_bytes()
    replace = runs.os.replace
    delays: list[float] = []
    sources: list[Path] = []

    def busy(src: Path, dst: Path) -> None:
        assert dst == progress and src.parent == progress.parent
        assert progress.read_bytes() == previous
        assert loads(src.read_bytes())["stage"] == "PLANNED"
        assert len((run.path / "events.jsonl").read_bytes().splitlines()) == 2
        sources.append(src)
        if len(sources) < 3:
            raise _ProgressDenied(code)
        replace(src, dst)

    monkeypatch.setattr(runs.os, "replace", busy)
    monkeypatch.setattr(runs.time, "sleep", delays.append)
    run.event("PLANNED", selected=1)
    assert delays == [0.025, 0.05] and len(sources) == 3 and len(set(sources)) == 1
    assert run.metrics["progress_replace_retries"] == 2
    assert loads(progress.read_bytes())["stage"] == "PLANNED"
    assert not list(run.path.glob("*.tmp"))


def test_progress_open_reader_can_release_between_attempts(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    run = _report_only(tmp_path)
    progress = run.path / "progress.json"
    # A regular reader can prevent rename on Windows; POSIX can rename while it remains open.
    with progress.open("rb") as held:
        monkeypatch.setattr(runs.time, "sleep", lambda _: held.close())
        run.event("CHECK")
        if not held.closed:
            assert loads(held.read())["stage"] == "STARTED"
    assert loads(progress.read_bytes())["stage"] == "CHECK"


@pytest.mark.parametrize("fault", ["event_sync", "snapshot_sync", "other_winerror", "plain_denial"])
def test_progress_other_io_errors_are_fatal(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    run = _report_only(tmp_path)
    progress = run.path / "progress.json"
    previous = progress.read_bytes()
    sync = runs.os.fsync
    calls = 0

    def fail_sync(fd: int) -> None:
        nonlocal calls
        calls += 1
        if (fault, calls) in {("event_sync", 1), ("snapshot_sync", 2)}:
            raise _ProgressDenied(5)
        sync(fd)

    def denied(src: Path, dst: Path) -> None:
        if fault == "other_winerror":
            raise _ProgressDenied(112)
        assert fault == "plain_denial"
        raise PermissionError("non-Windows denial")

    monkeypatch.setattr(runs.os, "fsync", fail_sync)
    monkeypatch.setattr(runs.os, "replace", denied)
    with pytest.raises(PermissionError):
        run.event("PLANNED")
    assert "progress_replace_retries" not in run.metrics
    assert progress.read_bytes() == previous and not list(run.path.glob("*.tmp"))


def test_progress_terminal_lock_preserves_sealed_verdict(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    run = _report_only(tmp_path)
    delays: list[float] = []

    def denied(src: Path, dst: Path) -> None:
        assert dst == run.path / "progress.json"
        raise _ProgressDenied(32)

    monkeypatch.setattr(runs.os, "replace", denied)
    monkeypatch.setattr(runs.time, "sleep", delays.append)
    run.finish("PASS")
    report = loads((run.path / "summary.json").read_bytes())
    assert "progress.json is stale" in capsys.readouterr().err
    assert report["status"] == "PASS" and report["progress_stale"] is True
    assert report["progress_replace_retries"] == len(delays) == 6 and sum(delays) == pytest.approx(1.575)
    assert loads((run.path / "progress.json").read_bytes())["stage"] == "STARTED"
    assert loads((run.path / "events.jsonl").read_bytes().splitlines()[-1])["stage"] == "PASS"
    assert f"{sha256_file(run.path / 'summary.json')}  summary.json" in (run.path / "SHA256SUMS").read_text()


def test_progress_retry_never_applies_to_manifest(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    target = tmp_path / "_offload_manifest.json"
    target.write_bytes(b"original")
    attempts: list[Path] = []

    def denied(src: Path, dst: Path) -> None:
        attempts.append(dst)
        raise _ProgressDenied(5)

    monkeypatch.setattr(runs.os, "replace", denied)
    with pytest.raises(PermissionError):
        offload._atomic_write_json(target, {"changed": True})
    assert attempts == [target] and target.read_bytes() == b"original"


@pytest.mark.parametrize("persistent", ["", "PLANNED", "PRUNING"])
def test_progress_contention_in_controlled_prune(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, persistent: str
) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "offload") == 0
    batch = old_recovery(tmp_path, root)
    prior = {p: sha256_file(p) for p in batch.rglob("*") if p.is_file()}
    original = {p: sha256_file(p) for p in (root / "bronze/journals" / SID).glob("segment-*")}
    manifest = next((root / "bronze_parquet").rglob("_offload_manifest.json"))
    before = sha256_file(manifest)
    replace = runs.os.replace
    denied: list[str] = []

    def locked(src: Path, dst: Path) -> None:
        if Path(dst).name == "progress.json":
            stage = loads(Path(src).read_bytes())["stage"]
            if (persistent and stage in {persistent, "BLOCKED"}) or (
                not persistent and stage in {"PLANNED", "PRUNING"} and stage not in denied
            ):
                denied.append(stage)
                raise _ProgressDenied(5)
        replace(src, dst)

    with monkeypatch.context() as patch:
        patch.setattr(runs.os, "replace", locked)
        patch.setattr(runs, "_PROGRESS_DELAYS", (0.0, 0.0))
        rc = invoke(
            root,
            "--mode",
            "prune",
            "--session-id",
            SID,
            "--max-sessions",
            "1",
            "--recovery-from",
            str(batch),
            "--confirm-prune",
            "--keep-originals",
        )
    directory = latest(root)
    report = loads((directory / "summary.json").read_bytes())
    stages = [loads(line)["stage"] for line in (directory / "events.jsonl").read_bytes().splitlines()]
    assert stages.count("PLANNED") == 1 and not list(directory.glob("*.tmp"))
    assert prior == {p: sha256_file(p) for p in batch.rglob("*") if p.is_file()}
    assert original == {p: sha256_file(p) for p in (root / "bronze/journals" / SID).glob("segment-*")}
    assert report["unlinked_files"] == report["archived_bytes"] == 0
    for line in (directory / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        assert sha256_file(directory / name) == digest
    if persistent:
        assert rc == 2 and report["status"] == "BLOCKED" and report["progress_stale"] is True
        assert report["progress_winerror"] == 5 and report["progress_replace_retries"] == 4
        assert denied == [persistent] * 3 + ["BLOCKED"] * 3
        if persistent == "PLANNED":
            assert stages == ["STARTED", "RECOVERY_CANDIDATES", "CHECK", "PLANNED", "BLOCKED"]
            assert not (directory / "sessions").exists() and report["sessions"] == []
        else:
            assert stages[-2:] == ["PRUNING", "BLOCKED"]
            assert (directory / "sessions" / SID / "pre_prune.json").exists()
            assert not (directory / "sessions" / SID / "prune.json").exists()
        assert report["pruned_rows"] == 0 and physical(root) == 3 and sha256_file(manifest) == before
    else:
        assert rc == 0 and report["status"] == "PASS" and report["progress_replace_retries"] == 2
        assert denied == ["PLANNED", "PRUNING"] and stages.count("PRUNING") == 1
        assert report["sessions"][0]["recovery_reused"] and report["pruned_rows"] == 3
        assert physical(root) == 0 and loads(manifest.read_bytes())["duckdb_pruned"]
        assert loads((directory / "progress.json").read_bytes())["stage"] == "PASS"
        assert invoke(root, "--mode", "verify", "--session-id", SID, "--require-pruned") == 0


def test_recheck_legacy_backups_and_parallel_seals(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "offload") == 0
    batch = old_recovery(tmp_path, root)
    original = {p: sha256_file(p) for p in batch.rglob("*") if p.is_file()}
    opts = (
        "--session-id",
        SID,
        "--recovery-from",
        str(batch),
        "--compare-workers",
        "2",
        "--window-rows",
        "1",
        "--hash-workers",
        "2",
    )
    reached = threading.Barrier(2, timeout=10)
    threads: set[int] = set()

    def tracked(path: Path) -> str:
        if path.name.startswith("segment-") and path.suffix == ".jsonl":
            threads.add(threading.get_ident())
            reached.wait()
        return sha256_file(path)

    with monkeypatch.context() as patch:
        patch.setattr(evidence, "sha256_file", tracked)
        assert invoke(root, "--mode", "verify", *opts) == 0
    assert len(threads) == 2
    assert physical(root) == 3
    assert loads((latest(root) / "plan.json").read_bytes())["sessions"][0]["recovery_reused"] is True
    assert invoke(root, "--mode", "prune", "--confirm-prune", *opts) == 0
    directory = latest(root) / "sessions" / SID
    assert (directory / "prior_recovery.json").is_file() and not (directory / "recovery").exists()
    assert physical(root) == 0
    assert original == {p: sha256_file(p) for p in batch.rglob("*") if p.is_file()}
    events = [loads(line) for line in (latest(root) / "events.jsonl").read_bytes().splitlines()]
    for phase in ("recovery", "cutover", "reopen"):
        checks = [e for e in events if e.get("phase") == phase]
        assert [e["checked"] for e in checks] == [0, 1, 2, 3]
        assert all(e["worker_limit"] == 2 for e in checks)
    assert list((root / "bronze/journals" / SID).glob("segment-*"))


@pytest.mark.parametrize("case", ["hash", "bad_scope", "started_prune", "receipt_rows", "copy_is_primary"])
def test_untrusted_recovery_never_prunes(tmp_path: Path, case: str) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "offload") == 0
    batch = old_recovery(tmp_path, root)
    directory = batch / SID
    copy = directory / "part-0000.parquet"
    if case == "hash":
        copy.write_bytes(b"broken")
    elif case == "bad_scope":
        (batch / "scope.json").write_text(dumps_str({"batch": 3, "execute": True, "targets": ["unrelated"]}))
    elif case == "started_prune":
        (directory / "receipt.json").write_text("{}")
    elif case == "receipt_rows":
        backup = directory / "backup.json"
        backup.write_text(dumps_str(dict(loads(backup.read_bytes()), rows=2)))
    else:
        copy.unlink()
        copy.hardlink_to(next((root / "bronze_parquet").rglob("*.parquet")))
    assert invoke(root, "--mode", "prune", "--confirm-prune", "--recovery-from", str(batch), "--session-id", SID) == 2
    assert physical(root) == 3


def test_unfinished_prior_copy_is_not_authority(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "offload") == 0
    batch = old_recovery(tmp_path, root)
    (batch / SID / "backup.json").unlink()
    copy = batch / SID / "part-0000.parquet"
    copy.write_bytes(b"not-complete")
    opts = ("--session-id", SID, "--recovery-from", str(batch))
    assert invoke(root, "--mode", "maintain", "--confirm-prune", *opts) == 2
    assert invoke(root, "--mode", "prune", "--confirm-prune", "--recovery-from", str(batch)) == 2
    assert invoke(root, "--mode", "verify", *opts) == 0
    assert not loads((latest(root) / "plan.json").read_bytes())["sessions"][0]["recovery_reused"]
    assert invoke(root, "--mode", "prune", "--confirm-prune", *opts) == 0
    assert (latest(root) / "sessions" / SID / "recovery/part-0000.parquet").is_file()
    assert copy.read_bytes() == b"not-complete"


def test_resume_interrupted_prune_with_imported_evidence(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "offload") == 0
    batch = old_recovery(tmp_path, root)
    assert (
        invoke(
            root,
            "--mode",
            "prune",
            "--confirm-prune",
            "--session-id",
            SID,
            "--recovery-from",
            str(batch),
            "--chunk-rows",
            "1",
            "--max-chunks",
            "1",
            "--window-rows",
            "1",
        )
        == 2
    )
    last = latest(root)
    assert physical(root) == 2
    assert invoke(root, "--mode", "resume", "--run-id", last.name, "--confirm-prune", "--window-rows", "1") == 0
    assert physical(root) == 0


def add_market_state(root: Path, fault: str = "") -> None:
    """One historical import, independent of the journal's three tick frames."""
    now = datetime(2026, 12, 2, 8, 55, tzinfo=UTC)
    record = "a" * 32
    payload = dumps_bytes(
        {
            "run_id": "other" if fault == "session" else SID,
            "snapshot_id": record,
            "decision_eligibility_asserted": fault == "eligibility",
            "complete": False,
            "artifact_scope": "live_capture_observation",
            "schema_version": "market_state_v1",
            "source_ts": now.isoformat(),
            "published_at": now.isoformat(),
        }
    )
    event = BronzeEvent(
        source="market_state_snapshot",
        capture_session_id=SID,
        source_record_id=record,
        payload_format="market-state-snapshot@2" if fault == "version" else "market-state-snapshot@1",
        origin_kind="live_provider" if fault == "origin" else "legacy_snapshot",
        received_at=now,
        payload=payload,
    )
    raw = dumps_bytes(
        {
            "schema_version": "captured-rv-market-state-source-manifest@1",
            "snapshot_count": 1,
            "decision_eligibility_asserted": False,
            "source_files": [
                {
                    "snapshot_id": record,
                    "run_id": "other" if fault == "manifest_session" else SID,
                    "file_size_bytes": len(payload) + int(fault == "size"),
                    "source_sha256": "0" * 64 if fault == "source" else event.payload_hash,
                    "decision_eligibility_asserted": False,
                    "measurement_name": "spot.latest_feature.rv_1m_30",
                    "source_ts": now.isoformat(),
                    "published_at": now.isoformat(),
                }
            ],
        }
    )
    with duckdb.connect(str(root / "medallion.duckdb")) as conn:
        ledger = AuditLedger(conn)
        job = ledger.plan_job(
            command_name="migrate.captured_rv_market_state_snapshots@1",
            actor_id="owner",
            scope_ref="sha256:" + sha256_hex(raw),
            code_revision="test",
            config_hash="f" * 64,
        )
        with ledger.execution(job):
            BronzeEventStore(conn).append_batch(
                (event,),
                input_artifact=raw,
                batch_key="captured-rv-market-state-v1-" + sha256_hex(raw),
                job_id=job,
            )
        if fault == "artifact":
            conn.execute(
                "UPDATE bronze.input_artifacts SET artifact_bytes=encode('bad') WHERE artifact_hash=?",
                [sha256_hex(raw)],
            )
        if fault == "event":
            conn.execute(
                "UPDATE bronze.event_variants SET capture_event_id='wrong' WHERE source='market_state_snapshot'"
            )
        if fault == "origin_job":
            conn.execute(
                "UPDATE bronze.input_artifacts SET first_job_id='wrong' WHERE artifact_hash=?",
                [sha256_hex(raw)],
            )
        if fault == "failed_job":
            conn.execute(
                "UPDATE medallion_audit.job_events SET state='FAILED' WHERE job_id=? AND state='SUCCEEDED'",
                [job],
            )


def test_legacy_state_is_not_a_tick_or_a_journal_frame(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    add_market_state(root)
    assert invoke(root, "--mode", "offload", "--session-id", SID) == 0
    prior = next((root / "bronze_parquet").rglob("_offload_manifest.json"))
    assert loads(prior.read_bytes())["row_count"] == 4
    assert invoke(root, "--mode", "verify", "--session-id", SID) == 0
    evidence_row = loads((latest(root) / "summary.json").read_bytes())["sessions"][0]
    assert evidence_row["source_records"] == 3 and evidence_row["unified_rows"] == 4
    assert evidence_row["parity"]["silver_market_observations"]["rows"] == 3
    assert evidence_row["parity"]["snapshot_rows"] == {"market-state-snapshot@1": 1}
    assert invoke(root, "--mode", "prune", "--confirm-prune", "--session-id", SID) == 0
    assert invoke(root, "--mode", "verify", "--require-pruned", "--session-id", SID) == 0
    report = loads((latest(root) / "summary.json").read_bytes())
    assert report["sessions"][0]["action"] == "READY_TO_ARCHIVE"
    assert report["inventory"]["verified_snapshot_rows"] == {"market-state-snapshot@1": 1}
    assert report["inventory"]["verified_physical_rows"] == 0
    assert report["inventory"]["verified_unified_rows"] == 4


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("version", "UNSUPPORTED_PAYLOAD_MIX"),
        ("origin", "UNSUPPORTED_PAYLOAD_MIX"),
        ("session", "LEGACY_STATE_PAYLOAD_IDENTITY"),
        ("eligibility", "LEGACY_STATE_PAYLOAD_IDENTITY"),
        ("source", "LEGACY_STATE_MANIFEST_BINDING"),
        ("size", "LEGACY_STATE_MANIFEST_BINDING"),
        ("manifest_session", "LEGACY_STATE_MANIFEST_BINDING"),
        ("artifact", "LEGACY_STATE_IMPORT_RECEIPT"),
        ("origin_job", "LEGACY_STATE_IMPORT_RECEIPT"),
        ("failed_job", "LEGACY_STATE_IMPORT_RECEIPT"),
        ("event", "LEGACY_STATE_EVENT_BINDING"),
    ],
)
def test_legacy_mix_remains_fail_closed(tmp_path: Path, fault: str, reason: str) -> None:
    root = setup_store(tmp_path)
    add_market_state(root, fault)
    assert invoke(root, "--mode", "maintain", "--confirm-prune", "--session-id", SID) == 2
    assert physical(root) == 4
    assert not (root / "archive").exists()
    assert invoke(root, "--mode", "verify", "--session-id", SID, "--require-pruned") == 2
    report = loads((latest(root) / "summary.json").read_bytes())
    assert reason in report["sessions"][0]["reason"]
    assert report["inventory"]["blocked_physical_rows"] == report["inventory"]["physical_rows"] == 4
    assert report["inventory"]["verified_physical_rows"] == report["inventory"]["verified_sessions"] == 0


def test_cohort_subset_cannot_expand_old_approval(tmp_path: Path) -> None:
    root = setup_store(tmp_path)
    assert invoke(root, "--mode", "offload", "--session-id", SID) == 0
    batch = old_recovery(tmp_path, root)
    cohort = tmp_path / "prior.json"
    cohort.write_text(
        dumps_str(
            {
                "sessions": [
                    {"session_id": name, "action": "READY_TO_PRUNE", "bronze_rows": 3, "silver_rows": 3}
                    for name in (SID, "excluded")
                ]
            }
        )
    )
    args = ("--cohort-plan", str(cohort), "--recovery-from", str(batch))
    assert invoke(root, "--mode", "verify", *args, "--session-id", SID) == 0
    summary = loads((latest(root) / "summary.json").read_bytes())
    assert summary["cohort_subset"] and summary["cohort_size"] == 2
    assert len(summary["sessions"]) == 1 and summary["sessions"][0]["recovery_reused"]
    assert invoke(root, "--mode", "verify", *args, "--session-id", "outside") == 2
    assert invoke(root, "--mode", "prune", "--confirm-prune", *args, "--session-id", SID) == 2
    assert physical(root) == 3


def test_parallel_windows_cover_every_column_and_sequence(tmp_path: Path) -> None:
    paths = [tmp_path / "a.parquet", tmp_path / "b.parquet"]
    with duckdb.connect(str(tmp_path / "windows.duckdb")) as conn:
        conn.execute("""
            CREATE TABLE live AS SELECT 's' AS capture_session_id, i::BIGINT AS ingest_sequence,
                'same' AS capture_event_id, encode(i::VARCHAR) AS payload,
                CASE WHEN i = 4 THEN NULL ELSE 'v' END AS extra
            FROM unnest([1000001,6,5,4,2,1,0]) t(i);
        """)
        for i, path in enumerate(paths):
            conn.execute(
                "COPY (FROM live WHERE ingest_sequence%2=? ORDER BY ingest_sequence) TO ? (FORMAT PARQUET)",
                [i, str(path)],
            )
        progress = []
        check = reader.RowCheck(workers=2, window=3, report=lambda n, total: progress.append((n, total)))
        reader.compare_bronze_rows(conn, "live", "s", paths, check=check)
        assert progress == [(0, 7), (3, 7), (5, 7), (6, 7), (7, 7)]
        for mutation in (
            "UPDATE live SET payload=encode('not the original') WHERE ingest_sequence=1000001",
            "UPDATE live SET extra='' WHERE ingest_sequence=4",
            "UPDATE live SET ingest_sequence=NULL WHERE ingest_sequence=2",
            "UPDATE live SET ingest_sequence=1 WHERE ingest_sequence=2",
            "UPDATE live SET ingest_sequence=3 WHERE ingest_sequence=4",
            "UPDATE live SET capture_session_id='other' WHERE ingest_sequence=2",
            "DELETE FROM live WHERE ingest_sequence=5",
            "INSERT INTO live SELECT * FROM live WHERE ingest_sequence=5",
        ):
            conn.execute("CREATE OR REPLACE TABLE changed AS FROM live")
            conn.execute(mutation.replace("live", "changed"))
            with pytest.raises(ValueError, match="FULL_ROW_MISMATCH"):
                reader.compare_bronze_rows(conn, "changed", "s", paths, check=check)
        conn.execute("DELETE FROM live WHERE ingest_sequence IN (0,4,6)")
        reader.compare_bronze_rows(conn, "live", "s", paths, partial=True, check=check)
        conn.execute("UPDATE live SET payload=NULL WHERE ingest_sequence=2")
        with pytest.raises(ValueError, match="FULL_ROW_MISMATCH"):
            reader.compare_bronze_rows(conn, "live", "s", paths, partial=True, check=check)
        with pytest.raises(ValueError, match="FULL_ROW_MISMATCH"):
            reader.compare_bronze_rows(conn, "live", "s", paths + paths, partial=True, check=check)

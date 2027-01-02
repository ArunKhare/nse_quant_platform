"""Single-user, offline, sequential Bronze maintenance. Never scheduled at import."""

from __future__ import annotations

import shutil
import tarfile
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.bronze_lifecycle_evidence import (
    Blocked,
    Conn,
    Doc,
    Store,
    archive_evidence,
    checked,
    classify,
    counts,
    document,
    exact,
    journal_evidence,
    manifest_index,
    parity,
    require,
    safe_id,
    verified_header,
    verified_parts,
)
from nse_quant.data_platform.bronze_lifecycle_runs import Policy, Run, copy_checked, now, other_writers, write
from nse_quant.data_platform.bronze_parquet_offload import (
    _atomic_write_json,
    archive_session_journals,
    delete_session_rows_by_sequence_chunks,
    offload_closed_session,
    update_offload_prune_status,
    verify_archive_manifest,
    verify_manifest_files,
)
from nse_quant.data_platform.bronze_parquet_reader import ensure_event_variants_union_view
from nse_quant.data_platform.json_codec import loads_strict_object, sha256_canonical, sha256_file, sha256_hex
from nse_quant.ops.paper_loop_lock import OperationalProcessLock

PRUNE = {"READY_TO_PRUNE", "PARTIAL_PRUNE"}
REPAIR = {"RECONCILE_PRUNE_METADATA", "UPGRADE_ARCHIVE_METADATA"}
CAN_RUN = {
    "offload": {"READY_TO_OFFLOAD"},
    "prune": PRUNE,
    "archive": {"READY_TO_ARCHIVE"},
    "maintain": PRUNE | {"READY_TO_OFFLOAD", "READY_TO_ARCHIVE"},
    "cleanup": {"UNLINK_ELIGIBLE"},
    "reconcile": REPAIR,
    "backup": {"ARCHIVED_RETAINED", "UNLINK_ELIGIBLE", "DONE"},
}
READ_ONLY = {"plan", "verify"}
RESUMABLE = {"maintain", "prune", "archive", "offload", "backup", "reconcile"}
FAILURES = (
    RuntimeError,
    ValueError,
    KeyError,
    TypeError,
    IndexError,
    OSError,
    duckdb.Error,
    tarfile.TarError,
    EOFError,
)


def connect(store: Store, policy: Policy, *, write_db: bool = False) -> Conn:
    require(checked(store.db).is_file(), "DATABASE_REQUIRED")
    other_writers(store)
    spare = max(0, shutil.disk_usage(store.root).free - policy.minimum_free_gib * 1024**3)
    c = duckdb.connect(str(store.db), read_only=not write_db)
    try:
        c.execute(f"SET threads={policy.threads}")
        c.execute(f"SET memory_limit='{policy.memory_limit_gib}GiB'")
        c.execute(f"SET max_temp_directory_size='{spare}B'")
    except BaseException:
        c.close()
        raise
    return c


def assess(
    c: Conn, store: Store, policy: Policy, sid: str, manifest: Path | None, physical: int, unified: int
) -> tuple[Doc, dict[str, str]]:
    """Recompute an action. Neither a previous report nor a flag establishes eligibility."""
    journal = checked(store.journals / safe_id(sid))
    folder = checked(store.archives / sid)
    result: Doc = {"session_id": sid, "physical_rows": physical, "unified_rows": unified}
    if not (journal / "session_final.json").is_file():
        return dict(result, action="SKIP_OPEN_OR_UNSEALED"), {}
    final = document(journal / "session_final.json")
    require(final["capture_session_id"] == sid and final["status"] == "CLOSED", "INTERRUPTED_OR_NOT_CLOSED")
    if not physical and manifest is None:
        raise Blocked("NO_OFFLOAD_NO_BRONZE")
    if manifest is not None:
        m, files = verified_parts(manifest, sid)
        require(physical <= m["row_count"] and unified == m["row_count"], "REFRESH_OR_REPAIR_ROUTING")
        require(not (physical and m["duckdb_pruned"]), "LIVE_ROWS_MARKED_PRUNED")
        result.update(
            manifest_sha256=sha256_file(manifest),
            verified_parquet_rows=m["row_count"],
            parquet_bytes=sum(p.stat().st_size for p in files),
            data_digest=sha256_canonical(m["parquet_files"]),
        )
    kind, frames = classify(c, sid, physical if manifest is None else 0)
    proof, hashes = journal_evidence(c, journal, sid, kind, frames, hash_workers=policy.hash_workers)
    result.update(proof, kind=kind, source_records=frames)
    exists = any(checked(folder / name).exists() for name in ("archive_manifest.json", "segments.tar.gz"))
    if manifest is None:
        store.new_partition(sid)
        require(hashes and not exists, "NO_RECOVERABLE_ORIGINALS_OR_CONFLICTING_ARCHIVE")
        return dict(result, action="READY_TO_OFFLOAD"), hashes
    result["parity"] = parity(c, store, sid, kind)
    if physical:
        require(hashes and not exists, "MISSING_ORIGINALS_OR_PREMATURE_ARCHIVE")
        return dict(result, action="READY_TO_PRUNE" if physical == unified else "PARTIAL_PRUNE"), hashes
    if not m["duckdb_pruned"]:
        require(hashes, "MISSING_ORIGINALS")
        return dict(result, action="RECONCILE_PRUNE_METADATA"), hashes
    if not exists:
        require(hashes, "NO_ARCHIVE_OR_ORIGINALS")
        return dict(result, action="READY_TO_ARCHIVE"), hashes
    am, legacy = archive_evidence(folder, sid, result, hashes)
    result.update(
        archive_sha256=am["archive_sha256"],
        archive_bytes=am["archive_bytes"],
        archive_manifest_sha256=sha256_file(folder / "archive_manifest.json"),
    )
    if legacy:
        return dict(result, action="UPGRADE_ARCHIVE_METADATA"), hashes
    if not hashes:
        return dict(result, action="DONE"), hashes
    eligible_at = datetime.fromisoformat(am["archived_at_utc"]) + timedelta(days=policy.minimum_archive_age_days)
    eligible = eligible_at <= datetime.now(UTC)
    return dict(
        result, action="UNLINK_ELIGIBLE" if eligible else "ARCHIVED_RETAINED", eligible_at=eligible_at.isoformat()
    ), hashes


def _import_scope(run: Run, path: Path, requested: list[str], *, cohort: set[str]) -> None:
    """Import only recovery candidates. Old reports never count as authorization or live proof."""
    scope = document(checked(path) / "scope.json")
    require(scope["execute"] is True and scope["batch"] in (2, 3), "INVALID_RECOVERY_SCOPE")
    names = [safe_id(s) for s in scope["targets"]]
    require(names and len(names) == len(set(names)), "INVALID_RECOVERY_TARGETS")
    require(
        (set(names) <= cohort if cohort else set(requested) <= set(names)),
        "RECOVERY_SCOPE_MISMATCH",
    )
    require(not (path / "PASS.json").exists() and not (path / "after").exists(), "BATCH_ALREADY_ADVANCED")
    for sid in names:
        directory = checked(path / sid)
        require(
            not any(checked(directory / name).exists() for name in ("receipt.json", "reopen.json")),
            "OLD_PRUNE_RECEIPT_FOUND",
        )
        if sid in requested and checked(directory / "backup.json").is_file():
            run.imported[sid] = directory
    run.metrics.update(recovery_from=str(path), recovery_candidates=sorted(run.imported))
    run.event("RECOVERY_CANDIDATES", count=len(run.imported), previous=str(path))


def _reuse(run: Run, row: Doc, path: Path) -> Path:
    sid = row["session_id"]
    directory = run.imported[sid]
    require(row["action"] == "READY_TO_PRUNE", "RECOVERY_NOT_FULLY_STAGED")
    backup = document(directory / "backup.json")
    m = verified_header(path, sid)
    require(len(m["parquet_files"]) == 1, "NOT_SINGLE_PART_RECOVERY")
    part = m["parquet_files"][0]
    saved = checked(directory / "_offload_manifest.json")
    copy = checked(directory / part["name"])
    require(
        backup["rows"] == m["row_count"] == row["physical_rows"]
        and not saved.samefile(path)
        and not copy.samefile(path.parent / part["name"])
        and backup["manifest_sha256"] == row["manifest_sha256"] == sha256_file(saved) == sha256_file(path)
        and backup["parquet_sha256"] == part["sha256"] == sha256_file(copy)
        and copy.stat().st_size == part["bytes"],
        "PREVIOUS_RECOVERY_MISMATCH",
    )
    return directory


def _recovery_dir(session: Path) -> Path:
    reference = checked(session / "prior_recovery.json")
    if not reference.exists():
        return checked(session / "recovery")
    saved = document(reference)
    directory = checked(Path(saved["directory"]))
    require(directory.name == session.name, "RECOVERY_REFERENCE_SCOPE")
    require(sha256_file(checked(directory / "backup.json")) == saved["backup_sha256"], "RECOVERY_RECEIPT_CHANGED")
    return directory


def inspect_sessions(run: Run, requested: list[str], kind: str) -> tuple[list[Doc], dict[str, Path]]:
    store = run.store
    index = manifest_index(store)
    with connect(store, run.policy) as c:
        phys, uni = counts(c)
        if run.mode in {"offload", "prune", "maintain"}:
            expected = phys.copy()
            for existing, path in index.items():
                m = verified_header(path, existing)
                require(phys.get(existing, 0) <= m["row_count"], f"STALE_PARTITION:{existing}")
                expected[existing] = m["row_count"]
            require(uni == expected or (not index and not uni), "REFRESH_OR_REPAIR_ROUTING")
        all_ids = {sid for sid in set(phys) | set(uni) | set(index) if sid is not None}
        for root in (store.journals, store.archives):
            if root.is_dir():
                all_ids.update(p.name for p in root.iterdir() if p.is_dir())
        require(all(isinstance(s, str) for s in all_ids), "INVALID_DATABASE_SESSION")
        items = []
        candidates = sorted(requested or all_ids, key=lambda s: (phys.get(s, 0), s))
        pending = 0
        for sid in candidates:
            require(time.monotonic() < run.deadline, "RUNTIME_LIMIT")
            if not requested and run.mode in CAN_RUN and pending >= run.policy.max_sessions:
                items.append({"session_id": sid, "action": "DEFERRED_LIMIT"})
                continue
            try:
                journal = checked(store.journals / safe_id(sid))
                if not requested and run.mode not in READ_ONLY:
                    # Skip irrelevant stages cheaply. Never call an unexamined archive verified.
                    archived = checked(store.archives / sid / "archive_manifest.json").is_file()
                    if (
                        (run.mode == "offload" and sid in index)
                        or (run.mode == "prune" and (sid not in index or not phys.get(sid)))
                        or (run.mode == "archive" and (sid not in index or phys.get(sid)))
                        or (run.mode in {"archive", "maintain"} and archived and not phys.get(sid))
                    ):
                        items.append({"session_id": sid, "action": "SKIP_NOT_TARGETED"})
                        continue
                start = journal / "session_start.json"
                if kind != "all" and start.is_file():
                    source = document(start).get("source", "kite_websocket")
                    if (kind == "live" and source == "kite_rest_historical") or (
                        kind.startswith("historical") and source == "kite_websocket"
                    ):
                        items.append({"session_id": sid, "action": "SKIP_SESSION_TYPE"})
                        continue
                row, _ = assess(c, store, run.policy, sid, index.get(sid), phys.get(sid, 0), uni.get(sid, 0))
                if kind != "all" and row.get("kind") and not row["kind"].startswith(kind):
                    row = {"session_id": sid, "action": "SKIP_SESSION_TYPE"}
                elif sid in run.imported or (run.mode == "verify" and row["action"] == "READY_TO_PRUNE"):
                    prior = _reuse(run, row, index[sid]) if sid in run.imported else None
                    files = verified_header(index[sid], sid)["parquet_files"]
                    if run.mode == "verify":
                        directory = prior or index[sid].parent
                        exact(
                            c,
                            sid,
                            [directory / p["name"] for p in files],
                            physical=True,
                            check=run.comparison(sid, "verify"),
                        )
                        row.update(full_physical_match=True, recovery_reused=bool(prior))
            except FAILURES as exc:
                row = {
                    "session_id": sid,
                    "action": "BLOCKED",
                    "reason": f"{type(exc).__name__}:{str(exc)[:240]}",
                    "physical_rows": phys.get(sid, 0),
                    "unified_rows": uni.get(sid, 0),
                }
            items.append(row)
            if run.mode in CAN_RUN and row["action"] in CAN_RUN[run.mode] and row["action"] != "PARTIAL_PRUNE":
                pending += 1
            if not row["action"].startswith("SKIP_"):
                run.event("CHECK", session_id=sid, action=row["action"], reason=row.get("reason", ""))
    return items, index


def review(run: Run, path: Path, digest: str) -> list[Doc]:
    raw = checked(path).read_bytes()
    require(sha256_hex(raw) == digest, "APPROVAL_DIGEST_MISMATCH")
    plan = loads_strict_object(raw)
    require(
        path == run.store.runs / safe_id(plan["run_id"]) / "plan.json"
        and plan["mode"] == "plan"
        and plan["db"] == str(run.store.db)
        and plan["explicit"] is True,
        "NOT_AN_EXPLICIT_LOCAL_PLAN",
    )
    age = datetime.now(UTC) - datetime.fromisoformat(plan["created_at"])
    ttl = timedelta(hours=min(run.policy.plan_ttl_hours, plan["plan_ttl_hours"]))
    require(timedelta(0) <= age < ttl, "PLAN_EXPIRED")
    run.deadline = min(run.deadline, time.monotonic() + (ttl - age).total_seconds())
    require(plan["minimum_archive_age_days"] == run.policy.minimum_archive_age_days, "RETENTION_POLICY_CHANGED")
    summary = document(path.parent / "summary.json")
    require(
        summary["status"] == "PASS"
        and summary["run_id"] == plan["run_id"]
        and summary["mode"] == "plan"
        and document(path.parent / "scope.json")["plan_sha256"] == digest,
        "INCOMPLETE_PLAN",
    )
    sums = checked(path.parent / "SHA256SUMS").read_text(encoding="utf-8").splitlines()
    require(f"{digest}  plan.json" in sums, "PLAN_NOT_SEALED")
    run.metrics.update(approved_plan=str(path), approved_sha256=digest)
    rows = plan["sessions"]
    require(rows and all(r["action"] == "UNLINK_ELIGIBLE" for r in rows), "ENTIRE_PLAN_MUST_BE_ELIGIBLE")
    return rows


def _backup(run: Run, sid: str, manifest: Path, *, include_archive: bool, verify_only: bool = False) -> None:
    if not run.backup:
        return
    _, parts = verified_parts(manifest, sid)
    files = [*parts, manifest]
    if include_archive:
        folder = run.store.archives / sid
        files.extend([folder / "archive_manifest.json", folder / "segments.tar.gz"])
    for path in files:
        target = checked(run.backup / path.relative_to(run.store.root))
        if path.suffix == ".json":
            target = checked(target.with_name(f"{path.stem}.{sha256_file(path)}.json"))
        if verify_only:
            require(
                target.is_file() and not path.samefile(target) and sha256_file(path) == sha256_file(target),
                "INDEPENDENT_COPY_NOT_VERIFIED",
            )
        else:
            if not target.exists():
                require(shutil.disk_usage(run.backup).free >= path.stat().st_size, "BACKUP_DISK_FULL")
            copy_checked(path, target)
    run.event("BACKUP_VERIFIED", files=len(files), session_id=sid)


def _reconcile(run: Run, c: Conn, sid: str, row: Doc, manifest: Path, hashes: dict[str, str]) -> None:
    store = run.store
    if row["action"] == "RECONCILE_PRUNE_METADATA":
        _, parts = verified_parts(manifest, sid)
        exact(c, sid, parts, physical=False, check=run.comparison(sid, "reconcile"))
        copy_checked(manifest, run.session(sid) / "original_offload.json")
        run.limit()
        require(sha256_file(manifest) == row["manifest_sha256"], "OFFLOAD_CHANGED")
        require(update_offload_prune_status(c, session_id=sid, parquet_root=store.parquet), "RECONCILE_FAILED")
        m, _ = verified_parts(manifest, sid)
        require(m["duckdb_pruned"] and m["pruned_rows"] == row["unified_rows"], "BAD_PRUNE_RECEIPT")
    else:
        directory = store.archives / sid
        path = directory / "archive_manifest.json"
        old, legacy = archive_evidence(directory, sid, row, hashes)
        require(legacy and sha256_file(path) == row["archive_manifest_sha256"], "LEGACY_METADATA_CHANGED")
        copy_checked(path, run.session(sid) / "original_archive.json")
        new = dict(old, members=sorted(hashes), originals_deleted=False, deleted_file_count=0)
        run.limit()
        require(sha256_file(path) == row["archive_manifest_sha256"], "LEGACY_METADATA_CHANGED")
        _atomic_write_json(path, new)
        try:
            ok, why = verify_archive_manifest(directory, expected_names=set(hashes))
            require(ok and document(path) == new, why)
        except BaseException:
            if document(path) == new:
                _atomic_write_json(path, old)
            raise
    run.event("RECONCILED", operation=row["action"])


def _cutover(run: Run, c: Conn, sid: str, row: Doc, path: Path, summary: Doc) -> None:
    store = run.store
    policy = run.policy
    m, parts = verified_parts(path, sid)
    require(not m["duckdb_pruned"] and m["row_count"] == row["unified_rows"], "INCONSISTENT_CUTOVER")
    if sid in run.imported:
        directory = _reuse(run, row, path)
        write(
            run.session(sid) / "prior_recovery.json",
            {
                "directory": str(directory),
                "backup_sha256": sha256_file(directory / "backup.json"),
                "manifest_sha256": row["manifest_sha256"],
                "parquet_files": m["parquet_files"],
            },
        )
        run.event("RECOVERY_RECHECKED", location=str(directory))
    else:
        directory = run.session(sid) / "recovery"
        run.limit(sum(p.stat().st_size for p in parts))
        for p in [path, *parts]:
            copy_checked(p, directory / p.name)
    summary["recovery_reused"] = sid in run.imported
    copies = [directory / p.name for p in parts]
    exact(
        c,
        sid,
        copies,
        physical=True,
        partial=row["physical_rows"] < row["unified_rows"],
        check=run.comparison(sid, "recovery"),
    )
    write(run.session(sid) / "pre_prune.json", row)
    _backup(run, sid, path, include_archive=False)
    run.limit()
    routed = ensure_event_variants_union_view(
        c, parquet_root=store.parquet, cutover_session=sid, cache=run.routing, check=run.comparison(sid, "cutover")
    )
    require(sid in routed, "CUTOVER_FAILED")
    require(sha256_file(path) == row["manifest_sha256"], "OFFLOAD_CHANGED")
    verified_parts(path, sid)
    parity(c, store, sid, row["kind"])
    run.event("CUTOVER_VERIFIED", rows=row["physical_rows"])
    run.limit()
    # A slow copy/cutover must not hide a changed capture before the first DELETE.
    proof, _ = journal_evidence(
        c, store.journals / sid, sid, row["kind"], row["source_records"], hash_workers=policy.hash_workers
    )
    require(all(row[k] == v for k, v in proof.items()), "CAPTURE_CHANGED_BEFORE_PRUNE")
    if sid in run.imported:
        _reuse(run, row, path)
    started = 0

    def before_chunk() -> None:
        nonlocal started
        run.limit()
        require(sha256_file(path) == row["manifest_sha256"], "OFFLOAD_CHANGED_DURING_PRUNE")
        started += 1
        run.event("PRUNING", chunk=started)

    result = delete_session_rows_by_sequence_chunks(
        c,
        session_id=sid,
        chunk_rows=policy.chunk_rows,
        checkpoint_every_chunks=policy.checkpoint_every_chunks,
        max_chunks=policy.max_chunks or None,
        manifest_verified=True,
        before_chunk=before_chunk,
    )
    final_checkpoint = result.chunks_executed > policy.checkpoint_every_chunks and (
        result.chunks_executed % policy.checkpoint_every_chunks != 0
    )
    if final_checkpoint:
        c.execute("CHECKPOINT")
    require(sha256_file(path) == row["manifest_sha256"], "OFFLOAD_CHANGED_DURING_PRUNE")
    complete = update_offload_prune_status(c, session_id=sid, parquet_root=store.parquet)
    summary["pruned_rows"] = result.rows_deleted
    write(
        run.session(sid) / "prune.json",
        dict(
            rows=result.rows_deleted,
            chunks=result.chunks_executed,
            checkpoints=result.checkpoints_executed + int(final_checkpoint),
            fully_pruned=complete,
        ),
    )
    require(complete and result.rows_deleted == row["physical_rows"], "PARTIAL_PRUNE_RESUME_REQUIRED")
    run.event("PRUNED", rows=result.rows_deleted)


def _post_prune(run: Run, sid: str, path: Path, kind: str) -> None:
    with connect(run.store, run.policy) as c:
        m, parts = verified_parts(path, sid)
        require(m["duckdb_pruned"] and m["pruned_rows"] == m["row_count"], "BAD_PRUNE_METADATA")
        require(
            c.execute("SELECT COUNT(*) FROM bronze.event_variants WHERE capture_session_id=?", [sid]).fetchone()
            == (0,),
            "PHYSICAL_ROWS_REMAIN",
        )
        directory = _recovery_dir(run.session(sid))
        ok, reason = verify_manifest_files(directory / "_offload_manifest.json", m, require_pruned=False)
        require(ok, reason)
        exact(c, sid, [directory / p.name for p in parts], physical=False, check=run.comparison(sid, "reopen"))
        write(run.session(sid) / "post_prune.json", parity(c, run.store, sid, kind))
        run.event("REOPEN_VERIFIED", unified=m["row_count"])


def _archive(run: Run, c: Conn, sid: str, row: Doc, hashes: dict[str, str], summary: Doc, *, unlink: bool) -> None:
    store = run.store
    directory = store.archives / sid
    if unlink:
        copy_checked(directory / "archive_manifest.json", run.session(sid) / "before_unlink.json")
    else:
        require(not directory.exists() or not any(directory.iterdir()), "EXISTING_ARCHIVE")

    def before_unlink() -> None:
        run.limit()
        journal = store.journals / sid
        require(
            sha256_file(checked(journal / "session_final.json")) == row["final_sha256"]
            and sha256_file(checked(journal / "session_start.json")) == row["start_sha256"]
            and sha256_file(manifest_index(store)[sid]) == row["manifest_sha256"],
            "EVIDENCE_CHANGED_BEFORE_UNLINK",
        )
        run.event("UNLINKING", members=len(hashes))

    run.limit(0 if unlink else 2 * row["segment_bytes"] + 4096 * len(hashes))
    run.event("RECHECK_FOR_UNLINK" if unlink else "ARCHIVING", members=len(hashes))
    result = archive_session_journals(
        session_id=sid,
        session_dir=store.journals / sid,
        archive_root=store.archives,
        parquet_root=store.parquet,
        conn=c,
        delete_originals=unlink,
        approved_archive_sha256=row["archive_sha256"] if unlink else None,
        approved_manifest_sha256=row["archive_manifest_sha256"] if unlink else None,
        approved_members=hashes if unlink else None,
        before_unlink=before_unlink if unlink else None,
    )
    require(result.status != "SKIPPED", result.reason)
    manifest, legacy = archive_evidence(directory, sid, row, {} if unlink else hashes)
    require(not legacy and manifest["file_count"] == len(hashes), "ARCHIVE_RECEIPT_INVALID")
    if unlink:
        require(
            not any((store.journals / sid).glob("segment-*")) and result.deleted_source_files == len(hashes),
            "INCOMPLETE_UNLINK",
        )
        summary.update(unlinked_files=result.deleted_source_files, unlinked_bytes=row["segment_bytes"])
    else:
        summary["archived_bytes"] = manifest["archive_bytes"]
        summary["archived_source_bytes"] = manifest["original_bytes"]
    write(run.session(sid) / "archive.json", manifest)
    run.event("UNLINK_VERIFIED" if unlink else "ARCHIVE_VERIFIED", members=len(hashes))


def process(run: Run, planned: Doc, path: Path | None, summary: Doc) -> None:
    store = run.store
    mode = run.mode
    sid = planned["session_id"]
    run.current = sid
    run.limit()
    run.event("BEGIN", action=planned["action"])
    wrote_prune = False
    with connect(store, run.policy, write_db=mode in {"prune", "maintain", "offload"}) as c:
        phys, uni = counts(c, sid)
        row, hashes = assess(c, store, run.policy, sid, path, phys.get(sid, 0), uni.get(sid, 0))
        require(row == planned, "PLAN_DRIFT")
        if row["action"] == "READY_TO_OFFLOAD":
            run.limit(2 * row["segment_bytes"])
            result = offload_closed_session(
                c,
                session_id=sid,
                session_dir=store.journals / sid,
                parquet_root=store.parquet,
                expected_segments=len(hashes) // 2,
                dry_run=False,
            )
            require(result.status == "VERIFIED_STAGED" and result.manifest_path, "OFFLOAD_NOT_STAGED")
            path = result.manifest_path
            ensure_event_variants_union_view(c, parquet_root=store.parquet, cache=run.routing)
            phys, uni = counts(c, sid)
            row, hashes = assess(c, store, run.policy, sid, path, phys.get(sid, 0), uni.get(sid, 0))
            require(row["action"] == "READY_TO_PRUNE", "NEW_OFFLOAD_NOT_VERIFIED")
            write(run.session(sid) / "offload.json", row)
            run.event("STAGED", rows=result.row_count)
        if not path:
            raise Blocked("NO_MANIFEST")
        summary["verified_parquet_rows"] = row["verified_parquet_rows"]
        if mode == "offload":
            _, files = verified_parts(path, sid)
            exact(c, sid, files, physical=True, check=run.comparison(sid, "offload"))
            _backup(run, sid, path, include_archive=False)
        elif mode == "reconcile":
            _reconcile(run, c, sid, row, path, hashes)
        elif mode == "backup":
            _backup(run, sid, path, include_archive=True)
        elif mode == "cleanup":
            _backup(run, sid, path, include_archive=True, verify_only=True)
            _archive(run, c, sid, row, hashes, summary, unlink=True)
        elif mode in {"prune", "maintain"} and row["action"] in PRUNE:
            _cutover(run, c, sid, row, path, summary)
            wrote_prune = True
    if wrote_prune:
        _post_prune(run, sid, path, row["kind"])
        if mode == "prune":
            _backup(run, sid, path, include_archive=False)
    if mode in {"archive", "maintain"}:
        with connect(store, run.policy) as c:
            phys, uni = counts(c, sid)
            row, hashes = assess(c, store, run.policy, sid, path, phys.get(sid, 0), uni.get(sid, 0))
            require(row["action"] == "READY_TO_ARCHIVE", "NOT_ARCHIVABLE")
            _archive(run, c, sid, row, hashes, summary, unlink=False)
            _backup(run, sid, path, include_archive=True)
    summary["status"] = "PASS"
    write(run.session(sid) / "completed.json", summary)
    run.event("SESSION_PASS")


def execute(args: Any) -> Path:
    store = Store(args.db_path.absolute())
    store.preflight()
    policy = Policy.load(args.policy, vars(args))
    backup = checked(args.backup_root.absolute()) if args.backup_root else None
    if backup:
        require(
            backup.is_dir() and not backup.is_relative_to(store.root) and not store.root.is_relative_to(backup),
            "BACKUP_ROOT_MUST_BE_SEPARATE",
        )
        require(backup.stat().st_dev != store.root.stat().st_dev, "INDEPENDENT_BACKUP_REQUIRES_DISTINCT_VOLUME")
    mode = args.mode
    require(
        not args.cohort_plan or (mode == "verify" and args.session_type == "all"),
        "COHORT_PLAN_VERIFY_ONLY",
    )
    requested = [safe_id(s) for s in args.session_id]
    require(
        not args.recovery_from
        or (mode in {"verify", "prune"} and args.session_type == "all" and (requested or args.cohort_plan)),
        "RECOVERY_REQUIRES_EXPLICIT_VERIFY_OR_PRUNE",
    )
    require(not args.require_pruned or mode == "verify", "REQUIRE_PRUNED_VERIFY_ONLY")
    parent = None
    old: dict[str, Doc] = {}
    if mode == "resume":
        require(args.run_id and not requested and args.session_type == "all", "RESUME_REQUIRES_RUN_ID_ONLY")
        parent = safe_id(args.run_id)
        previous = checked(store.runs / parent)
        raw = checked(previous / "plan.json").read_bytes()
        previous_plan = loads_strict_object(raw)
        previous_manifest = document(previous / "run_manifest.json")
        require(
            previous_manifest["mode"] == previous_plan["mode"] and previous_manifest["run_id"] == parent,
            "RESUME_MANIFEST_MISMATCH",
        )
        expected_hash = document(previous / "scope.json")["plan_sha256"]
        require(sha256_hex(raw) == expected_hash, "RESUME_PLAN_DIGEST_MISMATCH")
        require(previous_plan["run_id"] == parent and previous_plan["db"] == str(store.db), "WRONG_RESUME_SCOPE")
        if (previous / "summary.json").exists():
            require(document(previous / "summary.json")["status"] == "BLOCKED", "RUN_ALREADY_COMPLETE")
        mode = previous_plan["mode"]
        require(mode in RESUMABLE and previous_plan["targets"], "NOT_RESUMABLE")
        require(previous_manifest["backup"] == (str(backup) if backup else None), "BACKUP_CHANGED")
        old = {r["session_id"]: r for r in previous_plan["targets"]}
        require(len(old) == len(previous_plan["targets"]), "DUPLICATE_RESUME_ID")
        requested = [safe_id(s) for s in old]
    else:
        require(not args.run_id, "RUN_ID_ONLY_FOR_RESUME")
    require((mode in {"prune", "maintain"}) == args.confirm_prune, "PRUNE_REQUIRES_EXPLICIT_CONFIRMATION")
    require((mode == "reconcile") == args.confirm_reconcile, "RECONCILE_REQUIRES_EXPLICIT_CONFIRMATION")
    require((mode == "cleanup") == args.confirm_unlink, "CLEANUP_REQUIRES_EXPLICIT_CONFIRMATION")
    require(mode != "backup" or backup, "BACKUP_ROOT_REQUIRED")
    require(
        not backup or mode in {"offload", "prune", "archive", "maintain", "backup", "cleanup"}, "UNUSED_BACKUP_ROOT"
    )
    if mode == "cleanup":
        require(
            args.approved_plan
            and args.plan_sha256
            and not requested
            and not args.keep_originals
            and args.session_type == "all",
            "CLEANUP_REQUIRES_PINNED_PLAN_ONLY",
        )
        require(bool(backup) != args.accept_no_independent_backup, "BACKUP_OR_EXPLICIT_RISK_ACCEPTANCE_REQUIRED")
    else:
        require(
            not (args.approved_plan or args.plan_sha256 or args.accept_no_independent_backup), "CLEANUP_ONLY_OPTIONS"
        )
    require(mode not in {"reconcile", "backup"} or requested, "EXPLICIT_SCOPE_REQUIRED")
    lock = checked(store.root / ".locks" / "medallion-store-owner.lock")
    with OperationalProcessLock(lock, role="bronze_lifecycle"):
        other_writers(store, initial=True)
        run = Run(store, policy, mode, backup, parent)
        try:
            if mode not in READ_ONLY:
                run.limit()
            if mode == "refresh":
                require(not requested and args.session_type == "all", "REFRESH_IS_GLOBAL")
                for sid, path in manifest_index(store).items():
                    verified_header(path, sid)
                with connect(store, policy, write_db=True) as c:
                    routed = ensure_event_variants_union_view(c, parquet_root=store.parquet)
                run.event("VIEW_REFRESHED", routed=routed)
            else:
                _dispatch(args, run, requested, old)
        except BaseException as exc:
            run.finish("BLOCKED", f"{type(exc).__name__}:{str(exc)[:320]}")
            raise
        run.finish("PASS")
        return run.path


def _resume_evidence(run: Run, row: Doc, prior: Doc) -> None:
    sid = row["session_id"]
    require(run.parent and row["action"] not in {"BLOCKED", "SKIP_OPEN_OR_UNSEALED"}, f"RESUME_BLOCKED:{sid}")
    for key in ("kind", "final_sha256", "inventory_sha256", "start_sha256", "batches_sha256", "ingestion_sha256"):
        require(row.get(key) == prior.get(key), "RESUME_EVIDENCE_CHANGED")
    if "data_digest" in prior:
        require(row.get("data_digest") == prior["data_digest"], "RESUME_OFFLOAD_CHANGED")
    if run.mode in {"maintain", "prune"} and row["action"] in REPAIR:
        raise Blocked(f"RECONCILE_BEFORE_RESUME:{sid}")
    require(row["physical_rows"] <= prior["physical_rows"], "RESUME_PHYSICAL_DRIFT")
    if row["action"] == "PARTIAL_PRUNE" or row["physical_rows"] < prior["physical_rows"]:
        require(run.mode in {"maintain", "prune"}, "UNEXPECTED_PRUNE")
        # Never infer permission to delete a remainder just from a partial physical count.
        folder = run.store.runs / str(run.parent) / "sessions" / sid
        pre = document(folder / "pre_prune.json")
        manifest = _recovery_dir(folder) / "_offload_manifest.json"
        saved = document(manifest)
        require(
            pre["session_id"] == saved["session_id"] == sid
            and pre["manifest_sha256"] == sha256_file(manifest)
            and pre["data_digest"] == sha256_canonical(saved["parquet_files"]) == row["data_digest"]
            and pre["inventory_sha256"] == row["inventory_sha256"]
            and pre["unified_rows"] == saved["row_count"] == row["unified_rows"],
            "RESUME_CUTOVER_EVIDENCE_MISMATCH",
        )
        ok, reason = verify_manifest_files(manifest, saved, require_pruned=False)
        require(ok, reason)
        if not row["physical_rows"]:
            with connect(run.store, run.policy) as c:
                exact(
                    c,
                    sid,
                    [manifest.parent / p["name"] for p in saved["parquet_files"]],
                    physical=False,
                    check=run.comparison(sid, "resume"),
                )


def _totals(items: list[Doc]) -> Doc:
    passed = [r for r in items if "parity" in r and r["action"] not in {"BLOCKED", *REPAIR, "PARTIAL_PRUNE"}]
    blocked = [r for r in items if r["action"] == "BLOCKED"]
    snapshots: Counter[str] = Counter()
    for row in passed:
        snapshots.update(row["parity"].get("snapshot_rows", {}))
    return {
        "counts": dict(Counter(r["action"] for r in items)),
        "physical_rows": sum(r.get("physical_rows", 0) for r in items),
        "unified_rows": sum(r.get("unified_rows", 0) for r in items),
        "verified_physical_rows": sum(r["physical_rows"] for r in passed),
        "verified_unified_rows": sum(r["unified_rows"] for r in passed),
        "blocked_physical_rows": sum(r["physical_rows"] for r in blocked),
        "blocked_unified_rows": sum(r["unified_rows"] for r in blocked),
        "silver_ticks": sum(r["parity"].get("silver_market_observations", {}).get("rows", 0) for r in passed),
        "silver_candles": sum(r["parity"].get("silver_rows", 0) for r in passed),
        "verified_snapshot_rows": dict(snapshots),
        "eligible_unlink_bytes": sum(r["segment_bytes"] for r in items if r["action"] == "UNLINK_ELIGIBLE"),
        "recovery_copy_bytes": sum(r["parquet_bytes"] for r in items if r["action"] in PRUNE),
        "verified_sessions": len(passed),
    }


def _other_manifests(store: Store, targets: list[Doc]) -> dict[str, str]:
    selected = {r["session_id"] for r in targets}
    return {sid: sha256_file(p) for sid, p in manifest_index(store).items() if sid not in selected}


def _storage(conn: Conn) -> int:
    row = conn.execute(
        "SELECT free_blocks * block_size FROM pragma_database_size() WHERE database_name=current_database()"
    ).fetchone()
    return int(row[0]) if row else 0


def _dispatch(args: Any, run: Run, requested: list[str], old: dict[str, Doc]) -> None:
    mode = run.mode
    approved = None
    cohort: dict[str, Doc] = {}
    if args.cohort_plan:
        raw = checked(args.cohort_plan.absolute()).read_bytes()
        source = loads_strict_object(raw)
        run.metrics["cohort_sha256"] = sha256_hex(raw)
        for r in source["sessions"]:
            if r["action"] == "READY_TO_PRUNE":
                sid = safe_id(r["session_id"])
                require(sid not in cohort, "DUPLICATE_COHORT_ID")
                cohort[sid] = r
        require(cohort, "EMPTY_COHORT")
        require(set(requested) <= cohort.keys(), "OUTSIDE_COHORT")
        requested = requested or list(cohort)
        run.metrics.update(cohort_size=len(cohort), cohort_subset=len(requested) != len(cohort))
    if mode == "cleanup":
        approved = review(run, args.approved_plan.absolute(), args.plan_sha256.lower())
        requested = [safe_id(r["session_id"]) for r in approved]
    require(len(requested) == len(set(requested)), "DUPLICATE_SESSION")
    if mode not in READ_ONLY:
        require(len(requested) <= run.policy.max_sessions, "SESSION_LIMIT")
    if args.recovery_from:
        _import_scope(run, args.recovery_from.absolute(), requested, cohort=set(cohort))
    items, index = inspect_sessions(run, requested, args.session_type)
    if cohort:
        for r in items:
            expected = cohort[r["session_id"]]
            parity_data = r.get("parity", {})
            r.setdefault("physical_rows", 0)
            r.setdefault("unified_rows", 0)
            expected_rows = expected.get("bronze_rows", expected.get("unified_rows"))
            expected_silver = expected.get(
                "silver_rows", expected.get("parity", {}).get("silver_market_observations", {}).get("rows")
            )
            if r["action"] == "BLOCKED":
                continue
            if (
                type(expected_rows) is not int
                or r.get("unified_rows") != expected_rows
                or (
                    expected_silver is not None
                    and parity_data.get("silver_market_observations", {}).get("rows", parity_data.get("silver_rows"))
                    != expected_silver
                )
            ):
                r.update(action="BLOCKED", reason="COHORT_COUNT_MISMATCH")
    if args.require_pruned:
        for row in items:
            if row.get("physical_rows") and row["action"] != "BLOCKED" and not row["action"].startswith("SKIP_"):
                row.update(action="BLOCKED", reason="PHYSICAL_ROWS_REMAIN")
    if approved is not None:
        require(items == approved, "APPROVED_EVIDENCE_CHANGED")
        run.metrics["no_independent_backup_accepted"] = args.accept_no_independent_backup
        # Do not remove session one if session two's required copy is already missing.
        if run.backup:
            for approved_row in approved:
                sid = approved_row["session_id"]
                _backup(run, sid, index[sid], include_archive=True, verify_only=True)
    targets = []
    for row in items:
        sid = row["session_id"]
        if old:
            _resume_evidence(run, row, old[sid])
        elif row["action"] == "PARTIAL_PRUNE" and mode not in READ_ONLY:
            raise Blocked(f"PARTIAL_PRUNE_REQUIRES_MATCHING_RESUME:{sid}")
        if row["action"] in CAN_RUN.get(mode, set()):
            targets.append(row)
        elif old:
            if run.backup and sid in index:
                _backup(run, sid, index[sid], include_archive="archive_sha256" in row)
            run.results.append(dict(row, status="VERIFIED_ON_RESUME"))
        elif requested and mode not in READ_ONLY and not old:
            raise Blocked(f"NOT_ELIGIBLE:{sid}:{row['action']}:{row.get('reason', '')}")
    targets = targets[: run.policy.max_sessions]
    totals = _totals(items)
    run.metrics["inventory"] = totals
    plan = run.path / "plan.json"
    write(
        plan,
        dict(
            mode=mode,
            db=str(run.store.db),
            run_id=run.id,
            created_at=now(),
            explicit=bool(requested),
            minimum_archive_age_days=run.policy.minimum_archive_age_days,
            plan_ttl_hours=run.policy.plan_ttl_hours,
            inventory=totals,
            sessions=items,
            targets=targets,
        ),
    )
    write(run.path / "scope.json", {"plan_sha256": sha256_file(plan)})
    run.event(
        "PLANNED",
        inventory=totals,
        selected=len(targets),
        plan=str(plan),
        sha256=sha256_file(plan),
    )
    if mode in READ_ONLY:
        run.results.extend(dict(row, status=row["action"]) for row in items)
        if mode == "verify":
            require(
                any("parity" in r for r in items)
                and all(
                    ("parity" in r and r["action"] not in {"BLOCKED", *REPAIR, "PARTIAL_PRUNE"})
                    or (not requested and r["action"].startswith("SKIP_"))
                    for r in items
                ),
                "INCOMPLETE_VERIFICATION",
            )
        return
    if not targets:
        run.event("NOTHING_ELIGIBLE")
        return
    other = _other_manifests(run.store, targets)
    run.limit(
        sum(
            row.get("parquet_bytes", 0)
            for row in targets
            if row["action"] in PRUNE and row["session_id"] not in run.imported
        )
    )
    with connect(run.store, run.policy) as conn:
        before, visible = counts(conn)
        run.metrics["duckdb_free_bytes_before"] = _storage(conn)
    for row in targets:
        result: Doc = dict(session_id=row["session_id"], kind=row["kind"], action=row["action"], status="BLOCKED")
        run.results.append(result)
        process(run, row, index.get(row["session_id"]), result)
    # Catch cross-session effects and recheck the complete selected cohort after reopening.
    require(_other_manifests(run.store, targets) == other, "NON_TARGET_MANIFEST_DRIFT")
    with connect(run.store, run.policy) as conn:
        physical, unified = counts(conn)
        run.metrics["duckdb_free_bytes_after"] = _storage(conn)
        expected_counts = before.copy()
        if mode in {"prune", "maintain"}:
            for row in targets:
                expected_counts.pop(row["session_id"], None)
        require(physical == expected_counts, "NON_TARGET_PHYSICAL_DRIFT")
        require(unified == (visible or before), "UNIFIED_COUNT_DRIFT")
        for row in targets:
            sid = row["session_id"]
            require(unified.get(sid) == (row["unified_rows"] or row["physical_rows"]), "TARGET_COUNT_DRIFT")
            write(run.session(sid) / "final_parity.json", parity(conn, run.store, sid, row["kind"]))
    run.event("COHORT_VERIFIED", sessions=len(targets))

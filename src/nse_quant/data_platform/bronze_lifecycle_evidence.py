"""Offline Bronze lifecycle evidence. No DuckDB writes, extraction or deletions."""

from __future__ import annotations

import gzip
import re
import tarfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb

from nse_quant.data_platform.bronze_parity import (
    CANDLE_FORMAT,
    DEFAULT_PAYLOAD_FORMAT,
    MARKET_STATE,
    check_candle_parity,
    check_session_parity,
    check_snapshot_parity,
)
from nse_quant.data_platform.bronze_parquet_offload import (
    verify_archive_manifest,
    verify_manifest_files,
)
from nse_quant.data_platform.bronze_parquet_reader import RowCheck, compare_bronze_rows, ordered_reads
from nse_quant.data_platform.json_codec import (
    dumps_pretty,
    is_sha256_hex,
    loads_strict_object,
    sha256_canonical,
    sha256_file,
    sha256_hex,
)

Doc = dict[str, Any]
Conn = duckdb.DuckDBPyConnection
LIVE = {
    ("kite_websocket", DEFAULT_PAYLOAD_FORMAT, "live_provider"),
    ("kite_websocket", "native-option-chain-snapshot@1", "live_provider"),
    ("kite_live_option_stream", "live-option-stream-snapshot@2", "live_provider"),
    MARKET_STATE,
}
SESSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,159}")
MEMBER = re.compile(r"segment-[0-9]{6}\.jsonl(?:\.seal\.json)?")


class Blocked(RuntimeError):
    """Insufficient evidence for an operation."""


def require(ok: object, reason: str) -> None:
    if not ok:
        raise Blocked(reason)


def safe_id(sid: str) -> str:
    require(
        isinstance(sid, str)
        and SESSION.fullmatch(sid)
        and not sid.endswith(".")
        and not re.fullmatch(r"CON|PRN|AUX|NUL|COM[0-9]|LPT[0-9]", sid.split(".")[0], re.I),
        "INVALID_SESSION_ID",
    )
    return sid


def checked(path: Path) -> Path:
    require(
        path.is_absolute() and not path.is_symlink() and not path.is_junction() and path.resolve() == path,
        f"UNSAFE_PATH:{path.name}",
    )
    return path


def document(path: Path) -> Doc:
    require(checked(path).is_file(), f"MISSING_FILE:{path.name}")
    return loads_strict_object(path.read_bytes())


@dataclass(frozen=True)
class Store:
    db: Path

    @property
    def root(self) -> Path:
        return self.db.parent

    @property
    def parquet(self) -> Path:
        return self.root / "bronze_parquet"

    @property
    def journals(self) -> Path:
        return self.root / "bronze" / "journals"

    @property
    def archives(self) -> Path:
        return self.root / "archive" / "journals"

    @property
    def runs(self) -> Path:
        return self.root / "lifecycle_runs"

    def preflight(self) -> None:
        require(checked(self.db).is_file(), "DATABASE_REQUIRED")
        require(checked(self.journals).is_dir(), "JOURNALS_REQUIRED")
        for path in (self.parquet, self.parquet / "event_variants", self.archives, self.runs, self.root / ".locks"):
            checked(path)

    def new_partition(self, sid: str) -> Path:
        path = self.parquet / "event_variants" / "source=kite" / "session_date=unknown" / f"session_id={sid}"
        require(not checked(path).exists(), "EXISTING_OFFLOAD_DIRECTORY")
        return path


def manifest_index(store: Store) -> dict[str, Path]:
    """Include unparseable or incomplete partitions in the failure path, not in the offload queue."""
    result: dict[str, Path] = {}
    root = store.parquet / "event_variants"
    if not root.exists():
        return result
    for path in sorted(root.rglob("_offload_manifest.json")):
        data = document(path)
        sid = safe_id(data["session_id"])
        require(path.parent.name == f"session_id={sid}", "OFFLOAD_PARTITION_MISMATCH")
        require(sid not in result, f"AMBIGUOUS_OFFLOAD:{sid}")
        result[sid] = path
    for file in root.rglob("*.parquet"):
        require(
            checked(file).is_file() and (file.parent / "_offload_manifest.json").is_file(),
            f"ORPHAN_PARQUET:{file.parent.name}",
        )
    return result


def verified_header(path: Path, sid: str) -> Doc:
    m = document(path)
    require(
        m.get("session_id") == sid
        and path.parent.name == f"session_id={sid}"
        and type(m.get("duckdb_pruned")) is bool
        and type(m.get("row_count")) is int
        and m["row_count"] > 0
        and (not m["duckdb_pruned"] or m.get("pruned_rows") == m["row_count"]),
        "OFFLOAD_METADATA",
    )
    unsigned = m.copy()
    digest = unsigned.pop("manifest_sha256", None)
    require(digest == sha256_hex(dumps_pretty(unsigned).encode()), "OFFLOAD_MANIFEST_DIGEST")
    return m


def verified_parts(path: Path, sid: str) -> tuple[Doc, list[Path]]:
    m = verified_header(path, sid)
    ok, why = verify_manifest_files(path, m, require_pruned=False)
    require(ok, why)
    files = [checked(path.parent / item["name"]) for item in m["parquet_files"]]
    require(set(files) == set(path.parent.glob("*.parquet")), "UNLISTED_PARQUET")
    return m, files


def parity(conn: Conn, store: Store, sid: str, kind: str) -> Doc:
    check = check_session_parity if kind == "live" else check_candle_parity
    data = check(conn, sid, store.parquet)
    require(
        data.get("compaction_safe") is True
        and data.get("duplicate_free") is True
        and data.get("source_identity_preserved") is True,
        "PARITY_OR_SOURCE_MISMATCH",
    )
    if kind == "live":
        data["snapshot_rows"] = check_snapshot_parity(conn, sid)
    return data


def exact(
    conn: Conn,
    sid: str,
    paths: list[Path],
    *,
    physical: bool,
    partial: bool = False,
    check: RowCheck,
) -> None:
    """Check every typed column against the verified Parquet copy in bounded windows."""
    table = "event_variants" if physical else "event_variants_unified"
    compare_bronze_rows(conn, f"bronze.{table}", sid, paths, partial=partial, check=check)


def counts(conn: Conn, sid: str | None = None) -> tuple[dict[str, int], dict[str, int]]:
    def grouped(table: str) -> dict[str, int]:
        sql = f"SELECT capture_session_id,count(*) FROM bronze.{table}"
        if sid is not None:
            return dict(conn.execute(sql + " WHERE capture_session_id=? GROUP BY 1", [sid]).fetchall())
        return dict(conn.execute(sql + " GROUP BY 1").fetchall())

    physical = grouped("event_variants")
    exists = conn.execute(
        "SELECT 1 FROM duckdb_views() WHERE schema_name='bronze' AND view_name='event_variants_unified'"
    ).fetchone()
    return physical, grouped("event_variants_unified") if exists else {}


def classify(conn: Conn, sid: str, physical: int) -> tuple[str, int]:
    table = "event_variants" if physical else "event_variants_unified"
    profile = conn.execute(
        f"SELECT source,payload_format,origin_kind,count(*) FROM bronze.{table} "
        "WHERE capture_session_id=? GROUP BY 1,2,3",
        [sid],
    ).fetchall()
    kinds = {(s, fmt) for s, fmt, _, _ in profile}
    if kinds == {("kite_rest_historical", CANDLE_FORMAT)}:
        require({r[2] for r in profile} == {"historical_import"}, "NOT_HISTORICAL_IMPORT")
        intervals = conn.execute(
            f"SELECT DISTINCT json_extract_string(decode(payload),'$.interval') FROM bronze.{table} "
            "WHERE capture_session_id=?",
            [sid],
        ).fetchall()
        require(intervals in ([("1m",)], [("day",)]), "MIXED_OR_UNKNOWN_INTERVAL")
        return "historical-" + intervals[0][0], int(profile[0][3])
    unsupported = {(s, fmt, origin) for s, fmt, origin, _ in profile} - LIVE
    if unsupported:
        raise Blocked(f"UNSUPPORTED_PAYLOAD_MIX:{sorted(map(str, unsupported))[0][:160]}")
    require(("kite_websocket", DEFAULT_PAYLOAD_FORMAT) in kinds, "UNSUPPORTED_PAYLOAD_MIX:NO_LIVE_TICKS")
    # Neither derived option-stream snapshots nor imported state snapshots are journal frames.
    return "live", sum(n for source, _, _, n in profile if source == "kite_websocket")


def _audit(journal: Path, job: str) -> None:
    path = checked(journal / "audit.duckdb")
    require(path.is_file(), "MISSING_CAPTURE_AUDIT")
    with duckdb.connect(str(path), read_only=True) as audit:
        row = audit.execute(
            "SELECT j.command_name,e.state FROM medallion_audit.jobs j JOIN medallion_audit.job_events e "
            "ON j.job_id=e.job_id WHERE j.job_id=? ORDER BY e.event_index DESC LIMIT 1",
            [job],
        ).fetchone()
    require(
        row
        and row[0] in {"capture.kite_raw@1", "capture.kite_decoded_ticks@1", "capture.kite_source_observations@1"}
        and row[1] == "SUCCEEDED",
        "CAPTURE_AUDIT_NOT_SUCCEEDED",
    )


def _ingestion(conn: Conn, journal: Path, sid: str, segments: int, frames: int) -> tuple[str, str]:
    """Pin the owner's audit and segment receipts, including after originals are gone."""
    evidence = conn.execute(
        """
        SELECT r.manifest_sha256, r.segment_count, r.record_count
        FROM medallion_audit.capture_session_receipts r
        JOIN medallion_audit.jobs j ON j.job_id=r.ingestion_job_id
        WHERE r.capture_session_id=? AND j.command_name='medallion.ingest_kite_session@1'
              AND j.scope_ref='sha256:' || r.manifest_sha256
              AND (SELECT e.state FROM medallion_audit.job_events e
                   WHERE e.job_id=j.job_id ORDER BY e.event_index DESC LIMIT 1)='SUCCEEDED'
        """,
        [sid],
    ).fetchall()
    require(len(evidence) == 1 and evidence[0][1:] == (segments, frames), "INGEST_RECEIPT_MISMATCH")
    pin = evidence[0][0]
    require(is_sha256_hex(pin), "INGEST_MANIFEST_ID")
    path = checked(journal.parents[2] / "manifests" / "capture_ingestion" / f"{pin}.json")
    require(path.is_file() and sha256_file(path) == pin, "INGEST_MANIFEST_DIGEST")
    receipts = conn.execute(
        """
        SELECT b.batch_key,b.input_file_hash,b.input_events,b.conflict_variants,
               b.inserted_variants+b.exact_retries,j.command_name,
               (SELECT e.state FROM medallion_audit.job_events e
                WHERE e.job_id=b.job_id ORDER BY e.event_index DESC LIMIT 1)
        FROM bronze.ingest_batches b LEFT JOIN medallion_audit.jobs j ON b.job_id=j.job_id
        WHERE starts_with(b.batch_key,?) ORDER BY b.batch_key
        """,
        [f"kite:{sid}:"],
    ).fetchall()
    require(len(receipts) == segments and sum(r[2] for r in receipts) == frames, "INGEST_BATCH_COUNT")
    batches: dict[str, tuple[str, int]] = {}
    for i, (key, digest, n, conflicts, inserted, cmd, state) in enumerate(receipts, 1):
        name = f"segment-{i:06d}.jsonl"
        require(
            key == f"kite:{sid}:{name}:{digest}"
            and is_sha256_hex(digest)
            and 0 < n == inserted <= 1000
            and conflicts == 0
            and cmd == "medallion.ingest_kite_segment@1"
            and state == "SUCCEEDED",
            "INGEST_BATCH_RECEIPT",
        )
        batches[name] = digest, n
    return pin, sha256_canonical(batches)


def _seal(sid: str, seal: Doc, filename: str, digest: str, size: int) -> tuple[str, int]:
    require(
        seal["journal_version"] == 1
        and seal["file"] == filename
        and seal["capture_session_id"] == sid
        and digest == seal["sha256"]
        and 0 < size == seal["bytes"] <= 8_388_608
        and type(seal["records"]) is int
        and 0 < seal["records"] <= 1000,
        "INVALID_SEGMENT_SEAL",
    )
    return digest, seal["records"]


def journal_evidence(
    conn: Conn, journal: Path, sid: str, kind: str, frames: int, *, hash_workers: int = 1
) -> tuple[Doc, dict[str, str]]:
    """Check intake receipts, exact final inventory and sealed bytes without parsing millions of frames."""
    final = document(journal / "session_final.json")
    start = document(journal / "session_start.json")
    require(
        final["status"] == "CLOSED"
        and final["capture_session_id"] == sid == start["capture_session_id"]
        and final["journal_version"] == start["journal_version"] == 1
        and type(final["records"]) is int
        and final["records"] == frames > 0,
        "FINAL_RECORD_MISMATCH",
    )
    source = "kite_websocket" if kind == "live" else "kite_rest_historical"
    require(start.get("source", "kite_websocket") == source, "JOURNAL_SOURCE_MISMATCH")
    origin = "live_provider" if kind == "live" else "historical_import"
    require(start.get("origin_kind", "live_provider") == origin, "JOURNAL_ORIGIN_MISMATCH")
    require(start.get("acknowledgement_version") in (None, 1), "UNKNOWN_ACK_VERSION")
    instrument = checked(journal / "instrument_manifest.json")
    instrument_pin = final.get("instrument_manifest_sha256")
    require(
        (instrument_pin is None and not instrument.exists())
        or (kind == "live" and instrument.is_file() and sha256_file(instrument) == instrument_pin),
        "INSTRUMENT_MANIFEST_MISMATCH",
    )
    _audit(journal, final["audit_job_id"])
    seals = final["seals"]
    require(seals and seals == [f"segment-{i:06d}.jsonl.seal.json" for i in range(1, len(seals) + 1)], "SEAL_SEQUENCE")
    ingestion, batches = _ingestion(conn, journal, sid, len(seals), frames)
    expected = set(seals) | {n.removesuffix(".seal.json") for n in seals}
    actual = {p.name for p in journal.glob("segment-*")}
    require(not actual or actual == expected, "INCOMPLETE_OR_EXTRA_ORIGINALS")
    hashes: dict[str, str] = {}
    size = 0
    if actual:
        signed: dict[str, tuple[str, int]] = {}

        def verify_pair(name: str) -> tuple[str, str, str, int, int]:
            seal_path = checked(journal / name)
            require(seal_path.is_file() and seal_path.stat().st_size <= 65536, "UNSAFE_SEAL")
            raw = seal_path.read_bytes()
            seal = loads_strict_object(raw, max_bytes=65536)
            filename = name.removesuffix(".seal.json")
            file = checked(journal / filename)
            require(file.is_file(), "MISSING_SEGMENT")
            before = file.stat()
            require(0 < before.st_size <= 8_388_608, "INVALID_SEGMENT_SIZE")
            digest = sha256_file(file)
            after = file.stat()
            require(
                (before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns)
                == (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns),
                "SEGMENT_CHANGED_DURING_CHECK",
            )
            _, records = _seal(sid, seal, filename, digest, before.st_size)
            return filename, digest, sha256_hex(raw), records, before.st_size + len(raw)

        for filename, digest, seal_hash, records, amount in ordered_reads(
            verify_pair, seals, min(hash_workers, len(seals))
        ):
            signed[filename] = digest, records
            hashes[filename + ".seal.json"] = seal_hash
            hashes[filename] = digest
            size += amount
        require(sha256_canonical(signed) == batches, "SEGMENT_RECEIPT_MISMATCH")
    return {
        "final_sha256": sha256_file(journal / "session_final.json"),
        "start_sha256": sha256_file(journal / "session_start.json"),
        "ingestion_sha256": ingestion,
        "batches_sha256": batches,
        "segment_files": len(actual),
        "segment_bytes": size,
        "inventory_sha256": sha256_canonical(hashes),
        "declared_files": len(expected),
        "members_sha256": sha256_canonical(sorted(expected)),
    }, hashes


def archive_evidence(folder: Path, sid: str, proof: Doc, hashes: dict[str, str]) -> tuple[Doc, bool]:
    """Read the entire gzip stream, including the CRC. Compare uncompressed member contents."""
    path = checked(folder / "segments.tar.gz")
    manifest = folder / "archive_manifest.json"
    m = document(manifest)
    require(
        m["capture_session_id"] == sid
        and checked(Path(m["archive_file"])) == path
        and m["segment_count"] == m["seal_count"] == proof["declared_files"] // 2
        and type(m["original_bytes"]) is int
        and m["original_bytes"] > 0
        and m["archive_bytes"] == path.stat().st_size
        and sha256_file(path) == m["archive_sha256"],
        "ARCHIVE_IDENTITY_OR_DIGEST",
    )
    legacy = not any(k in m for k in ("members", "originals_deleted", "deleted_file_count"))
    require(not legacy or hashes, "LEGACY_WITHOUT_ORIGINALS")
    if not legacy:
        ok, reason = verify_archive_manifest(folder, expected_names=set(hashes) or None)
        require(ok, reason)
        require(
            m["originals_deleted"] is (not hashes)
            and type(m["deleted_file_count"]) is int
            and m["deleted_file_count"] == (0 if hashes else m["file_count"]),
            "ARCHIVE_STATE_MISMATCH",
        )
    names: set[str] = set()
    archived: dict[str, tuple[str, int]] = {}
    seals: dict[str, Doc] = {}
    total = 0
    with gzip.open(path, "rb") as gz:
        with tarfile.open(fileobj=gz, mode="r|", bufsize=1024 * 1024) as tf:
            for item in tf:
                name = item.name
                require(
                    MEMBER.fullmatch(name)
                    and name not in names
                    and item.type in (tarfile.REGTYPE, tarfile.AREGTYPE)
                    and not item.issparse()
                    and 0 < item.size <= 8388608,
                    "UNSAFE_TAR_MEMBER",
                )
                names.add(name)
                total += item.size
                require(len(names) <= proof["declared_files"] and total <= m["original_bytes"], "ARCHIVE_LIMIT")
                stream = tf.extractfile(item)
                if stream is None:
                    raise Blocked("MISSING_TAR_MEMBER")
                with stream:
                    raw = stream.read()
                digest = sha256_hex(raw)
                require(not hashes or digest == hashes.get(name), "ARCHIVE_CONTENT_MISMATCH")
                if name.endswith(".seal.json"):
                    seals[name.removesuffix(".seal.json")] = loads_strict_object(raw, max_bytes=65536)
                else:
                    archived[name] = digest, len(raw)
        while tail := gz.read(1048576):
            require(not tail.strip(b"\0"), "ARCHIVE_TRAILING_CONTENT")
    require(
        sha256_canonical(sorted(names)) == proof["members_sha256"]
        and len(names) == m["file_count"] == proof["declared_files"]
        and total == m["original_bytes"]
        and (not hashes or total == proof["segment_bytes"]),
        "ARCHIVE_MEMBERS_MISMATCH",
    )
    signed = {name: _seal(sid, seals[name], name, *info) for name, info in archived.items()}
    require(sha256_canonical(signed) == proof["batches_sha256"], "ARCHIVE_RECEIPT_MISMATCH")
    stamp = datetime.fromisoformat(m["archived_at_utc"])
    require(stamp.tzinfo is not None and stamp <= datetime.now(UTC), "INVALID_ARCHIVE_TIME")
    return m, legacy

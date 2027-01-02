# Bronze routing and lifecycle

## Offline refresh and acceptance

Stop all owners and writers first. Back up the database and retain both the original
journals and the Parquet tree. The refresh below changes only the persisted view.
It never exports, prunes, archives, reconciles flags or deletes segments.

```powershell
$db = "data\medallion\medallion.duckdb"
$pq = "data\medallion\bronze_parquet"
uv run python scripts/offloads/offload_bronze_parquet.py --refresh-only --db-path $db --parquet-root $pq
if ($LASTEXITCODE -ne 0) { throw "Refresh blocked. Investigate before retrying." }
uv run python scripts/offloads/verify_silver_parity.py --db $db --parquet-root $pq --session-id c01e0e8d59bf4cac929504710c24364e
if ($LASTEXITCODE -ne 0) { throw "Unsafe parity: retain all copies." }
```

Use the correct roots explicitly for detached databases. The view stores absolute paths;
rebuild after moving the store. A prior view that can no longer bind must be investigated
before rebuilding. Do not drop that view to bypass a failure.

- Fully staged sessions stay on DuckDB. Cutover verifies that the recorded Parquet
  files cover every live row, then switches the view before any delete chunk. An
  interrupted prune stays on Parquet. A verified zero-live-row session is readable
  even if its prune marker is stale; that does not authorize archive or unlink.
- The same manifest snapshot determines both the exclusion list and explicit file
  list. Directory labels do not replace stored sources. Unlisted files do not enter
  the view. Hashing and multiset comparison can require substantial time, RAM and
  DuckDB spill space. Use exclusive maintenance and immutable source files.
- The parity CLI exits nonzero unless compaction_safe is true. It checks session-scoped
  tick event sets, duplicate counts and the complete Bronze event/format/source multiset
  against raw Parquet. After cutover this is not independent evidence of the originals:
  retain pre-cutover evidence. No tick parity means no destructive tick workflow.
  Historical candles require a separate acceptance contract.
- Regenerate the lifecycle plan after refresh. Never use old parity reports or a
  READY label alone to authorize deletion. The session CLI rechecks safety.

## Existing operations

1.  Replay:
uv run python scripts\offloads\replay_pruned_silver_session.py `
  --session-id "ba7c61297ad049babaffeb75d6c3b01a" `
  --max-rows-override 11000000 `
  --memory-limit 20GB `
  --temp-directory C:\Temp\duckdb_replay_spill

2.  Verify:
-   uv run python scripts\offloads\verify_silver_parity.py --session-id  "ba7c61297ad049babaffeb75d6c3b01a"

-   Set-Location C:\Projects\nse_quant_platform
    $db = ".\data\medallion\medallion.duckdb"
    $parity = ".\scripts\offloads\verify_silver_parity.py"

    uv run python $parity --db $db --session-id "8f4a8cde2c0e417b93d80352045c7452"
    Write-Host "EXIT_8f4a=$LASTEXITCODE"

    uv run python $parity --db $db --session-id "ba7c61297ad049babaffeb75d6c3b01a"
    Write-Host "EXIT_ba7c=$LASTEXITCODE"

3.  Backup:
$stamp = Get-Date -Format "yyyyMMdd_HHmmss"
$backupDir = "C:\Projects\nse_quant_platform\backups\medallion_$stamp"
New-Item -ItemType Directory -Path $backupDir -Force | Out-Null
Copy-Item "C:\Projects\nse_quant_platform\data\medallion\medallion.duckdb*" -Destination $backupDir

4.  Run the offline EXPORT DATABASE / IMPORT DATABASE swap into a staging DuckDB file:


Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"

$repoRoot     = "C:\Projects\nse_quant_platform"
$dbPath       = Join-Path $repoRoot "data\medallion\medallion.duckdb"
$stamp        = Get-Date -Format "yyyyMMdd_HHmmss"
$backupDir    = Join-Path $repoRoot "backups\medallion_$stamp"
$stageRoot    = Join-Path $repoRoot "data\medallion\_compact_stage_$stamp"
$exportDir    = Join-Path $stageRoot "export"
$stagedDb     = Join-Path $stageRoot "medallion.duckdb"
$parityScript = Join-Path $repoRoot "scripts\offloads\verify_silver_parity.py"

$sessions = @(
    @{ id = "8f4a8cde2c0e417b93d80352045c7452"; expected = 10004778 },
    @{ id = "ba7c61297ad049babaffeb75d6c3b01a"; expected = 10511382 }
)

$ownerProcs = Get-CimInstance Win32_Process -ErrorAction SilentlyContinue | Where-Object {
    $_.CommandLine -and $_.CommandLine -match "run_medallion_store_owner\.py"
}
if ($ownerProcs) {
    throw "run_medallion_store_owner.py is still running (PIDs: $($ownerProcs.ProcessId -join ', ')). Stop it before offline compaction."
}
if (-not (Test-Path -LiteralPath $dbPath)) {
    throw "Target DB not found: $dbPath"
}

foreach ($s in $sessions) {
    uv run python $parityScript --db $dbPath --session-id $s.id
    if ($LASTEXITCODE -ne 0) {
        throw "Pre-swap parity check failed for session $($s.id)"
    }
}

$dbDir = Join-Path $repoRoot "data\medallion"
New-Item -ItemType Directory -Path $backupDir -Force | Out-Null
$copied = Get-ChildItem -LiteralPath $dbDir -Filter "medallion.duckdb*" |
    Copy-Item -Destination $backupDir -Force -PassThru
if (-not $copied) {
    throw "No medallion.duckdb* files found in $dbDir"
}
New-Item -ItemType Directory -Path $exportDir -Force | Out-Null
$exportSqlPath = ($exportDir -replace "\\", "/")

& uv run python -c @"
import duckdb, sys

src_db, exp_dir, dst_db = sys.argv[1], sys.argv[2], sys.argv[3]
src = duckdb.connect(src_db, read_only=True)
try:
    src.execute("SET memory_limit='20GB';")
    src.execute(f"EXPORT DATABASE '{exp_dir}' (FORMAT PARQUET);")
finally:
    src.close()

dst = duckdb.connect(dst_db)
try:
    dst.execute("SET memory_limit='20GB';")
    dst.execute(f"IMPORT DATABASE '{exp_dir}';")
    dst.execute("CHECKPOINT;")
finally:
    dst.close()
"@ $dbPath $exportSqlPath $stagedDb
if ($LASTEXITCODE -ne 0) {
    throw "DuckDB EXPORT/IMPORT compaction failed."
}

foreach ($s in $sessions) {
    $rawJson = uv run python $parityScript --db $stagedDb --parquet-root (Join-Path $dbDir "bronze_parquet") --session-id $s.id
    if ($LASTEXITCODE -ne 0) {
        throw "Post-swap parity check failed for session $($s.id)"
    }
    $report = ($rawJson -join "`n") | ConvertFrom-Json
    if (-not $report.compaction_safe -or [int]$report.silver_market_observations.rows -ne $s.expected) {
        throw "Staged DB row/parity mismatch for $($s.id): got $($report.silver_market_observations.rows), expected $($s.expected)"
    }
}

$oldSwapBackup = Join-Path $backupDir "pre_replace_swap"
New-Item -ItemType Directory -Path $oldSwapBackup -Force | Out-Null
Get-ChildItem -LiteralPath (Split-Path $dbPath -Parent) -Filter "medallion.duckdb*" |
    Move-Item -Destination $oldSwapBackup -Force
Move-Item -LiteralPath $stagedDb -Destination $dbPath -Force

foreach ($s in $sessions) {
    uv run python $parityScript --db $dbPath --session-id $s.id
    if ($LASTEXITCODE -ne 0) {
        throw "Final live-path parity check failed for session $($s.id)"
    }
}

Write-Host "Compaction swap complete. Backup: $backupDir | Staging export retained at: $exportDir"


5.  Offload, Prune & Archive Journals (Post-Normalization Lifecycle):
    - Quarantined journals (interrupted / non-CLOSED) stay out of archival until repaired and sealed.
    - Keep control/audit anchors in `data\medallion\bronze\journals\<session_id>\` (`session_start.json`, `session_final.json`, `.owner_verify_pin.json`, `audit.duckdb`, `ack-*.json`).
    - Compress only `segment-*.jsonl` and `segment-*.jsonl.seal.json` into `data\medallion\archive\journals\<session_id>\segments.tar.gz` with `archive_manifest.json`.
    - Never use PowerShell `-WhatIf` inside Python code; rely on `--dry-run`, full-prune checks (`COUNT(*) == 0` in `bronze.event_variants`), offload/archive manifest verification, and explicit `--delete-archived-segments`.

    # 5a. Offload to Parquet, prune DuckDB, refresh bronze.event_variants_unified, and archive (keep originals)
    uv run python scripts\offloads\offload_bronze_parquet.py `
      --db-path data\medallion\medallion.duckdb `
      --journals-dir data\medallion\bronze\journals `
      --parquet-root data\medallion\bronze_parquet `
      --session-id "8f4a8cde2c0e417b93d80352045c7452" `
      --prune `
      --create-union-view `
      --archive-journals

    # 5b. Verify Silver parity before removing archived segments
    uv run python scripts\offloads\verify_silver_parity.py `
      --db data\medallion\medallion.duckdb `
      --session-id "8f4a8cde2c0e417b93d80352045c7452"

    # Continue only when compaction_safe is true and Silver has exactly 10,004,778 rows.
    # This is the expected result for session 8f4a8cde2c0e417b93d80352045c7452.

    # 5c. Verify archive SHA-256 and exact segment/seal member set (read-only)
    @'
import hashlib, json, re, tarfile
from pathlib import Path

sid = "8f4a8cde2c0e417b93d80352045c7452"
src = Path(r"data\medallion\bronze\journals") / sid
base = Path(r"data\medallion\archive\journals") / sid
manifest = json.loads((base / "archive_manifest.json").read_text(encoding="utf-8"))
archive = Path(manifest["archive_file"])

h = hashlib.sha256()
with archive.open("rb") as fh:
    for chunk in iter(lambda: fh.read(1024 * 1024), b""):
        h.update(chunk)

pattern = re.compile(r"^segment-[0-9]{6}\.jsonl(?:\.seal\.json)?$")
expected_names = {p.name for p in src.iterdir() if p.is_file() and not p.is_symlink() and pattern.match(p.name)}
with tarfile.open(archive, mode="r:gz") as tf:
    members = [m.name for m in tf.getmembers() if m.isfile()]

sha256_match = h.hexdigest() == manifest["archive_sha256"]
manifest_members = manifest.get("members")
member_set_match = (
    set(members) == expected_names
    and len(members) == manifest["file_count"]
    and (manifest_members is None or set(members) == set(manifest_members))
)
print({
    "sha256_match": sha256_match,
    "member_count": len(members),
    "manifest_file_count": manifest["file_count"],
    "expected_original_files": len(expected_names),
    "exact_set_match": member_set_match,
})
if not sha256_match or not member_set_match:
    raise SystemExit("Archive SHA-256 or exact member-set verification failed")
'@ | uv run python -

    # The large session has 20,022 segment/seal files. Re-run with
    # --delete-archived-segments only after Silver parity (10,004,778 rows) and
    # archive SHA-256/member-set verification pass; all control files stay in journals.
    uv run python scripts\offloads\offload_bronze_parquet.py `
      --db-path data\medallion\medallion.duckdb `
      --journals-dir data\medallion\bronze\journals `
      --parquet-root data\medallion\bronze_parquet `
      --session-id "8f4a8cde2c0e417b93d80352045c7452" `
      --create-union-view `
      --archive-journals `
      --delete-archived-segments

    # 5e. Optional: inspect job/receipt state for the session
    uv run python scripts\offloads\inspect_job_receipts.py


0.  Audit:
  @'
import duckdb

db = r"C:\Projects\nse_quant_platform\data\medallion\medallion.duckdb"
sid = "ba7c61297ad049babaffeb75d6c3b01a"
conn = duckdb.connect(db, read_only=True)
try:
    for schema, table in (
        ("bronze", "event_variants"),
        ("bronze", "event_variants_unified"),
    ):
        exists = conn.execute(
            """
            SELECT COUNT(*) FROM information_schema.tables
            WHERE table_schema = ? AND table_name = ?
            """,
            [schema, table],
        ).fetchone()[0]
        if not exists:
            print(f"{schema}.{table}: MISSING")
            continue
        rows = conn.execute(
            f"""
            SELECT
                source,
                payload_format,
                COUNT(*) AS total_rows,
                COUNT(DISTINCT capture_event_id) AS distinct_events,
                MIN(ingest_sequence) AS min_seq,
                MAX(ingest_sequence) AS max_seq
            FROM "{schema}"."{table}"
            WHERE capture_session_id = ?
            GROUP BY source, payload_format
            ORDER BY source, payload_format
            """,
            [sid],
        ).fetchall()
        print(f"--- {schema}.{table} ---")
        for r in rows:
            print(r)

    silver_rows = conn.execute(
        """
        SELECT COUNT(*), COUNT(DISTINCT capture_event_id)
        FROM "silver"."market_observations"
        WHERE capture_session_id = ?
        """,
        [sid],
    ).fetchone()
    print("--- silver.market_observations ---", silver_rows)
finally:
    conn.close()
'@ | uv run python -

### Session `8f4a8cde2c0e417b93d80352045c7452` — Offload, Parity, Archive & Cleanup

1. **Confirm owner is stopped and back up DuckDB**
   ```powershell
   $repoRoot = "C:\Projects\nse_quant_platform"
   $dbPath = Join-Path $repoRoot "data\medallion\medallion.duckdb"
   $stamp = Get-Date -Format "yyyyMMdd_HHmmss"
   $backupDir = Join-Path $repoRoot "backups\medallion_$stamp"

   $ownerProcs = Get-CimInstance Win32_Process -ErrorAction SilentlyContinue | Where-Object {
       $_.CommandLine -and $_.CommandLine -match "run_medallion_store_owner\.py"
   }
   if ($ownerProcs) {
       throw "run_medallion_store_owner.py is still running (PIDs: $($ownerProcs.ProcessId -join ', '))."
   }

   New-Item -ItemType Directory -Path $backupDir -Force | Out-Null
   Copy-Item "C:\Projects\nse_quant_platform\data\medallion\medallion.duckdb*" -Destination $backupDir -Force


## Manifest lifecycle

General Medallion manifest retention is deliberately separate from Bronze segment
offload and journal archival. Use
[MANIFEST_LIFECYCLE.md](MANIFEST_LIFECYCLE.md) and
plan_manifest_lifecycle.py for inventory and evidence-gated archive candidates.
The default run is read-only. Explicit `--archive-eligible` creates and verifies
byte-for-byte cold copies; canonical source files are retained and local pruning
is not implemented or authorized.


## Capture manifest lifecycle hand-off

After Bronze pruning and journal offload have completed, write a fresh final
Bronze lifecycle plan and then use the capture-manifest adapter. It consumes
`data/medallion/lifecycle_plans/bronze_lifecycle_plan_*.json` and the
`data/medallion/archive/journals/<session_id>/archive_manifest.json`
receipts. It avoids a second Bronze/Silver parity scan and does not re-read the
journal TAR files.

~~~powershell
uv run python scripts/offloads/plan_bronze_lifecycle.py --db-path data/medallion/medallion.duckdb --journals-dir data/medallion/bronze/journals --parquet-root data/medallion/bronze_parquet --archive-root data/medallion/archive/journals
uv run python scripts/offloads/plan_capture_manifest_lifecycle.py
~~~

After reviewing the plan, archive eligible capture-ingestion manifests with
gzip and verified decompression/readback:

~~~powershell
uv run python scripts/offloads/plan_capture_manifest_lifecycle.py --archive-eligible
~~~

The canonical source path is
`data/medallion/manifests/capture_ingestion`; compressed objects are written
to `data/medallion/archive/manifests/capture_ingestion`. Canonical manifests
are retained. The adapter requires the versioned Bronze lifecycle contract,
completed journal unlink, exact archive/parity receipt and the manifest
audit/reference graph. It does not authorize hot-manifest deletion or change
archive retrieval semantics. See
[MANIFEST_LIFECYCLE.md](MANIFEST_LIFECYCLE.md) for the evidence contract and
failure gates.

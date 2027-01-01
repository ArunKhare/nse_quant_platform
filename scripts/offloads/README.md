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
    $rawJson = uv run python $parityScript --db $stagedDb --session-id $s.id
    if ($LASTEXITCODE -ne 0) {
        throw "Post-swap parity check failed for session $($s.id)"
    }
    $report = $rawJson | ConvertFrom-Json
    if (-not $report.parity_ok -or [int]$report.silver_market_observations.rows -ne $s.expected) {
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
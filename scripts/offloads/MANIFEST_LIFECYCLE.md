# Capture-ingestion manifest lifecycle

## Scope

This workflow covers the content-addressed manifest store configured by
MedallionCaptureConsumer at:

- Hot canonical root: **data/medallion/manifests/capture_ingestion**
- Cold archive root: **data/medallion/archive/manifests/capture_ingestion**

It does not scan or mutate other manifest families under
data/medallion/manifests. Those families need their own reference and receipt
contracts before lifecycle decisions can be made.

## Safety model

The planner is read-only against DuckDB and the canonical manifest root. It
classifies the session-plan, segment-plan and acknowledgement manifests using
their content hashes, then verifies the durable reference graph:

1. medallion_audit.capture_session_receipts points to the exact session-plan
   hash and ingestion job.
2. The parent ingestion job has the expected command, scope hash and latest
   SUCCEEDED audit state.
3. Every segment in the session plan has its exact content-addressed segment
   plan, a matching successful child audit job, and a matching
   bronze.ingest_batches receipt.
4. Every segment batch has a persisted input artifact whose SHA-256 matches the
   source hash. Batch event counts and conflict counts must reconcile. If
   Bronze rows remain, their first-write count must be complete; a partial
   prune is blocked.
5. Every acknowledgement reference resolves to the exact acknowledgement
   manifest and the referenced fields agree.
6. A session-specific Silver parity report exists and asserts all of
   parity_ok, duplicate_free, source_identity_preserved and compaction_safe
   as true. It must also identify the session and payload_format.

Missing, ambiguous, corrupt, partial or mismatched evidence blocks the session
and all of its related manifests. Unknown and unreferenced manifests are
blocked rather than guessed to be disposable.

## Parity report contract

Place one UTF-8 JSON report per session at:

data/medallion/parity_reports/capture_ingestion/<session_id>.json

The report must contain:

~~~json
{
  "session_id": "the exact capture session ID",
  "payload_format": "the verified payload format",
  "parity_ok": true,
  "duplicate_free": true,
  "source_identity_preserved": true,
  "compaction_safe": true
}
~~~

The existing scripts/offloads/verify_silver_parity.py emits this shape for
kite_decoded_tick_json@1. It is not a universal candle or option-stream
parity verifier. For other payload families, use their own acceptance
contract and only persist a report after the family-specific parity has
passed. Do not relabel a tick-only report as proof for a different family.

Example for a tick session, from the repository root:

~~~powershell
$sid = "REPLACE_WITH_SESSION_ID"
$reportDir = "data\medallion\parity_reports\capture_ingestion"
New-Item -ItemType Directory -Path $reportDir -Force | Out-Null
$reportText = uv run python scripts\offloads\verify_silver_parity.py --db data\medallion\medallion.duckdb --session-id $sid --parquet-root data\medallion\bronze_parquet
if ($LASTEXITCODE -ne 0) {
    throw "Silver parity failed; retain the canonical manifests."
}
$reportPath = Join-Path $reportDir "$sid.json"
[System.IO.File]::WriteAllText((Join-Path (Get-Location) $reportPath), $reportText, [System.Text.UTF8Encoding]::new($false))
~~~

## Run the planner

Stop the Medallion owner before offline maintenance, or work from a consistent
isolated snapshot. The planner never creates or modifies DuckDB objects.

Read-only plan:

~~~powershell
uv run python scripts\offloads\plan_manifest_lifecycle.py --db-path data\medallion\medallion.duckdb --manifest-root data\medallion\manifests\capture_ingestion --parity-report-root data\medallion\parity_reports\capture_ingestion
~~~

Copy eligible manifests to the cold archive and verify their content-addressed
readback:

~~~powershell
uv run python scripts\offloads\plan_manifest_lifecycle.py --db-path data\medallion\medallion.duckdb --manifest-root data\medallion\manifests\capture_ingestion --parity-report-root data\medallion\parity_reports\capture_ingestion --archive-root data\medallion\archive\manifests\capture_ingestion --archive-verified
~~~

Both commands write a point-in-time JSON report under
data/medallion/lifecycle_plans/. A nonzero exit means at least one manifest or
session is blocked; review the report and do not bypass its reason codes.

## What this workflow does not do

- It does not unlink or move anything from the canonical ManifestStore root.
- It does not mutate capture_session_receipts, audit jobs, Bronze batches,
  input artifacts, Silver tables or Gold artifacts.
- It does not infer a Silver receipt from a filesystem manifest alone.
- It does not treat the tick parity verifier as proof for candle, native
  option-chain or other payload families.
- It does not authorize local manifest pruning.

The canonical manifests remain in place because current ManifestStore.read
resolves them directly from the configured hot root. Archiving is an exact
content-addressed copy, not a reader cutover. A separate future change must
introduce and test archive-aware reads, replay/recovery compatibility and
retention governance before any canonical copy can be removed.

## Focused tests

~~~powershell
uv run python -m pytest -o "addopts=-q" tests/data_platform/test_manifest_lifecycle.py
uv run ruff check src/nse_quant/data_platform/manifest_lifecycle.py scripts/offloads/plan_manifest_lifecycle.py tests/data_platform/test_manifest_lifecycle.py
~~~

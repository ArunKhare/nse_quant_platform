# Manifest lifecycle planning

## Scope and safety

This workflow is separate from Bronze Parquet offload and journal-segment archival.
It inventories JSON manifests beneath data/medallion/manifests and writes a
point-in-time plan. It never moves, rewrites, archives or deletes a source manifest.

The default policy is preservation. A manifest is a candidate only when it has an
explicit disposable marker (disposable, temporary, superseded, duplicate, or
ephemeral) or a manifest_type/kind that explicitly denotes temporary, ephemeral,
duplicate, superseded or transient data.

Canonical acknowledgement/checkpoint, source, lineage, audit, session, receipt,
replay, pin, publication and revision manifests remain in place. Active, failed,
unrecognized or non-terminal statuses remain in place. Manifests referenced by
another manifest remain in place. Invalid JSON is quarantined in the plan; it is
not moved or repaired. Duplicate manifest IDs are blocked as ambiguous.

## Receipt and parity evidence contract

Do not infer parity from row counts or reuse the tick-only verifier for another
payload family. Supply an evidence index generated from the authoritative Silver
receipt and the parity verifier appropriate to that payload family.

Example manifest-evidence-index.json:

~~~json
{
  "schema_version": 1,
  "receipts": [
    {
      "manifest_id": "temporary-build-123",
      "silver_receipt_id": "silver-receipt-456",
      "receipt_status": "DURABLE",
      "session_status": "CLOSED",
      "parity": {
        "status": "PASS",
        "payload_family": "kite-candle-1m@1",
        "source_identity_preserved": true,
        "duplicate_free": true,
        "missing_events": 0,
        "extra_events": 0
      }
    }
  ]
}
~~~

The planner requires a durable Silver receipt, a terminal/closed session, a PASS
parity result scoped to a named payload family, preserved source identity, no
duplicates, and zero missing/extra events. Missing or incomplete evidence blocks
archival eligibility. This JSON is an evidence hand-off contract, not a replacement
for the receipt store or verifier; its producer must retain the source report IDs
and provenance used to construct it. Duplicate receipt records are rejected.

## Run

From the repository root, first run an inventory without evidence:

~~~powershell
uv run python scripts/offloads/plan_manifest_lifecycle.py --manifests-dir data/medallion/manifests
~~~

Then provide a reviewed evidence index:

~~~powershell
uv run python scripts/offloads/plan_manifest_lifecycle.py --manifests-dir data/medallion/manifests --evidence-index reports/manifest-evidence-index.json --archive-root data/medallion/archive/manifests
~~~

The report is written beneath data/medallion/lifecycle_plans by default.
Review each row and reason. A successful command means only that a report was
written; it does not authorize a file operation.

## Actions

- KEEP_ACTIVE: status is active, failed, unrecognized or non-terminal.
- KEEP_CANONICAL: canonical lineage/recovery record, referenced by another
  manifest, no explicit disposable marker, or conservative default.
- BLOCKED: explicitly disposable but receipt/parity evidence is absent or fails,
  IDs are ambiguous, or the archive index is invalid.
- READY_TO_ARCHIVE: explicit disposable candidate with complete evidence and
  no inbound reference found within this manifest tree.
- ARCHIVED_VERIFIED: a byte-for-byte archive copy is listed in the archive
  index and its byte count and SHA-256 match on this run.
- QUARANTINE: unreadable or invalid JSON; retain for investigation.

The planner does not issue READY_TO_PRUNE_LOCAL. A local copy must not be
deleted merely because a Silver receipt and parity report exist. External code,
DuckDB tables, replay bundles, scheduler state and audit stores may also reference
the manifest. A separate dependency audit and a tested retrieval path are required
before a distinct pruning implementation is considered.

## Archive index contract

The planner verifies byte-for-byte archive copies using
manifest_archive_index.json beneath the archive root. Archive mode creates this index
and preserves existing entries; plan-only mode can verify an index created by a prior run:

~~~json
{
  "schema_version": 1,
  "entries": [
    {
      "manifest_id": "temporary-build-123",
      "source_sha256": "SHA256_OF_ORIGINAL_BYTES",
      "archive_path": "sha256/ab/<sha256>.json",
      "archive_bytes": 1234
    }
  ]
}
~~~

The archive path must remain beneath the archive root. A mismatched digest, size,
missing target, ambiguous index entry or invalid path does not count as verified.
A malformed index blocks archival candidates. Archive mode creates copies and updates
the index, but it does not remove local copies. `local_pruning_authorized` remains
false for every report.

## Tests

~~~powershell
uv run python -m pytest -q tests/scripts/test_plan_manifest_lifecycle.py
uv run ruff check scripts/offloads/plan_manifest_lifecycle.py tests/scripts/test_plan_manifest_lifecycle.py
~~~

Treat every report as point-in-time. Rerun after any receipt, manifest, reference
or archive-index change. Keep the authoritative source reports and evidence index
under the repository's normal audit/backup policy.

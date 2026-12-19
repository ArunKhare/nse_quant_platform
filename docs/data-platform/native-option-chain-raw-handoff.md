# Native option-chain raw handoff

## Purpose

Import immutable native Kite option-chain snapshot artifacts exported from a
separate capture worktree into the main unified Medallion database. The import
is an explicit, one-shot owner operation. It does not copy or attach a DuckDB
database and does not import source-side derived tables or operational state.

## Safety and lineage

- The complete manifest and every artifact are preflighted before the first
  destination write.
- Existing destination scopes are also preflighted as a complete set before
  the first write. Partial or conflicting first-write lineage fails closed.
- Each payload must match its manifest SHA-256 and the native snapshot codec's
  canonical byte representation.
- Bronze ingestion uses the native snapshot artifact writer with
  `origin_kind='historical_import'`. Destination event IDs and ingest sequences
  are allocated by the destination Bronze owner.
- Original source batch/job/sequence metadata is retained in
  `medallion_audit.native_option_chain_handoff_provenance`.
- Silver normalization verifies the exact Bronze recording and retains the
  snapshot and quote observations. Publication and decision eligibility remain
  false.
- Historical imports are excluded from the live native snapshot cohort query,
  which continues to require `origin_kind='live_provider'`.
- Re-running the import verifies existing Bronze, Silver and provenance pins.
  Conflicting or incomplete records fail closed; the source files are never
  modified.

## Run

Run from the main worktree after checking out the implementation branch and
installing the project environment. Ensure no other Medallion owner process is
running; the existing owner lock is acquired by this operation.

```powershell
$revision = (git rev-parse HEAD).Trim()
$code = @'
from pathlib import Path
from nse_quant.data_platform.medallion_capture_consumer import configured_consumer

consumer = configured_consumer(
    code_revision=REVISION,
    actor="medallion_store_owner",
    poll_seconds=1.0,
    enable_native_surface=False,
    resource_profile="historical",
)
print(consumer.import_native_option_chain_handoff(
    Path(r"C:\Projects\kite_raw_handoff\native_iv30_option_chain\handoff_manifest.json")
))
'@
$code.Replace("REVISION", $revision) | python -
```

The operation opens the configured unified Medallion database through the
existing consumer owner lifecycle and holds the existing OS owner lock. It
does not start a second owner or modify the source worktree.

## Acceptance checks

A successful result must report `status='PASS'`, manifest artifact count,
Bronze insert/retry counts, Silver snapshot/quote insert counts, and provenance
row count. Both `publication_asserted` and
`decision_eligibility_asserted` must remain false.

After import, verify the following in the destination database:

- one historical Bronze event per manifest artifact;
- one native Silver snapshot per artifact and its derived quote rows;
- one provenance row per artifact;
- no historical artifact is returned by
  `latest_snapshot_cohort_pins_owner`;
- a second import produces no new Bronze, Silver or provenance rows.

Keep the original source database and handoff directory until all destination
parity and rollback acceptance checks pass. Do not remove the source until the
migration owner signs off.

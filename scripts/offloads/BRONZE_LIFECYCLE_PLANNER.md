# Bronze lifecycle planner

This remains a compatibility report, not an approval or execution command.
For current end-to-end operations use the [Bronze lifecycle runbook](BRONZE_LIFECYCLE.md).
The new runner can read legacy `READY_TO_PRUNE` IDs and counts for verification
only. A legacy plan can never authorize cleanup.

Run against an offline store or isolated snapshot with corresponding Parquet,
journals and archive roots. Do not open the owner’s live DuckDB during capture.
The planner reads the store and writes a plan, never prunes rows or unlinks files.

```powershell
uv run python scripts/offloads/plan_bronze_lifecycle.py --help
uv run python -m pytest -o "addopts=-q" tests/scripts/test_plan_bronze_lifecycle.py tests/data_platform/test_bronze_parquet_offload.py
```

- Each plan row includes a reason. A successful CLI exit means the report was written,
  not that all sessions are ready. Review blocked rows individually.
- Offload verification checks unique manifests and the size and SHA-256 of referenced
  Parquet files. Live Bronze rows require an explicit unpruned marker before a prune
  recommendation. Zero live rows require the verified, pruned manifest.
- The archive verifier checks the digest, size, TAR member count and names against
  the manifest and, when present, the original segment and seal filenames.
  This does not compare the contents of each original with the corresponding TAR entry.
  The archived field means verification succeeded in this run, not just that a manifest exists.
- Missing or inconsistent deletion markers block completion. Without
  --allow-unlink-archived, verified originals are retained. With it, unlink eligibility
  also requires verify_session_parity to pass for kite_decoded_tick_json@1 against
  bronze.event_variants_unified. Unsupported or unavailable parity blocks unlink.
  Planning large archives can require substantial disk reads and event-ID comparisons.
- Treat the plan as a point-in-time report. Recheck evidence at execution time.

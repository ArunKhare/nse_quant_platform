# MD-02 resolver-to-owner integration QA acceptance

**Date:** 2026-11-30  
**Branch:** `feat/md02-native-surface-integration`  
**Code baseline:** `33b36f68d48009168e8bbb5e028e8e30d079a64c`  
**Status:** User-confirmed focused and full QA/tests passed.

## Accepted scope

The resolver-backed same-database native-surface persistence/replay regression is QA-accepted. The regression creates provider-neutral reference Bronze batches, normalizes them into append-only Silver assessments, resolves calendar/forward/rate artifacts using exact revision, context and source-record pins, and supplies those exact resolver outputs to the existing sidecar comparison and Medallion owner persistence path.

The accepted assertions cover analytical result equivalence (apart from the separately pinned transport-derived batch identity), immutable owner-connection persistence/retry, read-only unified Medallion replay and provider-envelope equality.

## Scope exclusions

This acceptance validates software integration using provider-neutral test fixtures. It does not approve:

- provider licensing, source authority, precedence or provider configuration;
- production reference-data ingestion or real-data coverage;
- continuous owner-loop scheduling or automatic source selection;
- Gold publication or decision eligibility;
- paper-loop/provider cutover, live execution or historical backfill;
- native-IV30 sidecar retirement.

The existing single Medallion writer remains the only writer to `medallion.duckdb`. The sidecar remains the operational fallback. No decision or paper-order behavior is changed.

## Next dependency

Before owner-loop scheduling, review each reference dataset independently: expiry calendar, matched forward and risk-free rate. The review must establish approved provider/source, licensing and permitted use, precedence/fallback policy, coverage, correction/revision semantics, source and receipt clocks, and point-in-time availability. No provider may be silently selected by implementation.

This record supersedes the “QA pending” status for the resolver-to-owner integration subsection in `docs/NATIVE_SURFACE_REFERENCE_NORMALIZERS.md`, `docs/ROADMAP.md` and `docs/P1_IMPLEMENTATION_PLAN.md`. Other pending gates in those documents remain unchanged.

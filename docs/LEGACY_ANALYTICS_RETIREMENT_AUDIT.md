# Legacy analytics retirement audit

**Audit date:** 2026-12-11  
**Inspected branch:** `chore/legacy-analytics-retirement-20261210`  
**Inspected code head before warmup configuration correction:** `d19f71d9421ccc52778dc1cf1fc8b4008bf8b691`  
**Disposition:** Retirement record. Legacy-derived daily-RV/underlying-IV adapters and legacy spot projections are retired; the legacy price-geometry Gold, candle-return, return-window, and research-publication chain is retired in section 12. Provider-source rows, captured-RV evidence, source databases and operational history remain preserved.

## 1. Retirement rule

The target analytical path is provider observations and explicitly approved option-stream-time RV capture lineage in Bronze, canonical validated observations in Silver, and versioned calculations in Gold. Legacy calculated features, indicators, IV/VRP outputs, regimes, and bundles are not migration inputs or target analytical truth.

Preserve source files, source databases, immutable snapshots, capture journals, event/envelope identities, source clocks, audit records and rollback evidence until their own acceptance gates are complete. An adapter that imports a derived legacy value is not made safe merely because it writes to Bronze.

The retirement scope does not include legacy operational decision/order/position/evidence records. Those have a separate operational migration and retention boundary.

## 2. Confirmed active transitional dependencies — do not delete yet

| Path | Observed dependency | Disposition |
|---|---|---|
| `src/nse_quant/market_data/kite_stream.py` | Still writes option-stream rows through the operational store; still publishes immutable market-state snapshots/history; also captures option-stream Bronze and native source observations. | RV-source migration is reported complete; retain until option-stream capture handoff and every operational market-state consumer are cut over and reconciled. Remove only the obsolete derived-row write after producer/consumer migration. |
| `scripts/run_paper_loop.py` | Imports `DuckDBStore`; has a legacy store path for replay. | Retain until replay and paper-loop storage responsibilities are separated and tested. |
| `src/nse_quant/persistence/store_factory.py` | Constructs `DuckDBStore` for role-specific stores. | Retain; this is currently a shared persistence factory, not just a legacy monolith wrapper. |
| `src/nse_quant/data_platform/medallion_capture_consumer.py` | Imports the legacy option-stream Silver builder in its bounded compatibility migration path; processes historical/live enriched Bronze and captured-RV snapshot imports. | Retain until option-stream migration/reconciliation and compatibility-importer retirement checks are complete; captured-RV migration is reported complete. |
| `scripts/run_option_stream_medallion.py` | Standalone sidecar Silver/Gold worker. | Retain only for rollback/diagnostics until unified-owner parity and backup/restore acceptance; do not run concurrently with the unified owner. |
| `src/nse_quant/market_data/market_state_publication.py`, `market_state_history.py`, `market_state_consumer.py` | Immutable market-state snapshots, history manifests and consumer handoff; snapshots also contain the candidate captured-RV lineage. | Captured-RV migration is reported complete; retain immutable market-state history until every operational snapshot consumer and rollback/restore acceptance are complete. |

The legacy paper-loop entrypoints `src/nse_quant/core/loop.py` and `scripts/run_platform.py` are quarantined fail-closed stubs. Keep the stubs until callers and external runbooks have been migrated; do not restore the old runner.

## 3. Retirement inventory — legacy-derived analytics

These modules implemented calculations or research publication over retained legacy data; they were not the native Medallion builders. Section 12 records the completed retirement, including the branch-local consumer scan and paired legacy-only test/specification removals.

### 3.1 Legacy price-geometry Gold and publication chain — retirement status

The legacy price-geometry, candle-return, return-window, bundle,
publication and admission implementation rows listed below were retired as
application code in section 12. This table is retained as a historical
inventory; it is not a current deletion manifest. The separately retained
archived market-admission policy reader is identified explicitly.

| Historical production path | Historical paired test path | Current disposition |
|---|---|---|
| `src/nse_quant/data_platform/legacy_market_gold.py` | `tests/data_platform/test_legacy_market_gold_native.py` | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_market_gold_features.py` | `tests/data_platform/test_legacy_market_gold_features.py` | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_market_gold_store.py` | `tests/data_platform/test_legacy_market_gold_native.py` | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_market_publication.py` | No dedicated publication test found; archived admission replay is isolated in `legacy_publication_replay.py`. | Writer retired in the 2026-12-11 writer-retirement tranche. |
| `src/nse_quant/data_platform/legacy_market_publication_admission.py` | Frozen v1 policy replay for archived market-admission receipts; separated from the removed publication writer. | Retained for archived receipt replay and its evidence-retention contract only; not a fresh publication writer. |
| `src/nse_quant/data_platform/legacy_candle_returns.py` | `tests/data_platform/test_legacy_candle_returns.py` | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_candle_returns_store.py` | No dedicated store test found in the inspected test tree. | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_return_windows.py` | `tests/data_platform/test_legacy_return_windows.py` | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_return_window_store.py` | No dedicated store test found in the inspected test tree. | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_window_bundle.py` | No dedicated bundle test found in the inspected test tree. | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_window_publication.py` | No dedicated publication test found in the inspected test tree. | Retired in section 12. |
| `src/nse_quant/data_platform/legacy_window_admission.py` | No dedicated admission test found in the inspected test tree. | Retired in section 12. |


### 3.2 Legacy-derived RV and underlying-IV preservation packages — retired

The daily-RV and underlying-IV adapter packages were removed in PR #19
after the inventory disposition changed to
`EXCLUDED_LEGACY_DERIVED_OUTPUT`. Removed production modules:

- `legacy_daily_rv.py`, `legacy_daily_rv_bronze.py`, `legacy_daily_rv_gold.py`
- `legacy_daily_rv_observations.py`, `legacy_daily_rv_observations_bronze.py`
- `legacy_daily_rv_observations_silver.py`, `legacy_daily_rv_observations_silver_store.py`
- `legacy_daily_rv_silver_store.py`
- `legacy_underlying_iv.py`, `legacy_underlying_iv_bronze.py`, `legacy_underlying_iv_gold.py`
- `legacy_underlying_iv_observations.py`, `legacy_underlying_iv_observations_bronze.py`
- `legacy_underlying_iv_observations_silver.py`, `legacy_underlying_iv_silver_store.py`

Their dedicated adapter tests and the legacy daily-RV build/export scripts
were also removed. Provider-candle Bronze/Silver correctness is covered by the
canonical provider acquisition and Medallion ingestion tests; it is not tested
through a legacy SQL snapshot migration adapter.

This removes application migration adapters, not source evidence. The
original `daily_rv_observations` and `underlying_iv_observations` tables,
source databases, snapshots, manifests and audit artifacts are not deleted.
The captured-RV market-state snapshot importer and its 492 replay-verified
measurements plus eight explicit absences were a separate lineage from daily-RV SQL
snapshots. The user has confirmed RV migration is complete. Preserve the original
captured-RV snapshots, manifests, journals and audit artifacts as governed evidence;
this completion does not authorize source-artifact or sidecar deletion.

The stale `native_strategy_input_coverage_silver.py` bridge was removed in the repair tranche: it imported retired daily-RV/underlying-IV Silver adapters and a non-existent legacy spot-features Silver reader. No replacement pin is inferred from those legacy inputs. Native coverage remains fail-closed until a source-backed native reader contract is implemented and verified. The unused `legacy_spot_features.py` and legacy spot-candle Gold projection were also removed. The remaining legacy spot-candle Bronze/Silver snapshot path is retired in the 2026-12-11 tranche below; canonical provider-candle acquisition and Medallion ingestion remain separate and are retained.
## 4. PR #19 repair tranche

The repair tranche extracts shared validation and audit-metadata helpers from the retired daily-RV Bronze adapter into `legacy_bronze_common.py`. Eleven retained operational/provider Bronze adapters now import this neutral module and pass their own codec rejection type, preserving fail-closed error codes. The retired daily-RV and underlying-IV adapters are not restored. The daily-RV build/export rows were removed from `scripts/README.md`; the obsolete daily-RV export test/import was removed while IV-capture and replay-export tests remain. Ruff import ordering and the inventory contract type-narrowing issue were corrected. Full Windows checkout QA remains required before merge.

## 4.1 Subsequent retirement tranche — spot-derived legacy projections

The supplied branch-local grep showed no imports/call sites for
`legacy_spot_features.py`, and only its paired test referenced
`legacy_spot_candles_gold.py`. Both the unused spot-feature codec and the
legacy spot-candle Gold projection were removed. Canonical provider-candle
Bronze/Silver coverage remains in the provider acquisition and Medallion
ingestion tests; it does not depend on the legacy SQL snapshot adapter.

## 4.2 Retirement tranche — legacy spot-candle SQL snapshot path (2026-12-11)

The branch-local reference inventory identified the remaining
`legacy_spot_candles` path as a migration snapshot of
`main.spot_candles` with `origin_kind=legacy_snapshot`, followed by an
optional legacy Bronze-to-Silver reconciliation. It was not the canonical
provider acquisition path and did not establish native market truth.

The following application and migration artifacts were removed:

- `legacy_spot_candles.py`, `legacy_spot_candles_bronze.py`,
  `legacy_spot_candles_silver.py`, and
  `legacy_spot_candles_silver_store.py`.
- `scripts/migration/reconcile_legacy_spot_candles.py`.
- The three legacy spot-candle data-platform tests and the migration
  reconciliation test.
- The four `LEGACY_SPOT_CANDLES_*.md` adapter/contract documents.
- The `legacy_spot_candles_sql_source` inventory contract and its paired
  test assertions.

The original legacy SQL database and its `main.spot_candles` table are not
modified or deleted. No provider observation, option-stream capture, captured
RV evidence, or canonical Medallion candle dataset is removed. Provider
candle acquisition continues through the provider-neutral capture interface
and the canonical Bronze/Silver pipeline. This deletion retires only the
legacy SQL snapshot/reconciliation adapter; it does not authorize deletion of
source databases or operational evidence.

The dependency rationale recorded in this paragraph was superseded by
the complete V1 refusal retirement in section 11. The V1 service, codec and
store no longer exist. Consequently, this historical V1 dependency chain is
not a current justification for retaining the legacy return-window modules.
Their remaining consumers must be established independently by a fresh
branch-local import/call-site scan before any further deletion.

The previous coupling statement about `legacy_market_publication.py` is obsolete:
that writer was removed in commit
`660fbf48ac1ba23af2f3f84ef46057f47c65a266`. The window refusal/admission path
uses `research_publication_primitives.py` and the retained window publication
reader; market-admission archive capture/revalidation uses
`legacy_publication_replay.py` for frozen v1 receipt replay. Those paths must not
be conflated with the removed writer.

This paragraph records the historical V1-era hold only. It was superseded by
the user-authorized complete V1 removal in section 11 and the independent
branch-local consumer scan plus full legacy analytics retirement in section 12.
The legacy calculation/publication chain is no longer an active refusal path
or a supported dependency of the V2 refusal-only implementation.

Local Ruff, mypy, pytest and diff checks were reported passed by the user before
this spot-projection deletion tranche. Rerun all four gates on the updated checkout
before merge.

## 5. Preserve source and operational evidence

The following source-preservation and operational-history areas are not in the derived-analytics deletion set:

- Provider source capture/preservation: `legacy_market_snapshot.py`, `legacy_market_partitions.py`, `legacy_market_partitions_store.py`, `legacy_market_silver.py`, `legacy_market_silver_store.py`, `legacy_market_partition_silver.py`, and `legacy_market_partition_silver_store.py`. These remaining adapters require their own field-level provenance checks.
- Native option-chain capture and its exact Bronze/Silver lineage.
- Capture journal, immutable market-state snapshots/history, and captured-RV import/reconciliation.
- Operational records: legacy decisions, orders, positions, risk decisions, gate results, evidence snapshots, event impact evidence, market events and post-trade reviews. These are historical operational evidence, not derived feature outputs.
- `legacy_silver_common.py` while any retained source-preservation adapter still imports it.
- Quarantined compatibility entrypoint stubs until external callers/runbooks are retired.

## 6. Documentation and inventory changes required with the deletion tranche

1. Update `docs/MD02_COMPLETION_TRANCHE.md`: legacy daily-RV and underlying-IV SQL snapshots are explicit exclusions, not target Bronze migration families. Keep their inventory disposition as `EXCLUDED_LEGACY_DERIVED_OUTPUT`.
2. Update `scripts/migration/inventory_medallion_sources.py` and its tests so these families can be recorded as excluded without making the required target migration scope depend on them.
3. Update `docs/OPTION_STREAM_MEDALLION_MIGRATION.md`, `docs/MARKET_DATA_MIGRATION_PLAN.md`, `docs/NATIVE_ANALYTICS_CONSOLIDATION.md` and `docs/ROADMAP.md` to remove references that imply legacy-derived features/IV/RV are migration inputs or target Gold outputs.
4. Keep the captured-RV import contract and its exact source lineage; do not confuse it with daily-RV table snapshots.
5. Retain immutable source files and reports. No automatic deletion of source databases, sidecars, manifests, journals, Parquet files or runtime logs.

## 7. Historical pre-delete checks and current validation

The repository connector's code-search endpoint did not return indexed code
matches during the original inspection. The commands below are preserved as
the historical pre-delete checklist for the retirement recorded in sections
4 and 12. They are not instructions to repeat the already completed deletion.

```powershell
# Historical branch/head and direct-reference inventory.
git rev-parse HEAD
git grep -n -E "legacy_market_gold|legacy_market_publication|legacy_candle_returns|legacy_return_window|legacy_spot_candles_gold|legacy_daily_rv|legacy_underlying_iv|legacy_spot_features"

# Historical packaging, entrypoint and documentation inventory.
git grep -n -E "Legacy_inspect_data_coverage|legacy_market_gold_bundle|legacy_window_bundle|daily_rv_bronze|underlying_iv_observations_bronze" -- pyproject.toml config docs scripts src tests
```

For any future retirement, run a fresh branch-local import/call-site scan
against the exact candidate symbols and inspect packaging, CLI, configuration,
documentation and tests before changing code. Do not infer current consumers
from this historical grep output. Preserve mixed provider-candle coverage when
removing legacy-only tests.

For the completed deletion tranche, the user must validate the updated
checkout with repository-wide Ruff, mypy, full pytest and `git diff --check`.

## 8. Acceptance boundary

This audit authorizes planning and review of the listed code retirement only. It does not authorize deleting legacy source data, retiring Kite capture/market-state handoff, removing the Medallion compatibility importer, cutting over operational writers, enabling decision eligibility, or live execution.

The legacy Gold/return-window/publication candidates listed in section 3 were retired in section 12 after the branch-local consumer scan found no retained external callers. The native Medallion return-window Gold calculation and observation components remain separate and are retained.

## 4.2 Window-refusal publication dependency repair

The window-refusal/admission path no longer imports
`legacy_market_publication.py`. The broken legacy price-publication writer,
which depended on the absent `legacy_market_gold_bundle.py`, is now removed.
The common integrity helpers needed by window publication
(hash/canonicalization, publication clock normalization, lifecycle validation,
identifier/text validation, and Silver-store ownership/name helpers) remain
isolated in `research_publication_primitives.py`. The window publication
reader uses this neutral helper module; its native window bundle and
admission policy remain intact.

A regression test reloads the window publication and admission modules while
blocking imports of `legacy_market_publication`. This protects the fail-closed
window refusal path from accidental reintroduction of the retired writer.

The separate legacy market admission capture and revalidation modules are
also decoupled from the writer. Their deterministic v1 policy replay now uses
`legacy_publication_replay.py`, which reproduces the canonical hash, pin,
publication-identity, and record-clock rules without importing the legacy
Gold bundle. A regression test constructs and replays a frozen archived
research receipt with the writer import blocked. The capture reader continues
to verify stored receipt bytes, first-write links, and original audit history.

Fresh capture and current-publication revalidation remain fail-closed: the v1
price-publication writer has been retired, so no new legacy research-publication
assessment is fabricated. The replay helper raises an explicit
source-unavailable refusal. This is not decision permission and does not claim
current-source authenticity. The legacy candle-return store also uses the
neutral shared publication primitives. Existing capture/publication databases
and receipt bytes were not modified or deleted.

## 4.4 Retire the broken legacy price-publication writer

`legacy_market_publication.py` was removed after the window-refusal reader,
market-admission capture, and market-admission revalidation had been decoupled
from it. The archived v1 admission policy and receipt replay remain available
through `legacy_market_publication_admission.py` and
`legacy_publication_replay.py`; these paths do not import the writer or the
missing Gold bundle. Fresh v1 publication assessment remains explicitly
unavailable and fail-closed. No publication, admission, source, or audit
database rows were deleted.

## 4.3 Market-admission archive replay decoupling

The market-admission capture and revalidation modules now depend on
`legacy_publication_replay.py` rather than importing the broken legacy
publication writer at module load. The shared replay module preserves v1
canonical JSON/hash and identity derivation, source pin validation, identifier
validation, and UTC record-clock normalization. `legacy_market_publication_admission.py`
can replay frozen v1 receipts without loading the legacy Gold bundle.

A new regression test verifies:
- the capture, revalidation and policy modules import while the legacy
  publication writer import is blocked;
- a frozen archived research-admission receipt can be recomputed and replayed;
- research-only admission remains explicitly non-decision-eligible; and
- fresh publication assessment fails closed with
  `LEGACY_RESEARCH_PUBLICATION_SOURCE_UNAVAILABLE`.

The capture writer and current-source revalidation are intentionally not
re-enabled. The absent legacy Gold bundle prevents a valid current publication
read; callers receive a refusal instead of a fabricated assessment. Stored
capture records, audit rows, manifests and source databases remain untouched.
The return-window and candle-return replay chain remains retained pending a
separate native replacement and acceptance gate.

The user reported QA passed before this tranche. The helper extraction and
archive-replay changes in this subsection are newer and require another local
Ruff, mypy, pytest and diff-check run before merge.


## 9. Current dependency audit — 2026-12-11

This section records the V1-era dependency assessment only. It is
superseded by the user-authorized complete V1 removal documented in section 11.
The former import path through `native_window_refusal_service`,
`legacy_window_admission`, `legacy_window_publication` and the return-window
bundle is no longer an active refusal path.

Do not use this historical dependency assessment as evidence that the legacy
return-window chain is still required. Its current consumers and deletion
boundary must be established independently from the updated branch. Source
databases, publication/admission rows, receipts, manifests, audit events and
rollback evidence remain outside the application-code deletion scope unless
separately authorized.

The 2026-12-11 writer-retirement commit has not been reported as locally
validated in this audit. The user must run the focused tests, Ruff, mypy,
full pytest, and `git diff --check` on the exact checkout before another
code-deletion tranche is started.


## 10. Native Medallion return-window Gold foundation — 2026-12-11

The first native replacement tranche is now present:

- `medallion_return_windows_gold.py` reads canonical
  `silver.market_candles_1m` directly. It does not import the legacy
  market-geometry, candle-return, return-window, bundle, publication or
  admission packages.
- The caller supplies a bounded `ReturnWindowPolicy` with explicit return
  count and elapsed cadence. The builder emits one output per retained source
  observation, including warmup/unavailable rows, and never bridges timestamp
  gaps or drops unavailable windows.
- Complete-window sum/mean squared simple returns use bounded exact rational
  arithmetic. They are not conventional realized volatility or annualized RV.
- The immutable Gold build pins normalized Silver observation/revision/event/
  envelope/payload/capture/source/time/job lineage, the exact policy, as-of
  clock, source manifest and full output payload.
- A retained reader checks schema, source-manifest and payload hashes, policy,
  false eligibility and recomputed build identity. Replay re-reads Silver at
  the original as-of clock and requires exact build/payload/manifest equality.
- All outputs explicitly retain `publication_asserted=false` and
  `decision_eligibility_asserted=false`.

The builder is provider-neutral at the normalized Silver boundary; it does not
parse Kite-specific payload fields or hard-code a provider name. It currently
consumes the canonical 1-minute historical-import lineage and uses the
explicit caller-supplied cadence. It does not assert exchange-session
coverage, independent provider authenticity, availability, economic validity,
strategy input coverage, publication admission or decision eligibility.

This is only the Silver-to-Gold calculation foundation. The v1 native window
refusal service still consumes the legacy publication/admission receipt chain.
Do not switch that consumer or delete legacy dependencies yet. The next required
tranche is a native Gold current-observation/recording contract, followed by a
separately versioned refusal-evidence v2 with two independently bracketed full
observations and exact frozen replay. Preserve v1 archived replay and all
original source/refusal/audit evidence during that transition.

The new module and tests are repository changes but have NOT yet been reported
as locally QA-passed. User-confirmed QA for the preceding archived-clock fix
does not cover this new Gold implementation. Run focused new tests, existing
Medallion Gold tests, Ruff, mypy, full pytest and diff checks on the exact
Windows checkout before proceeding to the refusal-consumer tranche.


### 10.1 Native Gold two-read observation recording — 2026-12-11

The native observation component is now implemented in
`medallion_return_windows_observation.py`. It reads the same immutable Gold
build twice through the full reader, brackets each read with separate UTC
start/completion clocks, and compares canonical bytes for the complete reader
result. The complete observation includes policy, instrument, source manifest, every
validated source-pin row, full payload, payload hash, source row count, audit
job identity and publication clock—not only the build ID or payload hash.

The frozen recording includes both read brackets, actor, code revision,
recording clock, observation bytes/hash and explicit false publication,
decision-eligibility, source-authenticity, availability, economic-validity and
market-coverage claims. Its replay validator checks canonical recording bytes,
recording identity, non-overlapping read brackets, full observation bytes and
all false-claim fields.

This component is not yet connected to the native refusal service and does
not replace v1 refusal evidence. The next tranche is the separately versioned
refusal-evidence v2 codec, retaining two complete native observation
recordings, exact byte comparison and frozen replay while preserving v1
archive compatibility. No legacy source, receipt, audit or rollback evidence
is removed by this step.

The user has not yet reported focused or full local QA for the new observation
module and recording tests. Run the focused Gold and observation tests, Ruff,
mypy, full pytest and `git diff --check` on the exact Windows checkout before
starting the refusal-evidence v2 consumer switch.


## 10.2 Isolated native refusal-evidence v2 codec — 2026-12-11

A separately versioned refusal-only codec is now present in
`native_window_refusal_v2.py`. It is intentionally not wired into the v1
service or persistence store.

The v2 frozen input accepts either no observation recordings (an explicit
fail-closed refusal) or exactly two complete recordings produced by the
native Gold observation component. Each recording is independently replay-
validated; the two embedded complete observation byte strings must match
exactly. The request's publication identity is interpreted as the native Gold
build ID, and its expected evidence fingerprint pins the complete observation
SHA-256.

The v2 result preserves kill-switch and safety checks before native
observation, records an explicit missing-observation or full-observation-drift
refusal, and keeps strategy, portfolio-risk and execution stages unrun.
Decision eligibility, source authenticity, availability, economic validity
and authoritative market coverage remain explicitly false. Exact v2 frozen
replay revalidates both embedded observation recordings and recomputes the
result without consulting a current source.

This is a codec-only tranche. It does not change the v1 refusal service,
store, recording reader, or archived replay. It does not establish native Gold
decision readiness or provide a positive decision lane. The next gate is
focused v2 codec tests plus existing observation/v1 refusal tests, followed
by Ruff, mypy, full pytest and diff checks on the exact Windows checkout.
Only after those pass should a separately reviewed v2 service/store integration
be considered. No legacy dependency or source evidence is removed here.


## 10.3 Native refusal-evidence v2 service and audited store — 2026-12-11

The v2 service and its dedicated first-write store are now implemented as
separate modules:

- `native_window_refusal_v2_service.py` performs two sequential reads of the
  requested native Gold build through the complete observation recorder.
  Early kill-switch/safety refusal does not touch Gold. A missing Gold handle
  yields an explicit unobserved refusal; operational observation failures
  propagate as failed jobs.
- `native_window_refusal_v2_store.py` uses distinct v2 tables and command
  identity, an explicit initialization step, first-write-only attempt binding,
  a separate file-backed target, and the existing AuditLedger lifecycle.
  Recording reads verify the exact v2 entry and original audit/link evidence.
- Current revalidation compares the complete embedded Gold observation bytes
  from the frozen pair with a newly acquired pair. It does not compare the
  recording envelopes because their bracket clocks necessarily differ.
- The v1 service/store and v1 archived replay remain unchanged.

Tests cover service ordering, two sequential observations, operational error
propagation, dedicated store first-write behavior, read-only exact recording,
and early-refusal revalidation. These commits have not yet been locally
validated. Run the v2 codec/service/store tests together with existing v1
refusal, Gold, observation and audit tests, then Ruff, mypy, full pytest and
`git diff --check`. Do not switch production callers or remove v1 until the
focused and full QA gates pass on the Windows checkout.


## 11. Complete retirement of native window-refusal v1 — 2026-12-11

The user explicitly authorized complete removal of the v1 native window-refusal
implementation because no strategies have been run and verified. This supersedes
the earlier v1-retention and v1-archive-compatibility holds in sections 9 and 10.

Removed application components:

- `native_window_refusal.py` — v1 codec and frozen refusal replay.
- `native_window_refusal_service.py` — v1 legacy-publication admission consumer.
- `native_window_refusal_store.py` — v1 audited first-write persistence and
  historical recording reader/revalidation.
- `test_native_window_refusal.py` — v1-only contract and replay tests.
- `NATIVE_WINDOW_PRESTRATEGY_REFUSAL.md` — v1 contract documentation.

No v1 archived replay or v1 historical refusal-reader compatibility is retained.
The v1 application contract and its persisted-record verification path are
intentionally unsupported after this retirement. This code deletion does not
delete any existing database, table, decision row, audit event, receipt, source
snapshot, manifest, journal, or rollback artifact.

The v2 codec, service, store, and their tests remain. V2 remains a refusal-only
mechanism: its negative result is not strategy validation, strategy eligibility,
portfolio approval, paper-trading authorization, or live execution permission.
No production caller is inferred or added by this deletion.

The legacy return-window calculation/publication modules were subsequently
removed in section 12 after the complete branch-local import/call-site scan.
They were not an active V1 dependency or supported V2 input.

The user previously reported that the focused v1/v2/Gold tests, Ruff, mypy,
full pytest and `git diff --check` passed before this deletion. Those results
do not validate this deletion. Run the v2 codec/service/store and Gold
observation tests, repository-wide Ruff, mypy, full pytest and diff checks on
the updated Windows checkout before merge.


### 11.1 Documentation correction after V1 retirement QA — 2026-12-11

The user reported that focused tests and full repository QA passed after the
V1 deletion. This correction removed stale V1 dependency claims from sections
4.2 and 9. The later consumer scan and complete legacy analytics retirement
are recorded in section 12.


## 12. Complete retirement of legacy price-geometry and return-window analytics — 2026-12-11

The user supplied the branch-local `git grep` inventory. It showed the
legacy price-geometry, adjacent-candle return, return-window, bundle,
publication and admission modules referenced only one another, their
legacy-only tests, and the legacy specification/audit documents. No retained
application caller, CLI entrypoint, configuration reference or strategy
consumer appeared in the supplied output.

The following 10 application modules were deleted:

- `legacy_market_gold.py`, `legacy_market_gold_features.py`, and
  `legacy_market_gold_store.py` — legacy price-geometry Gold codec,
  calculation kernel and persistence.
- `legacy_candle_returns.py` and `legacy_candle_returns_store.py` —
  legacy adjacent-candle return kernel and persistence.
- `legacy_return_windows.py` and `legacy_return_window_store.py` —
  legacy fixed-elapsed return-window kernel and persistence.
- `legacy_window_bundle.py`, `legacy_window_publication.py`, and
  `legacy_window_admission.py` — legacy research bundle, publication and
  admission chain.

The four paired legacy-only tests were deleted:

- `test_legacy_market_gold_features.py`
- `test_legacy_market_gold_native.py`
- `test_legacy_candle_returns.py`
- `test_legacy_return_windows.py`

The four obsolete specifications were deleted:

- `LEGACY_MARKET_PRICE_GOLD.md`
- `LEGACY_CANDLE_RETURNS.md`
- `LEGACY_RETURN_WINDOWS.md`
- `LEGACY_WINDOW_RESEARCH_PUBLICATION.md`

The branch-local scan showed `legacy_market_gold_store.py` was used by
`legacy_candle_returns_store.py`, and the remaining return-window modules
were internally chained. The native Medallion implementation is not part of
this deletion: `medallion_return_windows_gold.py` and
`medallion_return_windows_observation.py`, their tests, and the V2 refusal
codec/service/store and tests remain.

This is application-code and obsolete-specification retirement only. It does
not delete or rewrite any provider source rows, partition Bronze/Silver
adapters, option-stream capture, captured-RV snapshots, source databases,
operational state, publication/admission/audit records, manifests, journals,
or rollback evidence. Shared audit and research-publication primitives remain
outside the deletion set.

The 18 file deletions were committed sequentially on
`chore/legacy-analytics-retirement-20261210`. Final deletion commit:
`f4fc725ab4bf3cf044dfef9e2f47a291830e4a8c`.

The user has not yet reported QA for this deletion tranche. On the updated
Windows checkout, run the focused Medallion return-window Gold/observation and
V2 refusal tests, then repository-wide Ruff, mypy, full pytest and
`git diff --check`. These deletions are not considered locally QA-accepted
until those gates pass.


## 13. Documentation cleanup — retired legacy spot-feature preservation package (2026-12-11)

The legacy spot-feature Bronze/Silver/Gold preservation package had already
been removed from application code and tests. Its three standalone contract
documents no longer describe a supported or retained migration workflow and
had no repository documentation references:

- `docs/LEGACY_SPOT_FEATURES_BRONZE.md`
- `docs/LEGACY_SPOT_FEATURES_SILVER.md`
- `docs/LEGACY_SPOT_FEATURES_GOLD.md`

These documents are retired. Their removal does not delete the legacy SQL
source table, historical rows, source databases or audit evidence. The target
migration boundary remains: do not promote legacy calculated spot-feature
values into current Gold; recalculate from canonical provider-backed Silver.

The warmup configuration discrepancy identified during the documentation
cleanup was subsequently corrected in section 14: checked-in YAML now disables
warmup evaluation while retaining the four MTF policy definitions for the
separate MTF Gold scheduler. Empirical threshold approval remains pending.

The enriched option-stream producer remains active as a bounded
transitional producer; its retirement is a separate cutover/reconciliation
gate. Native-only option-chain decision-context resolution is implemented in
section 16. This does not retire the producer, delete source observations, or
authorize a writer cutover.

The obsolete V1 pre-strategy refusal specification, `docs/NATIVE_PRESTRATEGY_REFUSAL.md`, was also retired in this cleanup. It described the removed V1 `native_refusal_service.py` / `native_refusal_store.py` implementation, had no remaining repository references, and is superseded by the retained V2 refusal contracts and current refusal governance documentation. No V1 historical audit rows or source data were deleted.


## 14. Warmup scheduler deactivation pending MTF policy approval (2026-12-11)

The checked-in `config/settings.yaml` now sets `medallion.warmup.enabled: false`.
The four versioned MTF policy records (1m, 15m, 60m and 4h), cadence and batch
limit are retained unchanged as candidate configuration. This prevents the
owner warmup evaluator/checkpoint scheduler from running under the checked-in
YAML while empirical Silver coverage review and explicit threshold approval
remain outstanding. Separate MTF Gold, VRP Gold, decision-context publication
and Gold-coverage cycles are not gated by this switch and continue to run.
HAR-RV Gold is also independent but requires a separate realized-volatility
policy, which is not configured.

The configuration loader intentionally permits process-environment and
`.env` values to override YAML. Deployment operators must therefore verify
that `MEDALLION__WARMUP__ENABLED` is unset or false and that the selected
`NSE_QUANT_SETTINGS` file also keeps warmup disabled. This change does not
modify Gold feature builders, decision-context cache warmup, existing
checkpoints or audit records. The owner scheduling guards were separated so
that disabling warmup does not suppress the other Gold/context cycles. No data or checkpoint history
was deleted. The runtime owner must be restarted after deployment of this
configuration change for the new setting to take effect.


## 15. Owner-cycle decoupling from warmup evaluation (2026-12-11)

Code change: `src/nse_quant/data_platform/medallion_capture_consumer.py`,
commit `9c8465b45f452e06b918c1ba64deed48b6539321`.

The `medallion.warmup.enabled` check now gates only
`_run_warmup_cycle`. It no longer gates:

- `_run_multi_timeframe_gold_cycle`
- `_run_har_rv_gold_cycle` (still requires a configured realized-volatility/1d policy)
- `_run_vrp_gold_cycle`
- `_run_decision_context_cycle`
- `_run_gold_coverage_cycle`

The MTF policy registry remains available to Gold scheduling and context member
scope selection while warmup evaluation/checkpointing is disabled. Regression
tests now exercise MTF Gold, VRP Gold, decision-context publication and Gold
coverage with warmup disabled; the warmup integration test separately verifies
that warmup checkpoints are not scheduled and the independent HAR-RV Gold cycle
continues when its policy is configured. Test execution remains an operator
QA gate; these changes do not set decision eligibility true or authorize live
orders.



## 16. Native-only option-chain decision-context resolution — 2026-12-11

The option-chain member resolver in
`src/nse_quant/data_platform/medallion_decision_context.py` now accepts only
the immutable native Research Gold Black-76 artifact lineage:

- A matching `research_gold_black76_schedule` row must be unique, have a
  valid source-snapshot clock and exact artifact SHA-256, and be in
  `PUBLISHED` or `EXACT_RETRY` state.
- If the schedule has rotated, an already retained native Research Gold
  artifact may still be resolved by its immutable artifact ID and verified
  through the native reader.
- Missing, duplicate or malformed native schedule/artifact evidence fails
  closed. There is no fallback to `gold.option_chain_feature_sets`,
  `gold.option_chain_feature_attempts`, or
  `gold.option_chain_feature_observations`.
- The legacy option-stream Gold feature resolver and per-expiry cohort
  assembly path were removed from decision-context resolution and their
  imports/tests were retired. The decision-context fixture now supplies a
  pinned native Research Gold schedule entry, and a regression test verifies
  that a missing native artifact is rejected.
- Atomic context publication, exact member pins, knowledge/market cutoffs,
  and explicit `decision_eligibility_asserted=false` remain unchanged.

This is a decision-context consumer cutover only. It does not retire the
enriched option-stream producer, remove any provider observations, mutate
existing Gold/source databases, delete audit history, or authorize paper/live
order execution. The producer and any remaining non-decision-context
consumers must be separately inventoried before producer retirement.

The source and test commits are
`edf4274453b3a67611ec48533495d9f7fe2aa703` and
`ba945470651443632e27d263f2abd88ee9970666`. Local Windows focused tests,
Ruff, mypy, full pytest and `git diff --check` have not yet been reported for
this tranche; it is implemented but not QA-accepted.


## 17. Enriched option-stream Bronze-only handoff — 2026-12-11

The unified Medallion owner no longer promotes the enriched compatibility
option-stream payload into target Silver or Gold:

- Live sidecar events are still validated against the original source event,
  envelope hash, payload hash, first-write batch fingerprint, source audit
  identity and source clocks before exact payload bytes are appended to
  unified Bronze.
- Historical-import events retain their original migration-ledger and audit
  validation before exact Bronze append and replay verification.
- First-write migration receipts remain in
  `medallion_audit.option_stream_bronze_migrations` and
  `medallion_audit.option_stream_historical_bronze_migrations`. Exact retries
  verify the target payload, envelope, first-write batch and fingerprint.
- The owner no longer initializes `silver.option_stream_*` or
  `gold.option_chain_feature_*`, rebuilds those projections, or schedules
  legacy per-expiry option-chain cohorts. Existing tables and rows are left
  untouched; no destructive schema or data migration is performed.
- Native `silver.native_option_chain_snapshots` /
  `silver.native_option_quotes` and immutable Research Gold Black-76 remain
  the analytical option-chain path. Their source pins and audit lifecycle are
  independent of the compatibility payload.

The bounded `max_silver_batch` argument is retained for caller compatibility;
it now bounds Bronze event migration only. Result fields for legacy Silver/Gold
build counts are returned as zero. The standalone
`scripts/run_option_stream_medallion.py` worker and its separate sidecar
Silver/Gold implementation are retained as rollback/diagnostic artifacts only;
they are not the target owner path and must not be launched alongside the
unified owner.

The enriched producer in `kite_stream.py` is not deleted or disabled by this
change. The exact Bronze source events, source sidecar, historical import
database, native option-chain capture, provider observations and captured-RV
lineage remain intact. This tranche changes only the unified owner's
compatibility projection boundary. It does not authorize sidecar deletion,
producer cutover, source-file deletion, operational-writer changes, decision
eligibility, or live execution.

Commits:
- Owner Bronze-only boundary:
  `93edffce514460b8e1fd8b44db02a1506017f49e`
- Receipt/replay integrity correction:
  `9a9f476eedb3c9a132d33af258c2a4df5b15f6b3`
- Focused contract tests:
  `2d293ce4ee0a7bd740e31a29abe4bb3dd4a8cf97`

Local Windows focused tests, Ruff, mypy, full pytest and
`git diff --check` have not yet been reported. The change is implemented but
not QA-accepted. A fresh branch-local reference scan and reconciliation of
the raw fields in the enriched payload against native option-chain Bronze
remain prerequisites before retiring the producer or sidecar code.


## 18. Enriched-to-native option quote field reconciliation — 2026-12-11

The live producer path was traced from the Kite WebSocket callback through
`normalize_tick`, `_refresh_snapshot_quotes`, both capture builders, and
native option-chain Silver.

### Shared source and capture boundary

Both option-chain builders receive the same in-memory `snapshots` and
normalized `current` tick-state mapping in one Kite capture cycle. Before
either builder runs, `_refresh_snapshot_quotes` applies the current normalized
tick marks to each option quote and refreshes the snapshot spot from the spot
token. The native and enriched payloads are therefore parallel encodings of
that same snapshot cycle, not independent provider requests.

The full decoded Kite tick dictionary is separately submitted by
`_submit_capture_intake_ticks` to `RawFrameJournalWorker`, encoded as
`kite_decoded_tick_json@1` and ingested with the capture session. This is the
decoded SDK tick mapping, not a claim that the original WebSocket wire frame
is retained. The enriched `payload_json` field is also not the original tick:
it serializes the normalized tick-state mapping for that instrument.

### Field mapping

| Source / normalized field | Native option-chain Bronze/Silver | Enriched compatibility row |
| --- | --- | --- |
| `instrument_token` | `quote.instrument.instrument_token` | `instrument_token` |
| `last_price` | `quote.ltp` | `ltp` |
| first `depth.buy[].price` | `quote.bid` | `bid` |
| first `depth.sell[].price` | `quote.ask` | `ask` |
| `volume_traded` (fallback `volume`) | `quote.volume` | `volume` |
| `oi` | `quote.oi` | `oi` |
| `exchange_timestamp` | `quote.exchange_ts` | normalized tick state in `payload_json`; native also falls back to snapshot quote clock |
| `last_trade_time` | `quote.trade_ts` | normalized tick state in `payload_json`; native also falls back to snapshot quote clock |
| intake `received_at` | `quote.received_at` | normalized tick state in `payload_json` |
| instrument master | tradingsymbol, underlying, expiry, strike, option type, lot size | same values as row fields |
| snapshot context | timestamp, underlying, spot, expiry, market-open flag | timestamp, underlying, spot, expiry |
| derived analytics | intentionally absent | IV, delta, gamma, vega, theta |
| compatibility metadata | intentionally absent | `quote_status`, normalized-state `payload_json` |

The raw tick normalization is explicit: `last_price` becomes `ltp`;
the first depth buy/sell price becomes bid/ask; volume prefers
`volume_traded` and falls back to `volume`; exchange and trade clocks are
normalized from `exchange_timestamp` and `last_trade_time`. Native
option-chain Silver preserves these provider quote marks and contract
identifiers and does not calculate IV/Greeks.

The legacy `payload_json` is not a canonical source-of-truth field. It
contains the normalized current tick mapping and may not contain the quote
object's fallback clocks when the tick omits them. The native snapshot codec
stores the resolved quote clocks. The separately journaled
`kite_decoded_tick_json@1` event is the retained decoded provider tick
evidence. Do not migrate IV/Greeks or `quote_status` as provider observations.

### Reconciliation status and remaining gate

A cross-codec regression test now constructs a normalized Kite tick from
`last_price`, depth, `volume_traded`, `oi`, and source clocks, applies the
same marks to the snapshot, and asserts equality of native and enriched
contract identity, snapshot context and quote marks. It also asserts that
legacy IV/Greeks remain derived-only fields and are absent from the native
quote contract.

This is a code-contract reconciliation plus a read-only production
reconciliation utility. The utility
`scripts/migration/reconcile_option_stream_native_quotes.py` verifies the
enriched source-sidecar payload/audit pins, exact unified-owner migration
receipt and target bytes, and the native option-chain Bronze session/segment
lineage. It then compares the two capture contracts by session, timestamp,
expiry and underlying, including every instrument token, contract identity,
spot and quote mark. When normalized tick clocks are present in the enriched
`payload_json`, those clocks are compared to the native quote clocks. The
report fails on missing native snapshots, native-only snapshots, missing or
invalid migration receipts, duplicate quote tokens and field mismatches.
Legacy IV/Greeks and `quote_status` are explicitly excluded from provider
parity.

Run it read-only against the live enriched Bronze sidecar and unified owner:

```powershell
uv run python scripts/migration/reconcile_option_stream_native_quotes.py `
  --option-stream-bronze-db <option-stream-bronze.duckdb> `
  --owner-db <medallion.duckdb> `
  --output reports/option-stream-native-quote-reconciliation.json
```

The new focused test and full QA for this reconciliation tranche are pending.
The report is a production source-parity gate, not a producer cutover command.
Decoded Kite tick events are separately journaled as
`kite_decoded_tick_json@1`; the legacy row's `payload_json` is normalized
tick state, not the original decoded tick. A successful quote reconciliation
does not by itself prove raw decoded-tick completeness or resolve missing/late
tick cases. Those require separate journal-event and conflict accounting
before source-writer retirement. No producer cutover, source deletion, sidecar
deletion, writer change or decision-eligibility change is authorized by this
section.


### Reconciliation execution and lineage-validation efficiency

The native quote reconciliation reuses an in-memory validation cache scoped to
one read-only owner connection and one report run. Each capture session's
receipt, complete session counts and parent audit lifecycle are verified once.
Each segment's child job, complete batch membership/fingerprint and retained
input-artifact hash are verified once. Per-record payload hash, envelope,
source identity, event membership and event-clock checks remain mandatory.
The cache is never persisted and cannot authorize a later run or a source
cutover. Rejected records remain explicit failures.

Dedicated resource limits are governed by
`medallion.reconciliation` in `config/settings.yaml`, independently of
`medallion.ingestion.segment_prepare_workers` and legacy
`storage.db_threads`:

- `duckdb_threads`: bounded to 1–16 (configured default: 4).
- `duckdb_memory_limit`: bounded to 256MB–16GB (configured default: 2GB).
- `progress_interval`: emits progress every configured number of native
  recordings (configured default: 1,000).

The version-4 report records the effective resource limits and counts of
native recordings examined, sessions and segments checked, and cached
lineage rejections. Rejected events are grouped by session and reason with
counts and up to 20 event/envelope samples per group, preventing a large
failed capture from producing hundreds of thousands of duplicate JSON error
objects. Resource settings tune this read-only utility only; they do not change the production owner or its writer
concurrency. Quote parity remains necessary but insufficient for decoded-tick
completeness and cutover acceptance.


## 19. PaperLoop legacy persisted-chain replay quarantine — 2026-12-12

The supported `scripts/run_paper_loop.py` entry point now rejects
`--replay-file` before settings loading, database initialization or worker
startup. The rejected path reconstructed option chains from the transitional
`market_data.duckdb` / `option_stream` tables and invoked the non-context-only
`DecisionLoop` analytics path. A temporary database copy isolated writes but
did not make those calculations Medallion-canonical.

This is a runtime quarantine, not deletion of the replay provider, persisted
snapshot reader, exporter, source data or replay utilities used elsewhere.
The normal PaperLoop path remains receipt-confirmed Medallion Gold context
with independent decisions and paper-orders stores. No live order execution
or positive decision eligibility is introduced.

A future replay replacement must resolve the exact historical published Gold
decision-context bundle at each replay clock, preserve market-as-of and
knowledge-cutoff semantics, and remain fail-closed on missing or stale context.
Until that consumer exists, do not restore the legacy replay branch.

### Next retirement gate: enriched option-stream producer

The next production boundary is not another blind code deletion. Before
removing the enriched compatibility producer or its source sidecar, run the
read-only `scripts/migration/reconcile_option_stream_native_quotes.py`
against the actual option-stream Bronze sidecar and unified Medallion owner.
Require `status=PASS`, no missing/native-only snapshots, no migration-receipt
or native-recording errors, and zero quote-field mismatches. Preserve the
report and its exact source/owner snapshot identities.

That quote parity is necessary but not sufficient: independently reconcile
the durable `kite_decoded_tick_json@1` journal observations, session seals,
acknowledgement checkpoints and capture audit coverage before disabling the
enriched producer. No producer cutover, sidecar deletion, source-database
deletion or operational writer change is authorized by this audit entry.


## Enriched option-stream producer retirement — 2026-12-12

Following explicit operator authorization, the live enriched option-stream producer was removed from the Kite runtime and the Medallion owner no longer discovers or imports the enriched option-stream Bronze sidecar. No historical reconciliation/backfill into unified Medallion is required. Existing enriched sidecars and legacy Silver/Gold outputs are archival only and are not deleted by repository changes. Native provider option-chain capture remains the supported path; raw capture journals and captured RV lineage remain preserved. Derived IV/Greeks, features and regimes are recalculated through the native Medallion analytical architecture rather than migrated from legacy enriched outputs.
 
## 20. Native snapshot envelope validation and enriched producer retirement status — 2026-12-12

The enriched `kite_live_option_stream:` producer and automatic enriched-sidecar import into the unified Medallion owner are retired under the explicit operator waiver recorded in section 19. No historical reconciliation or backfill of the enriched lineage is required. Existing enriched sidecars and legacy Silver/Gold databases remain archival files; repository changes do not delete operator-local data.

Native provider option-chain capture, raw capture journals and captured RV lineage remain preserved. Native option-chain Silver and Research Gold are the supported analytical path; derived IV/Greeks, features and regimes are recalculated through Medallion. Historical sections 16–19 record the sequence of prior states and gates; statements in those sections that describe an active producer, pending quote reconciliation, or a future producer-retirement gate are superseded by this section and the explicit retirement decision in `docs/OPTION_STREAM_MEDALLION_MIGRATION.md`.

The native surface recording tests exposed `NATIVE_SNAPSHOT_ENVELOPE_MISMATCH` in the exact-pinned Bronze reader. The reader was corrected to validate the stored canonical envelope and hash directly and compare aware timestamps as instants, avoiding byte-for-byte reserialization of DuckDB-returned timestamps. The user confirmed both focused tests passed:
- `test_unified_medallion_surface_persist_replay_matches_sidecar_result`
- `test_native_iv30_sidecar_migration_preserves_exact_surface_replay`

This confirms those focused regressions only; it does not assert a full-suite QA run for commits after the previously reported producer-retirement QA.


## 21. Retire dormant enriched writer and waived quote-reconciliation utility — 2026-12-12

Following the operator-confirmed retirement of the enriched Kite producer and
explicit waiver of historical enriched-sidecar reconciliation/backfill, the
remaining dedicated enriched live Bronze writer module
`src/nse_quant/data_platform/live_option_stream_bronze.py` was deleted. The
Kite runtime no longer imports or invokes this writer; native provider
option-chain capture remains the supported live source path. This removes
application code only and does not delete any operator-local sidecar, Bronze
store, legacy Silver/Gold database, journal, manifest or audit record.

The waived enriched-to-native quote reconciliation utility
`scripts/migration/reconcile_option_stream_native_quotes.py` and its paired
`tests/migration/test_option_stream_native_quote_reconciliation.py` were also
retired. The historical comparison was a pre-cutover gate for a migration
that the operator explicitly waived; it is no longer a required command or
acceptance criterion and must not be revived as a prerequisite for this
retirement. Native capture integrity and native Medallion publication remain
subject to their own source-envelope, journal, audit and analytical tests.

This is not a blanket deletion of all option-stream migration code. The
provider-only migration adapter from `nse_quant.main.option_stream` is
separately scoped to provider observation fields and rejects derived IV/Greeks
in the provider payload; it remains under review as a source-preservation
adapter. The legacy option-stream history importer, Silver/Gold builders,
scripted migration helpers and dormant owner import methods also remain to be
individually classified and removed or retained based on exact callers. No
legacy derived feature/regime output is promoted as Medallion truth. No live
order execution or decision-eligibility change is authorized.

Commits:
- `b9c8799c1b94e7023761d3795d409c16937141bf` — remove dormant enriched live Bronze writer.
- `ecbab7ba35ea070c672d5904356fc154c3ec1a1c` — remove waived quote reconciliation utility.
- `078f7a5f35bddc68eb1c0c5644dd482e4c65f39b` — remove paired reconciliation tests.

The operator reported QA passed before this tranche. These deletion commits
have not been executed through local Ruff, mypy, full pytest or
`git diff --check` in this environment; rerun those gates on the updated
checkout before merge.


## 22. Retire legacy enriched option-stream migration and analytics path — 2026-12-12

The branch-local tree was rechecked after the enriched writer retirement. The
following dormant enriched import and legacy analytics components were removed:

- Owner methods for importing live and historical enriched option-stream
  Bronze sidecars, including their private exact-copy helpers. The distinct
  provider-only `process_nse_quant_option_stream_provider_bronze` owner method
  remains; captured-RV import methods remain.
- The legacy `option_stream_history_migration.py` adapter and
  `migrate_option_stream_to_medallion.py` full-row historical importer.
- The legacy option-stream Silver schema and Gold feature builder, their
  Silver/Gold build scripts, Bronze/Silver/Gold completeness checks, schema
  inspector, Gold retrieval utility, and debug script.
- The historical enriched Bronze-to-owner importer and Silver/Gold analytics
  and Medallion reconciliation utilities.
- Dedicated tests for the retired history migration, Silver/Gold builders,
  completeness/schema inspection and enriched analytics/reconciliation paths.

The provider-only migration adapter
`nse_quant_option_stream_provider_migration.py` and its CLI/test remain. Its
contract selects provider-candidate rows from `nse_quant.main.option_stream`,
excludes legacy-import rows, validates provider observation fields, rejects
payloads containing derived IV/Greeks, and retains exact source payload bytes
and source identity in historical-import Bronze events. This is distinct from
migrating the enriched sidecar or carrying forward legacy analytics. It must
remain independently governed and must not be treated as evidence that all
historical provider coverage has been migrated.

A recursive branch-tree check after the deletion showed the only remaining
option-stream-named code/test paths are the provider-only migration module,
its CLI and its dedicated test. The remaining option-stream documentation
includes the current migration boundary and an explicitly archived Silver
builder guide; old procedures in the main migration document are historical
and superseded by sections 20–22. Native Kite capture, native option-chain
Bronze/Silver/Research Gold, native IV30, reference-data processing and
captured-RV lineage remain preserved. No local database, sidecar, audit row,
journal, manifest or source file was deleted.

Code commits include owner-importer removal
`8deb4215ad487583c048b063989906971d659803`, the legacy module/script/test
retirement commits through `ae890e7055ed04af2859a681f6707913bcefb2b4`, and
documentation supersession commits through `bacc5ecfe8b792411ebaaad41dca1f4abbaf755b`.

The user reported QA passed on the preceding head before these deletions.
These additional code deletions have not been run through local Ruff, mypy,
full pytest or `git diff --check` in this environment. The updated checkout
must pass those gates before merge. No live order execution or positive
decision eligibility is authorized.


## 23. Retire completed historical option-stream and captured-RV importers — 2026-12-12

The operator confirmed that historical provider-observation option-stream
data and the separately governed captured-RV market-state data have been
migrated into unified Medallion, with migration documentation updated.

The provider-only `nse_quant.main.option_stream` migration was a one-off
Bronze import. Its operator audit reports 1,394,014 matching source/target
provider-observation rows, Bronze event variants and migration receipts, with
zero reported missing projection/receipt rows, source-payload hash
mismatches, event-ID mismatches, envelope-hash mismatches or Bronze conflicts.
The scope and limitations are recorded in
`docs/OPTION_STREAM_HISTORICAL_BRONZE_IMPORT_AUDIT.md`.

The captured-RV market-state source migration is also operator-confirmed
complete. The immutable source events, typed source-file records, typed
capture-time RV measurements, explicit absences, input-artifact manifest and
Medallion audit receipts remain in unified Bronze. This is a captured local
measurement lineage, not provider-supplied RV; current analytical RV remains
recomputed from canonical Medallion candles.

The following one-off migration code was removed after completion:

- Provider-only option-stream migration module, CLI, owner method and paired
  migration tests.
- Captured-RV market-state Bronze importer, owner method and paired
  migration-only tests.

The read-only captured-RV lineage inspector and replay/recovery audit tools
remain. The target Bronze data and receipts are retained; no source database,
sidecar, source snapshot, input-artifact manifest or audit history was deleted.
Native live option-chain capture, native IV30, reference-data processing,
Silver/Gold calculations and operational owner cycles remain intact.

Commits:
- `e7f735481822b2f4950db7b4457ae6b8d5aa25d2` — remove completed import
  entrypoints from the Medallion owner.
- `9e31db442f4b623e5d78558b76fb8a8612ee57a9` through
  `aad0eefbae6eb93f39a44f07953519e3e5500ccf` — remove completed provider
  and captured-RV migration modules, CLIs and migration-only tests.

The operator's QA confirmation preceded these deletions. Local Ruff, mypy,
full pytest and `git diff --check` have not been run on this tranche in this
environment. No live-order execution or positive decision eligibility is
authorized.

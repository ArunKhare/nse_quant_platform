# Medallion MTF 4h policy and review

**Status:** 4h implementation and structural review complete; read-only coverage evaluator/CLI implemented; empirical Silver coverage run against the configured store pending.  
**Policy activation:** disabled.  
**Decision eligibility:** always false.

## Scope

The native Medallion multi-timeframe path now recognizes four explicit scopes:

| Timeframe | Resampling interval | Minimum completed buckets |
|---|---:|---:|
| 1m | 1 minute | 60 |
| 15m | 15 minutes | 16 |
| 60m | 60 minutes | 61 |
| 4h | 240 minutes | 16 |

The 4h bars are resampled from canonical 1m Silver revisions using the governed NSE session calendar. A 375-minute regular session yields one complete 240-minute bucket anchored at the session open; the remaining 135 minutes are not emitted as a truncated bucket. Sixteen completed 4h buckets therefore require sixteen eligible sessions.

Warmup and Gold retain exact as-of source revisions, source pins, complete-session quality checks, immutable build identity and `decision_eligibility_asserted=false`. No 4h data is fetched from a separate provider and no 4h candle is synthesized.

## Candidate versioned policy

The `config/settings.yaml` entries use stable IDs and version `1.0.0`. They are candidate thresholds for review, not empirically approved production limits.

| Policy | Minimum observations | Minimum window | Maximum age | Maximum within-session gap |
|---|---:|---:|---:|---:|
| `mtf-1m` | 60 | 1 hour | 30 minutes | 0 |
| `mtf-15m` | 16 | 1 hour | 2 hours | 0 |
| `mtf-60m` | 61 | 1 hour | 2 hours | 0 |
| `mtf-4h` | 16 | 15 calendar days | 72 hours | 0 |

The 4h 72-hour age limit is intended to span an ordinary Friday-to-Monday interval. It can still mark a prior 4h bar stale across a longer exchange closure. The current policy model measures age in elapsed seconds, not completed NSE sessions. Do not silently increase this limit to make a review pass; a session-aware freshness contract would be a separate reviewed change.

For 4h, the zero-gap setting is effectively vacuous within a regular session because only one complete 240-minute bucket is emitted per session. Overnight, weekend and holiday intervals are not treated as intraday gaps. Source quality is stricter: each selected session must pass the existing complete-session 1m source-grid validation.

## Structural review

- **Resampling:** supported by the shared session resampler at 240 minutes.
- **Warmup:** supported by the Medallion Silver-backed evaluator; explicit timeframe mapping now includes 4h.
- **Gold:** native MTF Gold accepts and publishes 4h in the exact requested timeframe set.
- **Freshness:** decision-context freshness policy has an explicit 4h limit of 259,200 seconds.
- **Policy validation:** the settings model accepts 4h only with at least 16 observations.
- **Fail-closed behavior:** incomplete/missing source minutes, insufficient completed buckets, stale evidence or missing pins do not become READY.
- **Eligibility:** warmup and Gold do not grant decision eligibility.
- **Activation:** `medallion.warmup.enabled` remains `false`; adding policy records does not start warmup, Gold publication or decision-context construction.

## Empirical review still required

This repository review cannot establish whether the user's local `data/medallion/medallion.duckdb` contains sufficient clean Silver coverage. Before enabling warmup, run a read-only review against the actual unified Silver store and report, per active instrument and timeframe:

1. Completed 1m/15m/60m/4h bucket counts as of a pinned timestamp.
2. Number of sessions inspected and complete/incomplete session counts.
3. Missing, duplicate, conflicting and out-of-session source-minute counts.
4. First and latest completed bucket timestamps, observed history window and elapsed age.
5. Exact Silver revision/source pins and policy SHA256.
6. READY / INSUFFICIENT / STALE / SOURCE_QUALITY_FAILED outcomes, with reasons.

The review must not write warmup checkpoints, initialize or publish Gold tables, update runtime schedules, or change policy activation. It must use the same governed calendar and point-in-time source-selection semantics as the production evaluator.

## Read-only review implementation and operator run

The review implementation is:

- `src/nse_quant/data_platform/medallion_mtf_policy_review.py`
- `scripts/inspect/review_medallion_mtf_policy.py`

It discovers instruments only from the existing active processing registry and delegates every timeframe to the production Silver-backed MTF warmup evaluator. It does not initialize schemas, persist checkpoints, publish Gold, alter schedules or change `medallion.warmup.enabled`. An empty active registry is reported as `BLOCKED / NO_ACTIVE_INSTRUMENTS`, not as a successful zero-row review.

The review reads the active processing registry. If the registry table is absent, do not change the review CLI to create it. Initialize and refresh it through the single-writer owner using the dedicated registry-only operation:

```powershell
$revision = git rev-parse HEAD
poetry run python scripts/run_medallion_store_owner.py --code-revision $revision --refresh-instrument-registry-only --disable-native-surface
```

This operation uses the configured owner database path, takes the owner process lock, initializes the required owner schemas and refreshes the active instrument registry. It does not consume capture sessions, run warmup, publish Gold, acquire native surfaces or build decision context. Review the returned `medallion_db` path; it must be the same file passed to the read-only review. If the refresh returns `BLOCKED`, investigate its reason before continuing. A `RECONCILED` result with zero active instruments is not evidence of MTF coverage; the review will report `BLOCKED / NO_ACTIVE_INSTRUMENTS`.

Run from the repository root after the owner refresh:

```powershell
poetry run python scripts/inspect/review_medallion_mtf_policy.py --medallion-db data/medallion/medallion.duckdb --as-of 2026-12-04T15:30:00+05:30 --output output/mtf-policy-review.json
```

The review CLI now rejects a database path that differs from the path derived from the same loaded settings used by the owner. Use an actual pinned timestamp appropriate to the data in the local store; the timestamp above is an example only. The database is opened read-only. Keep the JSON report outside the Medallion database. Inspect each active instrument's four timeframe outcomes, source pins, policy hashes, completed-bucket counts and session-quality counters. Do not enable warmup based solely on a synthetic test or a code-level `READY` fixture.

Focused test:

```powershell
poetry run pytest tests/data_platform/test_medallion_mtf_policy_review.py tests/data_platform/test_medallion_multi_timeframe_warmup.py -q
```

Then run repository Ruff, mypy, pytest and `git diff --check`. The committed tests use synthetic Silver fixtures to validate report structure, four-timeframe readiness, source-quality failure, empty-scope blocking and absence of database mutation. They do not substitute for the operator run against the actual local unified Silver store.

## Activation gate

Keep warmup disabled until empirical review has been inspected and the thresholds explicitly approved. Then validate in a bounded paper environment, inspect immutable checkpoint hashes/source pins and MTF Gold coverage, and only then consider enabling the owner workflow. QA passing is code verification, not policy calibration or operational acceptance.

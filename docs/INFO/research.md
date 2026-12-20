Stage 1 Open Decisions and Platform Label Standardization
Repository state examined: ArunKhare/nse_quant_platform, branch feat/medallion-feature-store, commit bf18386.
Authority: docs/IMPLEMENTATION_CHARTER.md (concluded). This document does not reopen the charter. It records evidence for each open parameter and flags only the places where code disagrees with the charter.

Status of every threshold below: provisional default, to be calibrated walk-forward on NIFTY data before any of it influences paper decisions. Paper-only mode, decision_eligibility_asserted = false, and the four-component regime are unchanged.

1. Decision summary
#	Decision	Recommendation	Basis
D1	IV state metric	Use IV Percentile (IVP) over 252 trading days of daily 30D constant-maturity IV. HIGH_IV when IVP ≥ 70. Log IVR alongside it and flag divergence above 30 points.	IVP uses all 252 days, while IVR uses only the high and low, so one spike distorts IVR for months (FlashAlpha)
D2	Term structure	TS = IV30 − IV90, both constant-maturity, using linear interpolation in total variance. Interpolate only, never extrapolate. Exclude expiries under 7 days.	India VIX interpolates near and next month to 30 days (
NSE white paper
). Carr–Wu interpolate the two nearest maturities to 30 days and do not extrapolate (Carr & Wu).
D3	Skew	RR25 at 30D constant maturity, measured relative to its own 252-day history. Retire the v4 ATM put−call measure.	Practitioners measure NIFTY skew as 25Δ put IV − 25Δ call IV (OI Data). Extremes are defined by the 90th percentile over a 1-year lookback (Quantsapp).
D4	Price action v5	Six charter states from daily bars: ADX14, Kaufman ER, CHOP14, ATR percentile, BandWidth percentile, and range position. Add hysteresis and a confidence score.	See section 3.4
D5	VRP inequality	Strict > as the charter says. The code currently uses >=.	Charter section 7: VRP = IV² − E[RV²] > 0
D6	E[RV²] estimator	HAR-RV forecast of 30-day variance, built from 5-minute intraday RV plus the overnight return. Trailing 20-day RV stays only as a logged fallback.	HAR-RV (Corsi); VRP is defined against a forecast of expected variance, not the realized variance (Zhou, FEDS 2010-14)
D7	VRP margin	Keep minimum_vrp configurable (default 0) and add a margin based on forecast error after calibration.	NIFTY VRP was positive on 79.5% of days from 2016 to 2024, so > 0 alone filters little (India VRP study)
D8	Interim IV30 source	Use India VIX as the IV30 input to VRP and IVP until the internal constant-maturity surface exists. Never mix it with ATM IV in one series.	India VIX is NSE's 30-day constant-maturity figure built from near and next NIFTY expiries (
NSE
)
D9	Strong-trend label spelling	Follow the charter: STRONG_BULL_TREND / STRONG_BEAR_TREND. The registry currently has STRONG_BULL / STRONG_BEAR.	The charter is concluded, and playbook headings read "Strong Bull Trend"
2. Label audit: where each vocabulary lives and why
The platform has seven distinct label vocabularies. Only one of them is the institutional regime. The rest exist for historical or diagnostic reasons. The problem is not that several vocabularies exist. It is that some of them share field names (regime, allowed_regimes) and token spellings (TREND_UP, FLAT, HIGH_PUT_SKEW) with the canonical one.

#	Vocabulary	Where it is produced	Where it is stored	Who consumes it	Why it exists	Conflict with canonical
V1	Canonical 108 labels: {HIGH_IV,LOW_IV}_{CONTANGO,FLAT_TERM,BACKWARDATION}_{NORMAL_SKEW,HIGH_PUT_SKEW,FORWARD_REVERSE_SKEW}_{6 price-action}	core/regime_registry.py (generated, not hand-typed)	config allowlist, eligibility decisions, decision_audit	settings validators, resolve_effective_regimes, strategy eligibility	Charter section 6: the single source of truth	Strong-trend spelling differs from the charter (D9)
V2	v4 institutional components: HIGH_IV/NORMAL_IV, CONTANGO/FLAT/BACKWARDATION, HIGH_PUT_SKEW/HIGH_CALL_SKEW/NORMAL_SKEW, TREND_UP/TREND_DOWN/RANGE_UPPER/RANGE_MIDDLE/RANGE_LOWER/INSUFFICIENT_DATA	research/evidence_plugins/institutional_regime.py, institutional_regime_skew.py, institutional_regime_price_action.py (institutional_iv_term_components_v4)	institutional_regime_observations, decision evidence	eligibility (regime_label)	Stage 0 intraday research classifier	Four token mismatches: NORMAL_IV≠LOW_IV, FLAT≠FLAT_TERM, HIGH_CALL_SKEW≠FORWARD_REVERSE_SKEW, and all price-action tokens. Its composite label can never match the registry, so IC eligibility rejects every cycle. That is a correct fail-closed result, but it is caused by vocabulary, not by market state.
V3	Daily IV research regime: LOW_IV/NORMAL_IV/HIGH_IV × term ±0.25 × HIGH_PUT_SKEW/CALL_SKEW/NORMAL_SKEW (3 parts)	research/iv_regimes.py, scripts/classify_iv_regimes.py, run_milestone2_research.py	daily_iv_regime	strategy/regime_policy.py:73 (latest_daily_iv_regime)	Milestone 2 research	Three components with three IV levels. Same token spellings, different meaning.
V4	Legacy daily market regime: BULL\|NORMAL, RANGE\|HIGH, … (SMA/ATR on daily)	research/regimes.py::combine_regime, scripts/build_daily_market_regimes.py	market_regimes (trend_regime, volatility_regime, iv_regime, regime), data-platform legacy bronze/silver/gold	trade_outcomes.py → learned regime_policy.py → regime_policies.allowed_regimes → regime_risk_policy.py → decision_loop._apply_regime_limits; regime_coverage_report.py; walk_forward_regimes.py	Original learned-policy and risk-limit pipeline	The charter forbids these as regime labels. bf18386 already demoted them to market context for eligibility, but risk-limit lookup is still keyed on them.
V5	core.models.MarketRegime: TREND_UP/TREND_DOWN/RANGE/VOLATILE/UNKNOWN	calculations.classify_market_regime (SMA20/50 on 1-minute closes)	features.regime	SpotFeatureGate, UI	Intraday feature for entry gates	It is a field called regime that is not a regime, and it shares TREND_UP with V2
V6	Spread-profile tags: TREND, HIGH_VOL, BULLISH, BEARISH	research/spread_profiles.py (allowed_regimes)	profile config	spread strategy research	Early vertical-spread research	Uses the allowed_regimes field name with non-canonical tokens
V7	Evidence states: BULLISH/BEARISH/MIXED, UP/DOWN/FLAT, NEUTRAL, HH_HL/LH_LL/BULLISH_BOS, RISING/FALLING/FLAT	mutli_timeframe.py, technical_indicators.py, market_structure.py, volume_flow.py	decision evidence rows	timing filter, audit	Evidence plugins: legitimately not regimes	Acceptable if namespaced. FLAT collides textually with V2.
Other places that carry labels:

UI: ui/dash_app.py shows current_regime, regime_source and allowed_regimes without saying which vocabulary they come from.

Tests: test_live_snapshot_eligibility.py (NORMAL_IV_CONTANGO_NORMAL_SKEW), tests/research/test_regime_policy.py, test_active_policy_export.py, and test_decision_loop_position_monitoring.py (RANGE|HIGH) encode non-canonical labels as if they were regimes.

3. Evidence behind each decision
3.1 IV state (D1)
The v4 classifier is wrong: it computes IV rank over the last 250 intraday observations, which covers days, not the 252 trading days the framework specifies. Because the window is so short, IV rank measures intraday drift.

Why IVP: IVP counts how many of the 252 days fell below today's level. IVR uses only the 52-week high and low, so a single spike can make current IV look artificially low for months (FlashAlpha). The framework doc already asks for IVR and IVP to be computed separately with a 70 threshold.

Proposed rules:

Input: one end-of-day IV30 observation per trading day.

Classification: HIGH_IV at IVP ≥ 70. Exit HIGH_IV only when IVP < 60 (hysteresis).

Minimum history: 120 daily observations. With less, there is no IV-state component and therefore no regime label (fail closed).

Divergence: when |IVR − IVP| > 30, record it as a diagnostic, not a gate (FlashAlpha).

Bootstrapping: India VIX has a long public daily history, so IVP can be seeded immediately (D8). Once the internal IV30 exists, run both side by side, then switch over. Use one source per series.

3.2 Term structure (D2)
Market structure: NSE lists NIFTY options with 4 weekly, 3 consecutive monthly, 3 quarterly (Mar/Jun/Sep/Dec) and 8 semi-annual expiries (NSE NIFTY 50 F&O). A 90-day point is therefore always bracketed by listed expiries, so interpolation is possible without extrapolation.

Expiry calendar:

SEBI limits each exchange's equity-derivative expiries to Tuesday or Thursday and allows one weekly benchmark contract (SEBI circular, 26 May 2025).

NIFTY weekly and monthly contracts have expired on Tuesday since 1 September 2025 (Economic Times).

Historical data before that date has Thursday expiries, so the time-to-expiry calculation must read the actual expiry date of each contract and never assume a weekday.

Method:

Measure time in minutes to the 15:30 expiry close, divided by 525,600, as India VIX does (
NSE white paper
).

Interpolate linearly in total variance
𝜎
2
𝑇
σ
2
 T between the two expiries bracketing the target. Use the same approach as Carr–Wu at 30 days, with no extrapolation (Carr & Wu).

Exclude expiries with fewer than 7 calendar days to go. This follows the 7-day minimum used in the India VRP study and the Quantsapp skew definition. India VIX itself rolls 3 trading days before expiry (
NSE
).

Data gap: expiries_per_snapshot: 2 in both settings files captures only the near and next weekly expiries, so neither 30D nor 90D can be built today. Capture must be widened to every expiry up to the first one beyond 90 days, which is about 6–7 expiries.

Flat band:

VIX/VIX3M is in contango on about 92% of days since 2010, and its flat state is the single value 1.00 (StockPriceAlerts). Mature markets offer no evidence-based fixed band.

Provisional rule: FLAT_TERM when |IV30 − IV90| ≤ 0.5 vol points. Then recalibrate the band so that FLAT_TERM covers a stated share of history (for example, the central 20% of the TS distribution) using in-sample windows only.

The v4 tolerance of 0.002 (0.2 vol points) on near-vs-next weekly IV is a different quantity and should not carry over.

Sign: contango means TS < 0 under the charter definition (IV30 < IV90).

3.3 Skew (D3)
The v4 measure is not skew:

v4 computes ATM put IV − ATM call IV at the same strike. Under put–call parity these should be equal, so the gap mostly reflects the forward or dividend/basis error in the IV solver, not the shape of the smile.

It also has no 25Δ wings. NIFTY's ordinary state is puts richer than calls (OI Data), so a fixed 0.03 cut can misclassify normal days.

Proposed measure: RR25 at 30D constant maturity, using the charter sign convention IV(25Δ call) − IV(25Δ put). The normal NIFTY state is negative under this convention.

Bands, using the 252-day history of RR25:

HIGH_PUT_SKEW: RR25 at or below its 10th percentile, which is the mirror of Quantsapp's 90th-percentile put−call extreme with a 1-year lookback and at least 40 readings (Quantsapp). Exit when it rises above the 50th percentile (hysteresis, as in the same source).

FORWARD_REVERSE_SKEW: RR25 > 0, an absolute sign change. Calls priced over puts is described as the rarer upside-chasing state (OI Data).

NORMAL_SKEW: everything else.

Delta convention: Black-76 on the matching futures or synthetic forward, with the 25Δ strike found by interpolating IV in delta space. Record the convention in classifier_version.

3.4 Price action v5 (D4)
Timeframe: the IC holding period runs from weeks to a month, so the classifier runs on completed daily bars. Do not include the partial intraday bar, which is a v4 defect. Intraday data only feeds the 5-minute RV used in D6.

Diagnostics: these follow the framework doc's own list.

Diagnostic	Standard definition	Evidence for thresholds
ADX(14)	Wilder smoothing	> 25 strong trend, < 20 no trend, 20–25 indeterminate (Investopedia)
Kaufman ER(20)
∣
𝐶
𝑡
−
𝐶
𝑡
−
20
∣
/
∑
∣
Δ
𝐶
∣
∣C
t
​
 −C
t−20
​
 ∣/∑∣ΔC∣	No universal cut; judge against the instrument's history (LuxAlgo). The random-walk noise floor is about
1
/
𝑁
1/
N
​
 : 0.32 at N=10 and 0.22 at N=20 (Alpha Strategic Growth).
CHOP(14)	Dreiss choppiness index	> 61.8 choppy, < 38.2 trending; conventional, not tested rules (Trading Defined)
ATR(14) percentile	Rank over 252 days	Instrument-relative
BandWidth(20, 2) percentile	(upper − lower)/middle	A squeeze is a reading at or below the 5th percentile of the last 120 bars; it signals low volatility, not direction (Quantzee)
Range position	(C − L60)/(H60 − L60)	Defines "Range High" and "Range Low" as tests of the upper or lower boundary (framework doc section on price action)
Provisional rules, evaluated in priority order (first match wins):

HIGH_VOL_CHOP: ATR pct ≥ 70 and (ADX < 20 or CHOP > 61.8) and ER20 < 0.22, i.e. at the noise floor.

STRONG_BULL_TREND / STRONG_BEAR_TREND: ADX ≥ 25 and ER20 ≥ 0.35 (about 1.6× the noise floor), with direction set by the sign of the 20-day change and SMA20 slope. The sign of +DI − DI must agree.

COMPRESSION: BandWidth pct ≤ 10 over 120 bars and ATR pct ≤ 30.

RANGE_HIGH: range position ≥ 0.5. RANGE_LOW: range position < 0.5. Both require ADX < 25.

Three things apply to all of the rules:

Hysteresis: a new state must persist for 2 consecutive closes before the label changes, and each entry threshold has a matching exit threshold (for example, ADX enters a trend at 25 and leaves it at 20). Requiring persistence and a minimum dwell time stops labels from flipping on every bar (Kiploks).

Confidence: take the minimum normalized distance of the deciding diagnostics from their thresholds, scaled to 0–1. The framework doc requires "six price-action classifications with confidence scores". Below a configurable floor, emit no price-action component, so there is no label and eligibility fails closed.

Calibration: fit thresholds on in-sample windows only and apply them out of sample. Version every change through classifier_version (Kiploks).

3.5 VRP (D5–D8)
Definition and sign: VRP is the risk-neutral expectation of variance minus the physical conditional expectation, with implied variance minus a forecast of realized variance as the proxy (Zhou, FEDS 2010-14). Carr–Wu use the opposite sign (RV − SW) and find it significantly negative for the S&P 500: a mean log premium of −0.594 with t = −9.48 (Carr & Wu). The charter's IV² − E[RV²] matches the Zhou sign.

Forecast, not trailing:

The playbook allows an IC in High-Volatility Chop "only if IV > forecast RV".

Zhou builds E[RV] from an AR(12) forecast of realized variance, using 5-minute intraday returns plus the close-to-open return (FEDS 2010-14).

HAR-RV regresses next-period log RV on its daily, 5-day and 22-day averages and is fitted by OLS with Newey–West errors in its extended form (Corsi).

The platform already stores 1-minute spot candles, so it can build 5-minute RV now.

Proposed method:

Compute daily RV as the sum of squared 5-minute log returns plus the squared overnight return.

Fit HAR on a rolling window and forecast variance over the next 30 calendar days.

Annualize consistently with IV30.

Keep the current trailing 20-day close-to-close RV only as a logged fallback with estimator="trailing_close_close". In decision mode, the fallback cannot pass the gate.

Inequality: variance_risk_premium.py:89 uses >=. The charter says > 0, so change it to strict >. A tie at exactly zero is measure-zero in practice, but the code should match the charter text.

Margin:

NIFTY VRP was positive on 79.5% of trading days from Jan 2016 to Jul 2024. It turned sharply negative on shock days (COVID −0.93, Election 2024 −0.93) and mean-reverted within 5–10 days (India VRP study). A separate Indian study also finds a significantly positive premium using India VIX (Journal of Economic Sciences).

A zero threshold therefore admits most days. Keep minimum_vrp = 0 now, and after calibration set it to k × the HAR forecast's out-of-sample RMSE (in variance units), choosing k walk-forward.

Interim IV30 (D8):

The current gate uses features.atm_iv, which is the near-weekly ATM IV. That is the wrong horizon: it can be under 7 days and include expiry-day effects.

India VIX is NSE's own 30-day constant-maturity measure, built from near and next NIFTY expiries with a 30%-spread quote filter and MIBOR rates (
NSE white paper
). It is the closest observable to the charter's IV.

Caveat: India VIX is model-free variance across the whole strike strip, so it typically sits above ATM IV. Use it consistently for both VRP and IVP until the internal IV30 replaces it, and record iv_source in the audit.

4. Standardization plan
4.1 Principle
One meaning per field name: the fields regime, regime_label and allowed_regimes may only ever hold V1 labels.

Rename the others: every other vocabulary becomes a context or evidence field with an explicit namespace, so it can no longer be read as a regime.

4.2 Target namespaces
Namespace / field	Vocabulary	Replaces
regime_label, allowed_regimes	V1 canonical 108 only	—
regime_components.{iv_state,term_structure,skew,price_action}	Registry enums IvState, TermStructure, Skew, PriceAction	V2 tokens
market_context.daily_trend_vol	V4 BULL\|NORMAL etc.	market_regimes.regime, regime_policies.allowed_regimes (legacy)
features.intraday_shape	V5 TREND_UP/…	features.regime
research.iv_daily_state	V3	daily_iv_regime.regime_label
spread_profile.market_tags	V6	spread_profiles.allowed_regimes
evidence.<plugin>.state	V7	unchanged (already plugin-scoped)
4.3 Concrete changes (implementation status — 2026-11-28)
Registry: implemented. `PriceAction` uses `STRONG_BULL_TREND` / `STRONG_BEAR_TREND`, and `REGIME_REGISTRY_VERSION` is `institutional_regime_registry_v2`. The 108-label registry remains exact and does not accept legacy aliases.

v4 adapter: implemented in `research/evidence_plugins/institutional_regime.py`. The adapter applies only the three charter-authorized aliases: `NORMAL_IV→LOW_IV`, `FLAT→FLAT_TERM`, and `HIGH_CALL_SKEW→FORWARD_REVERSE_SKEW`. Already matching v4 tokens pass through unchanged (`HIGH_IV`, `CONTANGO`, `BACKWARDATION`, `NORMAL_SKEW`, `HIGH_PUT_SKEW`). Unknown tokens and incomplete components do not produce a canonical component state. The raw producer `state` is retained; the adapter writes a separate `canonical_state`.

v4 provenance: implemented. IV, term-structure, and skew components are tagged `source_vocabulary="v4_research"`, retain their source classifier version, and are marked `research_only=true` / `eligibility_approved=false`. Their canonical vocabulary mapping is a syntactic registry adapter only; it does not correct their known IVP/IVR, term-structure, or ATM-parity skew methodology. They must not be interpreted as calibrated evidence or as decision eligibility.

v5 price action: the existing `institutional_daily_price_action_v5` is wired directly into the composite. Only the six exact v5 registry states are accepted; no v4 price-action alias is introduced. The component retains its classifier version, completed-daily-bar cutoff, and diagnostics.

Composite and evidence contract: implemented. A complete canonical four-component `regime_label` is constructed only when all four source components are complete and every component has an exact canonical state. The evidence retains raw states, canonical states, source vocabularies, and classifier provenance. The top-level evidence remains observation-only with `thresholds_provisional=true`, `decision_eligibility_asserted=false`, `eligibility_approved=false`, and `research_only=true`. A canonical label here means structurally valid evidence, not calibrated or actionable evidence.

Risk limits: existing S1 risk-policy boundaries remain unchanged. This integration does not re-key risk policy, alter strategy allowlists, or grant decision eligibility. Learned V1 policy readiness remains a separate gate.

Remaining validation: run focused plugin tests, full pytest, Ruff, and mypy on the updated branch. Verify daily-bar transition persistence against consecutive NSE sessions (the classifier currently confirms consecutive available daily bars). No test or quality-gate result is claimed by this documentation update.

Field renames:

Rename features.regime → features.intraday_shape and spread_profiles.allowed_regimes → market_tags.

For one version, keep deprecated read-only aliases (properties) so persisted rows and the UI keep working.

Persistence:

Add the column regime_vocabulary (canonical_v1, legacy_daily_v0, iv_daily_v0) to market_regimes, regime_policies, daily_iv_regime and institutional_regime_observations. Backfill it from known producers.

No destructive migration: old tables stay, which satisfies "do not delete existing safety controls".

Guard test:

Add a test that walks every regime_label / allowed_regimes writer and asserts registry membership.

Add a static check (ruff custom rule or a test that greps src/) that rejects the literals BULL|, BULLISH, BEARISH and MIXED in regime fields.

Tests: move the four test files listed in section 2 to canonical labels, or rename their fixtures to market_context.

UI: show regime_label (canonical), market_context and intraday_shape as three separately labelled fields.

Housekeeping: delete the duplicate framework-foundations-quantitative-measurement (1).md and fix the 36 typo'd ..._REVERSE_SKEW_REVERSE_SKEW codes in INFO/108-regime-strategy-playbook-v2.md.

4.4 Sequencing
Step	Scope	Unblocks
S1	Items 1, 2, 7, 8, 10, plus the > fix (D5)	Label consistency; no market logic changes
S2	Widen expiry capture; constant-maturity IV30/IV90; RR25; India VIX ingest as interim IV30	D2, D3, D8
S3	5-minute RV + HAR forecast in the VRP gate	D6, D7
S4	v5 price-action classifier + hysteresis + confidence	D4; first non-None canonical labels
S5	Re-key risk limits; field renames; UI	Items 4–6, 9
S6	Walk-forward calibration report for all provisional thresholds	Replacing the provisional values
5. Decisions recorded (22 Nov 2026)
Legacy retirement.

Decision: the platform is moving off the legacy system to a charter-based medallion architecture.

D9: resolved in favour of the charter spelling (STRONG_BULL_TREND / STRONG_BEAR_TREND).

Section 4.3 changes from "namespace and alias" to "retire":

V3 (daily IV research regime), V4 (legacy daily regime) and V6 (spread-profile tags) leave the decision path entirely. Their tables become frozen, read-only legacy bronze until they are deleted.

No compatibility aliases are added.

V5 (features.regime) is renamed, not aliased.

Risk limits are re-keyed on canonical labels only.

India VIX accepted as interim IV30, with the horizon caveat resolved below.

5.1 Horizon: swing/intraday platform vs a 30-day IV
What India VIX is: NSE computes it live during market hours. It uses the near and next monthly NIFTY expiries, not the weekly Tuesday series, interpolated to 30 days. It rolls 3 trading days before expiry (
NSE white paper
,
Trade Pulse
). It reacts only partly to weekly-expiry moves, so weekly traders should read their own expiry's IV (
QuantPower
).

What the charter IC trades: the master manual's iron condor is not a weekly or intraday trade. It specifies 25–40 DTE entries, a 50% profit target, a 21 DTE time stop, and E[RV²] over the 30-day holding period (IRON_CONDOR_MASTER_MANUAL.md section 6). For this strategy, India VIX matches the horizon. The current config is the mismatch:

min_days_to_expiry: 1

expiries_per_snapshot: 2 (weeklies only)

The rule this implies, at two layers:

Regime layer (structural, strategy-agnostic): always 30D/90D constant maturity and daily bars, as the charter requires. This gives one canonical label per day for every strategy, so labels are comparable across strategies and time.

Entry layer (strategy-specific): each strategy profile declares its own vrp_horizon and traded-expiry IV.

IC (charter): IV30 against the 30-day E[RV²]. India VIX now, and the internal constant-maturity IV30 later.

Future weekly or intraday strategies: the IV of the traded expiry against the HAR forecast to that expiry. They would be added through the charter's strategy-onboarding process, not by changing the IC gate.

Intraday use of India VIX:

Feed the live India VIX into the VRP gate on each cycle, with the HAR forecast refreshed daily.

Feed only the daily close into IVP, so the 252-day history has a consistent sampling point.

Record the monthly-roll discontinuity and the 9:15–15:30 publication window as data-quality flags.

Medallion placement:

bronze: raw India VIX ticks plus NSE's end-of-day file.

silver: validated 1-minute bars and the daily close.

gold: the iv30 feature, with iv30_source = india_vix | internal_cm, so the switch to the internal constant-maturity IV30 is a single configuration change with an audit trail.

5.2 Open items
Align the IC profile with the master manual: entry 25–40 DTE on monthly expiries, a 21 DTE time stop, and a 50% profit target. Widen expiry capture to cover 90D.

Start S1 (revised for retirement) on feat/medallion-feature-store.

## 6. S1/S2 implementation status — 25 Nov 2026

This is a status addendum, not a charter amendment. It supersedes the historical
"Start S1" instruction at the end of section 5.2 without rewriting the original
research baseline, provisional thresholds or the section 5 retirement decision.
Research substeps S1/S2 are not the charter's numbered implementation stages.

### S1 — Complete (owner-reported label-test acceptance)

The platform owner reported that all tests passed with the new canonical labels.
Record S1 label standardization as complete on that basis. No independent test
count, exact test command or local validation commit accompanied that report.
This does not assert completion of every broader Stage 1 deliverable or paper
validation. IMPLEMENTATION_CHARTER.md has not been changed by this addendum.

### S2 — In progress (implementation present; acceptance not closed)

Repository inspected: ArunKhare/nse_quant_platform, branch
feat/medallion-feature-store, commit
299523647d2810f0a433a5fb53772aebf665e59f.

Implemented S2 increments recorded through that baseline:

- Constant-maturity Black-76 IV30/IV90 and call-minus-put RR25 input components,
  with explicit forward/calendar evidence and no extrapolation.
- Horizon capture selection and a REST provider horizon-acquisition path.
- India VIX acquisition/normalization, native Bronze/Silver retention and replay.
- Surface evidence bundles and a reviewed observation journal, including retained
  input-quality rejection, audited variants and conflict quarantine.
- EOD-file history and native VIX minute-bar builders.
- Audited series materialization, exact retries, independent read-only replay,
  interrupted-write checks and explicit offline CLI orchestration.

The next tranche supplied alongside this addendum adds pinned read-only IV30
feature retrieval: EOD IVP/IVR research statistics, actual-quote-clock live VIX
freshness checks and parent-materialization availability cutoffs. It keeps EOD
and live inputs separate and does not mix india_vix with internal_cm history.
Applying that code is not evidence that its native integration tests passed.

Validation evidence is intentionally bounded:

- Owner-reported S1 new-label test acceptance is recorded above.
- Previous materialization tranche: 24 isolated tests passed using Python 3.12.14,
  DuckDB 1.2.2 and pytest 8.3.5; not the full Windows checkout.
- New feature tranche: 25 isolated arithmetic/policy/planning tests passed with
  the pinned EOD parser; native reader integration tests are supplied separately
  and are not reported as passed.
- No new complete Windows/Python 3.14/DuckDB 2.0 run, full lint/type report,
  paper-validation result or Quack operational integration pass has been supplied
  with this status update. A commit message is not validation evidence.

S2 closure remains pending:

1. Execute native surface, native minute-materialization and feature-reader tests
   in the actual checkout; record the command, commit and results.
2. Confirm captured data—not just expiry selection—supplies usable 30D/90D and
   25-delta brackets, matching forwards/rates, genuine quote clocks and retained
   calendar provenance; retain rejected observations where quality fails.
3. Validate acquisition/import orchestration and history coverage. Supplied-row
   counts do not certify exchange-session completeness or source authenticity.
4. Complete any explicitly required Gold admission/publication and downstream
   integration without treating research evidence as decision-ready authority.
5. Run relevant regression, lint/type and paper-validation selections and retain
   the evidence before declaring S2 accepted.

S3 (HAR-RV), S4 (v5 classifier validation), S5 (canonical risk/UI integration)
and S6 (walk-forward calibration) are not marked complete by this addendum.
The IC monthly-entry/time-stop/profit-target alignment remains a separate closure
check unless separately demonstrated by configuration and tests.

Paper-only controls, decision_eligibility_asserted=false, canonical four-component
regimes and single-writer ownership remain unchanged. No runner cutover, live
activation, implicit EOD-to-live fallback or automatic Gold promotion is authorized.

### S3 estimator gate hardening — historical gate-contract baseline

The VRP evaluator now distinguishes numeric diagnostic availability from estimator
eligibility. The trailing close-to-close RV implementation is explicitly tagged
`trailing_close_close`, `diagnostic_only`, and `gate_eligible=false`. A
positive arithmetic VRP computed from that fallback cannot pass the hard gate.

The gate contract records the required HAR-RV identity: 30-day forecast horizon,
5-minute intraday squared log returns plus squared overnight return, and a
versioned estimator identifier. The evaluator checks the declared identity but
does not fit, validate, or produce a HAR model. The live decision-loop path still
supplies the trailing fallback, so it now fails closed with the distinct
`variance_risk_premium_estimator_not_gate_eligible` rejection reason. Estimator
identity and eligibility are retained in decision evidence and audit output.

This is a safety correction, not completion of S3. The 5-minute RV construction,
overnight-return alignment, rolling HAR fit, 30-calendar-day forecast, point-in-time
model validation and forecast-error calibration remain unimplemented. The current
decision-loop IV input is also still near-expiry ATM IV rather than the charter's
30-day India VIX/internal constant-maturity input; that D8 integration remains open.

This section records the earlier gate-only state before the HAR-RV implementation
below. Its statements that the HAR-RV pipeline remains unimplemented and that
the decision loop supplies trailing RV are superseded by the subsequent
implementation addendum. The D8 30-day IV-source limitation remains open.


## S3 HAR-RV implementation tranche — 2026-11-25

Implementation status: code added; local acceptance pending.

- Added `research/har_realized_volatility.py` with a point-in-time RV observation builder and a rolling HAR-RV level-OLS model.
- RV observations are built from the canonical 1-minute spot-candle series. Each regular NSE session must contain exactly 375 unique minute bars from 09:15 through 15:29 IST. Missing bars, duplicate timestamps, invalid prices, incomplete sessions, and unavailable predecessor sessions are not bridged.
- Intraday variance is the sum of squared log returns over 75 five-minute observations. The first five-minute return is measured from the session open; later returns use successive five-minute closes. Overnight variance is the squared log return from the previous complete session close to the current session open.
- HAR predictors are daily RV, trailing five-session mean RV, and trailing 22-session mean RV. The model uses a rolling 252-observation OLS fit and recursively forecasts 21 regular sessions as the 30-calendar-day approximation. The reported forecast is annualized volatility, sqrt(mean forecast daily variance × 252), for comparison with annualized 30-day IV.
- Added rolling-origin 21-session forecast-error calibration, reporting the 90th-percentile absolute annualized-variance error when at least 30 out-of-sample origins are available. When eligible, that p90 error is added to the configured minimum VRP as a variance-unit safety margin. If calibration is unavailable, HAR-RV is not gate-eligible.
- Decision-loop evidence now uses HAR-RV only. The former trailing close-to-close estimator is retained as an explicitly unused diagnostic fallback.
- The VRP gate now separately validates the HAR-RV estimator identity, calibration eligibility/margin, and implied-volatility input identity. The current near-expiry ATM IV is not 30-day constant maturity, so the gate remains fail-closed even when a valid HAR-RV forecast is available. D8 India VIX EOD / internal constant-maturity IV integration remains a separate required step.
- The live loop reads only completed historical 1-minute candles from its existing operational store and caches the prior-session forecast/calibration by instrument and trading date, avoiding a 550-day query and HAR refit on every 15-second cycle. It does not run Medallion transformations or synchronously build Silver/Gold artifacts.

Validation required on the operator's Windows environment:
- `uv run pytest -q tests/research/test_har_realized_volatility.py tests/test_variance_risk_premium.py tests/strategy/test_decision_loop.py`
- `uv run ruff check src/nse_quant/research/har_realized_volatility.py src/nse_quant/research/variance_risk_premium.py src/nse_quant/strategy/decision_loop.py tests/research/test_har_realized_volatility.py tests/test_variance_risk_premium.py tests/strategy/test_decision_loop.py`
- `uv run mypy src/nse_quant/research/har_realized_volatility.py src/nse_quant/research/variance_risk_premium.py src/nse_quant/strategy/decision_loop.py`

No claim of test or QA acceptance is made until those commands pass.

## 2026-11-27 — implementation and evidence reconciliation

This addendum supersedes the earlier open-status wording where explicitly noted;
it does not rewrite the original research decisions, charter, or provisional
thresholds. It distinguishes code presence, focused test coverage, owner-reported
QA, and empirical suitability evidence.

### S3 — HAR-RV implementation accepted by owner report

The platform owner subsequently reported that the HAR-RV focused QA and tests
passed. Record the S3 HAR-RV implementation tranche as owner-reported QA
accepted. The earlier 25 November statement that local acceptance was pending
is historical and superseded by this report. No exact command output or
independent local execution evidence was supplied in this conversation.

### D8 — India VIX Gold candidate boundary accepted

The audited observational India VIX IV30 Gold candidate/retrieval implementation
in `src/nse_quant/data_platform/s2_iv30_gold.py` is owner-reported QA accepted.
It recomputes from retained, pinned source/materialization inputs and retrieves
only an exact immutable candidate build. It is not a published Gold artifact.
`published_at` remains NULL; publication, model suitability and decision
eligibility are not asserted. It is not connected to `DecisionLoop` and does not
change the VRP evaluator.

### D8 — proxy-suitability diagnostics

`src/nse_quant/research/india_vix_iv30_suitability.py` and its focused tests
implement a pure comparison of synchronized NIFTY India VIX observations with
the observational `internal_cm` Black-76 IV30 benchmark. It reports bias, MAE,
RMSE, median/p90 absolute error, correlation, OLS slope/intercept, and
session-isolated chronological calibration/holdout metrics.

The evaluator validates input structure, timestamps and pin syntax; it does not
authenticate or replay source artifacts, establish historical availability, or
make an empirical suitability decision. Minimum sample markers are not
acceptance thresholds. The latest reported test-fixture corrections are
committed, but owner QA acceptance for this evaluator has not yet been reported.

### Durable option-surface evidence — implementation present; acceptance gap

Repository inspection found an existing implementation, not an absent feature:

- `analytics/constant_maturity_inputs.py` computes observational Black-76 IV30,
  IV90 and RR25 from timestamped premiums, matching forward/rate evidence and
  explicit expiry-close instants.
- `data_platform/surface_evidence_bundle.py` creates canonical, content-pinned
  surface bundles and recomputes them during replay.
- `data_platform/native_surface_recording.py` projects premiums from exact
  native option-chain Bronze pins, retains the calendar/forward/rate artifacts
  and policy with the computed bundle in an audited Silver variant, and
  reassembles/replays against the original Bronze snapshots.

The identified gap was the absence of a dedicated native recording/replay
integration test file in the current test tree, plus inconsistent documentation
that described surface evidence recording as wholly unimplemented. Added
`tests/data_platform/test_native_surface_recording.py` to cover synthetic
Bronze-to-Silver recording, read-only exact replay, idempotent retry, conflicting
variant quarantine, artifact-pin rejection, and original-audit enforcement.
These tests are supplied for operator QA; they have not been run by the assistant
and are not yet owner-reported as passing.

Boundaries remain: caller-supplied calendar/forward/rate artifacts are retained
byte-for-byte and replayed, but this does not authenticate their issuers or prove
the external source's historical availability. The native snapshots and artifact
clocks are point-in-time consistency checks, not an atomic cross-database
snapshot. No synchronized historical VIX/surface sample set or empirical
suitability result has yet been produced.

### Next gate

Run the focused native surface recording, bundle and Black-76 tests, then the
proxy-suitability tests and relevant lint/type checks on the actual Windows
checkout. After owner QA acceptance, create synchronized NIFTY pairs from
retained source evidence, review chronological holdout across market regimes,
and pre-register numeric suitability tolerances before inspecting holdout
results. Until then, India VIX remains an observational candidate only; no VRP
or DecisionLoop integration, Gold publication, live acquisition activation,
decision eligibility, or trading authority is granted.

Focused operator QA commands for the new native surface recorder tranche:

    uv run pytest -q tests/data_platform/test_native_surface_recording.py tests/data_platform/test_surface_evidence_bundle.py tests/data_platform/test_native_option_chain_snapshot.py tests/analytics/test_s2_constant_maturity_inputs.py
    uv run ruff check src/nse_quant/data_platform/native_surface_recording.py src/nse_quant/data_platform/surface_evidence_bundle.py tests/data_platform/test_native_surface_recording.py
    uv run mypy src/nse_quant/data_platform/native_surface_recording.py src/nse_quant/data_platform/surface_evidence_bundle.py src/nse_quant/analytics/constant_maturity_inputs.py

Then run the proxy evaluator selection separately:

    uv run pytest -q tests/research/test_india_vix_iv30_suitability.py
    uv run ruff check src/nse_quant/research/india_vix_iv30_suitability.py tests/research/test_india_vix_iv30_suitability.py
    uv run mypy src/nse_quant/research/india_vix_iv30_suitability.py

## 2026-11-27 — D8 paired-source proxy study implementation

This addendum updates the 27 November next-gate status above. The remaining
implementation gap was not the surface calculator or its Silver recorder;
those already existed. It was the absence of a source-replayed, point-in-time
pairing and preregistered evaluation workflow.

### Implemented

- Added `research/india_vix_iv30_proxy_study.py` with an exact-pinned pair
  builder. It replays VIX Bronze/Silver and option-chain Bronze/surface Silver
  through their existing readers; rejected VIX observations, conflicting or
  unaudited surface variants, and wrong source identities fail closed.
- Pair as-of is the latest successful source availability/receive time. The
  builder enforces source-time synchronization (30 seconds by default), causal
  receive clocks, and freshness no looser than either source's own max-age
  policy. Historical imports whose persistence/availability is too late are
  rejected rather than assigned a fabricated historical availability time.
- Added immutable, audited study-journal records for explicit numerical
  acceptance-policy preregistration, paired observation sets, and evaluation
  reports. The policy must be registered before its pair set is persisted.
- Pair sets retain source revision/observation pins, source availability and
  receive clocks, and the exact canonical market-condition artifact bytes and
  hash. All six controlled tags are mandatory: QUIET, NORMAL,
  ELEVATED_VOLATILITY, EVENT, EXPIRY and STRUCTURAL. The workflow does not infer
  or authenticate those labels.
- Added exact source reconstruction through `replay_pair_set` and deterministic
  report recomputation through `replay_evaluation_report`.
- Extended the pure suitability evaluator with condition-specific calibration
  and holdout metrics while preserving the session-isolated chronological
  holdout. Required conditions need the preregistered minimum holdout-pair count.
- Numeric limits (absolute bias, MAE, RMSE, p90 error, minimum correlation and
  OLS slope range) are explicit policy inputs. No numerical tolerance was
  invented or silently adopted as a default.

### Boundaries

This is implementation, not empirical acceptance. No synchronized historical
dataset or real proxy-suitability result is bundled. Hashes establish byte
identity, not external issuer authenticity. The journal records policy
registration before pair-set recording, but cannot prove a researcher had not
previously inspected holdout observations. Independent source databases are
replayed separately; no atomic cross-database snapshot is asserted.

Status values are descriptive only: `INSUFFICIENT_EVIDENCE`,
`HOLDOUT_CRITERIA_NOT_MET_REVIEW_REQUIRED`, and
`HOLDOUT_CRITERIA_MET_REVIEW_REQUIRED`. None asserts model suitability,
publication, decision eligibility or trading authority. No VRP or DecisionLoop
input was changed.

### Operator QA required

    uv run pytest -q tests/data_platform/test_india_vix_iv30_proxy_study.py tests/research/test_india_vix_iv30_suitability.py tests/data_platform/test_native_surface_recording.py tests/data_platform/test_surface_evidence_bundle.py tests/data_platform/test_india_vix_recording.py
    uv run ruff check src/nse_quant/data_platform/native_surface_recording.py src/nse_quant/research/india_vix_iv30_proxy_study.py src/nse_quant/research/india_vix_iv30_suitability.py tests/data_platform/test_india_vix_iv30_proxy_study.py tests/research/test_india_vix_iv30_suitability.py
    uv run mypy src/nse_quant/data_platform/native_surface_recording.py src/nse_quant/research/india_vix_iv30_proxy_study.py src/nse_quant/research/india_vix_iv30_suitability.py

These commands have not been run by the assistant. Operator QA acceptance and
real source-data coverage remain open. After QA, register the research-approved
numeric policy before persisting any holdout pair set, then review the report
and replay evidence. The D8 proxy remains non-authoritative until a separate
human model-suitability decision and separately approved VRP-consumption change.


## 2026-11-27 — D8 paired-source proxy-study tranche completion

The platform owner reports that points 1–6 of the D8 paired-source proxy-study
tranche are complete. This status update records owner-reported completion; the
assistant has not independently executed the operator QA commands or inspected
a resulting empirical study report.

Completed scope:

1. Replayed the retained India VIX Bronze/Silver and option-chain Bronze/surface
   Silver sources to construct synchronized, provenance-pinned NIFTY IV30 pairs.
2. Registered the immutable, explicit numerical acceptance policy before
   persisting the associated pair set.
3. Evaluated all six required market-condition categories: QUIET, NORMAL,
   ELEVATED_VOLATILITY, EVENT, EXPIRY and STRUCTURAL, with condition-specific
   calibration and chronological holdout metrics.
4. Implemented exact pair-set source reconstruction and deterministic report
   recomputation, including SHA-256 integrity verification.
5. Reconciled the research documentation with the implemented workflow and its
   evidence boundaries.
6. Preserved the non-authoritative boundary: no VRP or DecisionLoop integration,
   Gold publication, live acquisition activation, decision eligibility or
   trading authority is introduced by this tranche.

Completion of the implementation workflow is not, by itself, a finding that
India VIX is a suitable substitute for internal constant-maturity IV30. Any
empirical suitability conclusion still requires actual retained source data,
sufficient coverage across the required conditions, review of the resulting
holdout evidence, and a separately approved model-suitability decision using
the preregistered policy. Hashes establish byte identity, not external issuer
authenticity; the independent source stores do not provide an atomic
cross-database snapshot. No numerical acceptance thresholds are inferred or
changed by this status update.

The prior “Operator QA required” wording above is superseded as an implementation
status by this owner report. No exact command output or independent QA execution
evidence was supplied with the report, so this addendum does not claim
independently verified test, lint or type-check results.


## 2026-11-27 — Charter Stage 1 / S4 daily price-action v5 implementation

Added `src/nse_quant/research/institutional_regime_price_action_v5.py` and
integrated it into the observational `InstitutionalRegimePlugin`. The price
action component now reads only `spot_candles.interval='day'`; it excludes the
current IST calendar date unconditionally, so an in-progress daily candle cannot
enter the classifier. Intraday 1-minute candles are not a fallback.

The implementation calculates Wilder ADX(14), +DI/-DI, Kaufman ER(20),
CHOP(14), ATR(14), rolling 252-observation ATR percentile, Bollinger
BandWidth(20, 2) percentile over 120 observations, 60-day range position,
20-day close change and SMA20 slope. The minimum history is 267 completed daily
bars: 14 prior true-range observations initialize Wilder ATR, 252 valid ATR
observations require 266 total bars, and one additional close is required to
confirm a new state.

The provisional first-match rules follow section 3.4 above:
- `HIGH_VOL_CHOP`: ATR percentile >= 70, (ADX < 20 or CHOP > 61.8), ER20 < 0.22.
- Strong bull/bear: ADX >= 25, ER20 >= 0.35, with 20-day change, SMA20 slope
  and +DI/-DI direction agreeing.
- `COMPRESSION`: BandWidth percentile <= 10 and ATR percentile <= 30.
- `RANGE_HIGH` / `RANGE_LOW`: range position >= / < 0.5 and ADX < 25.

New labels require two consecutive daily closes. A confirmed directional trend
is retained through the ADX 20–25 neutral band while direction remains aligned;
ADX < 20 is the documented trend exit. No unapproved numeric exit buffers were
invented for the other states. Confidence is the minimum normalized distance of
the deciding diagnostics from their thresholds; the configurable floor defaults
to 0.0 because no empirical floor has been approved. Persistence currently means
two consecutive available daily rows, not independently verified consecutive
NSE sessions: historical holiday/session completeness is not established by
this component. It validates OHLCV shape but does not independently prove that
each daily candle contains a complete exchange session.

The plugin now records the six canonical price-action tokens directly. It does
not yet emit a composite canonical regime: the other v4 IV/term/skew components
still use incompatible vocabularies. Composite `regime_label` is therefore
withheld unless the full four-component label passes the canonical registry.
The classifier remains observational; no strategy gate, sizing, publication,
decision eligibility or execution authority was changed.

Focused tests were added for both trend directions, all six state decision
branches, trend hysteresis, confidence/history fail-closed behavior, malformed
daily bars, and integration proving the current-date and intraday bars are
excluded. Operator QA is pending. No local test, Ruff or mypy result is claimed.

Run on the operator's Windows environment:

```powershell
uv run pytest -q tests/research/test_institutional_regime_price_action_v5.py tests/research/evidence_plugins/test_institutional_regime_price_action_v5_integration.py tests/research/evidence_plugins/test_institutional_regime_plugin.py

uv run ruff check src/nse_quant/research/institutional_regime_price_action_v5.py src/nse_quant/research/evidence_plugins/institutional_regime.py src/nse_quant/core/settings.py tests/research/test_institutional_regime_price_action_v5.py tests/research/evidence_plugins/test_institutional_regime_price_action_v5_integration.py

uv run mypy src/nse_quant/research/institutional_regime_price_action_v5.py src/nse_quant/research/evidence_plugins/institutional_regime.py src/nse_quant/core/settings.py

git diff --check
```


## 2026-11-27 — S5 regime-vocabulary and risk-boundary implementation

Implementation changes committed on `feat/medallion-feature-store`:

- The decision-loop risk-limit path now uses configured strategy risk limits when no READY `canonical_v1` learned policy is available. This fallback applies only after the supplied regime label passes the exact canonical registry check. Missing, unknown, and noncanonical labels continue to receive zero-entry limits.
- The canonical policy lookup is restricted to rows tagged `canonical_v1`; historical policy rows are retained and tagged `legacy_daily_v0`. The persisted policy lookup returns its vocabulary and training metrics, and preserves READY/STALE status.
- The former `MarketRegime` / `MarketFeatures.regime` vocabulary is renamed to `IntradayShape` / `MarketFeatures.intraday_shape`. It describes spot-feature shape only and is not used as the institutional regime label.
- Spread profiles now expose descriptive `market_tags`, not `allowed_regimes`. These tags are not canonical regime allowlists.
- Persistence contracts now carry `regime_vocabulary`: `canonical_v1` for exact canonical institutional labels/policies, `legacy_daily_v0` for historical daily context and noncanonical evidence, and `iv_daily_v0` for daily IV observations.
- Daily IV observations are written/read through the separate `daily_iv_regime` table. Existing IV rows are copied non-destructively from `market_regimes`; original rows are retained and tagged. Legacy market-context readers, trade-outcome joins, coverage reports, loop status, and warehouse exports filter to `legacy_daily_v0`.
- The physical institutional evidence table remains `institutional_regime_evidence`; no duplicate observations table is introduced. Existing records are retained and tagged during migration.
- Eligibility evidence and dashboard presentation distinguish the canonical regime label, legacy daily trend/vol context, and intraday shape.

Validation status: implementation and focused tests have been updated, but the assistant has not executed the repository test suite, Ruff, or mypy. QA remains pending. In particular, run the feature-store, regime-policy, institutional-persistence, and decision-loop focused tests, then the full configured quality gates. This entry records code changes only; it does not assert paper-trading acceptance or alter live-trading authority.


## 2026-11-27 — S6 diagnostic walk-forward calibration report

Implemented a diagnostic-only report engine for the provisional thresholds in sections 3.1–3.5.

- Added a typed NIFTY completed-session input contract for IVP, IV30–IV90, RR25, daily price-action diagnostics, and daily 5-minute-plus-overnight realized variance.
- Added rolling fixed-length train/test folds (default 360 training sessions, 63 test sessions, 63-session step). Test windows do not overlap.
- Each fold reports training-window p10/p25/p50/p75/p90 distributions for the relevant diagnostics and the frozen provisional thresholds.
- Each fold applies the provisional IVP hysteresis, term-structure band, point-in-time trailing-252-session RR25 p10/p50 skew bands, and existing v5 price-action classifier to the later test window. State counts/fractions, price-action confidence quantiles, and unavailable price-action sessions are reported. The two-close persistence check follows consecutive available rows; the CSV producer must guarantee NSE-session continuity.
- Integrated the existing HAR-RV rolling-origin calibration within each training window and separately evaluated the 21-session HAR-RV forecast against the subsequent test window.
- HAR-RV calibration sufficiency is retained as a diagnostic only; its gate-margin eligibility is explicitly suppressed in the S6 report.
- Added a CSV runner that records input SHA-256, accepts an optional upstream source manifest, and writes Markdown plus JSON reports.
- Added documentation at docs/INSTITUTIONAL_REGIME_CALIBRATION.md.

The report is explicitly diagnostic-only: thresholds are neither optimized nor changed; no threshold is promoted; no classifier configuration, decision eligibility, paper-trading approval, risk limit, or execution permission is modified. The runner requires a source-pinned, point-in-time NIFTY export; it does not fetch or reconstruct upstream market data.

Focused tests have been added in tests/research/test_institutional_regime_calibration.py. QA is pending. The assistant has not executed the tests, Ruff, mypy, or the report against a production NIFTY export. S6 is not accepted until operator QA and review of a real source-pinned report are complete.


## 2026-11-27 — Legacy feature-snapshot writer compatibility correction

The native legacy feature-snapshot Bronze/Silver integration tests exposed a schema-compatibility defect in `FeatureStore.save`: it unconditionally inserted the S5 `intraday_shape` column into a legacy `feature_snapshots` table whose governed retained schema still contains the historical `regime` column and does not contain `intraday_shape`.

Updated `src/nse_quant/features/feature_store.py` to inspect the existing table columns and include `intraday_shape` only when that column exists. The writer deliberately does not copy `intraday_shape` into legacy `regime`; those vocabularies remain distinct. All other feature fields continue to be written using explicit column names.

The reported failures are consistent with this root cause. The focused native legacy feature-snapshot tests have not yet been rerun after the correction, and no test, Ruff, or mypy pass is claimed.


## 2026-11-28 — Feature snapshot legacy-schema compatibility

Corrected the S5 `intraday_shape` compatibility boundary.

- Removed the migration backfill that copied `feature_snapshots.regime` into
  `intraday_shape`. The migration still adds the nullable `intraday_shape`
  column when upgrading an older operational table, but it leaves historical
  values unset. The two vocabularies are not interchangeable.
- Made `FeatureStore.latest()` and `FeatureStore.history()` inspect the
  `feature_snapshots` schema. When the column is absent, their SELECT projection
  supplies the literal `UNKNOWN`; when it exists, the stored
  `intraday_shape` is read. No path reads or maps the legacy `regime` value
  into the new field.
- Added regression coverage for both current and legacy operational schemas,
  including migration of a legacy row whose `regime` is `BULL|NORMAL`.
  The expected migrated `intraday_shape` remains NULL in storage and reads as
  `UNKNOWN`.
- Extended the native legacy feature-snapshot Silver replay test to assert that
  the original `regime` value remains preserved in the retained 22-field
  contract.

### Silver contract-version decision

No new Silver contract version is required for this correction. The governed
`legacy-feature-snapshot@1` contract remains the exact 22-field projection
defined in `legacy_feature_snapshots.py`; it intentionally contains
`regime` and excludes `intraday_shape`. This implementation does not alter
that schema, its canonical bytes, or its replay semantics. The explicit
`BULL|NORMAL` preservation assertion and full source-to-Silver replay test
protect that boundary. A future inclusion of `intraday_shape` would require a
separately versioned contract and migration, not an in-place change to v1.

### Operator QA required

Run the focused tests and quality checks on the Windows checkout:

```powershell
uv run pytest -q tests/features/test_feature_store.py tests/data_platform/test_legacy_feature_snapshot_silver.py

uv run ruff check src/nse_quant/persistence/duckdb_store.py src/nse_quant/features/feature_store.py tests/features/test_feature_store.py tests/data_platform/test_legacy_feature_snapshot_silver.py

uv run mypy src/nse_quant/persistence/duckdb_store.py src/nse_quant/features/feature_store.py

git diff --check
```

The assistant has not executed these commands. Implementation status is
committed; test, lint, type-check and full-suite acceptance remain pending
operator output. No strategy gate, regime classification, Silver publication,
decision eligibility or trading authority was changed.


## 2026-11-28 — S1 consumer-boundary corrections

Implemented the S1 follow-up corrections on `feat/medallion-feature-store`.

### Eligibility and risk boundaries

- The active institutional-regime plugin now emits explicit top-level `thresholds_provisional: true` and `decision_eligibility_asserted: false` metadata for both available and unavailable results, reflecting the observation-only v5 price-action thresholds. Institutional eligibility requires all of the following on the same evidence payload: `available is True`, `complete is True`, an exact registry-v2 label, `thresholds_provisional is False`, and `decision_eligibility_asserted is False`. Missing approval metadata is not interpreted as approval.
- The decision audit retains the individual readiness fields and a separate `regime_label_eligible` result. An exact canonical string alone is not sufficient.
- Static configured risk fallback now independently checks the strategy profile's configured allowlist and blocklist before applying any configured limits. A canonical-but-disallowed label receives zero limits and a rejection reason.
- The lower-level risk context also requires explicit false values for provisional thresholds and decision-eligibility assertion; absent fields fail closed.

### Historical policy-training outcomes

- Removed the legacy `market_regimes` join from `load_trade_outcomes`. The loader now joins the exact `institutional_regime` decision-evidence row by the stable `evidence_id` pinned in the persisted decision audit, and independently requires the evidence timestamp not to exceed the decision timestamp. It does not select a later observation or borrow the previous available regime.
- Each outcome retains the evidence ID, evidence timestamp and a bounded evidence-status code. Training accepts only complete, available, canonical decision-time evidence with explicit non-provisional and non-asserted metadata. Missing, future-only, legacy, incomplete or provisional evidence is not relabelled; policy summarization reports the evidence-status counts and rejects the training set.
- A configured-profile fallback in the policy evaluation report is no longer marked `actionable`. This is distinct from a READY learned policy and must not be presented as learned-policy acceptance.

### Export and dashboard consumers

- Active policy export independently validates `regime_vocabulary == canonical_v1`, exact canonical allowed-regime labels, and canonical risk-limit keys constrained to the allowlist. Invalid or unversioned policies export as non-actionable with empty operational allowlists/limits.
- Export payloads now carry `regime_vocabulary` and `regime_registry_version`.
- Dashboard market features no longer read the removed `features.regime` field. The feature table displays institutional eligibility regime, legacy daily trend/vol context, and intraday shape as three separately named fields. Metric cards show intraday shape only. The eligibility panel also displays classifier availability, completeness, canonical/eligible status, provisional-threshold state and missing components.

### Persistence contract

- The active decision loop continues to persist plugin evidence through the existing `decision_evidence` writer. Institutional-regime rows now use first-write semantics while other plugin rows retain their existing upsert behavior. The writer returns the stable evidence-row ID; the decision audit stores that exact pin together with classifier/registry versions, availability/completeness, `as_of`, missing components and explicit non-assertion state. The trade-outcome loader joins only the pinned row and independently requires its timestamp not to exceed the decision timestamp.
- `institutional_regime_persistence.persist_regime_evidence` remains a separate first-write helper and is not silently introduced as a second active decision-loop writer. Its `canonical_v1` tag denotes exact label vocabulary only; it is not classifier calibration approval or decision eligibility.
- No new evidence table, legacy backfill, vocabulary translation, classifier cutover, threshold promotion or trading authority was introduced.

### Regression coverage added/updated

- Strict classifier readiness and risk-fallback allowlist tests.
- Point-in-time outcome sourcing tests, including future-only evidence and legacy daily context that must not be used as fallback.
- Export rejection tests for legacy vocabulary and noncanonical risk-limit keys.
- Dashboard tests for the three distinct regime/context concepts.
- Existing synthetic policy-selection fixtures now explicitly identify their canonical evidence status.

### QA status and operator commands

These changes are committed remotely, but this environment has not executed the repository's Python test suite, Ruff, mypy or Windows operator checks. S1 consumer QA therefore remains pending until the commands below pass on the project checkout:

```powershell
uv run pytest -q tests/research/test_s1_regime_consumer_boundaries.py tests/research/test_trade_outcomes_canonical_evidence.py tests/research/test_regime_policy.py tests/research/test_regime_policy_evaluation.py tests/research/test_trade_outcomes.py tests/research/test_active_policy_export.py tests/research/evidence_plugins/test_institutional_regime_plugin.py tests/research/evidence/test_multi_timeframe_evidence.py tests/ui/test_dashboard_regime_vocabulary.py

uv run ruff check src/nse_quant/strategy/canonical_risk_context.py src/nse_quant/strategy/decision_loop.py src/nse_quant/persistence/duckdb_store.py src/nse_quant/research/evidence_plugins/institutional_regime.py src/nse_quant/research/trade_outcomes.py src/nse_quant/research/regime_policy.py src/nse_quant/research/regime_policy_evaluation.py scripts/export_active_policy.py src/nse_quant/ui/dash_app.py tests/research/test_s1_regime_consumer_boundaries.py tests/research/test_trade_outcomes_canonical_evidence.py tests/research/test_regime_policy.py tests/research/test_regime_policy_evaluation.py tests/research/test_active_policy_export.py tests/research/evidence_plugins/test_institutional_regime_plugin.py tests/research/evidence/test_multi_timeframe_evidence.py tests/ui/test_dashboard_regime_vocabulary.py

uv run mypy src/nse_quant/strategy/canonical_risk_context.py src/nse_quant/strategy/decision_loop.py src/nse_quant/persistence/duckdb_store.py src/nse_quant/research/evidence_plugins/institutional_regime.py src/nse_quant/research/trade_outcomes.py src/nse_quant/research/regime_policy.py src/nse_quant/research/regime_policy_evaluation.py scripts/export_active_policy.py src/nse_quant/ui/dash_app.py

git diff --check
```

Passing these implementation tests will not by itself make the v5 classifier decision-eligible. Its provisional thresholds and the existing source-coverage/calibration gate remain unchanged.


## 2026-11-28 — Institutional regime evidence-bundle promotion

The platform owner reported that the v5 institutional-regime pipeline QA and tests
passed. This section records the next implementation tranche separately; it does
not upgrade calibration, eligibility, or paper/live authority.

### Existing operational evidence path

Repository inspection confirmed that the decision loop already:

- Runs the registered `institutional_regime` evidence plugin.
- Persists the complete plugin payload in `decision_evidence`.
- Applies first-write-only behavior to the institutional-regime plugin row.
- Retains the exact returned evidence ID in `_decision_evidence_pins`.
- Includes that exact evidence pin in the decision-audit regime section.

No duplicate operational evidence table or second writer is introduced.

### Research evidence assembly

Added:

- `src/nse_quant/research/institutional_regime_evidence.py`: read-only source-row
  validation, exact-pin collection, point-in-time checks, coverage/state summaries,
  provenance manifest, deterministic content hash and research review packet.
- `scripts/build_institutional_regime_evidence_bundle.py`: offline read-only
  builder for a requested symbol and half-open UTC time window.
- `tests/research/test_institutional_regime_evidence.py`: source-window,
  deterministic bundle, incomplete-observation, governance-boundary, duplicate-pin,
  point-in-time and artifact-write coverage.
- `docs/INSTITUTIONAL_REGIME_EVIDENCE_BUNDLE.md`: operating and governance contract.

The JSON bundle contains the exact source evidence IDs and original payloads, plus
classifier/source-vocabulary provenance, component coverage, canonical-label
frequencies, missing-component counts, a deterministic bundle ID and SHA-256.
A Markdown review report is emitted alongside it.

The builder must run after the decisions-database writer stops or against an
immutable copy/export. It does not write to the operational DuckDB database.

### Promotion boundary

This is promotion from per-cycle decision evidence into a content-addressed
**research review candidate** only:

- Review status remains `PENDING_HUMAN_REVIEW`.
- Gold publication remains `CANDIDATE_NOT_PUBLISHED`.
- Thresholds remain provisional.
- v4 IV/term/skew semantics remain uncalibrated.
- Decision eligibility, paper-trading approval and live-trading approval remain
  explicitly false.
- No strategy allowlist, risk policy, plugin mode or execution behavior changes.

### Validation status

Implementation is committed as a code change, but the new evidence-bundle tests,
Ruff, mypy and read-only CLI integration have not yet been run in the operator's
checkout. The owner-reported QA pass applies to the preceding v5 classifier and
composite-evidence tranche, not this new bundle workflow.

See `docs/INSTITUTIONAL_REGIME_EVIDENCE_BUNDLE.md` for the invocation and focused
acceptance commands.


### Persistence path correction — 2026-11-28

Repository inspection found that the operational decision loop constructs
`DuckDBStore()`, whose path is resolved from `get_settings().storage.db_path`.
The current `config/settings.yaml` value is `data/nse_quant.duckdb`.

The `decision_evidence` table is created by
`src/nse_quant/persistence/duckdb_store.py` in that same platform database.
Its schema includes `evidence_id`, `run_id`, `ts`, `symbol`, `plugin`,
`available` and `payload_json`. `write_decision_evidence` persists the
institutional-regime payload there and returns the stable evidence-row ID.

The previous example path `data/operational/decisions.duckdb` was incorrect:
no such database path is configured by the current settings. The evidence-bundle
CLI now resolves `storage.db_path` by default, accepts `--config` for a
different settings YAML, and retains `--db-path` as an explicit override.
The database is opened read-only by the bundle builder.


## 2026-11-28 — S6 and evidence-bundle QA reconciliation

This entry separates the completed implementation checks from the still-open
operational and calibration acceptance gates.

### Evidence-bundle implementation QA — owner-reported pass

The owner confirmed the following focused checks passed:

- `tests/research/evidence_plugins/`
- `tests/research/test_institutional_regime_evidence.py`
- Ruff for the institutional-regime evidence module, bundle builder and focused tests.
- Mypy for the evidence module and bundle builder.

This is focused QA only. It is not a claim that the full repository test suite
passed, and it does not constitute a successful read-only CLI integration run.

### Evidence-bundle CLI safety and operational acceptance — pending

Before invoking the builder against any operational database or immutable copy,
add and test an output-path collision guard. The JSON and Markdown output paths
must be rejected if either resolves to the input DuckDB database path (including
path aliases where they can be resolved safely). This prevents an artifact write
from replacing the database.

The builder must continue to read the configured existing
`storage.db_path` (currently `data/nse_quant.duckdb`) in read-only mode.
Run it only after the paper-loop writer has stopped, or against an immutable
copy/export. No separate decisions database, second operational writer, or
historical evidence backfill is authorized.

The following remain pending:

- Output-path collision guard and regression tests.
- Read-only CLI integration against a quiescent database or immutable copy.
- Reconciliation of exact evidence IDs in the generated bundle with the IDs
  pinned in the corresponding decision audits.
- Reproducibility check of the bundle ID and SHA-256 from the same source window.

### S6 walk-forward calibration — implementation present; calibration acceptance pending

The S6 diagnostic report engine and its input/fold contract are implemented as
described in `docs/INSTITUTIONAL_REGIME_CALIBRATION.md`. The evidence-bundle QA
reported above does not verify the S6 calibration runner or its report.

No source-pinned production NIFTY calibration report has been reported as
generated and reviewed. Therefore:

- S6 remains diagnostic-only and is not accepted as a completed calibration.
- The provisional thresholds remain unchanged and unpromoted.
- HAR-RV forecast-error diagnostics do not authorize a VRP margin.
- No classifier configuration, decision eligibility, paper approval, risk limit
  or execution permission is changed.

S6 acceptance still requires its own focused tests, Ruff and mypy checks, followed
by execution on a governed, source-pinned, point-in-time NIFTY export and human
review of the resulting Markdown/JSON report.

### Next operational milestone

On the next NSE trading session, validate fresh paper-loop evidence produced by
the updated institutional-regime plugin. Confirm all four canonical components,
the composite label, the research-only/non-eligibility governance flags and the
exact persisted evidence ID. Reconcile that ID against the decision-audit pin.
Do not rewrite or backfill older evidence rows.

These pending checks do not change the current research-only boundary:
`thresholds_provisional=true`, `research_only=true`,
`eligibility_approved=false`, and
`decision_eligibility_asserted=false`.

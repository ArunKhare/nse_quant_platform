# Workstream C — Strategy Runtime and Iron Condor Validation

## Scope and authority

At this baseline, `iron_condor_monitor` is the only enabled strategy profile and the
only strategy type registered in the runtime profile factory. The 108-regime mapping
is a research candidate map, not a registry of executable strategies. Candidate
alternatives that lack an implemented structure builder and independent risk path
remain non-executable.

The canonical references are:

- `docs/INFO/108-regime-strategy-playbook.md`
- `docs/INFO/institutional_options_strategy_master_manual.pdf`

A regime label is not an entry signal. Iron Condor is eligible only in H06, H12, H18,
H24, H30 and H36, and still requires IV to exceed forecast realized variance and
independent tail-risk, margin, liquidity and execution-cost evidence.

## Implemented in this branch

- Iron Condor construction now enforces the configured 25–40 calendar-DTE window.
- Short call/put legs are selected by absolute delta in the 10–15Δ band; protective
  call/put wings are selected in the 5–10Δ band.
- All four contracts must belong to the selected underlying and expiry, and their
  strikes must form the defined-risk put-spread/short-call/long-call geometry.
  Minimum net credit is measured per underlying unit, while proposal P&L and payoff
  bounds are calculated in total contract currency.
- Unequal wing widths are rejected unless passing expected-shortfall evidence
  justifies asymmetry and identifies the tail side that receives the wider wing.
- Liquidity validation now checks only the four selected contracts and rejects
  missing/invalid bid-ask, low OI, low volume and excessive bid-ask spread.
- The payoff calculator independently validates four distinct legs, common
  underlying/expiry/lot sizing, premium arithmetic, max profit, max loss and
  breakevens. The active regime-risk path applies the configured per-trade max-loss
  cap.
- The risk evidence contract requires Monte Carlo expected shortfall, probability
  of loss, drawdown, the complete manual scenario set, broker/exchange margin and
  execution-cost evidence. The contract validates supplied evidence; it does not
  synthesize or infer it.
- The 50% initial-credit profit target and 2.0–2.5× initial-credit stop remain
  configurable (default 2.0×). The time stop now uses remaining DTE and triggers
  at 21 DTE, rather than after 21 elapsed holding days.
- Position monitoring consumes current option deltas when available and emits a
  paper-management directive when a short leg exceeds 30Δ. It does not automatically
  adjust or add risk.

## Implementation status

| Requirement | Status | Current evidence |
|---|---|---|
| 108-regime candidate map | Implemented | All 108 labels have ordered candidate lists; only six list Iron Condor. |
| Iron Condor DTE/delta construction | Implemented | 25–40 DTE, 10–15Δ shorts, 5–10Δ wings; asymmetric wings require matching tail evidence. |
| Four-leg payoff and max-loss calculation | Implemented | Independent geometry, premium arithmetic, max profit/loss and breakeven checks. |
| Entry risk controls | Implemented at code level | Strategy allowlist, context match, portfolio state, global/regime caps, max loss and risk evidence. |
| Liquidity gate | Implemented at code level | Selected-leg bid/ask, OI, volume and spread fail closed. |
| Profit/stop/time exits | Implemented at code level | 50% credit target, configured 2.0–2.5× credit stop, 21-DTE time stop. |
| Short-leg delta defence | Partial | 30Δ breach is persisted as a paper management directive; no automated wing adjustment. |
| Monte Carlo ES, margin, costs and scenario producer | Not implemented | Evidence contract exists; no connected producer, so active entry risk gate fails closed. |
| Medallion decision eligibility | Blocked | Adapter does not assert decision eligibility/execution readiness; context-only mode blocks new entries. |
| Paper/replay acceptance | Not verified | No local QA or controlled paper session was run for this branch. |
| Other 15 candidate families | Not implemented | Research candidates only; no strategy profiles or execution adapters. |

## Fail-closed gaps — not promotion-ready

1. **No Monte Carlo expected-shortfall producer is connected to the strategy
   feature/evidence path.** The runtime emits an explicit unavailable evidence
   record. Symmetric candidate proposals may be generated for research, but the
   active regime-risk path rejects paper entry without a versioned, point-in-time
   Monte Carlo result covering base, bull/bear shock, volatility crush/expansion,
   gap up/down, whipsaw, curve inversion/normalization, skew migration, liquidity
   collapse, expiry pin, assignment/settlement and correlation shock. The evidence
   must also contain projected portfolio delta, gamma, theta, vega, vanna and volga. Asymmetric wing
   construction itself fails closed without matching tail evidence.
2. **No broker/exchange SPAN and stressed-margin source is connected.** The payoff
   calculator reports a defined-risk maximum-loss capital proxy only; it is not a
   broker margin quote and cannot satisfy the margin evidence contract.
3. **Delta defence is advisory only.** Current deltas are surfaced, but the
   close-tested-wing / adjust-untested-spread action is not automatically executed
   or represented as a multi-leg paper adjustment lifecycle.
4. Full option repricing, portfolio Greeks, jump/skew/term-surface shock repricing,
   assignment/settlement controls, realistic taxes/fees/market-impact modelling,
   walk-forward/OOS promotion and Monte Carlo drawdown evidence remain incomplete.
5. The Medallion decision-context adapter still does not assert decision eligibility
   or execution readiness; context-only live operation continues to block new
   entries. The Medallion expansion setting `multi_leg_strategies_enabled` remains
   false. No legacy analytics path or live order authority is enabled by this work.

## Acceptance and QA

Focused tests have been added for DTE/delta selection, payoff geometry, maximum-loss
limits, expected-shortfall evidence validation, strict liquidity checks, 21-DTE exit
semantics and the 30Δ management directive.

The branch has not been executed in the user's local environment. Before merge, run:

```powershell
uv run ruff check src/nse_quant/core/settings.py src/nse_quant/strategy src/nse_quant/risk tests/conftest.py tests/strategy tests/core/test_configuration.py
uv run mypy src/nse_quant/core/settings.py src/nse_quant/strategy/iron_condor.py src/nse_quant/strategy/iron_condor_evidence.py src/nse_quant/strategy/iron_condor_payoff.py src/nse_quant/strategy/gates.py src/nse_quant/strategy/exit_engine.py src/nse_quant/strategy/decision_loop.py src/nse_quant/risk/risk_engine.py
uv run pytest -q tests/strategy tests/core/test_configuration.py
```

Workstream C must remain paper-only. No live execution, running owner, Kite stream,
or operational database was changed by this branch.

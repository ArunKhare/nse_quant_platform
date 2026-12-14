# Regime strategy candidate settings

The research.regime_strategy_candidates mapping in config/settings.yaml covers all
108 canonical regimes. Each value is an ordered, non-empty list of strategy candidates;
the first entry is the playbook's primary candidate and later entries are conditional
alternatives drawn from the manual's regime quick-reference guidance.

The mapping is research metadata only. It does not instantiate strategies, authorize
entries, or add strategy IDs to safety.allowed_strategies. At the supplied baseline,
only iron_condor_monitor has a registered executable strategy profile. Other candidate
families remain unimplemented pending their own construction, payoff/Greek engines,
risk controls, evidence gates, tests, and paper validation.

Iron Condor is only a candidate in H06, H12, H18, H24, H30 and H36. It additionally
requires positive IV-versus-forecast-RV value, complete expected-shortfall evidence,
liquidity and defined-risk checks. The strategy must not enter solely because a regime
label matches. Live execution remains prohibited.

Source: docs/INFO/108-regime-strategy-playbook.md and
docs/INFO/institutional_options_strategy_master_manual.pdf (sections 1–10).

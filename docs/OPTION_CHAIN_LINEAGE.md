# Option-chain lineage

## Canonical Gold source

The current option-chain feature Gold producer is
`nse_quant.data_platform.option_stream_gold`. It derives
`gold.option_chain_feature_sets` from the governed
`silver.option_stream_revisions` and
`silver.option_stream_observations` datasets. Its feature context preserves
the source Silver revision and context digest together with the Bronze
snapshot, capture-event, envelope, recording-fingerprint and source-label
pins.

The point-in-time decision-context reader consumes those Gold feature
revisions. Therefore, its source-label namespace is
`kite_live_option_stream:`. A `kite_live_option_chain:` label belongs to the
separate native option-chain snapshot capture/normalization path and is not
interchangeable with the option-stream Silver lineage.

## Validation boundary

Decision-context validation continues to require:

- the expected option-chain feature version and canonical JSON payload;
- a pinned Silver revision and Silver context digest;
- a verified Silver audit marker;
- complete, non-empty Bronze lineage pins;
- a 64-character recording fingerprint;
- a `kite_live_option_stream:` source label;
- immutable Gold feature-set, observation and attempt records;
- the exact Gold build identity, audit command, scope and configuration hash;
- point-in-time event and publication clocks; and
- `decision_eligibility_asserted = false`.

A native option-chain source label must not be accepted as a substitute merely
because it describes option-chain data. If the native snapshot path becomes
the canonical producer for option-chain Gold in a future migration, that
migration must explicitly change the Gold producer, decision-context lineage
verification and regression fixtures together. Do not rewrite historical
source labels or lineage hashes to make the two paths appear equivalent.

## Safety

This lineage is an analytical/evidence input only. It does not publish a
trading decision, assert decision eligibility, or authorize live order
execution.

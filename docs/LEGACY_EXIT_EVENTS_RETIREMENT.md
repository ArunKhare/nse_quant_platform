# Legacy exit-event archive retirement

The standalone legacy exit-event Bronze/Silver preservation pipeline has been
retired. Its codec, Bronze adapter, Silver materializer, and dedicated tests
had no consumers in the current Medallion decision architecture; they
duplicated a migration path that was not part of the active source-to-context
lineage.

## Scope boundary

This retirement removes only the unused archive adapters and their tests.
It does **not** delete or rewrite the legacy `main.exit_events` table, the
legacy repository writer, or existing operational records. The legacy
decision loop still writes evaluations through `PositionRepository`; that
writer and its source table remain transitional until their own migration,
parity, and rollback acceptance are explicitly completed.

Legacy selected reasons and triggered-reason payloads are not native exit
truth, decision eligibility evidence, or execution authority. No legacy
exit-event rows are promoted into Medallion analytics by this change.

Any future migration of this source must be separately scoped, source-pinned,
reconciled against the actual retained store, and accepted with rollback
evidence before the legacy writer or table is removed.

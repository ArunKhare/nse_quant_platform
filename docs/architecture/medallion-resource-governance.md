# Medallion resource governance

## Approved workstation budget

The configured DuckDB budget is 16 GB in aggregate:

| Workload | Aggregate budget | Connection allocation |
|---|---:|---|
| Historical | 12 GB | 10 GB target + 2 GB source |
| Live | 4 GB | 2 GB market-data store + 2 GB Medallion owner store |

The historical source and target connections run in the same migration process. Their individual DuckDB limits therefore sum to the historical aggregate instead of each receiving the full 12 GB. The live Kite market-data store and Medallion owner store likewise have separate 2 GB ceilings that sum to the 4 GB live aggregate.

## Configuration

All limits are declared under `medallion.resources` in `config/settings.yaml`. The typed settings model rejects malformed memory quantities, a historical source allocation that consumes the entire historical budget, and combined historical/live allocations above the configured machine budget.

Environment overrides use the existing nested settings convention, for example:

- `MEDALLION__RESOURCES__HISTORICAL__MEMORY_LIMIT=12GB`
- `MEDALLION__RESOURCES__HISTORICAL__SOURCE_MEMORY_LIMIT=2GB`
- `MEDALLION__RESOURCES__LIVE__MEMORY_LIMIT=4GB`

## Workload selection

The continuous Medallion store owner uses the 2 GB live Medallion allocation. The Kite market-data store uses the separate 2 GB live market-data allocation. The provider-only historical option-stream migration explicitly selects the historical profile. The target DuckDB connection receives the 10 GB historical target allocation; its source read-only connection receives the 2 GB historical source allocation.

The existing exclusive Medallion owner lock remains authoritative for writes. This change does not introduce concurrent writers or bypass that lock.

## Operational limits

DuckDB `memory_limit` controls DuckDB-managed memory, not total Python process RSS. Python objects, provider buffers, extension allocations, OS memory, VS Code, Docker, and other applications consume additional memory. The 16 GB figure is an aggregate configured DuckDB ceiling, not a promise that 16 GB is currently free or a hard cap on total process memory. The per-store ceilings are static limits; they do not dynamically transfer unused memory between workloads or reserve physical RAM at the operating-system level.

Validate simultaneous workload RSS and Windows available memory before increasing these limits further. Do not treat this configuration as live-order authorization; live order execution remains disabled.

Set-Location C:\Projects\nse_quant_platform
$plan = Get-Content ".\data\medallion\lifecycle_plans\bronze_lifecycle_plan_20270101T172723Z.json" | ConvertFrom-Json

# 1. Unlink the single verified-archived session first
$unlinkIds = @($plan.sessions | Where-Object { $_.action -eq "READY_TO_UNLINK_SEGMENTS" } | ForEach-Object { $_.session_id })
foreach ($sid in $unlinkIds) {
    uv run python scripts\offloads\offload_bronze_parquet.py `
        --db-path data\medallion\medallion.duckdb `
        --journals-dir data\medallion\bronze\journals `
        --parquet-root data\medallion\bronze_parquet `
        --session-id $sid `
        --create-union-view `
        --archive-journals `
        --delete-archived-segments
}

# 2. Offload-only (no --prune, no --delete-archived-segments) for Silver-populated sessions
$tierA = @($plan.sessions | Where-Object {
    $_.action -eq "READY_TO_OFFLOAD" -and $_.silver_rows -gt 0
} | ForEach-Object { $_.session_id })

foreach ($sid in $tierA) {
    uv run python scripts\offloads\offload_bronze_parquet.py `
        --db-path data\medallion\medallion.duckdb `
        --journals-dir data\medallion\bronze\journals `
        --parquet-root data\medallion\bronze_parquet `
        --session-id $sid
}
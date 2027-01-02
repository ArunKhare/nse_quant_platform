# Compatibility launcher: no historical plan replay and no implicit deletion.
$ErrorActionPreference = 'Stop'
Push-Location (Resolve-Path (Join-Path $PSScriptRoot '..\..'))
try {
    uv run python scripts/offloads/run_bronze_lifecycle.py @args
    if ($LASTEXITCODE -ne 0) { throw "Bronze lifecycle failed: $LASTEXITCODE" }
} finally {
    Pop-Location
}

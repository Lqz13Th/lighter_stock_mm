[CmdletBinding()]
param(
    [string]$Instrument = '@181',
    [switch]$Private
)

$ErrorActionPreference = 'Stop'

Write-Host "Checking formatting"
cargo fmt --all -- --check
if ($LASTEXITCODE -ne 0) { throw 'cargo fmt check failed' }

Write-Host "Running deterministic and compile tests"
cargo test --all-targets --locked
if ($LASTEXITCODE -ne 0) { throw 'cargo test failed' }

Write-Host "Running three-spread REST, pair-accounting, and WebSocket smoke test for $Instrument"
if ($Private) {
    foreach ($name in @('LIGHTER_ACCOUNT_INDEX', 'LIGHTER_API_KEY_INDEX', 'LIGHTER_API_PRIVATE_KEY')) {
        if ([string]::IsNullOrWhiteSpace([Environment]::GetEnvironmentVariable($name))) {
            throw "$name must be set when -Private is used"
        }
    }
    $env:LIGHTER_SMOKE_PRIVATE = '1'
    Write-Host 'Private Lighter streams enabled; no orders will be submitted.'
}
cargo run --example lighter_three_spread_smoke --locked -- $Instrument
if ($LASTEXITCODE -ne 0) { throw 'three-spread smoke test failed' }

Write-Host 'Smoke test passed; no live orders were submitted.'

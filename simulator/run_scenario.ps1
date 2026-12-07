# Send one simulator scenario to Kafka (fleet.telemetry.raw).
# Usage: .\run_scenario.ps1 <scenario|tour> [seconds]
#   scenarios: normal speeding harsh_braking idle bad_data clean stress
#   tour:      clean -> speeding -> harsh_braking -> idle -> bad_data, one after another
# Env: VEHICLES (default 10), SPEEDUP (default 1; >1 pushes event time ahead of the clock)
param(
    [Parameter(Mandatory = $true)]
    [ValidateSet("normal", "speeding", "harsh_braking", "idle", "bad_data", "clean", "stress", "tour")]
    [string]$Scenario,
    [int]$Seconds = 300
)
$ErrorActionPreference = "Stop"
Set-Location $PSScriptRoot

$vehicles = if ($env:VEHICLES) { $env:VEHICLES } else { 10 }
$speedup  = if ($env:SPEEDUP)  { $env:SPEEDUP }  else { 1 }

function Run($name) {
    Write-Host "== $name for ${Seconds}s (vehicles=$vehicles, speedup=$speedup)"
    & .venv\Scripts\python simulator.py --kafka --scenario $name --vehicles $vehicles --speedup $speedup --duration $Seconds
    if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
}

if ($Scenario -eq "tour") {
    foreach ($s in "clean", "speeding", "harsh_braking", "idle", "bad_data") { Run $s }
} else {
    Run $Scenario
}

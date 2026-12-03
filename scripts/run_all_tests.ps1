<#
.SYNOPSIS
    Runs unit, integration, and performance tests for IL-09.
#>
[CmdletBinding()]
param(
    [switch]$UnitOnly,
    [switch]$DryRunPerf
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

$hasPytest = $null -ne (Get-Command pytest -ErrorAction SilentlyContinue)

Write-Host "=== 1. Running Unit & Structure Tests ===" -ForegroundColor Cyan
if ($hasPytest) {
    pytest tests/unit -v
} else {
    python -m unittest discover -s tests/unit -v
}

if ($UnitOnly) {
    Write-Host "Unit-only mode complete." -ForegroundColor Green
    exit 0
}

Write-Host "`n=== 2. Running Integration Tests (Live Stack) ===" -ForegroundColor Cyan
if ($hasPytest) {
    pytest tests/integration -v
} else {
    python -m unittest discover -s tests/integration -v
}

Write-Host "`n=== 3. Running Performance Benchmark ===" -ForegroundColor Cyan
if ($DryRunPerf) {
    python tests/performance/benchmark_pipeline.py --dry-run
} else {
    python tests/performance/benchmark_pipeline.py --rates 20,100,500 --duration 3
}

Write-Host "`nAll requested test suites completed!" -ForegroundColor Green

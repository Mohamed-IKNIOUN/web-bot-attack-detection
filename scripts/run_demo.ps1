<#
.SYNOPSIS
    Automated live demo launcher for IL-09 Web Bot & Attack Detection.
#>
[CmdletBinding()]
param(
    [switch]$SkipBrowser,
    [switch]$StopFirst
)

$ErrorActionPreference = "Stop"
$RepoRoot = Split-Path -Parent $PSScriptRoot
Set-Location $RepoRoot

Write-Host "=== IL-09 Security Pipeline Demo Launcher ===" -ForegroundColor Cyan

if (-not (Test-Path ".env")) {
    Copy-Item ".env.example" ".env"
    Write-Host "Created .env from .env.example" -ForegroundColor Yellow
}

if ($StopFirst) {
    Write-Host "Stopping existing containers..." -ForegroundColor Yellow
    docker compose --profile simulator down
}

Write-Host "Building and starting core stack (Kafka, MinIO, Postgres, Spark, Airflow, Grafana)..." -ForegroundColor Cyan
docker compose up -d --build

Write-Host "Waiting for core services to become healthy..." -ForegroundColor Cyan
$endpoints = @(
    @{ Name = "MinIO"; Url = "http://localhost:9000/minio/health/live" },
    @{ Name = "Spark Master"; Url = "http://localhost:8082/" },
    @{ Name = "Airflow"; Url = "http://localhost:8085/health" },
    @{ Name = "Grafana"; Url = "http://localhost:3000/api/health" }
)

foreach ($ep in $endpoints) {
    $ready = $false
    for ($i = 0; $i -lt 30; $i++) {
        try {
            $resp = Invoke-WebRequest -Uri $ep.Url -UseBasicParsing -TimeoutSec 3
            if ($resp.StatusCode -eq 200) {
                $ready = $true
                break
            }
        } catch {
            Start-Sleep -Seconds 3
        }
    }
    if ($ready) {
        Write-Host "  [OK] $($ep.Name) is healthy ($($ep.Url))" -ForegroundColor Green
    } else {
        Write-Warning "  [WARN] $($ep.Name) did not respond with HTTP 200 in time ($($ep.Url))"
    }
}

Write-Host "Starting traffic & attack simulator (profile: simulator)..." -ForegroundColor Cyan
docker compose --profile simulator up -d --build producer

if (-not $SkipBrowser) {
    Write-Host "Opening dashboards in default browser..." -ForegroundColor Cyan
    Start-Process "http://localhost:3000"   # Grafana
    Start-Process "http://localhost:8085"   # Airflow
    Start-Process "http://localhost:8082"   # Spark Master
    Start-Process "http://localhost:9001"   # MinIO Console
}

Write-Host "Demo stack is running! See DEMO_GUIDE.md for walkthrough & credentials." -ForegroundColor Green

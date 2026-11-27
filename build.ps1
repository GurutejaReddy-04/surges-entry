# SurgesEntry — Build all 3 microservice Docker images
param(
    [string]$Tag = "v1.0.0"
)

$ErrorActionPreference = "Stop"

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ScriptDir

$images = @(
    @{ Name = "ingestion"; Path = "services/ingestion/Dockerfile"; Tag = "surges-entry/ingestion:$Tag" },
    @{ Name = "processing"; Path = "services/processing/Dockerfile"; Tag = "surges-entry/processing:$Tag" },
    @{ Name = "notification"; Path = "services/notification/Dockerfile"; Tag = "surges-entry/notification:$Tag" }
)

foreach ($img in $images) {
    Write-Host "Building $($img.Name) Service image ($($img.Tag))..." -ForegroundColor Cyan
    docker build -t $img.Tag -f $img.Path .
    if ($LASTEXITCODE -ne 0) {
        throw "Failed to build $($img.Name) image ($($img.Tag))."
    }
}

Write-Host "`nAll SurgesEntry images built successfully!" -ForegroundColor Green
docker images | Select-String "surges-entry"

# Deploy SurgesEntry to Kubernetes
param(
    [string]$Tag = "v1.0.0"
)

$ErrorActionPreference = "Stop"

function Invoke-Checked {
    param([Parameter(Mandatory)][scriptblock]$Command, [Parameter(Mandatory)][string]$ErrorMessage)
    & $Command
    if ($LASTEXITCODE -ne 0) {
        throw "$ErrorMessage (exit code $LASTEXITCODE)"
    }
}

$ScriptDir = Split-Path -Parent $MyInvocation.MyCommand.Path
Set-Location $ScriptDir

function Test-K8sSecretExists {
    param([string]$Name)
    $prevPref = $ErrorActionPreference
    $ErrorActionPreference = "Continue"
    try {
        kubectl -n surges-entry get secret $Name 2>$null | Out-Null
        return ($LASTEXITCODE -eq 0)
    } finally {
        $ErrorActionPreference = $prevPref
    }
}

Write-Host "=== SurgesEntry: Kubernetes Deployment ===" -ForegroundColor Cyan

# 1. Verify cluster connectivity
if (-not (Get-Command kubectl -ErrorAction SilentlyContinue)) {
    Write-Error "kubectl is not found on PATH."
    exit 1
}

Write-Host "Checking Kubernetes cluster connection..." -ForegroundColor Yellow
$clusterInfo = kubectl cluster-info 2>&1
if ($LASTEXITCODE -ne 0) {
    Write-Error "Cannot connect to a running Kubernetes cluster. Please enable Kubernetes in Docker Desktop or run 'minikube start'."
    exit 1
}
Write-Host "Cluster connection verified!" -ForegroundColor Green

# 2. If running Minikube, load local images into Minikube's Docker daemon
$currentContext = (kubectl config current-context).Trim()
Write-Host "Current Kubernetes context: $currentContext" -ForegroundColor Yellow

if ($currentContext -match "minikube") {
    Write-Host "Loading images into Minikube ($Tag)..." -ForegroundColor Yellow
    Invoke-Checked { minikube image load "surges-entry/ingestion:$Tag" } "Failed loading ingestion image into Minikube"
    Invoke-Checked { minikube image load "surges-entry/processing:$Tag" } "Failed loading processing image into Minikube"
    Invoke-Checked { minikube image load "surges-entry/notification:$Tag" } "Failed loading notification image into Minikube"
    Write-Host "Images loaded into Minikube!" -ForegroundColor Green
}

# 3. Apply manifests
Write-Host "`nApplying Kubernetes manifests..." -ForegroundColor Cyan
Invoke-Checked { kubectl apply -f namespace.yaml } "Failed applying namespace.yaml"

if (Test-Path "secret.yaml") {
    Write-Host "Applying secret from secret.yaml..." -ForegroundColor Cyan
    Invoke-Checked { kubectl apply -f secret.yaml } "Failed applying secret.yaml"
} else {
    if (Test-K8sSecretExists "platform-secrets") {
        Write-Host "Reusing existing 'platform-secrets' Secret in namespace 'surges-entry'." -ForegroundColor Green
    } else {
        Write-Error "Secret 'platform-secrets' not found in namespace 'surges-entry' and 'k8s/secret.yaml' does not exist.`nTo configure:`n  1. Copy k8s/secret.example.yaml to k8s/secret.yaml and supply your credentials, OR`n  2. Provision externally: kubectl -n surges-entry create secret generic platform-secrets --from-literal=POSTGRES_DSN=`"...`" --from-literal=INTERNAL_AUTH_TOKEN=`"...`""
        exit 1
    }
}

if (Test-K8sSecretExists "platform-tls") {
    Write-Host "Reusing existing 'platform-tls' Secret in namespace 'surges-entry'." -ForegroundColor Green
} else {
    if (-not (Get-Command go -ErrorAction SilentlyContinue)) {
        Write-Error "Secret 'platform-tls' not found in namespace 'surges-entry' and 'go' is not on PATH to generate local dev mTLS certificates."
        exit 1
    }
    Write-Host "Generating local dev mTLS certificates and creating 'platform-tls' Secret..." -ForegroundColor Cyan
    $tlsDir = Join-Path ([System.IO.Path]::GetTempPath()) ("surges-entry-tls-" + [System.Guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory -Path $tlsDir -Force | Out-Null
    try {
        Push-Location (Join-Path $ScriptDir "..\pkg\platform")
        try {
            go run ./cmd/gencerts -out-dir $tlsDir
            if ($LASTEXITCODE -ne 0) {
                throw "Failed to generate mTLS certificates via gencerts."
            }
        } finally {
            Pop-Location
        }
        kubectl -n surges-entry create secret generic platform-tls `
            --from-file="ca.crt=$(Join-Path $tlsDir 'ca.crt')" `
            --from-file="tls.crt=$(Join-Path $tlsDir 'tls.crt')" `
            --from-file="tls.key=$(Join-Path $tlsDir 'tls.key')"
        if ($LASTEXITCODE -ne 0) {
            throw "Failed to create 'platform-tls' Secret."
        }
    } finally {
        if (Test-Path $tlsDir) {
            Remove-Item -Path $tlsDir -Recurse -Force -ErrorAction SilentlyContinue
        }
    }
}

foreach ($manifest in @(
    "configmap.yaml",
    "deployment-notification.yaml", "service-notification.yaml", "pdb-notification.yaml",
    "deployment-processing.yaml", "service-processing.yaml", "pdb-processing.yaml",
    "deployment-ingestion.yaml", "service-ingestion.yaml", "pdb-ingestion.yaml"
)) {
    Invoke-Checked { kubectl apply -f $manifest } "Failed applying $manifest"
}

if ($Tag -ne "v1.0.0") {
    Invoke-Checked { kubectl -n surges-entry set image deployment/surges-entry-notification surges-entry-notification="surges-entry/notification:$Tag" } "Failed updating notification image tag"
    Invoke-Checked { kubectl -n surges-entry set image deployment/surges-entry-processing surges-entry-processing="surges-entry/processing:$Tag" } "Failed updating processing image tag"
    Invoke-Checked { kubectl -n surges-entry set image deployment/surges-entry-ingestion surges-entry-ingestion="surges-entry/ingestion:$Tag" } "Failed updating ingestion image tag"
}

# 4. Wait for rollouts
Write-Host "`nWaiting for pods to be Ready (timeout: 120s)..." -ForegroundColor Yellow
Invoke-Checked { kubectl -n surges-entry wait --for=condition=ready pod -l app=surges-entry-notification --timeout=120s } "Notification pods did not become Ready"
Invoke-Checked { kubectl -n surges-entry wait --for=condition=ready pod -l app=surges-entry-processing --timeout=120s } "Processing pods did not become Ready"
Invoke-Checked { kubectl -n surges-entry wait --for=condition=ready pod -l app=surges-entry-ingestion --timeout=120s } "Ingestion pods did not become Ready"

Write-Host "`n=== Deployment Status ===" -ForegroundColor Green
kubectl -n surges-entry get pods -o wide
Write-Host ""
kubectl -n surges-entry get svc -o wide

Write-Host "`nAll 3 microservices are deployed and healthy in Kubernetes!" -ForegroundColor Green

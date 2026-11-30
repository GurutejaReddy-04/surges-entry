# Security & Secret Management

> *SurgesEntry Distributed Event Processing Platform*

---

## 1. Secrets Architecture & Decoupling

SurgesEntry enforces strict separation between source code, deployment templates, and runtime credentials, with fail-closed startup validation across all microservices.

```text
       Developer / CI                     Production Kubernetes
             |                                      |
    +--------+--------+                    +--------+--------+
    v                 v                    v                 v
.env.example    secret.example.yaml   HashiCorp Vault   AWS Secrets Manager
 (Template)        (Template)              |                 |
    |                 |                    +--------+--------+
    v                 v                             v
  .env          k8s/secret.yaml        External Secrets Operator (ESO)
(Git-Ignored)    (Git-Ignored)                      |
                                                    v
                                       Ephemeral Kubernetes Secret
```

### 1.1 Local Development & Fail-Closed Configuration
1. **Templates Only in Source Control**:
   - [`.env.example`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/.env.example): Self-documenting template for local Docker Compose variables.
   - [`k8s/secret.example.yaml`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/k8s/secret.example.yaml): Placeholder definitions for `POSTGRES_DSN` (defaulting to `?sslmode=require`) and `INTERNAL_AUTH_TOKEN`.
2. **Ignored Operational Secrets**:
   - [`.gitignore`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/.gitignore) excludes `.env`, `.env.*` (except `!.env.example`), and `k8s/secret.yaml`.
3. **Fail-Closed Startup Enforcement**:
   - `docker-compose.yml` requires `POSTGRES_USER` and `POSTGRES_PASSWORD` via Compose variable checks (`:?`).
   - `docker-compose.local.yml` requires `POSTGRES_PASSWORD` and `INTERNAL_AUTH_TOKEN` (`:?`).
   - Processing Service exits immediately on startup if `POSTGRES_DSN` is unset.
   - All three services (`ingestion`, `processing`, `notification`) validate inter-service authentication and gRPC transport security on startup via `pkg/platform`.

---

## 2. Inter-Service gRPC Authentication & Transport Security (TLS 1.3 / mTLS)

Shared security primitives live in [`pkg/platform/auth.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/pkg/platform/auth.go), [`pkg/platform/tls.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/pkg/platform/tls.go), and [`pkg/platform/grpc.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/pkg/platform/grpc.go):

### 2.1 Fail-Closed Token Authentication
* `platform.LoadAuthConfigFromEnv()` requires `INTERNAL_AUTH_TOKEN` to be non-empty on startup unless `ALLOW_INSECURE_DEV_AUTH=true` is explicitly set.
* Outgoing gRPC clients (`Ingestion` -> `Processing`, `Processing` -> `Notification`) attach the token in `x-surges-internal-token` metadata via `platform.AuthUnaryClientInterceptor`.
* Server interceptors (`platform.AuthUnaryServerInterceptor` on `ProcessingService` and `NotificationService`) validate a single `x-surges-internal-token` header using constant-time comparison (`crypto/subtle.ConstantTimeCompare`), returning `codes.Unauthenticated` when missing, duplicated, or invalid while exempting `/grpc.health.v1.Health/` probes.
* `platform.RecoveryUnaryServerInterceptor` catches handler panics, logs stack traces, and returns `codes.Internal`.

### 2.2 TLS 1.3 & Optional Mutual TLS (mTLS)
* `platform.LoadServerTLSOptionsFromEnv()` and `platform.LoadClientTLSOptionsFromEnv()` fail closed on startup unless TLS credentials are configured or `ALLOW_INSECURE_GRPC=true` is explicitly set without partial TLS variables (`GRPC_TLS_CA_FILE`, `GRPC_TLS_CERT_FILE`, `GRPC_TLS_KEY_FILE`, or `GRPC_TLS_SERVER_NAME`).
* **TLS 1.3 Minimum & Live Certificate Rotation**: Both server and client `tls.Config` enforce `MinVersion: tls.VersionTLS13` and reload `GRPC_TLS_CERT_FILE`/`GRPC_TLS_KEY_FILE` dynamically via `GetCertificate` / `GetClientCertificate` (`certReloader`) when rotated on disk without pod restarts.
* **Server mTLS**: Configured via `GRPC_TLS_CERT_FILE` and `GRPC_TLS_KEY_FILE`. When `GRPC_TLS_CA_FILE` is also provided, the server enables `tls.RequireAndVerifyClientCert`.
* **Client TLS / mTLS**: Configured via `GRPC_TLS_CA_FILE` (plus optional `GRPC_TLS_CERT_FILE` and `GRPC_TLS_KEY_FILE` for client identity, and optional `GRPC_TLS_SERVER_NAME`).
* **Local Kubernetes mTLS (`platform-tls`)**: [`pkg/platform/cmd/gencerts/main.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/pkg/platform/cmd/gencerts/main.go) atomically generates a local ECDSA P-256 CA and leaf cert/key (`ca.crt`, `tls.crt`, `tls.key` with `0o600` mode) with explicit SANs for Kubernetes headless service DNS names and local hosts (`surges-entry-processing`, `surges-entry-processing.surges-entry.svc.cluster.local`, `surges-entry-notification`, `surges-entry-notification.surges-entry.svc.cluster.local`, `processing`, `notification`, `localhost`, `127.0.0.1`, `::1`). `k8s/deploy.ps1` and `k8s/deploy.sh` automatically provision the `platform-tls` Secret if absent, and all three Deployments mount it read-only at `/etc/surges-entry/tls`.

---

## 3. Continuous Integration, Probe & Log Hygiene

* **CI Ephemeral Test Credentials**: Integration tests in [`.github/workflows/ci.yml`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/.github/workflows/ci.yml) run against ephemeral Docker containers using disposable runner-scoped values (`eventplatform_ci_password`, `INTERNAL_AUTH_TOKEN=ci-integration-auth-token`, `ALLOW_INSECURE_GRPC="true"`).
* **Fail-Fast HTTP Health Servers**: [`pkg/platform/health.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/pkg/platform/health.go) binds `HEALTH_PORT` (`8080`) synchronously via `StartHealthServer` and exposes `/livez` and `/readyz` with bounded timeouts (`ReadHeaderTimeout: 3s`, `ReadTimeout: 5s`, `WriteTimeout: 5s`, `IdleTimeout: 30s`).
* **Bounded DLQ Payload Logging**: When Ingestion routes malformed messages to `events.dlq` ([`services/ingestion/handler.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/ingestion/handler.go)), `routeToDLQ` truncates `payload_preview` to `<= 256` valid UTF-8 bytes (`truncateUTF8`) and records `payload_sha256`, preventing unbounded log bloat or raw payload injection in structured logs.

---

## 4. Container Sandboxing & Least Privilege

All microservice containers (`ingestion`, `processing`, `notification`) follow defense-in-depth practices:

### 4.1 Multi-Stage Minimal Images
* Built with `golang:1.23-alpine`, `GOWORK=off`, and `CGO_ENABLED=0` to produce statically linked binaries.
* Runtime images run on minimal `alpine:3.20` with an image footprint under 40 MB and container `HEALTHCHECK` probing `http://localhost:8080/readyz`.

### 4.2 Pod Security Context (Kubernetes)
Configured across all deployment manifests (`deployment-ingestion.yaml`, `deployment-processing.yaml`, `deployment-notification.yaml`):
```yaml
securityContext:
  runAsNonRoot: true
  runAsUser: 10001
  runAsGroup: 10001
  fsGroup: 10001
containers:
  - name: surges-entry-processing
    securityContext:
      allowPrivilegeEscalation: false
      readOnlyRootFilesystem: true
      capabilities:
        drop:
          - ALL
```
* **Non-Root Execution**: Runs as dedicated `appuser` (UID/GID 10001).
* **Read-Only Root Filesystem**: Immutable root filesystem with `/tmp` backed by an `emptyDir` volume and `/etc/surges-entry/tls` mounted `readOnly: true`.
* **Linux Capabilities Dropped**: All Linux capabilities dropped (`drop: [ALL]`).

---

## 5. Enterprise Production Recommendations

In production cloud environments:
1. **External Secrets Operator (ESO)**: Sync `platform-secrets` dynamically from AWS Secrets Manager, HashiCorp Vault, or Azure Key Vault instead of static Secret manifests.
2. **Managed IAM / TLS Database Auth**: Enforce `sslmode=verify-full` or short-lived IAM database authentication tokens for PostgreSQL instead of static DSN passwords.
3. **Automated Certificate Rotation**: Replace local `gencerts` dev certificates in `platform-tls` with automated CA issuance and short-TTL rotation via `cert-manager`, SPIFFE/SPIRE, or a service mesh (Istio/Linkerd).

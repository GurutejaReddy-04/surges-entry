# SurgesEntry — Kubernetes Deployment

Stateless Go microservices deployed into Kubernetes (`surges-entry` namespace) with `/livez` and `/readyz` probes, Headless gRPC Services with `round_robin` load balancing, mTLS (`platform-tls`), `PodDisruptionBudget` protection, and ConfigMap routing to external stateful dependencies.

---

## Architecture & Networking Strategy

Stateful infrastructure (Kafka KRaft, Redis, PostgreSQL, Jaeger) runs externally in Docker Compose on the host, avoiding in-cluster StatefulSets for local development while exercising Kubernetes microservice orchestration.

```text
Host (Docker Compose)                   Kubernetes Cluster (surges-entry namespace)
+---------------------------+           +-----------------------------------------------------+
|  Kafka      (:9094 K8s)   | <-------- |  Ingestion Pods      (Deployment, replicas: 2)      |
|  Redis      (:6379)       | <----+    |        | dns:///surges-entry-processing:50051       |
|  Postgres   (:5432)       | <--+ +--- |  Processing Pods     (Deployment, replicas: 2)      |
|  Jaeger     (:4317/:16686)|    +----- |        | dns:///surges-entry-notification:50052     |
+---------------------------+           |  Notification Pods   (Deployment, replicas: 2)      |
                                        +-----------------------------------------------------+
```

### Host & In-Cluster Reachability
1. **Kafka Hybrid Listeners (`docker-compose.yml`)**:
   - Host tools, `simulator/`, and CI connect on `PLAINTEXT_HOST://localhost:9092`.
   - Kubernetes pods connect on `PLAINTEXT_K8S://host.docker.internal:9094` (configured in `configmap.yaml`).
2. **Docker Desktop Kubernetes (Windows / macOS)**:
   - Pods connect to host dependencies using `host.docker.internal` (configured in `configmap.yaml`).
3. **Minikube (Docker Driver)**:
   - When using Minikube with `--driver=docker`, replace `host.docker.internal` with `host.minikube.internal` or the bridge gateway IP.
4. **Headless gRPC Services**:
   - `service-processing.yaml` and `service-notification.yaml` are Headless Services (`clusterIP: None`). Clients dial `dns:///surges-entry-processing:50051` and `dns:///surges-entry-notification:50052` with gRPC `round_robin` client-side load balancing, while servers set `MaxConnectionAge: 5m` (`MaxConnectionAgeGrace: 30s`) so long-lived HTTP/2 connections rebalance across scaled pods.

---

## Manifests

All three Deployments pin `v1.0.0` image tags (`imagePullPolicy: IfNotPresent`), run `replicas: 2`, enforce non-root read-only container security contexts (`UID/GID 10001`), and mount `platform-tls` at `/etc/surges-entry/tls`. Processing and Notification deployments also configure `terminationGracePeriodSeconds: 30` and `preStop: sleep 5`.

| File | Type | Purpose |
|---|---|---|
| `namespace.yaml` | Namespace | Creates `surges-entry` namespace |
| `configmap.yaml` | ConfigMap | Environment variables for Kafka (`host.docker.internal:9094`, `events.dlq`), Redis, anomaly engine, `dns:///` gRPC targets, and OTel (`OTEL_TRACES_SAMPLER_ARG: "0.1"`) |
| `secret.example.yaml` | Secret Template | Template for required `POSTGRES_DSN` (defaults to `sslmode=require`) and `INTERNAL_AUTH_TOKEN` (copy to untracked `secret.yaml` or inject externally) |
| `deployment-notification.yaml` | Deployment | Runs `surges-entry/notification:v1.0.0` (`replicas: 2`, `preStop: sleep 5`, `/livez` & `/readyz`, `platform-tls` mTLS) |
| `service-notification.yaml` | Service | Headless Service (`clusterIP: None`) exposing `:50052` (gRPC) and `:8080` (health) |
| `pdb-notification.yaml` | PodDisruptionBudget | Protects Notification availability (`minAvailable: 1`) |
| `deployment-processing.yaml` | Deployment | Runs `surges-entry/processing:v1.0.0` (`replicas: 2`, `preStop: sleep 5`, `/livez` & `/readyz`, `platform-tls` mTLS) |
| `service-processing.yaml` | Service | Headless Service (`clusterIP: None`) exposing `:50051` (gRPC) and `:8080` (health) |
| `pdb-processing.yaml` | PodDisruptionBudget | Protects Processing availability (`minAvailable: 1`) |
| `deployment-ingestion.yaml` | Deployment | Runs `surges-entry/ingestion:v1.0.0` (`replicas: 2`, `/livez` & `/readyz`, `platform-tls` mTLS) |
| `service-ingestion.yaml` | Service | ClusterIP Service exposing `:8080` (health) |
| `pdb-ingestion.yaml` | PodDisruptionBudget | Protects Ingestion availability (`minAvailable: 1`) |

---

## Probes & Self-Healing

All three services expose HTTP `/livez` and `/readyz` endpoints on `HEALTH_PORT` (`8080`) via `pkg/platform.NewHealthServer`:
- **Liveness Probe (`/livez`)**: Returns HTTP `200 ok` while the process `isLive` flag is true—including during active graceful gRPC drain—and `503 unhealthy` on fatal runtime error or after drain completion, restarting unresponsive or deadlocked pods.
- **Readiness Probe (`/readyz`)**: Controls Service endpoint registration and rolling-update gates:
  - **Ingestion**: Delegates to `ReadinessTracker.IsReady()` — returns `200` only when a Sarama consumer group session is active AND zero claimed partitions are retrying in backoff; returns `503` during rebalances or downstream outages.
  - **Processing**: Verifies `grpc.health.v1` `SERVING` status for `event.ProcessingService` AND executes a 1-second `Ping` against PostgreSQL.
  - **Notification**: Verifies `grpc.health.v1` `SERVING` status for `event.NotificationService`.

---

## Deployment Instructions

### 1. Start Docker Compose Dependencies & Build `v1.0.0` Images
```powershell
docker compose up -d
./build.ps1   # or: make build-all
```

### 2. Configure Kubernetes Secrets
```powershell
# Copy the example secret template to local untracked secret.yaml
Copy-Item k8s/secret.example.yaml k8s/secret.yaml   # On Linux: cp k8s/secret.example.yaml k8s/secret.yaml

# Edit k8s/secret.yaml with your PostgreSQL DSN and required INTERNAL_AUTH_TOKEN.
# Note: secret.example.yaml defaults to ?sslmode=require; for the local host
# Docker Compose Postgres (without TLS), use ?sslmode=disable.
```

> [!NOTE]
> `INTERNAL_AUTH_TOKEN` is **required** (services fail closed on startup if unset unless `ALLOW_INSECURE_DEV_AUTH=true`). `deploy.ps1` / `deploy.sh` also checks for the `platform-tls` Secret and automatically generates local dev mTLS certificates (`ca.crt`, `tls.crt`, `tls.key`) via `pkg/platform/cmd/gencerts` if `platform-tls` does not yet exist.

### 3. Enable Kubernetes
- **Option A (Docker Desktop)**: Settings -> Kubernetes -> Check **Enable Kubernetes** -> Apply & restart.
- **Option B (Minikube)**:
  ```powershell
  minikube start --driver=docker
  ```

### 4. Deploy
```powershell
cd k8s
./deploy.ps1  # or ./deploy.sh
```

---

## Manual Scaling Demonstration

Cross-replica per-user ordering is preserved upstream by Kafka `Hash(user_id)` partition key affinity and sequential per-partition consumption in Ingestion (direct non-Kafka gRPC callers bypass partition affinity, while cross-pod duplicate `trace_id` safety remains enforced by PostgreSQL `ON CONFLICT` and Redis Lua deduplication; distributed Redis locking is intentionally omitted so Tier 2 Redis degradation never stalls event processing). Inside each Processing pod, `userLocks` serializes concurrent requests per user stripe while atomic Redis Lua scripts (`window:{user_id}`, `window_dedup:{user_id}:<trace_id>`) and PostgreSQL `ON CONFLICT (trace_id)` deduplication keep state consistent across scaled replicas. Headless Services + gRPC `round_robin` + server `MaxConnectionAge: 5m` distribute RPCs across Processing pods:

```powershell
# Scale processing service to 3 replicas
kubectl -n surges-entry scale deployment/surges-entry-processing --replicas=3

# Verify all 3 pods are running and ready
kubectl -n surges-entry get pods -l app=surges-entry-processing

# Watch log output across pods
kubectl -n surges-entry logs -f -l app=surges-entry-processing --max-log-requests=10 --tail=20
```

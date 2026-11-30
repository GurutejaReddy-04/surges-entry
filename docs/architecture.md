# SurgesEntry — Architecture Overview
> *Distributed Event Processing Platform*

---

## 1. System Overview

**SurgesEntry** is a distributed stream processing platform engineered in Go 1.23+. It ingests high-throughput telemetry events from Kafka, computes per-user real-time sliding window statistics via atomic Redis Lua scripts, executes two-tier anomaly detection, writes idempotent audit trails and transactional alert outbox records to PostgreSQL, dispatches alerts asynchronously through a lease-based outbox relay, and propagates distributed traces end-to-end across an authenticated, TLS-protected gRPC microservice mesh.

```mermaid
flowchart TD
    subgraph TrafficGeneration ["Traffic Generation"]
        SIM["Event Simulator<br/>(Normal: mean=100, stddev=20, ~5% Outliers)"]
    end

    subgraph BrokerTier ["Event Broker Tier"]
        KAFKA["Apache Kafka (KRaft mode)<br/>Topic: 'events' (6 Partitions) | DLQ: 'events.dlq'<br/>Partition Key: Hash(user_id)"]
    end

    subgraph ServiceMesh ["Microservice Mesh (gRPC + TLS 1.3 / Auth)"]
        ING["Ingestion Service<br/>• Sarama Consumer Group<br/>• In-Place Claim Backoff &amp; DLQ<br/>• Root Span: ingestion.consume_event"]
        PROC["Processing Service<br/>• Two-Tier Anomaly Engine<br/>• Transactional Alert OutboxRelay<br/>• Span: ProcessEvent"]
        NOTIF["Notification Service<br/>• Structured JSON Alert Logger<br/>• Span: SendAlert"]
    end

    subgraph StateTier ["Storage & Caching Tier"]
        REDIS[("Redis 7 (Hot State)<br/>• Atomic Lua Scripts (Hash-Tagged)<br/>• Pre-DB Read -> Post-DB Commit<br/>• 1h Window TTL / 24h Dedup TTL")]
        POSTGRES[("PostgreSQL 16 (Audit &amp; Outbox)<br/>• processed_events (UNIQUE trace_id, redis_committed)<br/>• alert_outbox (FOR UPDATE SKIP LOCKED)")]
    end

    subgraph TelemetryTier ["Observability Tier"]
        JAEGER["Jaeger Collector (OTLP gRPC :4317)<br/>Distributed Trace Visualizer"]
    end

    %% Communications
    SIM -->|"Keyed Message Produce"| KAFKA
    KAFKA -->|"Sequential Partition Stream"| ING
    ING -->|"Synchronous DLQ Publish"| KAFKA
    ING -->|"gRPC: ProcessEvent<br/>W3C traceparent"| PROC
    PROC -->|"Pre-DB Read + Post-DB Commit (Lua)"| REDIS
    PROC -->|"ACID Tx: Event + Outbox"| POSTGRES
    PROC -->|"OutboxRelay (SendAlert)"| NOTIF

    %% Telemetry
    ING -.->|"OTLP gRPC"| JAEGER
    PROC -.->|"OTLP gRPC"| JAEGER
    NOTIF -.->|"OTLP gRPC"| JAEGER
```

---

## 2. Microservice Decomposition

### 2.1 Ingestion Service ([`services/ingestion/`](https://github.com/GurutejaReddy-04/surges-entry/tree/main/services/ingestion/))
* **Role**: Ingests raw JSON payloads from Kafka topic partitions and forwards validated events to Processing over gRPC.
* **Key Design Decisions**:
  * **Partition Sequential Processing**: `ConsumeClaim` reads messages in strict partition sequence to preserve per-user FIFO ordering across consumer replicas.
  * **In-Place Backoff & Session Preservation**: `ProcessSingleMessage` runs a fast 3-attempt retry loop (`50ms`, `100ms`) for transient gRPC errors. If downstream remains unavailable (e.g., `codes.Unavailable`), `ConsumeClaim` does **not** return an error (preventing Sarama session teardown and rebalance storms); instead it marks the claim degraded in `ReadinessTracker` (causing `/readyz` to return `503`), retries in-place with bounded exponential backoff (`250ms` -> `10s` with `+/- 20%` jitter), and only calls `session.MarkMessage` after success.
  * **Synchronous Dead-Letter Queue (DLQ)**: Payloads failing `ParseAndValidateEvent` (malformed JSON, empty or NUL-byte `user_id`/`event_type`/`trace_id`, or out-of-range/non-finite `value`) or rejected downstream with `codes.InvalidArgument` are routed synchronously by `routeToDLQ` to `events.dlq` (`KAFKA_DLQ_TOPIC`) with diagnostic Kafka headers (capping oversized values at `512 KiB` with `dlq-payload-truncated`) and bounded (`<= 256` bytes) + SHA-256 logging before marking offsets.
  * **Root Span & Security**: Initiates the root W3C trace span `ingestion.consume_event` (`event.idempotency_key`, `partition`, `offset`), attaches `x-surges-internal-token` metadata, and dials Processing with TLS 1.3 / mTLS (`certReloader`) and `round_robin` load balancing (`dns:///surges-entry-processing:50051` in Kubernetes).

### 2.2 Processing Service ([`services/processing/`](https://github.com/GurutejaReddy-04/surges-entry/tree/main/services/processing/))
* **Role**: Computes sliding rolling-window statistics, detects statistical anomalies, persists audit + outbox records atomically, and relays alerts.
* **Key Design Decisions**:
  * **Two-Phase Atomic Hot State & Concurrency Model**: Cross-replica per-user ordering is enforced upstream by Kafka `Hash(user_id)` partition affinity and sequential per-partition consumption (direct non-Kafka gRPC callers bypass this affinity, while cross-pod duplicate `trace_id` safety remains guaranteed via PostgreSQL `ON CONFLICT` and Redis Lua deduplication; distributed Redis locking across `ComputeAverage -> PostgreSQL -> CommitEvent` is intentionally omitted so Tier 2 Redis degradation never stalls processing). Within a single Processing pod, `EventProcessor.userLocks` (`[256]chan struct{}` hashed by `fnv.New32a`) serializes concurrent `ProcessEvent` requests per user stripe around a decoupled flow in `RedisHotStateStore` (with `%`/`{`/`}` brace escaping on hash tags to prevent Redis Cluster `CROSSSLOT` errors):
    1. `ComputeAverage` runs `computeAverageScript` (`LRANGE` + `EXPIRE 3600s` on `window:{user_id}`) before database persistence.
    2. `CommitEvent` runs `commitEventScript` (`EXISTS`/`SET EX 86400s` on `window_dedup:{user_id}:<trace_id>`, `LPUSH` + `LTRIM` for non-anomalies, `EXPIRE 3600s`) only after PostgreSQL persistence succeeds.
  * **Two-Tier Anomaly Engine (`DetermineAnomaly`)**:
    * **Tier 1 (Dynamic)**: Evaluates `value > 1.5 * rolling_avg` (`DEVIATION_MULTIPLIER`) when `rolling_avg > 0`.
    * **Tier 2 (Static Fallback)**: If Redis is unavailable, on cold-start (empty window), or when `rolling_avg <= 0`, falls back to `value > 1000.0` (`FALLBACK_THRESHOLD`).
  * **PostgreSQL Audit & Replay Recovery**: `SaveProcessedEvent` executes an ACID transaction inserting into `processed_events` (`ON CONFLICT (trace_id) DO NOTHING RETURNING id`). On replay, it reads `redis_committed` and the original `is_anomaly` verdict in the same transaction so uncommitted Redis commits recover without baseline contamination or double-counting.
  * **Transactional Outbox (`alert_outbox` & `OutboxRelay`)**: For newly inserted anomalies, `SaveProcessedEvent` inserts into `alert_outbox` inside the same PostgreSQL transaction, capturing W3C `traceparent`/`tracestate`. `OutboxRelay` (4 workers, batch size `4`, immediate `Notify()` + `1s` poll) claims rows via `ClaimAlertOutbox` (`FOR UPDATE SKIP LOCKED`, `30s` lease TTL, monotonic `lease_token`), dispatches `SendAlert`, and retries failures with exponential backoff (`250ms` -> `30s` + jitter, max `10` attempts -> `dead`).

### 2.3 Notification Service ([`services/notification/`](https://github.com/GurutejaReddy-04/surges-entry/tree/main/services/notification/))
* **Role**: Receives anomaly alerts over authenticated TLS 1.3 / mTLS gRPC and emits structured JSON alert logs.
* **Key Design Decisions**:
  * `SendAlert` emits structured `ANOMALY_ALERT` JSON log records with `alert`, `alert_type`, `user_id`, `event_type`, `value`, `trace_id`, `otel_trace_id` (when valid), and `timestamp`.
  * Shares `pkg/platform` unary interceptors (`RecoveryUnaryServerInterceptor`, `AuthUnaryServerInterceptor`), `DefaultServerKeepaliveOption()` (`MaxConnectionAge: 5m`), `otelgrpc.NewServerHandler()`, and `/livez` + `/readyz` HTTP probes.

---

## 3. Deployment Topologies: Local Hybrid vs. Reference Production Architecture

To distinguish between the local demonstration environment and cloud deployments, SurgesEntry delineates its topologies as follows:

```mermaid
flowchart TD
    subgraph LocalDemo ["1. Implemented: Local Hybrid Topology (Development / Demo)"]
        K8S_LOCAL["Kubernetes (Minikube / Docker Desktop)<br/>Ingestion, Processing, Notification (replicas: 2, v1.0.0)<br/>Headless Services + mTLS (platform-tls) + PDBs"]
        HOST_INFRA["Host Docker Compose<br/>Kafka KRaft (:9094 K8s / :9092 Host), Redis (:6379), Postgres (:5432), Jaeger (:4317)"]
        K8S_LOCAL -->|"host.docker.internal"| HOST_INFRA
    end

    subgraph ProductionK8s ["2. Reference: Cloud Kubernetes Cluster (EKS / GKE / AKS)"]
        ING_PODS["Ingestion Pods<br/>(KEDA scaled by Kafka consumer lag)"]
        PROC_PODS["Processing Pods<br/>(HPA scaled by CPU/Memory)"]
        NOTIF_PODS["Notification Pods"]
        ESO["External Secrets Operator / Vault / Cert-Manager"]
        ING_PODS -->|"Headless gRPC (TLS 1.3 mTLS)"| PROC_PODS
        PROC_PODS -->|"Headless gRPC (TLS 1.3 mTLS)"| NOTIF_PODS
        ESO -.->|"Injects Secrets &amp; TLS Certs"| PROC_PODS
    end

    subgraph ManagedCloud ["3. Reference: Managed Cloud Infrastructure (External VPC)"]
        MSK["Managed Kafka (AWS MSK / Confluent Cloud)<br/>Multi-AZ, TLS 1.3, SASL/SCRAM or IAM"]
        ELASTICACHE["Redis (Amazon ElastiCache / Redis Enterprise)<br/>Multi-AZ, Auth Token, Auto-failover"]
        RDS["PostgreSQL (Amazon RDS Aurora Multi-AZ)<br/>sslmode=require / IAM Auth, KMS Encryption"]
        TEMPO["Managed Tracing (Grafana Tempo / Datadog)"]
    end

    ProductionK8s -->|"VPC Peering / PrivateLink (Encrypted Private Transit)"| ManagedCloud
```

### 3.1 Implemented: Local Hybrid Topology
* **Purpose**: Allows full Kubernetes orchestration testing on developer workstations without running heavy StatefulSets or PersistentVolumes locally.
* **Mechanism**: Microservices run in Kubernetes (`surges-entry` namespace, `replicas: 2`, `PodDisruptionBudget` `minAvailable: 1`, `preStop: sleep 5`, Headless Services for Processing/Notification with `dns:///` + `round_robin`) or in `docker-compose.local.yml`, while stateful datastores run in host `docker-compose.yml`.
* **Networking**: `docker-compose.yml` exposes `PLAINTEXT_HOST://localhost:9092` (host/CI) and `PLAINTEXT_K8S://host.docker.internal:9094` (Kubernetes pods). Kubernetes pods reach host Redis (`:6379`), Postgres (`:5432`), and Jaeger (`:4317`) via `host.docker.internal` (or `host.minikube.internal` on Minikube).

### 3.2 Reference: Production Cloud Architecture
In a production cloud deployment:
1. **Networking**:
   - `host.docker.internal` is removed; microservices connect over VPC Peering, AWS PrivateLink, or Azure Private Endpoints.
   - In-cluster gRPC continues using Headless Services (`clusterIP: None`) + `round_robin` + `MaxConnectionAge: 5m` with mTLS (`pkg/platform` TLS 1.3 or service mesh).
2. **Security & Secrets**:
   - Secrets (`POSTGRES_DSN`, `INTERNAL_AUTH_TOKEN`) are injected via **External Secrets Operator (ESO)** / Vault, and `platform-tls` certificates are issued and rotated by `cert-manager` or SPIFFE/SPIRE rather than `pkg/platform/cmd/gencerts`.
   - PostgreSQL connections enforce `sslmode=require` (the default in `k8s/secret.example.yaml`) or `verify-full` / IAM auth; Kafka uses TLS 1.3 + SASL/SCRAM-SHA-512 or IAM.
3. **High Availability & Fault Domains**:
   - Managed Kafka across 3 Availability Zones (`RF >= 3`, `ISR >= 2`), Multi-AZ Redis Cluster (supported natively by SurgesEntry's `{user_id}` hash tags), and Multi-AZ PostgreSQL.
4. **Autoscaling**:
   - Ingestion pods scale via **KEDA** on Kafka consumer lag; Processing pods scale via HPA.

---

## 4. Resilience & Fault-Tolerance Contract

SurgesEntry provides an **at-least-once delivery contract for valid messages** with **durable transactional outbox alerting** and **synchronous DLQ isolation for invalid payloads**:

| Failure Scenario | Mitigation Strategy | Observed / Architectural Result |
| :--- | :--- | :--- |
| **Ingestion Pod Crash** | Kafka retains uncommitted offsets; Kubernetes restarts pod | Pod resumes consumption from last marked/committed offset under at-least-once semantics. |
| **Downstream Outage (Postgres / Processing)** | `ConsumeClaim` retries in-place (`250ms` -> `10s` + jitter) without marking offset and flips `/readyz` to `503` | Sarama consumer session stays alive (no rebalance storm); stream resumes cleanly upon recovery. |
| **Redis Cache Outage** | Isolated error boundary in `RedisHotStateStore`; falls back to Tier-2 static threshold (`FALLBACK_THRESHOLD`) | Processing continues and persists `rolling_avg = NULL` in PostgreSQL without pipeline interruption. |
| **Notification Outage / Lag** | Transactional `alert_outbox` + `OutboxRelay` (`FOR UPDATE SKIP LOCKED`, backoff -> 10 attempts -> `dead`) | Core event processing is isolated from alert latency, and alerts survive Processing crashes. |
| **Poison Pill / Malformed JSON** | `ParseAndValidateEvent` / `codes.InvalidArgument` routes synchronously to `events.dlq` with headers & bounded SHA-256 log | Invalid messages are preserved in DLQ for inspection before advancing the partition offset. |

*(For detailed experimental conditions, see [docs/reliability.md](reliability.md).)*

---

## 5. Distributed Tracing Flow

Each ingested event generates a unified 5-span distributed trace linked by W3C `traceparent`/`tracestate` metadata (sampled via parent-based ratio sampler `OTEL_TRACES_SAMPLER_ARG`, defaulting to `1.0` locally and `0.1` in `k8s/configmap.yaml`):
1. `ingestion.consume_event` (Ingestion internal root span)
2. `client: event.ProcessingService/ProcessEvent` (Ingestion gRPC client)
3. `server: event.ProcessingService/ProcessEvent` (Processing gRPC server)
4. `client: event.NotificationService/SendAlert` (Processing `OutboxRelay` gRPC client, anomalies only — linked via persisted `traceparent`/`tracestate` in `alert_outbox`)
5. `server: event.NotificationService/SendAlert` (Notification gRPC server)

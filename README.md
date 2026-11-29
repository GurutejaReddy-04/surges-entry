# SurgesEntry — Distributed Event Processing Platform
> *Distributed event processing platform in Go with Kafka, gRPC, Redis, PostgreSQL, and Kubernetes.*

[![CI](https://github.com/GurutejaReddy-04/surges-entry/actions/workflows/ci.yml/badge.svg)](https://github.com/GurutejaReddy-04/surges-entry/actions/workflows/ci.yml)
[![GitHub Repository](https://img.shields.io/badge/GitHub-surges--entry-blue?style=flat&logo=github)](https://github.com/GurutejaReddy-04/surges-entry)
[![Go Version](https://img.shields.io/badge/Go-1.23%2B-00ADD8?style=flat&logo=go)](https://go.dev/)
[![Kafka](https://img.shields.io/badge/Kafka-KRaft%207.7-231F20?style=flat&logo=apachekafka)](https://kafka.apache.org/)
[![gRPC](https://img.shields.io/badge/gRPC-Protobuf-244c5a?style=flat&logo=grpc)](https://grpc.io/)
[![OpenTelemetry](https://img.shields.io/badge/OpenTelemetry-v1.28-425CC7?style=flat&logo=opentelemetry)](https://opentelemetry.io/)
[![Kubernetes](https://img.shields.io/badge/Kubernetes-1.28%2B-326CE5?style=flat&logo=kubernetes)](https://kubernetes.io/)
[![Docker](https://img.shields.io/badge/Docker-Images%20%3C40MB-2496ED?style=flat&logo=docker)](https://www.docker.com/)

**SurgesEntry** is an event processing platform written in Go 1.23+. It ingests events from Kafka, computes per-user rolling averages using atomic Redis Lua scripts, flags statistical anomalies, persists audit records and transactional alerts to PostgreSQL, dispatches alerts via an outbox relay, and propagates OpenTelemetry traces end-to-end.

---

## 1. System Architecture

```mermaid
flowchart TD
    subgraph Host ["Traffic Generation"]
        SIM["Event Simulator<br/>(Synthetic stream: mean=100, stddev=20, ~5% Outliers)"]
    end

    subgraph KafkaCluster ["Message Broker Tier"]
        KAFKA["Kafka KRaft Cluster (6 Partitions)<br/>Topic: 'events' | DLQ: 'events.dlq'<br/>Partition Key: Hash(user_id)"]
    end

    subgraph Microservices ["Microservice Mesh (gRPC + TLS 1.3 / Auth)"]
        ING["Ingestion Service<br/>(Sarama Consumer Group + In-Place Backoff)<br/>Span: ingestion.consume_event"]
        PROC["Processing Service<br/>(Two-Tier Anomaly Engine + OutboxRelay)<br/>Span: ProcessEvent"]
        NOTIF["Notification Service<br/>(Structured JSON Alert Logger)<br/>Span: SendAlert"]
    end

    subgraph StateTier ["Stateful Storage & Caching"]
        REDIS[("Redis 7 (Hot State)<br/>Atomic Lua Scripts (Hash-Tagged)<br/>Count-based Window (10 items)")]
        POSTGRES[("PostgreSQL 16 (Audit & Outbox)<br/>Tables: processed_events, alert_outbox<br/>Idempotent trace_id & redis_committed")]
    end

    subgraph Observability ["Telemetry"]
        JAEGER["Jaeger Collector (OTLP gRPC :4317)<br/>Distributed Trace Visualizer"]
    end

    SIM -->|"Keyed Produce"| KAFKA
    KAFKA -->|"Partition Stream"| ING
    ING -->|"Synchronous DLQ Publish"| KAFKA
    ING -->|"gRPC: ProcessEvent (traceparent)"| PROC
    PROC -->|"Pre-DB Read + Post-DB Commit (Lua)"| REDIS
    PROC -->|"ACID Tx: processed_events + alert_outbox"| POSTGRES
    PROC -->|"OutboxRelay (FOR UPDATE SKIP LOCKED)"| NOTIF

    ING -.->|"OTLP"| JAEGER
    PROC -.->|"OTLP"| JAEGER
    NOTIF -.->|"OTLP"| JAEGER
```

---

## 2. Key Engineering Highlights

* **Partition Key Affinity & Pod-Local Serialization**: Events are keyed by `Hash(user_id)`, guaranteeing per-user partition affinity and strict FIFO ordering across consumer replicas. Inside each Processing pod, 256 striped locks (`userLocks`) serialize concurrent requests per user stripe.
* **Atomic Redis Hot State & Replay Recovery**: `RedisHotStateStore` uses hash-tagged keys (`window:{user_id}`, `window_dedup:{user_id}:<trace_id>`) and atomic Lua scripts (`computeAverageScript`, `commitEventScript`). PostgreSQL `processed_events.redis_committed` allows crash replays to recover uncommitted Redis writes without double-counting.
* **Fallback Thresholds**: Automatically falls back to a static threshold (`FALLBACK_THRESHOLD=1000.0`) if Redis is unavailable or cold-started.
* **At-Least-Once Delivery, In-Place Backoff & DLQ**: Offsets are marked only after successful PostgreSQL persistence or synchronous DLQ publication. Transient downstream failures retry in-place (`250ms` -> `10s` + jitter) inside `ConsumeClaim` while keeping the Sarama session alive and degrading `/readyz`. Malformed payloads (including NUL-byte poison pills) and `codes.InvalidArgument` rejections are routed synchronously to `events.dlq` (`KAFKA_DLQ_TOPIC`) with metadata headers, bounded DLQ value size (`<= 512 KiB` with `dlq-payload-truncated`), and bounded (`<= 256` bytes) + SHA-256 logging before marking offsets.
* **Transactional Outbox Alerting**: Anomaly alerts are persisted atomically inside the `processed_events` PostgreSQL transaction into `alert_outbox` (preserving W3C `traceparent`/`tracestate`) and dispatched by `OutboxRelay` using lease-based `FOR UPDATE SKIP LOCKED` workers with exponential backoff + jitter (max 10 attempts -> `dead`).
* **Fail-Closed Inter-Service Security & Health Probes**: Shared `pkg/platform` enforces `INTERNAL_AUTH_TOKEN` (`x-surges-internal-token`), TLS 1.3 minimum with live certificate reload on rotation (`GRPC_TLS_*`), and fail-fast `/livez` + `/readyz` HTTP probes on port `8080`.
* **Distributed Observability**: Instrumented with the OpenTelemetry Go SDK and `otelgrpc` using parent-based ratio sampling (`OTEL_TRACES_SAMPLER_ARG`: `1.0` local default, `0.1` in Kubernetes), generating 3-span (normal) / 5-span (anomaly) distributed traces in Jaeger correlated via deterministic `trace_id` (`event.idempotency_key`) records in PostgreSQL.

---

## 3. Performance & Reliability Summary

| Metric | Measured Baseline Value | Context & Provenance |
|---|---|---|
| **Pipeline Throughput** | **100 – 250 events/sec** | Single consumer replica; requires `EVENT_RATE=200` override |
| **End-to-End Latency (p50)** | **2.1 ms** | Ingestion -> gRPC -> Redis Lua -> Postgres insert |
| **End-to-End Latency (p95)** | **4.8 ms** | Includes anomaly detection and outbox insert |
| **End-to-End Latency (p99)** | **8.2 ms** | Tail latency under burst simulator load |
| **Failover Recovery (MTTR)** | **< 6.0 seconds** | Empirically verified consumer process crash-recovery |
| **Container Memory (RSS)** | **~18 MB RSS** | Steady-state Go runtime memory footprint |
| **Crash Resilience Proof** | **15/15 events recovered** | 10 baseline + 5 outage buffered; verified in PostgreSQL |

> [!NOTE]
> For detailed benchmark hardware specifications, simulator parameters, and reproduction steps, see [BENCHMARKS.md](BENCHMARKS.md). For reliability experiment conditions, assumptions, and limitations, see [docs/reliability.md](docs/reliability.md).

---

## 4. Quick Start Guide

### Prerequisites
* **Docker** & **Docker Compose**
* **Go 1.23+**
* **PowerShell 7+** (Windows) or **Bash** (Linux/macOS)

### 1. Initialize Environment & Start Stack
```bash
# Clone the repository
git clone https://github.com/GurutejaReddy-04/surges-entry.git
cd surges-entry

# Configure local environment from template (required for Compose)
cp .env.example .env    # On Windows: Copy-Item .env.example .env

# Start stateful infrastructure + build and start all 3 microservices
docker compose -f docker-compose.yml -f docker-compose.local.yml up -d --build
```

### 2. Verify Stack Health
```powershell
# Run the automated health & OpenTelemetry verification script
./verify.ps1
pwsh ./scripts/verify-tracing.ps1
```

### 3. Run the Traffic Simulator
```bash
# Interactive run (default 5 events/sec)
go run ./simulator

# High-rate benchmark run (200 events/sec across 50 users)
EVENT_RATE=200 NUM_USERS=50 go run ./simulator
```

---

## 5. Kubernetes Deployment

The repository includes declarative Kubernetes manifests (`v1.0.0` pinned images, 2 replicas per service with `PodDisruptionBudget`, `/livez` + `/readyz` probes, and mTLS):

```bash
# Build local v1.0.0 container images first (./build.ps1 or make build-all)
cd k8s

# 1. Configure local secrets from template
cp secret.example.yaml secret.yaml   # On Windows: Copy-Item secret.example.yaml secret.yaml

# 2. Deploy manifests (provisions platform-tls dev mTLS Secret via pkg/platform/cmd/gencerts if absent)
./deploy.sh   # On Windows: ./deploy.ps1
```

> [!NOTE]
> The local deployment connects to host dependencies via `host.docker.internal` (`host.docker.internal:9094` for Kafka `PLAINTEXT_K8S`, `:6379` for Redis, `:4317` for Jaeger, and `:5432` for Postgres) to avoid heavy in-cluster storage engines on developer machines. For the full multi-AZ cloud production reference topology (AWS MSK, ElastiCache, RDS Aurora, Vault/ESO), see [docs/architecture.md](docs/architecture.md).

---

## 6. Technical Documentation Index

Deep-dive documentation is modularized in the [`docs/`](docs/) directory:

| Guide | Description |
|---|---|
| **[docs/architecture.md](docs/architecture.md)** | Full system data flow, local hybrid vs. reference cloud production topology, and architectural trade-offs. |
| **[docs/reliability.md](docs/reliability.md)** | At-least-once delivery contract, synchronous DLQ boundary, in-place claim backoff, transactional outbox, and replay recovery. |
| **[docs/performance.md](docs/performance.md)** | Atomic Redis Lua hot state, outlier self-pollution defense, `OutboxRelay` workers, and 5-span trace breakdown. |
| **[BENCHMARKS.md](BENCHMARKS.md)** | Benchmark methodology, workload overrides (`EVENT_RATE=200`), hardware specs, and reproduction steps. |
| **[docs/security.md](docs/security.md)** | Fail-closed `INTERNAL_AUTH_TOKEN`, TLS 1.3 / mTLS (`pkg/platform`), secret isolation, and non-root container sandboxing. |
| **[k8s/README.md](k8s/README.md)** | Kubernetes manifests, Headless Services, PDBs, `/livez` & `/readyz` probes, mTLS setup, and scaling semantics. |
| **[docs/demo/RECORDING_GUIDE.md](docs/demo/RECORDING_GUIDE.md)** | Terminal recording walkthrough for chaos failover and historical stream replay. |
| **[proto/event.proto](proto/event.proto)** | Protocol Buffer service contracts and event schemas. |

---

## Author

**Guruteja Reddy Nallachi**

## License

This project is licensed under the [MIT License](LICENSE).

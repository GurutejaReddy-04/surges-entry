---
permalink: /index.html
---

# SurgesEntry — Distributed Event Processing Platform
> *Distributed event processing platform in Go with Kafka, gRPC, Redis, and Kubernetes.*

Welcome to the **SurgesEntry** technical documentation hub.

[View the complete project README on GitHub](https://github.com/GurutejaReddy-04/surges-entry)

---

## Technical Documentation Guides

- **[System Architecture](architecture.md)**: Deep dive into microservice roles, data flow, implemented local hybrid demo vs. reference cloud production architecture, and architectural trade-offs.
- **[Reliability & Fault-Tolerance](reliability.md)**: At-least-once delivery contract, synchronous `events.dlq` DLQ routing, replay recovery, consumer crash resilience experiments, and in-place `ConsumeClaim` offset backoff mechanics.
- **[Performance & Latency](performance.md)**: Hash-tagged Redis Lua hot state (`ComputeAverage` + idempotent `CommitEvent`), outlier self-pollution defense, `alert_outbox` + `OutboxRelay` (`FOR UPDATE SKIP LOCKED`), and 5-span distributed trace analysis.
- **[Benchmark Methodology & Baselines](https://github.com/GurutejaReddy-04/surges-entry/blob/main/BENCHMARKS.md)**: Test environment setup, simulator workload overrides (`EVENT_RATE=200`), and step-by-step reproduction instructions.
- **[Security & Secret Management](security.md)**: Secret decoupling (`.env.example`, `secret.example.yaml`), fail-closed `INTERNAL_AUTH_TOKEN` authentication, TLS 1.3 / mTLS transport security, non-root container sandboxing, and enterprise secrets architecture.
- **[Kubernetes Deployment Guide](https://github.com/GurutejaReddy-04/surges-entry/blob/main/k8s/README.md)**: Headless gRPC Services (`round_robin`), `PodDisruptionBudget`s, mTLS (`platform-tls`), `/livez` & `/readyz` probes, secret configuration, and manual scaling instructions.
- **[Resilience Proof & Recording Guide](demo/RECORDING_GUIDE.md)**: Terminal split-layout guide and instructions for consumer crash-recovery and offset replay verification.
- **[Protocol Buffer Contracts](https://github.com/GurutejaReddy-04/surges-entry/blob/main/proto/event.proto)**: Protobuf service definitions and schemas for inter-service gRPC communication.

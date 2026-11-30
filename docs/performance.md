# Performance Engineering & Latency Analysis

> *SurgesEntry Distributed Event Processing Platform*

---

## 1. Performance Overview & Baselines

SurgesEntry is engineered for low-latency streaming ingestion, atomic hot-state evaluation, and durable asynchronous alerting.

```text
Kafka --> Ingestion Service (probes :8080) --> gRPC (:50051) --> Processing Service
                                                                  |
                 +------------------------------------------------+--------------------+
                 v                                                v                    v
        Redis Hot State                                   PostgreSQL ACID Tx       OutboxRelay
(Atomic Lua: ComputeAverage -> DB -> CommitEvent)    (processed_events +        (FOR UPDATE SKIP LOCKED
                                                        alert_outbox)            Workers -> SendAlert)
```

### Baseline Performance Summary

| Metric | Measured Baseline | Target SLA | System Impact |
|---|---|---|---|
| **Pipeline Throughput** | 100 - 250 events/sec | > 100 events/sec | Single consumer replica; scalable via Kafka partitions |
| **End-to-End Latency (p50)** | **2.1 ms** | < 5.0 ms | Ingestion + gRPC + Redis + Postgres insert |
| **End-to-End Latency (p95)** | **4.8 ms** | < 10.0 ms | Includes anomaly detection and outbox insert |
| **End-to-End Latency (p99)** | **8.2 ms** | < 15.0 ms | Tail latency under burst simulator load |
| **Failover Recovery (MTTR)** | **< 6.0 seconds** | < 10.0 seconds | Consumer pod crash to stream resumption |
| **Container Memory (RSS)** | **~18 MB RSS** | < 64 MB | Minimal Go runtime memory footprint |

*(For reproduction instructions, hardware specifications, and simulator overrides, see [BENCHMARKS.md](https://github.com/GurutejaReddy-04/surges-entry/blob/main/BENCHMARKS.md).)*

---

## 2. Two-Phase Atomic Hot State (Redis Lua Scripts)

Calculating per-user rolling averages at scale requires minimal network round-trips, cluster-safe atomicity, and defense against outlier self-pollution and dual-write desync. SurgesEntry implements this in [`services/processing/hotstate.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/processing/hotstate.go), [`services/processing/repository.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/processing/repository.go), and [`services/processing/server.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/processing/server.go).

### 2.1 The Outlier Self-Pollution & Dual-Write Problems
- **Self-pollution**: Pushing an incoming spike to the user's window before computing the baseline elevates the average and masks subsequent anomalies.
- **Dual-write desync**: Writing to Redis before PostgreSQL persistence succeeds would corrupt the rolling window if PostgreSQL fails and Kafka redelivers the event—conversely, crashing between PostgreSQL commit and Redis commit would lose that sample unless tracked for recovery.

### 2.2 Pod-Local Striping & Two-Phase Atomic Lua Pipeline
Cross-replica per-user ordering relies on Kafka `Hash(user_id)` partition key affinity and sequential per-partition consumption in Ingestion. Within each Processing pod, `EventProcessor.ProcessEvent` acquires a pod-local striped lock (`userLocks [256]chan struct{}` hashed via `fnv.New32a()`) and coordinates Redis and PostgreSQL in three steps:

1. **Pre-DB Baseline Read (`ComputeAverage`)**:
   Executes `computeAverageScript` against hash-tagged key `window:{user_id}` in a single round-trip:
   ```lua
   local vals = redis.call("LRANGE", KEYS[1], 0, tonumber(ARGV[1]) - 1)
   redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))
   return vals
   ```
   (`ARGV[1]` = `winSize`, `ARGV[2]` = `3600` seconds TTL.)
2. **PostgreSQL ACID Persistence (`SaveProcessedEvent`)**:
   Inserts into `processed_events` (`ON CONFLICT (trace_id) DO NOTHING RETURNING id`) and, for newly inserted anomalies, inserts into `alert_outbox` in the **same transaction**. On duplicate `trace_id`, it reads `redis_committed` and `is_anomaly` in the same transaction and returns `SaveResult{Inserted: false, RedisCommitted: redisCommitted, IsAnomaly: isAnomaly}` so recovery uses the original verdict.
3. **Post-DB Window Commit (`CommitEvent`, when `Inserted || !RedisCommitted`)**:
   Executes `commitEventScript` across hash-tagged keys `window:{user_id}` (`KEYS[1]`) and `window_dedup:{user_id}:<trace_id>` (`KEYS[2]`):
   - Checks `EXISTS KEYS[2]` and returns `0` immediately if the `trace_id` was already committed.
   - Otherwise `SET KEYS[2] "1" EX 86400` (24-hour dedup TTL).
   - For normal events (`isAnomaly == "0"`), executes `LPUSH` + `LTRIM 0 (winSize-1)`; anomalies refresh the window TTL without polluting the baseline.
   - Refreshes `EXPIRE KEYS[1] 3600` and updates `processed_events.redis_committed = TRUE` via `MarkRedisCommitted`.
   - When `Inserted == false && RedisCommitted == true`, Redis commit is skipped entirely.

Hash tags (`{user_id}`, with `%`/`{`/`}` escaped via `hashTagReplacer`) ensure `window:{user_id}` and `window_dedup:{user_id}:<trace_id>` map to the same Redis hash slot without empty `{}` tag `CROSSSLOT` errors in clustered Redis deployments.

---

## 3. Durable Transactional Outbox Alert Dispatch (`OutboxRelay`)

When an anomaly is flagged for a newly inserted event, forwarding an alert to Notification Service neither blocks the primary `ProcessEvent` RPC path nor risks dropping alerts if Processing crashes or Notification is temporarily unreachable.

SurgesEntry implements a PostgreSQL-backed outbox relay in [`services/processing/outbox.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/processing/outbox.go) and [`services/processing/repository.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/processing/repository.go):

* **Immediate Non-Blocking Wake-Up + Poll Fallback**: After `SaveProcessedEvent` commits a new anomaly row in `alert_outbox`, `EventProcessor.ProcessEvent` calls `alertNotifier.Notify()` (a non-blocking send to buffered channel `notifyCh` of size 1). `4` worker goroutines (`defaultOutboxWorkers`) wake immediately on `notifyCh` or on a `1s` fallback ticker (`defaultOutboxPollInterval`).
* **Short Lease-Based Claiming (`FOR UPDATE SKIP LOCKED`)**: `ClaimAlertOutbox` claims up to `4` rows (`defaultOutboxBatchSize`) where `(status = 'pending' AND next_attempt_at <= NOW()) OR (status = 'in_flight' AND lease_expires_at < NOW())`, sets `status = 'in_flight'` with a monotonic `lease_token` and `30s` `lease_expires_at` (`defaultOutboxLeaseTTL`, strictly exceeding worst-case batch runtime), and **commits immediately** before issuing any `SendAlert` RPC (`3s` timeout) so database row locks are never held across network calls.
* **Bounded Retries & Dead-Letter Terminal State**: Successful `SendAlert` calls mark the row `status = 'sent'` (`CompleteAlertOutbox`). Failures invoke `RescheduleAlertOutbox` with exponential backoff (`250ms` -> `30s` with `+/- 20%` jitter), transitioning rows to `status = 'dead'` after `10` failed attempts (`defaultOutboxMaxAttempts`).
* **Latency Isolation & Durability**: Slowdowns or restarts in Notification Service do not stall Kafka partition consumption, and pending alerts survive Processing pod restarts.

---

## 4. Distributed Tracing & Span Structure

Normal events generate a 3-span trace across Ingestion and Processing, while anomaly events generate a 5-span distributed trace through `OutboxRelay` -> Notification Service (with parent-based ratio sampling via `OTEL_TRACES_SAMPLER_ARG`, defaulting to `1.0` locally and `0.1` in `k8s/configmap.yaml`):

```text
[ingestion.consume_event] (Root span in Ingestion)
  +-- [client: event.ProcessingService/ProcessEvent] (Ingestion gRPC client)
        +-- [server: event.ProcessingService/ProcessEvent] (Processing gRPC server)
              +-- (outbox) [client: event.NotificationService/SendAlert] (OutboxRelay gRPC client, anomalies only)
                    +-- [server: event.NotificationService/SendAlert] (Notification gRPC server)
```

* **Context Propagation Across Async Outbox**: `SaveProcessedEvent` persists W3C `traceparent` and `tracestate` headers into `alert_outbox`, and `OutboxRelay.dispatchRecord` extracts them via `otel.GetTextMapPropagator().Extract` before calling `SendAlert`, preserving all 5 spans in Jaeger.
* **Correlation Key**: The root `ingestion.consume_event` span records `event.idempotency_key` matching the deterministic `trace_id` column stored in PostgreSQL `processed_events`, enabling exact correlation between Jaeger traces and audit rows without breaking replay deduplication.

# Stream Reliability & Fault-Tolerance

> *SurgesEntry Distributed Event Processing Platform*

---

## 1. The Core Reliability Contract

The SurgesEntry platform provides an **at-least-once delivery contract with idempotent audit persistence and durable outbox alerting** for valid events, paired with a **synchronous Dead-Letter Queue (DLQ) policy for malformed or semantically invalid payloads**.

```text
                           Incoming Kafka Message
                                     |
                        +------------+------------+
                        v                         v
               ParseAndValidateEvent?     Malformed / Invalid?
                        |                         |
                       YES                        YES --> routeToDLQ (events.dlq)
                        |                                (Mark Offset ONLY if DLQ Publish OK;
                        v                                 Else In-Place Retry & Backoff)
               gRPC ProcessEvent()
                        |
         +--------------+--------------+
         v              v              v
     Success     codes.InvalidArgument  codes.Unavailable / Transient
         |              |              |
         v              v              v
   Mark Offset   routeToDLQ (events.dlq)  In-Place Backoff in ConsumeClaim
  (session.Mark) (Mark Offset if OK)   (Do NOT Mark Offset; Keep Session Alive;
                                        250ms -> 10s + Jitter; /readyz -> 503)
```

### The Poison-Pill & Synchronous DLQ Boundary
Rather than silently dropping invalid payloads or retrying them indefinitely and stalling the partition, Ingestion routes unrecoverable messages synchronously to `KAFKA_DLQ_TOPIC` (default `events.dlq`, see [`services/ingestion/handler.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/ingestion/handler.go) and [`services/ingestion/event_parser.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/ingestion/event_parser.go)):

1. **Malformed JSON / Schema Failures**: If a message fails `ParseAndValidateEvent(msg.Value, fallbackID, fallbackTS)` (empty payload, invalid JSON, missing or NUL-byte `user_id`/`event_type`/`trace_id`, `NaN`/`Inf`, or `value` outside `[-99999999.99, 99999999.99]`), `ProcessSingleMessage` calls `routeToDLQ`. Fractional/scientific Unix timestamps are normalized, and omitted/null timestamps use Kafka's immutable `msg.Timestamp` for deterministic retries.
2. **Downstream Validation Rejections (`codes.InvalidArgument`)**: If Processing rejects an event with `codes.InvalidArgument`, retrying will never succeed, so `ProcessSingleMessage` calls `routeToDLQ`.
3. **DLQ Metadata, Bounded Logging & Offset Safety**:
   - `routeToDLQ` emits a structured warning containing `partition`, `offset`, `dlq_topic`, `trace_id`, `reason`, `payload_bytes`, `payload_sha256`, and a UTF-8-safe bounded `payload_preview` (`<= 256` bytes via `truncateUTF8`).
   - `SaramaDLQProducer.PublishDLQ` (`RequiredAcks = WaitForAll`, `Retry.Max = 3`, `MaxMessageBytes = 2 MiB`) publishes the original key/value plus headers (`dlq-reason`, `dlq-original-topic`, `dlq-original-partition`, `dlq-original-offset`, `dlq-trace-id`, `dlq-timestamp`), capping oversized values at `512 KiB` with `dlq-payload-truncated`, `dlq-original-bytes`, and `dlq-payload-sha256` headers so oversized poison pills cannot wedge a partition.
   - Only when `PublishDLQ` succeeds does `routeToDLQ` return `nil` so `ConsumeClaim` calls `session.MarkMessage`. If DLQ publication fails, `routeToDLQ` returns an error and `ConsumeClaim` retries in-place without advancing the offset.

---

## 2. Defensive Consumer Offset Management & Health Probes

1. **Manual Marking Only (`session.MarkMessage`)**: Offsets are marked only after `ProcessSingleMessage` returns `nil` (either `ProcessEvent` succeeded after durable PostgreSQL persistence, or `routeToDLQ` succeeded).
2. **Fast RPC Retries**: `ProcessSingleMessage` executes up to `3` attempts (`50ms`, `100ms` backoff) for transient `ProcessEvent` failures before returning an error to `ConsumeClaim`.
3. **In-Place `ConsumeClaim` Backoff & Session Preservation**: On persistent downstream failure (`codes.Unavailable`, network errors, or DLQ publish failures), `ConsumeClaim` does **not** return an error—keeping the Sarama consumer group session alive to avoid rebalance tight-loops. It marks the claim degraded via `ReadinessTracker.EnterDegraded()` (causing `/readyz` to return HTTP `503`), retries the message in-place with bounded exponential backoff (`250ms` up to `10s` with `+/- 20%` jitter), calls `ExitDegraded()` upon recovery, and then marks the offset.
4. **Consumer Loop Backoff & Probes**: `runConsumerLoops` (`services/ingestion/main.go`) applies bounded exponential backoff (`250ms` up to `10s`) on `cg.Consume` broker/session errors and clears `ReadinessTracker.SetSessionActive(false)`. Across all services, `/livez` reflects process liveness while `/readyz` gates traffic on actual readiness (active non-degraded Ingestion claims; Processing `grpc.health.v1` `SERVING` + 1s Postgres `Ping`; Notification `grpc.health.v1` `SERVING`).

---

## 3. Consumer Outage Experiment

| Parameter | Specification |
|---|---|
| **Hypothesis** | Kafka durable partition log retains published events while Ingestion is down; restarted consumer resumes from uncommitted offset with zero loss. |
| **Test Environment** | Single-node Kafka KRaft (6 partitions), Redis 7, PostgreSQL 16, Ingestion, Processing, Notification. |
| **Failure Point** | Graceful Ingestion scale-down (`replicas=0` -> original replicas) in Kubernetes or `docker stop`/`start` in Compose. |
| **Workload** | 10 baseline events -> Ingestion stopped -> 5 outage events -> Ingestion restarted -> PostgreSQL audited. |
| **Observed Result** | **15/15 events verified in PostgreSQL** (10 baseline + 5 outage buffered). MTTR < 6 seconds. |
| **Reproduction Script** | [`scripts/kill-replay-demo.ps1`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/scripts/kill-replay-demo.ps1) / [`scripts/kill-replay-demo.sh`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/scripts/kill-replay-demo.sh) |

### Scope & Assumptions
* Kafka broker and PostgreSQL remain healthy and retain committed state on disk.
* Single-broker local setup does not simulate multi-broker KRaft quorum loss or un-replicated disk failure (`RF=1`, `min.insync.replicas=1`).

---

## 4. Idempotency, Replay Recovery & Durable Outbox

SurgesEntry protects against duplicate side effects and lost state during crash redelivery and manual offset rewinds:

1. **Partition Key Affinity & Pod-Local Serialization**: Producers key messages by `user_id` (`sarama.NewHashPartitioner`), keeping each user's events on a single partition in strict FIFO order across Ingestion replicas. Within each Processing pod, `userLocks` (`256` stripes) serializes concurrent requests per user stripe.
2. **Deterministic Idempotency Key**: When an event omits `trace_id`, `deterministicKafkaTraceID` derives a stable 32-hex key from `SHA-256(topic:partition:offset)[:16]`.
3. **PostgreSQL Deduplication & Redis Replay Recovery**:
   - `SaveProcessedEvent` (`services/processing/repository.go`) executes `INSERT INTO processed_events ... ON CONFLICT (trace_id) DO NOTHING RETURNING id`.
   - On duplicate (`pgx.ErrNoRows`), it queries both `redis_committed` and the persisted `is_anomaly` verdict inside the same transaction.
   - Processing executes `RedisHotStateStore.CommitEvent` (guarded by `window_dedup:{user_id}:<trace_id>` in Lua) using that persisted `is_anomaly` verdict when `Inserted || !RedisCommitted` and calls `MarkRedisCommitted`, ensuring crash replays recover uncommitted Redis commits without baseline contamination or double-counting.
4. **Transactional Alert Outbox (`alert_outbox`)**:
   - For newly inserted anomalies (`Inserted == true` and `isAnomaly == true`), `SaveProcessedEvent` writes the alert row into `alert_outbox` inside the **same PostgreSQL transaction** (`sql/schema.sql`), storing W3C `traceparent`/`tracestate`.
   - `OutboxRelay` (`services/processing/outbox.go`) claims up to `4` pending or lease-expired rows per batch (`FOR UPDATE SKIP LOCKED`, `30s` lease TTL, monotonic `lease_token`), dispatches `SendAlert`, and reschedules failures with exponential backoff + jitter (`250ms` -> `30s`, max `10` attempts -> `status = 'dead'`). Replayed events (`Inserted == false`) never enqueue duplicate alerts.
5. **Idempotent Replay Verification**: When replaying from `--to-earliest` against flushed Redis (`FLUSHDB`) with existing `processed_events` audit rows intact, deduplication suppresses duplicate inserts and duplicate alerts cleanly; rebuilding Redis hot-state windows from scratch requires truncating `processed_events` as well. See [`scripts/offset-replay-demo.ps1`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/scripts/offset-replay-demo.ps1) / [`scripts/offset-replay-demo.sh`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/scripts/offset-replay-demo.sh).

---

## 5. Graceful Degradation (Two-Tier Anomaly Engine)

To isolate Redis outages from event ingestion ([`services/processing/anomaly.go`](https://github.com/GurutejaReddy-04/surges-entry/blob/main/services/processing/anomaly.go)):

* **Tier 1 (Dynamic Rolling Window)**: When Redis responds with a positive `rolling_avg`, Processing evaluates `value > 1.5 * rolling_avg` (configurable via `DEVIATION_MULTIPLIER`).
* **Tier 2 (Static Fallback Threshold)**:
  - On Redis Lua failures, Processing logs a warning, returns `rolling_avg = NULL` (persisted as SQL `NULL`), and evaluates `value > 1000.0` (`FALLBACK_THRESHOLD`).
  - On a cold-start empty window, Processing returns `rolling_avg = NULL` silently without logging a warning and evaluates `value > 1000.0`.
  - When a numeric `rolling_avg <= 0` is returned, Processing evaluates `value > 1000.0` while persisting that numeric `rolling_avg` value in PostgreSQL without warning.

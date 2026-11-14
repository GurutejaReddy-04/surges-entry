CREATE TABLE processed_events (
    id              BIGSERIAL PRIMARY KEY,
    user_id         TEXT           NOT NULL,
    event_type      TEXT           NOT NULL,
    event_value     DECIMAL(10,2)  NOT NULL,
    rolling_avg     DECIMAL(10,2),              -- NULL when Redis was unavailable at processing time
    is_anomaly      BOOLEAN        DEFAULT FALSE,
    trace_id        TEXT           NOT NULL,    -- deterministic event idempotency/correlation key (matches event.idempotency_key span attribute in Jaeger)
    redis_committed BOOLEAN        NOT NULL DEFAULT FALSE,
    event_timestamp TIMESTAMPTZ,                -- original event occurrence timestamp
    ingested_at     TIMESTAMPTZ    DEFAULT NOW(),
    CONSTRAINT uq_processed_events_trace_id UNIQUE (trace_id)
);

CREATE INDEX idx_user_id     ON processed_events(user_id);
CREATE INDEX idx_ingested_at ON processed_events(ingested_at);

CREATE TABLE alert_outbox (
    id               BIGSERIAL PRIMARY KEY,
    trace_id         TEXT           NOT NULL UNIQUE,
    user_id          TEXT           NOT NULL,
    event_type       TEXT           NOT NULL,
    event_value      DECIMAL(10,2)  NOT NULL,
    event_timestamp  TIMESTAMPTZ    NOT NULL,
    traceparent      TEXT           NOT NULL DEFAULT '',
    tracestate       TEXT           NOT NULL DEFAULT '',
    status           TEXT           NOT NULL DEFAULT 'pending',
    attempts         INT            NOT NULL DEFAULT 0,
    lease_token      BIGINT         NOT NULL DEFAULT 0,
    next_attempt_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    lease_expires_at TIMESTAMPTZ,
    last_error       TEXT           NOT NULL DEFAULT '',
    created_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW(),
    updated_at       TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_alert_outbox_claimable
    ON alert_outbox (next_attempt_at, id)
    WHERE status IN ('pending', 'in_flight');


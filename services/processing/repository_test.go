package main

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestNewPostgresEventRepository_InvalidDSN(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx := context.Background()

	// Invalid DSN that fails parsing
	repo, err := NewPostgresEventRepository(ctx, "postgres://invalid:port:is:bad", logger)
	if err == nil {
		t.Error("expected parse error for invalid DSN, got nil")
	}
	if repo != nil {
		t.Error("expected nil repository on parse error")
	}
}

func TestNewPostgresEventRepository_UnreachableHost(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()

	// Valid DSN syntax but unreachable host
	repo, err := NewPostgresEventRepository(ctx, "postgres://user:pass@127.0.0.1:54329/testdb?connect_timeout=1", logger)
	if err == nil {
		t.Error("expected connection/ping error for unreachable host, got nil")
	}
	if repo != nil {
		t.Error("expected nil repository on connection error")
	}
}

func TestPostgresEventRepository_CloseNil(t *testing.T) {
	repo := &PostgresEventRepository{pool: nil, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	// Should not panic
	repo.Close()
}

func TestPostgresEventRepository_SaveProcessedEvent_NilPool(t *testing.T) {
	repo := &PostgresEventRepository{pool: nil, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	res, err := repo.SaveProcessedEvent(context.Background(), &ProcessedEventRecord{
		UserID:     "user-1",
		EventType:  "login",
		EventValue: 10,
		TraceID:    "trace-nil-pool",
	}, &OutboxAlert{
		TraceID:        "trace-nil-pool",
		UserID:         "user-1",
		EventType:      "login",
		EventValue:     10,
		EventTimestamp: time.Now().UTC(),
	})
	if err == nil {
		t.Error("expected error when saving to nil pool, got nil")
	}
	if res.Inserted || res.RedisCommitted {
		t.Errorf("expected zero SaveResult on nil pool error, got %+v", res)
	}
}

func TestSaveProcessedEventSQL_TransactionalOutbox(t *testing.T) {
	for _, token := range []string{
		"INSERT INTO processed_events",
		"ON CONFLICT (trace_id) DO NOTHING",
		"RETURNING id",
	} {
		if !strings.Contains(insertProcessedEventQuery, token) {
			t.Errorf("expected insertProcessedEventQuery to contain %q, got:\n%s", token, insertProcessedEventQuery)
		}
	}

	for _, token := range []string{
		"INSERT INTO alert_outbox",
		"traceparent",
		"tracestate",
		"ON CONFLICT (trace_id) DO NOTHING",
	} {
		if !strings.Contains(insertAlertOutboxQuery, token) {
			t.Errorf("expected insertAlertOutboxQuery to contain %q, got:\n%s", token, insertAlertOutboxQuery)
		}
	}

	if !strings.Contains(selectRedisCommittedQuery, "SELECT redis_committed, is_anomaly FROM processed_events WHERE trace_id = $1") {
		t.Errorf("expected selectRedisCommittedQuery to query redis_committed and is_anomaly by trace_id, got:\n%s", selectRedisCommittedQuery)
	}
}

func TestOutboxStatusConstantsAndTypes(t *testing.T) {
	var _ EventRepository = (*PostgresEventRepository)(nil)
	var _ OutboxStore = (*PostgresEventRepository)(nil)

	if OutboxStatusPending != "pending" {
		t.Errorf("expected OutboxStatusPending = 'pending', got %q", OutboxStatusPending)
	}
	if OutboxStatusInFlight != "in_flight" {
		t.Errorf("expected OutboxStatusInFlight = 'in_flight', got %q", OutboxStatusInFlight)
	}
	if OutboxStatusSent != "sent" {
		t.Errorf("expected OutboxStatusSent = 'sent', got %q", OutboxStatusSent)
	}
	if OutboxStatusDead != "dead" {
		t.Errorf("expected OutboxStatusDead = 'dead', got %q", OutboxStatusDead)
	}

	res := SaveResult{Inserted: true, RedisCommitted: false}
	if !res.Inserted || res.RedisCommitted {
		t.Errorf("unexpected SaveResult: %+v", res)
	}

	rec := OutboxAlertRecord{
		ID: 42,
		OutboxAlert: OutboxAlert{
			TraceID:        "trace-1",
			UserID:         "user-1",
			EventType:      "spike",
			EventValue:     250.5,
			EventTimestamp: time.Unix(1700000000, 0).UTC(),
			Traceparent:    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
			Tracestate:     "congo=t61rcWkgMzE",
		},
		Attempts:   2,
		LeaseToken: 7,
	}
	if rec.ID != 42 || rec.TraceID != "trace-1" || rec.Attempts != 2 || rec.LeaseToken != 7 {
		t.Errorf("unexpected OutboxAlertRecord: %+v", rec)
	}
}

func TestPostgresEventRepository_NilPoolMethods(t *testing.T) {
	repo := &PostgresEventRepository{pool: nil, logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	ctx := context.Background()

	if err := repo.Ping(ctx); err == nil {
		t.Error("expected error from Ping on nil pool, got nil")
	}
	if err := repo.MarkRedisCommitted(ctx, "trace-1"); err == nil {
		t.Error("expected error from MarkRedisCommitted on nil pool, got nil")
	}
	if claimed, err := repo.ClaimAlertOutbox(ctx, 10, 30*time.Second); err == nil || claimed != nil {
		t.Errorf("expected error and nil slice from ClaimAlertOutbox on nil pool, got (%v, %v)", claimed, err)
	}
	if err := repo.CompleteAlertOutbox(ctx, 1, 7); err == nil {
		t.Error("expected error from CompleteAlertOutbox on nil pool, got nil")
	}
	if err := repo.RescheduleAlertOutbox(ctx, 1, 7, 1, time.Now().UTC().Add(time.Second), "boom", false); err == nil {
		t.Error("expected error from RescheduleAlertOutbox on nil pool, got nil")
	}
}

func TestOutboxSQL_LeaseFencing(t *testing.T) {
	if !strings.Contains(claimAlertOutboxQuery, "lease_token = o.lease_token + 1") {
		t.Errorf("expected claimAlertOutboxQuery to increment lease_token, got:\n%s", claimAlertOutboxQuery)
	}
	if !strings.Contains(completeAlertOutboxQuery, "AND status = 'in_flight'") || !strings.Contains(completeAlertOutboxQuery, "AND lease_token = $2") {
		t.Errorf("expected completeAlertOutboxQuery to fence on status = 'in_flight' and lease_token, got:\n%s", completeAlertOutboxQuery)
	}
	if !strings.Contains(rescheduleAlertOutboxQuery, "AND status = 'in_flight'") || !strings.Contains(rescheduleAlertOutboxQuery, "AND lease_token = $6") {
		t.Errorf("expected rescheduleAlertOutboxQuery to fence on status = 'in_flight' and lease_token, got:\n%s", rescheduleAlertOutboxQuery)
	}
}

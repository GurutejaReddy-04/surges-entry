package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	eventpb "surges-entry/proto/gen/event"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
)

type mockOutboxStore struct {
	mu                   sync.Mutex
	batches              [][]OutboxAlertRecord
	claimCalls           int
	completedIDs         []int64
	completedLeaseTokens []int64
	completedCtxErrs     []error
	rescheduled          []rescheduleCall
	claimSignal          chan struct{}
	doneSignal           chan struct{}
}

type rescheduleCall struct {
	id          int64
	leaseToken  int64
	attempts    int
	nextAttempt time.Time
	lastErr     string
	dead        bool
	ctxErr      error
}

func newMockOutboxStore(batches ...[]OutboxAlertRecord) *mockOutboxStore {
	return &mockOutboxStore{
		batches:     batches,
		claimSignal: make(chan struct{}, 16),
		doneSignal:  make(chan struct{}, 16),
	}
}

func (m *mockOutboxStore) ClaimAlertOutbox(ctx context.Context, limit int, leaseTTL time.Duration) ([]OutboxAlertRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.claimCalls++
	select {
	case m.claimSignal <- struct{}{}:
	default:
	}
	if len(m.batches) == 0 {
		return nil, nil
	}
	batch := m.batches[0]
	m.batches = m.batches[1:]
	return batch, nil
}

func (m *mockOutboxStore) CompleteAlertOutbox(ctx context.Context, id int64, leaseToken int64) error {
	m.mu.Lock()
	m.completedIDs = append(m.completedIDs, id)
	m.completedLeaseTokens = append(m.completedLeaseTokens, leaseToken)
	m.completedCtxErrs = append(m.completedCtxErrs, ctx.Err())
	m.mu.Unlock()
	select {
	case m.doneSignal <- struct{}{}:
	default:
	}
	return nil
}

func (m *mockOutboxStore) RescheduleAlertOutbox(ctx context.Context, id int64, leaseToken int64, attempts int, nextAttempt time.Time, lastErr string, dead bool) error {
	m.mu.Lock()
	m.rescheduled = append(m.rescheduled, rescheduleCall{
		id:          id,
		leaseToken:  leaseToken,
		attempts:    attempts,
		nextAttempt: nextAttempt,
		lastErr:     lastErr,
		dead:        dead,
		ctxErr:      ctx.Err(),
	})
	m.mu.Unlock()
	select {
	case m.doneSignal <- struct{}{}:
	default:
	}
	return nil
}

type scriptedNotificationClient struct {
	mu       sync.Mutex
	sentReqs []*eventpb.AlertRequest
	sentCtxs []context.Context
	fn       func(ctx context.Context, in *eventpb.AlertRequest) (*eventpb.AlertResponse, error)
}

func (c *scriptedNotificationClient) SendAlert(ctx context.Context, in *eventpb.AlertRequest, opts ...grpc.CallOption) (*eventpb.AlertResponse, error) {
	c.mu.Lock()
	c.sentReqs = append(c.sentReqs, in)
	c.sentCtxs = append(c.sentCtxs, ctx)
	fn := c.fn
	c.mu.Unlock()

	if fn != nil {
		return fn(ctx, in)
	}
	return &eventpb.AlertResponse{Success: true, Message: "ok"}, nil
}

func outboxTestLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestOutboxRelay_NotifyDispatchesAndCompletesAlert(t *testing.T) {
	ts := time.Unix(1700000100, 0).UTC()
	store := newMockOutboxStore([]OutboxAlertRecord{
		{
			ID: 101,
			OutboxAlert: OutboxAlert{
				TraceID:        "trace-outbox-101",
				UserID:         "user-101",
				EventType:      "spike",
				EventValue:     999.5,
				EventTimestamp: ts,
			},
			Attempts: 0,
		},
	})
	client := &scriptedNotificationClient{}

	relay := NewOutboxRelay(store, client, outboxTestLogger())
	relay.pollInterval = 10 * time.Second // ensure Notify(), not ticker, triggers dispatch
	relay.Start()
	defer relay.Stop()

	relay.Notify()

	select {
	case <-store.doneSignal:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OutboxRelay to complete claimed alert")
	}

	client.mu.Lock()
	if len(client.sentReqs) != 1 {
		client.mu.Unlock()
		t.Fatalf("expected 1 SendAlert call, got %d", len(client.sentReqs))
	}
	req := client.sentReqs[0]
	client.mu.Unlock()

	if req.UserId != "user-101" || req.EventType != "spike" || req.EventValue != 999.5 || !req.IsAnomaly || req.TraceId != "trace-outbox-101" || req.Timestamp != ts.Unix() {
		t.Fatalf("unexpected AlertRequest payload: %+v", req)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.completedIDs) != 1 || store.completedIDs[0] != 101 {
		t.Fatalf("expected CompleteAlertOutbox([101]), got %v", store.completedIDs)
	}
	if len(store.rescheduled) != 0 {
		t.Fatalf("expected 0 reschedules, got %v", store.rescheduled)
	}
}

func TestOutboxRelay_ExtractsW3CTraceparent(t *testing.T) {
	prevProp := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	defer otel.SetTextMapPropagator(prevProp)

	const expectedTraceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	traceparent := "00-" + expectedTraceID + "-00f067aa0ba902b7-01"

	store := newMockOutboxStore([]OutboxAlertRecord{
		{
			ID: 202,
			OutboxAlert: OutboxAlert{
				TraceID:        "trace-w3c-202",
				UserID:         "user-202",
				EventType:      "anomaly",
				EventValue:     300.0,
				EventTimestamp: time.Now().UTC(),
				Traceparent:    traceparent,
				Tracestate:     "rojo=00f067aa0ba902b7",
			},
		},
	})
	client := &scriptedNotificationClient{}

	relay := NewOutboxRelay(store, client, outboxTestLogger())
	relay.workers = 1
	relay.pollInterval = 10 * time.Second
	relay.Start()
	defer relay.Stop()

	relay.Notify()

	select {
	case <-store.doneSignal:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for OutboxRelay dispatch")
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.sentCtxs) != 1 {
		t.Fatalf("expected 1 SendAlert ctx, got %d", len(client.sentCtxs))
	}

	sc := trace.SpanContextFromContext(client.sentCtxs[0])
	if !sc.IsValid() {
		t.Fatal("expected valid SpanContext extracted on SendAlert ctx")
	}
	if sc.TraceID().String() != expectedTraceID {
		t.Fatalf("expected TraceID %s, got %s", expectedTraceID, sc.TraceID().String())
	}
	if got := sc.TraceState().Get("rojo"); got != "00f067aa0ba902b7" {
		t.Fatalf("expected tracestate rojo=00f067aa0ba902b7, got %q", got)
	}
}

func TestOutboxRelay_FailureReschedulesAndMarksDeadAtMaxAttempts(t *testing.T) {
	store := newMockOutboxStore(
		[]OutboxAlertRecord{
			{
				ID: 301,
				OutboxAlert: OutboxAlert{
					TraceID:        "trace-retry-1",
					UserID:         "user-301",
					EventType:      "spike",
					EventValue:     500.0,
					EventTimestamp: time.Now().UTC(),
				},
				Attempts:   0,
				LeaseToken: 11,
			},
			{
				ID: 302,
				OutboxAlert: OutboxAlert{
					TraceID:        "trace-dead-2",
					UserID:         "user-302",
					EventType:      "spike",
					EventValue:     600.0,
					EventTimestamp: time.Now().UTC(),
				},
				Attempts:   9, // maxAttempts=10 -> nextAttempts=10 -> dead=true
				LeaseToken: 12,
			},
		},
	)

	var calls atomic.Int32
	client := &scriptedNotificationClient{
		fn: func(ctx context.Context, in *eventpb.AlertRequest) (*eventpb.AlertResponse, error) {
			if calls.Add(1) == 1 {
				return nil, errors.New("rpc unavailable")
			}
			// Also treat Success=false as a failure
			return &eventpb.AlertResponse{Success: false, Message: "rejected"}, nil
		},
	}

	relay := NewOutboxRelay(store, client, outboxTestLogger())
	relay.workers = 1
	relay.pollInterval = 10 * time.Second
	relay.Start()
	defer relay.Stop()

	before := time.Now().UTC()
	relay.Notify()

	for i := 0; i < 2; i++ {
		select {
		case <-store.doneSignal:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for reschedule %d", i+1)
		}
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.completedIDs) != 0 {
		t.Fatalf("expected 0 completed alerts on failure, got %v", store.completedIDs)
	}
	if len(store.rescheduled) != 2 {
		t.Fatalf("expected 2 reschedule calls, got %d", len(store.rescheduled))
	}

	first := store.rescheduled[0]
	if first.id != 301 || first.leaseToken != 11 || first.attempts != 1 || first.dead {
		t.Errorf("unexpected first reschedule: %+v", first)
	}
	if !first.nextAttempt.After(before) {
		t.Errorf("expected nextAttempt %v to be after %v", first.nextAttempt, before)
	}
	if first.lastErr == "" {
		t.Errorf("expected non-empty lastErr on first reschedule")
	}

	second := store.rescheduled[1]
	if second.id != 302 || second.leaseToken != 12 || second.attempts != 10 || !second.dead {
		t.Errorf("expected second reschedule (attempts=10) to mark dead=true, got %+v", second)
	}
	if second.lastErr == "" {
		t.Errorf("expected non-empty lastErr on second reschedule")
	}
}

func TestOutboxRelay_StopCancelsInFlightAndIsIdempotent(t *testing.T) {
	started := make(chan struct{}, 1)
	store := newMockOutboxStore([]OutboxAlertRecord{
		{
			ID: 401,
			OutboxAlert: OutboxAlert{
				TraceID:        "trace-hang",
				UserID:         "user-401",
				EventType:      "spike",
				EventValue:     700.0,
				EventTimestamp: time.Now().UTC(),
			},
		},
	})
	client := &scriptedNotificationClient{
		fn: func(ctx context.Context, in *eventpb.AlertRequest) (*eventpb.AlertResponse, error) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}

	relay := NewOutboxRelay(store, client, outboxTestLogger())
	relay.workers = 1
	relay.pollInterval = 10 * time.Second
	relay.rpcTimeout = 30 * time.Second
	relay.Start()
	relay.Start() // idempotent Start

	relay.Notify()

	select {
	case <-started:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for in-flight SendAlert to start")
	}

	stopStart := time.Now()
	relay.Stop()
	relay.Stop() // idempotent Stop
	if elapsed := time.Since(stopStart); elapsed > 1*time.Second {
		t.Fatalf("expected Stop() to cancel in-flight SendAlert promptly, took %v", elapsed)
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.rescheduled) != 0 {
		t.Fatalf("expected 0 RescheduleAlertOutbox calls when SendAlert fails due to shutdown, got %d (%+v)", len(store.rescheduled), store.rescheduled)
	}
}

func TestOutboxRelay_CompleteAfterShutdownUsesUncanceledBoundedContext(t *testing.T) {
	store := newMockOutboxStore([]OutboxAlertRecord{
		{
			ID:         501,
			LeaseToken: 21,
			OutboxAlert: OutboxAlert{
				TraceID:        "trace-complete-shutdown",
				UserID:         "user-501",
				EventType:      "spike",
				EventValue:     800.0,
				EventTimestamp: time.Now().UTC(),
			},
		},
	})

	var relay *OutboxRelay
	client := &scriptedNotificationClient{
		fn: func(ctx context.Context, in *eventpb.AlertRequest) (*eventpb.AlertResponse, error) {
			// Simulate Stop() cancelling relay.ctx right as SendAlert succeeds.
			relay.cancel()
			return &eventpb.AlertResponse{Success: true, Message: "delivered"}, nil
		},
	}

	relay = NewOutboxRelay(store, client, outboxTestLogger())
	relay.workers = 1
	relay.pollInterval = 10 * time.Second
	relay.Start()
	defer relay.Stop()

	relay.Notify()

	select {
	case <-store.doneSignal:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for CompleteAlertOutbox")
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.completedIDs) != 1 || store.completedIDs[0] != 501 {
		t.Fatalf("expected CompleteAlertOutbox([501]), got %v", store.completedIDs)
	}
	if len(store.completedLeaseTokens) != 1 || store.completedLeaseTokens[0] != 21 {
		t.Fatalf("expected leaseToken [21], got %v", store.completedLeaseTokens)
	}
	if len(store.completedCtxErrs) != 1 || store.completedCtxErrs[0] != nil {
		t.Fatalf("expected CompleteAlertOutbox to receive uncanceled context, got ctx.Err()=%v", store.completedCtxErrs)
	}
}

func TestOutboxRelay_DrainsMultipleFullBatchesWithoutExtraNotify(t *testing.T) {
	now := time.Now().UTC()
	store := newMockOutboxStore(
		[]OutboxAlertRecord{
			{ID: 601, LeaseToken: 1, OutboxAlert: OutboxAlert{TraceID: "t-601", UserID: "u-1", EventType: "spike", EventValue: 100, EventTimestamp: now}},
			{ID: 602, LeaseToken: 2, OutboxAlert: OutboxAlert{TraceID: "t-602", UserID: "u-2", EventType: "spike", EventValue: 100, EventTimestamp: now}},
		},
		[]OutboxAlertRecord{
			{ID: 603, LeaseToken: 3, OutboxAlert: OutboxAlert{TraceID: "t-603", UserID: "u-3", EventType: "spike", EventValue: 100, EventTimestamp: now}},
		},
	)
	client := &scriptedNotificationClient{}

	relay := NewOutboxRelay(store, client, outboxTestLogger())
	relay.workers = 1
	relay.batchSize = 2
	relay.pollInterval = 10 * time.Second
	relay.Start()
	defer relay.Stop()

	relay.Notify()

	for i := 0; i < 3; i++ {
		select {
		case <-store.doneSignal:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for completion %d/3", i+1)
		}
	}

	store.mu.Lock()
	defer store.mu.Unlock()
	if store.claimCalls != 2 {
		t.Fatalf("expected 2 claim calls to drain full + partial batch, got %d", store.claimCalls)
	}
	if len(store.completedIDs) != 3 {
		t.Fatalf("expected 3 completed alerts, got %v", store.completedIDs)
	}
	if len(store.completedLeaseTokens) != 3 || store.completedLeaseTokens[0] != 1 || store.completedLeaseTokens[1] != 2 || store.completedLeaseTokens[2] != 3 {
		t.Fatalf("expected lease tokens [1 2 3], got %v", store.completedLeaseTokens)
	}
}

func TestOutboxRelay_DefaultLeaseExceedsWorstCaseBatchDuration(t *testing.T) {
	maxBatchDuration := time.Duration(defaultOutboxBatchSize) * (defaultOutboxRPCTimeout + defaultOutboxDBTimeout)
	if maxBatchDuration >= defaultOutboxLeaseTTL {
		t.Fatalf("worst-case sequential batch duration (%v) must be strictly less than lease TTL (%v)",
			maxBatchDuration, defaultOutboxLeaseTTL)
	}
}

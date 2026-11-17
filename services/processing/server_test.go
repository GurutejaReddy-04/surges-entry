package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	eventpb "surges-entry/proto/gen/event"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

type mockHotStateStore struct {
	mu               sync.Mutex
	returnAvg        *float64
	calledUser       string
	calledValue      float64
	calledTrace      string
	invocations      int
	committedUser    string
	committedValue   float64
	committedAnomaly bool
	committedCount   int
	commitErr        error
}

func (m *mockHotStateStore) ComputeAverage(ctx context.Context, userID string, traceID string) *float64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.invocations++
	m.calledUser = userID
	m.calledTrace = traceID
	return m.returnAvg
}

func (m *mockHotStateStore) CommitEvent(ctx context.Context, userID string, value float64, isAnomaly bool, traceID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.committedCount++
	m.committedUser = userID
	m.committedValue = value
	m.committedAnomaly = isAnomaly
	return m.commitErr
}

func (m *mockHotStateStore) Close() error {
	return nil
}

type mockEventRepository struct {
	mu                sync.Mutex
	savedRecord       *ProcessedEventRecord
	savedAlert        *OutboxAlert
	saveResult        SaveResult
	saveResultSet     bool
	returnErr         error
	isDuplicate       bool
	redisCommitted    bool
	markRedisCalls    int
	markRedisTraceIDs []string
	markRedisErr      error
	pingErr           error
}

func (m *mockEventRepository) SaveProcessedEvent(ctx context.Context, record *ProcessedEventRecord, alert *OutboxAlert) (SaveResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.savedRecord = record
	m.savedAlert = alert
	if m.returnErr != nil {
		return SaveResult{}, m.returnErr
	}
	if m.saveResultSet {
		return m.saveResult, nil
	}
	if m.isDuplicate {
		return SaveResult{Inserted: false, RedisCommitted: m.redisCommitted}, nil
	}
	return SaveResult{Inserted: true, RedisCommitted: false}, nil
}

func (m *mockEventRepository) Ping(ctx context.Context) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pingErr
}

func (m *mockEventRepository) MarkRedisCommitted(ctx context.Context, traceID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.markRedisCalls++
	m.markRedisTraceIDs = append(m.markRedisTraceIDs, traceID)
	return m.markRedisErr
}

func (m *mockEventRepository) ClaimAlertOutbox(ctx context.Context, limit int, leaseTTL time.Duration) ([]OutboxAlertRecord, error) {
	return nil, nil
}

func (m *mockEventRepository) CompleteAlertOutbox(ctx context.Context, id int64, leaseToken int64) error {
	return nil
}

func (m *mockEventRepository) RescheduleAlertOutbox(ctx context.Context, id int64, leaseToken int64, attempts int, nextAttempt time.Time, lastErr string, dead bool) error {
	return nil
}

func (m *mockEventRepository) Close() {}

type mockAlertNotifier struct {
	notifyCount atomic.Int32
}

func (m *mockAlertNotifier) Notify() {
	m.notifyCount.Add(1)
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func testConfig() Config {
	return Config{
		FallbackThreshold:   1000.0,
		DeviationMultiplier: 1.5,
		RedisWindowSize:     10,
	}
}

func TestProcessEvent_SuccessWithRollingAvgAndOutboxNotification(t *testing.T) {
	avg := 50.0
	mockHotState := &mockHotStateStore{returnAvg: &avg}
	mockRepo := &mockEventRepository{}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	// 1. Non-anomalous event: value 60 <= 50.0 * 1.5 (75.0) -> No outbox alert or Notify()
	reqNormal := &eventpb.Event{
		UserId:    "user-100",
		EventType: "transaction",
		Value:     60.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-normal-1",
	}

	resNormal, err := processor.ProcessEvent(context.Background(), reqNormal)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !resNormal.Success {
		t.Errorf("expected success=true")
	}
	if resNormal.IsAnomaly {
		t.Errorf("expected is_anomaly=false for normal value")
	}

	mockRepo.mu.Lock()
	if mockRepo.savedAlert != nil {
		t.Errorf("expected nil OutboxAlert for normal event, got %+v", mockRepo.savedAlert)
	}
	if mockRepo.markRedisCalls != 1 {
		t.Errorf("expected 1 MarkRedisCommitted call, got %d", mockRepo.markRedisCalls)
	}
	mockRepo.mu.Unlock()

	if mockNotifier.notifyCount.Load() != 0 {
		t.Errorf("expected 0 Notify calls for normal event, got %d", mockNotifier.notifyCount.Load())
	}
	if mockHotState.committedAnomaly {
		t.Errorf("expected committedAnomaly=false for normal value")
	}

	// 2. Anomalous event: value 80 > 50.0 * 1.5 (75.0) -> OutboxAlert saved + Notify() called
	reqAnomaly := &eventpb.Event{
		UserId:    "user-100",
		EventType: "transaction",
		Value:     80.0,
		Timestamp: 1700000200,
		TraceId:   "trace-anomaly-1",
	}

	resAnomaly, err := processor.ProcessEvent(context.Background(), reqAnomaly)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !resAnomaly.IsAnomaly {
		t.Errorf("expected is_anomaly=true for anomaly value")
	}
	if !mockHotState.committedAnomaly {
		t.Errorf("expected committedAnomaly=true for anomaly value")
	}

	mockRepo.mu.Lock()
	alert := mockRepo.savedAlert
	markCalls := mockRepo.markRedisCalls
	mockRepo.mu.Unlock()

	if alert == nil {
		t.Fatal("expected non-nil OutboxAlert passed to SaveProcessedEvent for anomaly")
	}
	if alert.UserID != "user-100" || alert.EventType != "transaction" || alert.EventValue != 80.0 || alert.TraceID != "trace-anomaly-1" {
		t.Errorf("unexpected OutboxAlert payload: %+v", alert)
	}
	if alert.EventTimestamp.Unix() != 1700000200 {
		t.Errorf("expected OutboxAlert timestamp 1700000200, got %d", alert.EventTimestamp.Unix())
	}
	if markCalls != 2 {
		t.Errorf("expected 2 MarkRedisCommitted calls, got %d", markCalls)
	}
	if mockNotifier.notifyCount.Load() != 1 {
		t.Fatalf("expected 1 Notify call for anomaly, got %d", mockNotifier.notifyCount.Load())
	}
}

func TestProcessEvent_AnomalyPopulatesOutboxW3CTraceContext(t *testing.T) {
	prevProp := otel.GetTextMapPropagator()
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))
	defer otel.SetTextMapPropagator(prevProp)

	avg := 50.0
	mockHotState := &mockHotStateStore{returnAvg: &avg}
	mockRepo := &mockEventRepository{}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	traceIDHex := "4bf92f3577b34da6a3ce929d0e0e4736"
	traceID, _ := trace.TraceIDFromHex(traceIDHex)
	ts, err := trace.ParseTraceState("rojo=00f067aa0ba902b7")
	if err != nil {
		t.Fatalf("failed to parse trace state: %v", err)
	}
	spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    traceID,
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
		TraceState: ts,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanCtx)

	reqAnomaly := &eventpb.Event{
		UserId:    "user-otel-test",
		EventType: "transaction",
		Value:     150.0,
		Timestamp: time.Now().Unix(),
		TraceId:   traceIDHex,
	}

	if _, err := processor.ProcessEvent(ctx, reqAnomaly); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	mockRepo.mu.Lock()
	alert := mockRepo.savedAlert
	mockRepo.mu.Unlock()

	if alert == nil {
		t.Fatal("expected non-nil OutboxAlert")
	}
	expectedTraceparent := "00-" + traceIDHex + "-0102030405060708-01"
	if alert.Traceparent != expectedTraceparent {
		t.Errorf("expected Traceparent %q, got %q", expectedTraceparent, alert.Traceparent)
	}
	if alert.Tracestate != "rojo=00f067aa0ba902b7" {
		t.Errorf("expected Tracestate %q, got %q", "rojo=00f067aa0ba902b7", alert.Tracestate)
	}
	if mockNotifier.notifyCount.Load() != 1 {
		t.Errorf("expected 1 Notify call, got %d", mockNotifier.notifyCount.Load())
	}
}

func TestProcessEvent_DuplicateReplayWithUncommittedRedisRecoversHotState(t *testing.T) {
	avg := 50.0
	mockHotState := &mockHotStateStore{returnAvg: &avg}
	mockRepo := &mockEventRepository{
		saveResultSet: true,
		saveResult: SaveResult{
			Inserted:       false,
			RedisCommitted: false,
		},
	}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	req := &eventpb.Event{
		UserId:    "user-recover",
		EventType: "transaction",
		Value:     500.0, // Anomaly
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-recover-redis",
	}

	res, err := processor.ProcessEvent(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error on recovery replay: %v", err)
	}
	if !res.Success {
		t.Fatal("expected success=true")
	}

	if mockHotState.committedCount != 1 {
		t.Fatalf("expected 1 Redis CommitEvent call for uncommitted duplicate replay, got %d", mockHotState.committedCount)
	}
	mockRepo.mu.Lock()
	markCalls := mockRepo.markRedisCalls
	markTraceIDs := append([]string(nil), mockRepo.markRedisTraceIDs...)
	mockRepo.mu.Unlock()
	if markCalls != 1 || len(markTraceIDs) != 1 || markTraceIDs[0] != "trace-recover-redis" {
		t.Fatalf("expected MarkRedisCommitted(['trace-recover-redis']), got calls=%d ids=%v", markCalls, markTraceIDs)
	}
	if mockNotifier.notifyCount.Load() != 0 {
		t.Fatalf("expected 0 Notify calls on duplicate replay, got %d", mockNotifier.notifyCount.Load())
	}

	t.Run("preserves persisted is_anomaly verdict on replay when Redis is degraded or average shifted", func(t *testing.T) {
		mockHotState := &mockHotStateStore{returnAvg: nil}
		mockRepo := &mockEventRepository{
			saveResultSet: true,
			saveResult: SaveResult{
				Inserted:       false,
				RedisCommitted: false,
				IsAnomaly:      true,
			},
		}
		mockNotifier := &mockAlertNotifier{}
		processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

		// Value 50.0 < FallbackThreshold (1000.0) so re-evaluation would yield false if DB verdict were ignored.
		res, err := processor.ProcessEvent(context.Background(), &eventpb.Event{
			UserId:    "user-recover-anom",
			EventType: "spike",
			Value:     50.0,
			Timestamp: time.Now().Unix(),
			TraceId:   "trace-recover-persisted-anom",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !res.IsAnomaly {
			t.Fatalf("expected persisted IsAnomaly=true on replay, got false")
		}
		if !mockHotState.committedAnomaly {
			t.Fatalf("expected CommitEvent to receive persisted isAnomaly=true so outlier is not pushed into window")
		}
	})
}

func TestProcessEvent_DuplicateReplayWithCommittedRedisSkipsCommitAndNotify(t *testing.T) {
	avg := 50.0
	mockHotState := &mockHotStateStore{returnAvg: &avg}
	mockRepo := &mockEventRepository{
		saveResultSet: true,
		saveResult: SaveResult{
			Inserted:       false,
			RedisCommitted: true,
		},
	}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	req := &eventpb.Event{
		UserId:    "user-dup-committed",
		EventType: "transaction",
		Value:     500.0, // Anomaly
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-already-committed",
	}

	res, err := processor.ProcessEvent(context.Background(), req)
	if err != nil {
		t.Fatalf("unexpected error on duplicate replay: %v", err)
	}
	if !res.Success {
		t.Fatal("expected success=true")
	}
	if mockHotState.committedCount != 0 {
		t.Fatalf("expected 0 Redis CommitEvent calls when RedisCommitted=true, got %d", mockHotState.committedCount)
	}
	mockRepo.mu.Lock()
	markCalls := mockRepo.markRedisCalls
	mockRepo.mu.Unlock()
	if markCalls != 0 {
		t.Fatalf("expected 0 MarkRedisCommitted calls when RedisCommitted=true, got %d", markCalls)
	}
	if mockNotifier.notifyCount.Load() != 0 {
		t.Fatalf("expected 0 Notify calls for duplicate anomaly, got %d", mockNotifier.notifyCount.Load())
	}
}

func TestProcessEvent_CommitEventFailureSkipsMarkRedisCommitted(t *testing.T) {
	avg := 50.0
	mockHotState := &mockHotStateStore{
		returnAvg: &avg,
		commitErr: errors.New("redis connection refused"),
	}
	mockRepo := &mockEventRepository{
		saveResultSet: true,
		saveResult: SaveResult{
			Inserted:       true,
			RedisCommitted: false,
		},
	}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	req := &eventpb.Event{
		UserId:    "user-redis-fail",
		EventType: "transaction",
		Value:     500.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-redis-fail",
	}

	res, err := processor.ProcessEvent(context.Background(), req)
	if err != nil {
		t.Fatalf("expected RPC to succeed when Redis CommitEvent fails after DB commit, got %v", err)
	}
	if !res.Success {
		t.Fatal("expected success=true")
	}
	if mockHotState.committedCount != 3 {
		t.Fatalf("expected 3 CommitEvent retry attempts, got %d", mockHotState.committedCount)
	}
	mockRepo.mu.Lock()
	markCalls := mockRepo.markRedisCalls
	mockRepo.mu.Unlock()
	if markCalls != 0 {
		t.Fatalf("expected MarkRedisCommitted NOT to be called when CommitEvent fails, got %d calls", markCalls)
	}
	// Newly inserted anomaly still wakes OutboxRelay because alert_outbox was committed in Postgres.
	if mockNotifier.notifyCount.Load() != 1 {
		t.Fatalf("expected 1 Notify call for newly inserted anomaly, got %d", mockNotifier.notifyCount.Load())
	}
}

func TestProcessEvent_MarkRedisCommittedErrorDoesNotFailRPC(t *testing.T) {
	avg := 50.0
	mockHotState := &mockHotStateStore{returnAvg: &avg}
	mockRepo := &mockEventRepository{
		markRedisErr: errors.New("temporary db error"),
	}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	res, err := processor.ProcessEvent(context.Background(), &eventpb.Event{
		UserId:    "user-mark-warn",
		EventType: "transaction",
		Value:     60.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-mark-warn",
	})
	if err != nil {
		t.Fatalf("expected RPC to succeed even if MarkRedisCommitted returns error, got %v", err)
	}
	if !res.Success {
		t.Fatal("expected success=true")
	}
	mockRepo.mu.Lock()
	markCalls := mockRepo.markRedisCalls
	mockRepo.mu.Unlock()
	if markCalls != 1 {
		t.Fatalf("expected 1 MarkRedisCommitted call, got %d", markCalls)
	}
}

func TestProcessEvent_NilAlertNotifierSafe(t *testing.T) {
	avg := 50.0
	mockHotState := &mockHotStateStore{returnAvg: &avg}
	mockRepo := &mockEventRepository{}

	processor := NewEventProcessor(mockHotState, mockRepo, nil, testConfig(), testLogger())

	res, err := processor.ProcessEvent(context.Background(), &eventpb.Event{
		UserId:    "user-nil-notifier",
		EventType: "transaction",
		Value:     500.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-nil-notifier",
	})
	if err != nil {
		t.Fatalf("expected no error with nil alertNotifier, got %v", err)
	}
	if !res.Success || !res.IsAnomaly {
		t.Fatalf("expected success=true and is_anomaly=true, got %+v", res)
	}
}

func TestProcessEvent_GracefulDegradationOnRedisFailure(t *testing.T) {
	mockHotState := &mockHotStateStore{returnAvg: nil} // nil simulates Redis down
	mockRepo := &mockEventRepository{}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	// Value 1500.0 > FallbackThreshold (1000.0) -> Fallback detects anomaly
	reqFallbackAnomaly := &eventpb.Event{
		UserId:    "user-102",
		EventType: "payment",
		Value:     1500.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-degraded-anomaly",
	}

	res, err := processor.ProcessEvent(context.Background(), reqFallbackAnomaly)
	if err != nil {
		t.Fatalf("expected success under degraded Redis mode, got %v", err)
	}
	if !res.IsAnomaly {
		t.Errorf("expected fallback logic to detect anomaly for 1500.0 > 1000.0")
	}

	mockRepo.mu.Lock()
	defer mockRepo.mu.Unlock()
	if mockRepo.savedRecord == nil {
		t.Fatal("expected saved record in repository")
	}
	if mockRepo.savedRecord.RollingAvg != nil {
		t.Errorf("expected rolling_avg to be nil in DB when Redis fails, got %v", *mockRepo.savedRecord.RollingAvg)
	}
	if mockRepo.savedAlert == nil {
		t.Errorf("expected OutboxAlert to be passed for fallback anomaly")
	}
	if mockNotifier.notifyCount.Load() != 1 {
		t.Errorf("expected 1 Notify call, got %d", mockNotifier.notifyCount.Load())
	}
}

func TestProcessEvent_DatabaseFailureReturnsGRPCError(t *testing.T) {
	avg := 50.0
	mockHotState := &mockHotStateStore{returnAvg: &avg}
	mockRepo := &mockEventRepository{
		returnErr: errors.New("connection to PostgreSQL pool timed out"),
	}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	req := &eventpb.Event{
		UserId:    "user-103",
		EventType: "click",
		Value:     10.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-db-err",
	}

	res, err := processor.ProcessEvent(context.Background(), req)
	if err == nil {
		t.Fatal("expected gRPC error when DB fails after retries, got nil")
	}
	if res != nil {
		t.Errorf("expected nil response on error, got %v", res)
	}

	st, ok := status.FromError(err)
	if !ok {
		t.Fatalf("expected gRPC status error, got %v", err)
	}
	if st.Code() != codes.Unavailable {
		t.Errorf("expected code Unavailable, got %v", st.Code())
	}

	if mockHotState.committedCount != 0 {
		t.Errorf("expected 0 Redis commits when DB fails, got %d", mockHotState.committedCount)
	}
	if mockNotifier.notifyCount.Load() != 0 {
		t.Errorf("expected 0 Notify calls when DB fails, got %d", mockNotifier.notifyCount.Load())
	}
}

func TestProcessEvent_ValidationErrors(t *testing.T) {
	processor := NewEventProcessor(&mockHotStateStore{}, &mockEventRepository{}, &mockAlertNotifier{}, testConfig(), testLogger())

	tests := []struct {
		name string
		req  *eventpb.Event
	}{
		{
			name: "nil request",
			req:  nil,
		},
		{
			name: "missing user_id",
			req: &eventpb.Event{
				UserId:    "",
				EventType: "click",
				Value:     10.0,
				Timestamp: time.Now().Unix(),
			},
		},
		{
			name: "numeric overflow poison pill (value >= 1e8)",
			req: &eventpb.Event{
				UserId:    "u-overflow",
				EventType: "click",
				Value:     100000000.0,
				Timestamp: time.Now().Unix(),
			},
		},
		{
			name: "numeric underflow poison pill (value <= -1e8)",
			req: &eventpb.Event{
				UserId:    "u-underflow",
				EventType: "click",
				Value:     -100000000.0,
				Timestamp: time.Now().Unix(),
			},
		},
		{
			name: "NaN value poison pill",
			req: &eventpb.Event{
				UserId:    "u-nan",
				EventType: "click",
				Value:     math.NaN(),
				Timestamp: time.Now().Unix(),
			},
		},
		{
			name: "Inf value poison pill",
			req: &eventpb.Event{
				UserId:    "u-inf",
				EventType: "click",
				Value:     math.Inf(1),
				Timestamp: time.Now().Unix(),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := processor.ProcessEvent(context.Background(), tt.req)
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tt.name)
			}
			st, ok := status.FromError(err)
			if !ok || st.Code() != codes.InvalidArgument {
				t.Errorf("expected code InvalidArgument for %s, got %v", tt.name, st.Code())
			}
		})
	}
}

func TestHealthCheck(t *testing.T) {
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(eventpb.ProcessingService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)

	resp, err := healthServer.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{
		Service: eventpb.ProcessingService_ServiceDesc.ServiceName,
	})
	if err != nil {
		t.Fatalf("health check failed: %v", err)
	}

	if resp.Status != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Errorf("expected status SERVING, got %v", resp.Status)
	}
}

type memoryHotStateStore struct {
	window []float64
}

func (m *memoryHotStateStore) ComputeAverage(ctx context.Context, userID string, traceID string) *float64 {
	if len(m.window) == 0 {
		return nil
	}
	sum := 0.0
	for _, v := range m.window {
		sum += v
	}
	avg := sum / float64(len(m.window))
	return &avg
}

func (m *memoryHotStateStore) CommitEvent(ctx context.Context, userID string, value float64, isAnomaly bool, traceID string) error {
	if !isAnomaly {
		m.window = append(m.window, value)
	}
	return nil
}

func (m *memoryHotStateStore) Close() error {
	return nil
}

func TestEdgeCase_OutlierFiltering_SubsequentEventsCleanBaseline(t *testing.T) {
	memStore := &memoryHotStateStore{window: make([]float64, 0)}
	mockRepo := &mockEventRepository{}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(memStore, mockRepo, mockNotifier, testConfig(), testLogger())

	// 1. First event: Outlier 5000.0 on cold start
	ev1 := &eventpb.Event{
		UserId:    "user-edge",
		EventType: "txn",
		Value:     5000.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-outlier-1",
	}
	res1, err := processor.ProcessEvent(context.Background(), ev1)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !res1.IsAnomaly {
		t.Errorf("expected first event 5000.0 to be detected as anomaly via Tier 2 fallback")
	}
	if len(memStore.window) != 0 {
		t.Errorf("expected 0 items in window after anomaly event, got %d", len(memStore.window))
	}

	// 2. Second event: Normal 100.0. Should evaluate against clean baseline (not 5000!)
	ev2 := &eventpb.Event{
		UserId:    "user-edge",
		EventType: "txn",
		Value:     100.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-normal-2",
	}
	res2, err := processor.ProcessEvent(context.Background(), ev2)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res2.IsAnomaly {
		t.Errorf("expected 100.0 to be normal, got is_anomaly=true")
	}
	if len(memStore.window) != 1 || memStore.window[0] != 100.0 {
		t.Errorf("expected window to contain [100.0], got %v", memStore.window)
	}

	// 3. Third event: Normal 110.0 (within 100 * 1.5 = 150)
	ev3 := &eventpb.Event{
		UserId:    "user-edge",
		EventType: "txn",
		Value:     110.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-normal-3",
	}
	res3, err := processor.ProcessEvent(context.Background(), ev3)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res3.IsAnomaly {
		t.Errorf("expected 110.0 to be normal against 100.0 rolling baseline, got is_anomaly=true")
	}
	if len(memStore.window) != 2 {
		t.Errorf("expected 2 items in window, got %d", len(memStore.window))
	}
}

func TestEdgeCase_DualWrite_DBFailureLeavesRedisUnmutated(t *testing.T) {
	mockHotState := &mockHotStateStore{}
	mockRepo := &mockEventRepository{
		returnErr: errors.New("simulated postgres connection refused"),
	}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	req := &eventpb.Event{
		UserId:    "user-db-fail",
		EventType: "txn",
		Value:     50.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-db-fail",
	}

	res, err := processor.ProcessEvent(context.Background(), req)
	if err == nil {
		t.Fatal("expected error on DB failure, got nil")
	}
	if res != nil {
		t.Errorf("expected nil response on error")
	}

	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.Unavailable {
		t.Errorf("expected codes.Unavailable, got %v", err)
	}

	if mockHotState.committedCount != 0 {
		t.Fatalf("DUAL WRITE VIOLATION: Redis CommitEvent was called %d times despite DB failure!", mockHotState.committedCount)
	}
}

func TestProcessEvent_PreservesCallerTraceIDUnderActiveOTelSpan(t *testing.T) {
	avg := 50.0
	mockHotState := &mockHotStateStore{returnAvg: &avg}
	mockRepo := &mockEventRepository{}
	mockNotifier := &mockAlertNotifier{}

	processor := NewEventProcessor(mockHotState, mockRepo, mockNotifier, testConfig(), testLogger())

	otelHex := "4bf92f3577b34da6a3ce929d0e0e4736"
	otelTID, _ := trace.TraceIDFromHex(otelHex)
	spanCtx := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    otelTID,
		SpanID:     trace.SpanID{1, 2, 3, 4, 5, 6, 7, 8},
		TraceFlags: trace.FlagsSampled,
	})
	ctx := trace.ContextWithSpanContext(context.Background(), spanCtx)

	req := &eventpb.Event{
		UserId:    "user-idemp",
		EventType: "transaction",
		Value:     60.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "stable-replay-key-42",
	}

	if _, err := processor.ProcessEvent(ctx, req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	mockRepo.mu.Lock()
	defer mockRepo.mu.Unlock()
	if mockRepo.savedRecord.TraceID != "stable-replay-key-42" {
		t.Fatalf("expected caller trace_id 'stable-replay-key-42' to be preserved, got %q", mockRepo.savedRecord.TraceID)
	}
}

type cancelOnFirstCommitStore struct {
	cancel  context.CancelFunc
	commits atomic.Int32
}

func (c *cancelOnFirstCommitStore) ComputeAverage(ctx context.Context, userID, traceID string) *float64 {
	return nil
}
func (c *cancelOnFirstCommitStore) CommitEvent(ctx context.Context, userID string, value float64, isAnomaly bool, traceID string) error {
	c.commits.Add(1)
	c.cancel()
	return errors.New("redis timeout")
}
func (c *cancelOnFirstCommitStore) Close() error { return nil }

func TestProcessEvent_RedisCommitRetryStopsImmediatelyOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	store := &cancelOnFirstCommitStore{cancel: cancel}
	repo := &mockEventRepository{}
	processor := NewEventProcessor(store, repo, nil, testConfig(), testLogger())

	req := &eventpb.Event{
		UserId:    "user-cancel",
		EventType: "click",
		Value:     10.0,
		Timestamp: time.Now().Unix(),
		TraceId:   "trace-cancel",
	}

	if _, err := processor.ProcessEvent(ctx, req); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if store.commits.Load() != 1 {
		t.Fatalf("expected CommitEvent retry loop to stop immediately on ctx cancel (1 call), got %d", store.commits.Load())
	}
}

type overlapDetectingHotState struct {
	mu       sync.Mutex
	inFlight map[string]int
	overlaps atomic.Int32
}

func (o *overlapDetectingHotState) ComputeAverage(ctx context.Context, userID, traceID string) *float64 {
	o.mu.Lock()
	o.inFlight[userID]++
	if o.inFlight[userID] > 1 {
		o.overlaps.Add(1)
	}
	o.mu.Unlock()
	time.Sleep(2 * time.Millisecond)
	return nil
}

func (o *overlapDetectingHotState) CommitEvent(ctx context.Context, userID string, value float64, isAnomaly bool, traceID string) error {
	o.mu.Lock()
	o.inFlight[userID]--
	o.mu.Unlock()
	return nil
}

func (o *overlapDetectingHotState) Close() error { return nil }

func TestProcessEvent_PerUserConcurrencySerialization(t *testing.T) {
	store := &overlapDetectingHotState{inFlight: make(map[string]int)}
	repo := &mockEventRepository{}
	processor := NewEventProcessor(store, repo, nil, testConfig(), testLogger())

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			_, err := processor.ProcessEvent(context.Background(), &eventpb.Event{
				UserId:    "same-user-race",
				EventType: "txn",
				Value:     10.0,
				Timestamp: time.Now().Unix(),
			})
			if err != nil {
				t.Errorf("goroutine %d failed: %v", idx, err)
			}
		}(i)
	}
	wg.Wait()

	if overlaps := store.overlaps.Load(); overlaps != 0 {
		t.Fatalf("detected %d concurrent Read->Commit overlaps for the same user_id", overlaps)
	}
}

func TestProcessEvent_RejectsEmptyEventTypeAndWhitespaceUserID(t *testing.T) {
	processor := NewEventProcessor(&mockHotStateStore{}, &mockEventRepository{}, nil, testConfig(), testLogger())

	if _, err := processor.ProcessEvent(context.Background(), &eventpb.Event{UserId: "   ", EventType: "txn", Value: 10}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for whitespace user_id, got %v", err)
	}
	if _, err := processor.ProcessEvent(context.Background(), &eventpb.Event{UserId: "u1", EventType: "   ", Value: 10}); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("expected InvalidArgument for empty event_type, got %v", err)
	}
}

func TestProcessEvent_RejectsNulBytes(t *testing.T) {
	processor := NewEventProcessor(&mockHotStateStore{}, &mockEventRepository{}, nil, testConfig(), testLogger())

	for name, ev := range map[string]*eventpb.Event{
		"nul in user_id":    {UserId: "u\x001", EventType: "txn", Value: 10},
		"nul in event_type": {UserId: "u1", EventType: "tx\x00n", Value: 10},
		"nul in trace_id":   {UserId: "u1", EventType: "txn", TraceId: "tr\x00ace", Value: 10},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := processor.ProcessEvent(context.Background(), ev); status.Code(err) != codes.InvalidArgument {
				t.Fatalf("%s: expected codes.InvalidArgument, got %v", name, err)
			}
		})
	}
}

func TestProcessEvent_LogsAccurateRedisCommittedState(t *testing.T) {
	extractFinalLogEntry := func(t *testing.T, buf *bytes.Buffer) map[string]any {
		t.Helper()
		lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
		if len(lines) == 0 || lines[0] == "" {
			t.Fatal("expected structured JSON log output, got empty buffer")
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(lines[len(lines)-1]), &entry); err != nil {
			t.Fatalf("failed to decode log JSON %q: %v", lines[len(lines)-1], err)
		}
		return entry
	}

	t.Run("fresh event logs redis_committed=true after MarkRedisCommitted succeeds", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
		avg := 50.0
		processor := NewEventProcessor(&mockHotStateStore{returnAvg: &avg}, &mockEventRepository{}, nil, testConfig(), logger)

		_, err := processor.ProcessEvent(context.Background(), &eventpb.Event{
			UserId:    "user-log-fresh",
			EventType: "transaction",
			Value:     60.0,
			Timestamp: time.Now().Unix(),
			TraceId:   "trace-log-fresh",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		entry := extractFinalLogEntry(t, &buf)
		committed, ok := entry["redis_committed"].(bool)
		if !ok || !committed {
			t.Fatalf("expected redis_committed=true in log entry %v", entry)
		}
	})

	t.Run("replay recovery logs redis_committed=true when MarkRedisCommitted succeeds", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
		avg := 50.0
		repo := &mockEventRepository{
			saveResultSet: true,
			saveResult: SaveResult{
				Inserted:       false,
				RedisCommitted: false,
				IsAnomaly:      false,
			},
		}
		processor := NewEventProcessor(&mockHotStateStore{returnAvg: &avg}, repo, nil, testConfig(), logger)

		_, err := processor.ProcessEvent(context.Background(), &eventpb.Event{
			UserId:    "user-log-replay",
			EventType: "transaction",
			Value:     60.0,
			Timestamp: time.Now().Unix(),
			TraceId:   "trace-log-replay",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		entry := extractFinalLogEntry(t, &buf)
		committed, ok := entry["redis_committed"].(bool)
		if !ok || !committed {
			t.Fatalf("expected redis_committed=true on replay recovery, got %v", entry)
		}
	})

	t.Run("commit failure keeps redis_committed=false in log entry", func(t *testing.T) {
		var buf bytes.Buffer
		logger := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
		avg := 50.0
		hotState := &mockHotStateStore{returnAvg: &avg, commitErr: errors.New("redis unavailable")}
		processor := NewEventProcessor(hotState, &mockEventRepository{}, nil, testConfig(), logger)

		_, err := processor.ProcessEvent(context.Background(), &eventpb.Event{
			UserId:    "user-log-fail",
			EventType: "transaction",
			Value:     60.0,
			Timestamp: time.Now().Unix(),
			TraceId:   "trace-log-fail",
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		entry := extractFinalLogEntry(t, &buf)
		committed, ok := entry["redis_committed"].(bool)
		if !ok || committed {
			t.Fatalf("expected redis_committed=false on CommitEvent failure, got %v", entry)
		}
	})
}

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	eventpb "surges-entry/proto/gen/event"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockProcessingClient struct {
	mu           sync.Mutex
	calledEvents []*eventpb.Event
	returnError  error
	returnResp   *eventpb.ProcessResponse
}

func (m *mockProcessingClient) ProcessEvent(ctx context.Context, in *eventpb.Event, opts ...grpc.CallOption) (*eventpb.ProcessResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.calledEvents = append(m.calledEvents, in)
	if m.returnError != nil {
		return nil, m.returnError
	}
	if m.returnResp != nil {
		return m.returnResp, nil
	}
	return &eventpb.ProcessResponse{
		Success:     true,
		Message:     "ok",
		ProcessedAt: time.Now().Unix(),
	}, nil
}

type dlqCall struct {
	topic   string
	msg     *sarama.ConsumerMessage
	reason  string
	traceID string
}

type mockDLQProducer struct {
	mu     sync.Mutex
	calls  []dlqCall
	retErr error
}

func (m *mockDLQProducer) PublishDLQ(ctx context.Context, topic string, msg *sarama.ConsumerMessage, reason string, traceID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, dlqCall{
		topic:   topic,
		msg:     msg,
		reason:  reason,
		traceID: traceID,
	})
	return m.retErr
}

func testLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

func TestProcessSingleMessage_Success(t *testing.T) {
	mockClient := &mockProcessingClient{}
	mockDLQ := &mockDLQProducer{}
	handler := NewIngestionHandler(mockClient, mockDLQ, "events.dlq", testLogger(), 2*time.Second, &ReadinessTracker{})

	rawJSON := `{"user_id":"alice","event_type":"click","value":150.5,"timestamp":1234567890}`
	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 2,
		Offset:    42,
		Key:       []byte("alice"),
		Value:     []byte(rawJSON),
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(mockClient.calledEvents) != 1 {
		t.Fatalf("expected 1 call to gRPC client, got %d", len(mockClient.calledEvents))
	}

	call := mockClient.calledEvents[0]
	if call.UserId != "alice" {
		t.Errorf("expected user_id alice, got %s", call.UserId)
	}
	if call.EventType != "click" {
		t.Errorf("expected event_type click, got %s", call.EventType)
	}
	if call.Value != 150.5 {
		t.Errorf("expected value 150.5, got %f", call.Value)
	}
	if call.Timestamp != 1234567890 {
		t.Errorf("expected timestamp 1234567890, got %d", call.Timestamp)
	}
	if call.TraceId == "" {
		t.Errorf("expected auto-generated trace_id, got empty")
	}
}

func TestProcessSingleMessage_SimulatorRFC3339Timestamp(t *testing.T) {
	mockClient := &mockProcessingClient{}
	handler := NewIngestionHandler(mockClient, &mockDLQProducer{}, "events.dlq", testLogger(), 2*time.Second, &ReadinessTracker{})

	rawJSON := `{"user_id":"user-003","event_type":"transaction","value":99.5,"timestamp":"2026-09-06T22:46:31Z","trace_id":"custom-trace"}`
	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 1,
		Offset:    10,
		Key:       []byte("user-003"),
		Value:     []byte(rawJSON),
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err != nil {
		t.Fatalf("expected no error, got %v", err)
	}

	if len(mockClient.calledEvents) != 1 {
		t.Fatalf("expected 1 call, got %d", len(mockClient.calledEvents))
	}

	call := mockClient.calledEvents[0]
	if call.TraceId != "custom-trace" {
		t.Errorf("expected custom-trace, got %s", call.TraceId)
	}
	if call.Timestamp <= 0 {
		t.Errorf("expected valid parsed unix timestamp, got %d", call.Timestamp)
	}
}

func TestProcessSingleMessage_MalformedJSON_RoutedToDLQ(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	mockClient := &mockProcessingClient{}
	mockDLQ := &mockDLQProducer{}
	handler := NewIngestionHandler(mockClient, mockDLQ, "", logger, 2*time.Second, &ReadinessTracker{})

	payload := []byte(`not-json`)
	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 0,
		Offset:    11,
		Value:     payload,
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err != nil {
		t.Fatalf("expected nil error after DLQ publish, got %v", err)
	}

	if len(mockClient.calledEvents) != 0 {
		t.Errorf("expected 0 gRPC calls for malformed event, got %d", len(mockClient.calledEvents))
	}
	if len(mockDLQ.calls) != 1 {
		t.Fatalf("expected 1 DLQ publish call, got %d", len(mockDLQ.calls))
	}
	if mockDLQ.calls[0].topic != "events.dlq" {
		t.Errorf("expected default DLQ topic events.dlq, got %q", mockDLQ.calls[0].topic)
	}

	var rec map[string]any
	if err := json.Unmarshal(logBuf.Bytes(), &rec); err != nil {
		t.Fatalf("expected JSON log line, got %q: %v", logBuf.String(), err)
	}
	if _, hasRaw := rec["raw_payload"]; hasRaw {
		t.Errorf("log record must not contain unbounded raw_payload field: %v", rec)
	}
	if preview, _ := rec["payload_preview"].(string); preview != "not-json" {
		t.Errorf("expected payload_preview 'not-json', got %q", preview)
	}
}

func TestProcessSingleMessage_MalformedJSON_LongPayloadBoundedLogAndSHA256(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	mockDLQ := &mockDLQProducer{}
	handler := NewIngestionHandler(&mockProcessingClient{}, mockDLQ, "events.dlq", logger, 2*time.Second, &ReadinessTracker{})

	// 400+ bytes containing multi-byte UTF-8 emojis across the 256-byte boundary
	longPayload := []byte(strings.Repeat("a", 240) + strings.Repeat("🔥", 50))
	sum := sha256.Sum256(longPayload)
	expectedSHA := hex.EncodeToString(sum[:])

	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 1,
		Offset:    77,
		Value:     longPayload,
	}

	if err := handler.ProcessSingleMessage(context.Background(), msg); err != nil {
		t.Fatalf("expected nil error after DLQ publish, got %v", err)
	}

	var rec map[string]any
	if err := json.Unmarshal(logBuf.Bytes(), &rec); err != nil {
		t.Fatalf("expected JSON log line, got %q: %v", logBuf.String(), err)
	}
	if _, hasRaw := rec["raw_payload"]; hasRaw {
		t.Fatal("log must never contain unbounded raw_payload")
	}
	if gotBytes, ok := rec["payload_bytes"].(float64); !ok || int(gotBytes) != len(longPayload) {
		t.Errorf("expected payload_bytes=%d, got %v", len(longPayload), rec["payload_bytes"])
	}
	if gotSHA, _ := rec["payload_sha256"].(string); gotSHA != expectedSHA {
		t.Errorf("expected payload_sha256=%s, got %q", expectedSHA, gotSHA)
	}
	preview, _ := rec["payload_preview"].(string)
	if len(preview) > 256 {
		t.Errorf("expected payload_preview <= 256 bytes, got %d", len(preview))
	}
	if !utf8.ValidString(preview) {
		t.Errorf("expected valid UTF-8 payload_preview, got %q", preview)
	}
	if !strings.HasSuffix(preview, "...(truncated)") {
		t.Errorf("expected truncated suffix on payload_preview, got %q", preview)
	}
}

func TestTruncateUTF8_Boundary(t *testing.T) {
	short := []byte("hello")
	if got := truncateUTF8(short, 256); got != "hello" {
		t.Errorf("expected short string unchanged, got %q", got)
	}

	multiByte := []byte(strings.Repeat("€", 100)) // 300 bytes
	got := truncateUTF8(multiByte, 256)
	if len(got) > 256 {
		t.Errorf("expected len <= 256, got %d", len(got))
	}
	if !utf8.ValidString(got) {
		t.Errorf("expected valid UTF-8 output, got %q", got)
	}
	if !strings.HasSuffix(got, "...(truncated)") {
		t.Errorf("expected ...(truncated) suffix, got %q", got)
	}

	// Trailing orphan UTF-8 lead byte followed by ASCII must still yield valid UTF-8.
	badBytes := []byte("abcd\xe2efgh")
	if clean := truncateUTF8(badBytes, 5); !utf8.ValidString(clean) {
		t.Errorf("expected valid UTF-8 on orphaned lead byte with maxBytes=5, got %q (%x)", clean, []byte(clean))
	}
	if cleanShort := truncateUTF8(badBytes, 64); !utf8.ValidString(cleanShort) {
		t.Errorf("expected valid UTF-8 when len <= maxBytes on malformed input, got %q (%x)", cleanShort, []byte(cleanShort))
	}
}

func TestProcessSingleMessage_GRPCErrorsPropagatedForRetry(t *testing.T) {
	mockClient := &mockProcessingClient{
		returnError: errors.New("connection refused"),
	}
	handler := NewIngestionHandler(mockClient, &mockDLQProducer{}, "events.dlq", testLogger(), 2*time.Second, &ReadinessTracker{})

	rawJSON := `{"user_id":"bob","event_type":"purchase","value":25.0,"timestamp":123456}`
	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 0,
		Offset:    100,
		Value:     []byte(rawJSON),
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err == nil {
		t.Fatal("expected error when gRPC call fails, got nil")
	}
}

func TestProcessSingleMessage_PoisonPill_RoutedToDLQ(t *testing.T) {
	mockClient := &mockProcessingClient{
		returnError: status.Error(codes.InvalidArgument, "value out of supported numeric range [-99999999.99, 99999999.99]"),
	}
	mockDLQ := &mockDLQProducer{}
	handler := NewIngestionHandler(mockClient, mockDLQ, "events.dlq", testLogger(), 2*time.Second, &ReadinessTracker{})

	rawJSON := `{"user_id":"bad-val","event_type":"purchase","value":50.0,"timestamp":123456,"trace_id":"poison-trace-1"}`
	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 1,
		Offset:    200,
		Value:     []byte(rawJSON),
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err != nil {
		t.Fatalf("expected nil error for DLQ-routed poison pill, got %v", err)
	}
	if len(mockDLQ.calls) != 1 {
		t.Fatalf("expected 1 DLQ publish call, got %d", len(mockDLQ.calls))
	}
	if mockDLQ.calls[0].traceID != "poison-trace-1" {
		t.Errorf("expected traceID poison-trace-1, got %q", mockDLQ.calls[0].traceID)
	}
}

func TestProcessSingleMessage_DLQFailureReturnsErrorWithoutAdvancingOffset(t *testing.T) {
	t.Run("malformed json with failing DLQ returns error", func(t *testing.T) {
		mockDLQ := &mockDLQProducer{retErr: errors.New("kafka dlq unavailable")}
		handler := NewIngestionHandler(&mockProcessingClient{}, mockDLQ, "events.dlq", testLogger(), 2*time.Second, &ReadinessTracker{})

		msg := &sarama.ConsumerMessage{
			Topic:     "events",
			Partition: 0,
			Offset:    5,
			Value:     []byte(`{bad-json`),
		}
		if err := handler.ProcessSingleMessage(context.Background(), msg); err == nil {
			t.Fatal("expected error when DLQ publish fails on malformed JSON, got nil")
		}
	})

	t.Run("InvalidArgument with failing DLQ returns error", func(t *testing.T) {
		mockClient := &mockProcessingClient{
			returnError: status.Error(codes.InvalidArgument, "bad event"),
		}
		mockDLQ := &mockDLQProducer{retErr: errors.New("kafka dlq unavailable")}
		handler := NewIngestionHandler(mockClient, mockDLQ, "events.dlq", testLogger(), 2*time.Second, &ReadinessTracker{})

		msg := &sarama.ConsumerMessage{
			Topic:     "events",
			Partition: 0,
			Offset:    6,
			Value:     []byte(`{"user_id":"u","event_type":"click","value":1.0,"timestamp":100}`),
		}
		if err := handler.ProcessSingleMessage(context.Background(), msg); err == nil {
			t.Fatal("expected error when DLQ publish fails on InvalidArgument, got nil")
		}
	})
}

func TestPoisonPill_Value100Million_RoutedToDLQWithoutCallingGRPC(t *testing.T) {
	mockClient := &mockProcessingClient{}
	mockDLQ := &mockDLQProducer{}
	handler := NewIngestionHandler(mockClient, mockDLQ, "events.dlq", testLogger(), 2*time.Second, &ReadinessTracker{})

	rawJSON := `{"user_id":"poison-test","event_type":"overflow","value":100000000.0,"timestamp":1234567890}`
	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 2,
		Offset:    500,
		Value:     []byte(rawJSON),
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err != nil {
		t.Fatalf("expected nil error for 100M overflow poison pill routed to DLQ, got %v", err)
	}
	if len(mockClient.calledEvents) != 0 {
		t.Errorf("expected 0 gRPC calls for 100M poison pill, got %d", len(mockClient.calledEvents))
	}
	if len(mockDLQ.calls) != 1 {
		t.Errorf("expected 1 DLQ publish call, got %d", len(mockDLQ.calls))
	}
}

type mockConsumerGroupSession struct {
	ctx        context.Context
	markedMsgs []*sarama.ConsumerMessage
	mu         sync.Mutex
}

func (m *mockConsumerGroupSession) Claims() map[string][]int32 {
	return map[string][]int32{"events": {0, 1}}
}
func (m *mockConsumerGroupSession) MemberID() string    { return "member-1" }
func (m *mockConsumerGroupSession) GenerationID() int32 { return 1 }
func (m *mockConsumerGroupSession) Context() context.Context {
	if m.ctx != nil {
		return m.ctx
	}
	return context.Background()
}
func (m *mockConsumerGroupSession) MarkOffset(topic string, partition int32, offset int64, metadata string) {
}
func (m *mockConsumerGroupSession) ResetOffset(topic string, partition int32, offset int64, metadata string) {
}
func (m *mockConsumerGroupSession) MarkMessage(msg *sarama.ConsumerMessage, metadata string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.markedMsgs = append(m.markedMsgs, msg)
}
func (m *mockConsumerGroupSession) Commit() {}

type mockConsumerGroupClaim struct {
	partition int32
	msgs      chan *sarama.ConsumerMessage
}

func (m *mockConsumerGroupClaim) Topic() string                            { return "events" }
func (m *mockConsumerGroupClaim) Partition() int32                         { return m.partition }
func (m *mockConsumerGroupClaim) InitialOffset() int64                     { return 0 }
func (m *mockConsumerGroupClaim) HighWaterMarkOffset() int64               { return 100 }
func (m *mockConsumerGroupClaim) Messages() <-chan *sarama.ConsumerMessage { return m.msgs }

func TestSetupAndCleanup(t *testing.T) {
	readiness := &ReadinessTracker{}
	if readiness.IsReady() {
		t.Fatal("expected ReadinessTracker to start not ready")
	}

	handler := NewIngestionHandler(&mockProcessingClient{}, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, readiness)
	sess := &mockConsumerGroupSession{}

	if err := handler.Setup(sess); err != nil {
		t.Errorf("expected nil error on Setup, got %v", err)
	}
	if !readiness.IsReady() {
		t.Error("expected ReadinessTracker to be ready after Setup")
	}

	if err := handler.Cleanup(sess); err != nil {
		t.Errorf("expected nil error on Cleanup, got %v", err)
	}
	if readiness.IsReady() {
		t.Error("expected ReadinessTracker to be not ready after Cleanup")
	}
}

func TestReadinessTracker_MultiPartitionAndClamp(t *testing.T) {
	rt := &ReadinessTracker{}
	rt.SetSessionActive(true)
	if !rt.IsReady() {
		t.Fatal("expected ready when session active and 0 degraded claims")
	}

	// Extra ExitDegraded must clamp at 0
	rt.ExitDegraded()
	if !rt.IsReady() {
		t.Fatal("expected ExitDegraded on 0 to remain 0")
	}

	rt.EnterDegraded()
	rt.EnterDegraded()
	if rt.IsReady() {
		t.Fatal("expected not ready with 2 degraded claims")
	}
	rt.ExitDegraded()
	if rt.IsReady() {
		t.Fatal("expected not ready while 1 claim remains degraded")
	}
	rt.ExitDegraded()
	if !rt.IsReady() {
		t.Fatal("expected ready after all degraded claims recover")
	}

	rt.EnterDegraded()
	rt.SetSessionActive(false)
	if rt.degradedClaims.Load() != 0 {
		t.Errorf("expected SetSessionActive(false) to reset degradedClaims, got %d", rt.degradedClaims.Load())
	}
}

func TestProcessSingleMessage_RetrySuccess(t *testing.T) {
	customClient := &retryMockClient{
		failCount: 1,
	}
	handler := NewIngestionHandler(customClient, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, &ReadinessTracker{})

	rawJSON := `{"user_id":"charlie","event_type":"login","value":10.0,"timestamp":123456}`
	msg := &sarama.ConsumerMessage{
		Topic: "events",
		Value: []byte(rawJSON),
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err != nil {
		t.Fatalf("expected success after retry, got %v", err)
	}
	if customClient.totalCalls != 2 {
		t.Errorf("expected 2 calls, got %d", customClient.totalCalls)
	}
}

func TestProcessSingleMessage_FinalAttemptOmitsBackoffLog(t *testing.T) {
	var logBuf bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logBuf, nil))
	customClient := &retryMockClient{
		failCount: 3,
	}
	handler := NewIngestionHandler(customClient, &mockDLQProducer{}, "events.dlq", logger, time.Second, &ReadinessTracker{})

	rawJSON := `{"user_id":"charlie","event_type":"login","value":10.0,"timestamp":123456}`
	msg := &sarama.ConsumerMessage{
		Topic: "events",
		Value: []byte(rawJSON),
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err == nil {
		t.Fatal("expected error after exhausting retries, got nil")
	}

	lines := strings.Split(strings.TrimSpace(logBuf.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected 3 warning log lines (2 retries + 1 final failure), got %d:\n%s", len(lines), logBuf.String())
	}
	if !strings.Contains(lines[0], `"backoff_ms"`) || !strings.Contains(lines[1], `"backoff_ms"`) {
		t.Errorf("expected retry attempts 1 and 2 to include backoff_ms, got:\n%s\n%s", lines[0], lines[1])
	}
	if strings.Contains(lines[2], `"backoff_ms"`) {
		t.Errorf("expected final attempt log to omit backoff_ms, got:\n%s", lines[2])
	}
}

type retryMockClient struct {
	mu         sync.Mutex
	failCount  int
	totalCalls int
}

func (m *retryMockClient) ProcessEvent(ctx context.Context, in *eventpb.Event, opts ...grpc.CallOption) (*eventpb.ProcessResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.totalCalls++
	if m.totalCalls <= m.failCount {
		return nil, errors.New("transient network blip")
	}
	return &eventpb.ProcessResponse{
		Success:     true,
		Message:     "ok",
		ProcessedAt: time.Now().Unix(),
	}, nil
}

func TestConsumeClaim_SuccessMarksMessage(t *testing.T) {
	mockClient := &mockProcessingClient{}
	handler := NewIngestionHandler(mockClient, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, &ReadinessTracker{})

	sess := &mockConsumerGroupSession{}
	claim := &mockConsumerGroupClaim{
		msgs: make(chan *sarama.ConsumerMessage, 1),
	}

	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 0,
		Offset:    5,
		Value:     []byte(`{"user_id":"u1","event_type":"view","value":1.0,"timestamp":100}`),
	}
	claim.msgs <- msg
	close(claim.msgs)

	err := handler.ConsumeClaim(sess, claim)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if len(sess.markedMsgs) != 1 {
		t.Fatalf("expected 1 marked message, got %d", len(sess.markedMsgs))
	}
	if sess.markedMsgs[0].Offset != 5 {
		t.Errorf("expected marked offset 5, got %d", sess.markedMsgs[0].Offset)
	}
}

type backoffObservingClient struct {
	mu                 sync.Mutex
	failCount          int
	totalCalls         int
	readiness          *ReadinessTracker
	wasReadyOnEachCall []bool
}

func (c *backoffObservingClient) ProcessEvent(ctx context.Context, in *eventpb.Event, opts ...grpc.CallOption) (*eventpb.ProcessResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.totalCalls++
	if c.readiness != nil {
		c.wasReadyOnEachCall = append(c.wasReadyOnEachCall, c.readiness.IsReady())
	}
	if c.totalCalls <= c.failCount {
		return nil, errors.New("transient downstream outage")
	}
	return &eventpb.ProcessResponse{
		Success:     true,
		Message:     "ok",
		ProcessedAt: time.Now().Unix(),
	}, nil
}

func TestConsumeClaim_InPlaceBackoffRecoversAndMarksOffset(t *testing.T) {
	// Fail first 3 gRPC calls (exhausts the 3 fast attempts in initial ProcessSingleMessage,
	// forcing ConsumeClaim into degraded in-place backoff; 4th call succeeds during backoff).
	readiness := &ReadinessTracker{}
	client := &backoffObservingClient{
		failCount: 3,
		readiness: readiness,
	}
	handler := NewIngestionHandler(client, &mockDLQProducer{}, "events.dlq", testLogger(), 50*time.Millisecond, readiness)
	handler.baseBackoff = 20 * time.Millisecond
	handler.maxBackoff = 40 * time.Millisecond

	sess := &mockConsumerGroupSession{}
	if err := handler.Setup(sess); err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	claim := &mockConsumerGroupClaim{
		partition: 3,
		msgs:      make(chan *sarama.ConsumerMessage, 1),
	}
	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 3,
		Offset:    99,
		Value:     []byte(`{"user_id":"u2","event_type":"view","value":1.0,"timestamp":100}`),
	}
	claim.msgs <- msg
	close(claim.msgs)

	err := handler.ConsumeClaim(sess, claim)
	if err != nil {
		t.Fatalf("ConsumeClaim must not return error on transient failure, got %v", err)
	}

	if client.totalCalls != 4 {
		t.Fatalf("expected 4 total gRPC calls (3 fast + 1 in-place backoff retry), got %d", client.totalCalls)
	}
	if client.wasReadyOnEachCall[0] != true {
		t.Errorf("expected readiness=true on initial attempt, got false")
	}
	if client.wasReadyOnEachCall[3] != false {
		t.Errorf("expected readiness=false during in-place backoff retry, got true")
	}
	if !readiness.IsReady() {
		t.Error("expected readiness.IsReady() to recover to true after message succeeded")
	}
	if len(sess.markedMsgs) != 1 || sess.markedMsgs[0].Offset != 99 {
		t.Fatalf("expected offset 99 to be marked after recovery, got %+v", sess.markedMsgs)
	}
}

type controlledProcessingClient struct {
	mu           sync.Mutex
	failUser     string
	shouldFail   atomic.Bool
	enteredRetry chan struct{}
	once         sync.Once
}

func (c *controlledProcessingClient) ProcessEvent(ctx context.Context, in *eventpb.Event, opts ...grpc.CallOption) (*eventpb.ProcessResponse, error) {
	if in.UserId == c.failUser && c.shouldFail.Load() {
		c.once.Do(func() {
			if c.enteredRetry != nil {
				close(c.enteredRetry)
			}
		})
		return nil, errors.New("downstream unavailable for partition 0")
	}
	return &eventpb.ProcessResponse{Success: true, Message: "ok", ProcessedAt: time.Now().Unix()}, nil
}

func TestConsumeClaim_MultiPartitionReadiness(t *testing.T) {
	client := &controlledProcessingClient{
		failUser:     "u-degraded",
		enteredRetry: make(chan struct{}),
	}
	client.shouldFail.Store(true)

	readiness := &ReadinessTracker{}
	handler := NewIngestionHandler(client, &mockDLQProducer{}, "events.dlq", testLogger(), 50*time.Millisecond, readiness)
	handler.baseBackoff = 15 * time.Millisecond
	handler.maxBackoff = 30 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess := &mockConsumerGroupSession{ctx: ctx}
	if err := handler.Setup(sess); err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	claim0 := &mockConsumerGroupClaim{partition: 0, msgs: make(chan *sarama.ConsumerMessage, 1)}
	claim1 := &mockConsumerGroupClaim{partition: 1, msgs: make(chan *sarama.ConsumerMessage, 1)}

	claim0.msgs <- &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 0,
		Offset:    10,
		Value:     []byte(`{"user_id":"u-degraded","event_type":"view","value":1.0,"timestamp":100}`),
	}
	close(claim0.msgs)

	claim1.msgs <- &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 1,
		Offset:    20,
		Value:     []byte(`{"user_id":"u-healthy","event_type":"view","value":1.0,"timestamp":100}`),
	}
	close(claim1.msgs)

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		if err := handler.ConsumeClaim(sess, claim0); err != nil {
			t.Errorf("claim0 returned unexpected error: %v", err)
		}
	}()
	go func() {
		defer wg.Done()
		if err := handler.ConsumeClaim(sess, claim1); err != nil {
			t.Errorf("claim1 returned unexpected error: %v", err)
		}
	}()

	// Wait until claim0 has entered backoff
	<-client.enteredRetry
	deadline := time.Now().Add(2 * time.Second)
	for readiness.IsReady() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if readiness.IsReady() {
		t.Fatal("expected readiness.IsReady() == false while partition 0 is degraded, even if partition 1 is healthy")
	}

	// Recover downstream
	client.shouldFail.Store(false)
	wg.Wait()

	if !readiness.IsReady() {
		t.Fatal("expected readiness.IsReady() == true after degraded partition recovered")
	}
	sess.mu.Lock()
	markedCount := len(sess.markedMsgs)
	sess.mu.Unlock()
	if markedCount != 2 {
		t.Fatalf("expected both partition offsets to be marked, got %d", markedCount)
	}
}

func TestConsumeClaim_ContextCancelledDuringBackoffExitsCleanlyWithoutMarking(t *testing.T) {
	mockClient := &mockProcessingClient{
		returnError: errors.New("persistent downstream outage"),
	}
	readiness := &ReadinessTracker{}
	handler := NewIngestionHandler(mockClient, &mockDLQProducer{}, "events.dlq", testLogger(), 50*time.Millisecond, readiness)
	handler.baseBackoff = 50 * time.Millisecond
	handler.maxBackoff = 100 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	sess := &mockConsumerGroupSession{ctx: ctx}
	if err := handler.Setup(sess); err != nil {
		t.Fatalf("setup failed: %v", err)
	}

	claim := &mockConsumerGroupClaim{
		partition: 0,
		msgs:      make(chan *sarama.ConsumerMessage, 1),
	}
	claim.msgs <- &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 0,
		Offset:    42,
		Value:     []byte(`{"user_id":"u-cancel","event_type":"view","value":1.0,"timestamp":100}`),
	}

	done := make(chan error, 1)
	go func() {
		done <- handler.ConsumeClaim(sess, claim)
	}()

	// Wait for ConsumeClaim to enter backoff (degraded)
	deadline := time.Now().Add(2 * time.Second)
	for readiness.IsReady() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if readiness.IsReady() {
		cancel()
		t.Fatal("expected readiness to become false during backoff")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("expected ConsumeClaim to return nil on context cancel, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ConsumeClaim did not exit on context cancellation")
	}

	sess.mu.Lock()
	markedCount := len(sess.markedMsgs)
	sess.mu.Unlock()
	if markedCount != 0 {
		t.Fatalf("expected 0 marked messages when canceled during backoff, got %d", markedCount)
	}
	if readiness.degradedClaims.Load() != 0 {
		t.Fatalf("expected degradedClaims to be cleaned up to 0 on exit, got %d", readiness.degradedClaims.Load())
	}
}

func TestReplayDeterminism_PreservesTraceIDUnderActiveOTel(t *testing.T) {
	prevTP := otel.GetTracerProvider()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSampler(sdktrace.AlwaysSample()))
	otel.SetTracerProvider(tp)
	defer func() {
		_ = tp.Shutdown(context.Background())
		otel.SetTracerProvider(prevTP)
	}()

	mockClient := &mockProcessingClient{}
	handler := NewIngestionHandler(mockClient, &mockDLQProducer{}, "events.dlq", testLogger(), 2*time.Second, &ReadinessTracker{})

	t.Run("explicit producer trace_id is preserved across replays", func(t *testing.T) {
		msg := &sarama.ConsumerMessage{
			Topic:     "events",
			Partition: 2,
			Offset:    77,
			Value:     []byte(`{"user_id":"u-1","event_type":"txn","value":100.0,"timestamp":1700000000,"trace_id":"producer-key-77"}`),
		}

		if err := handler.ProcessSingleMessage(context.Background(), msg); err != nil {
			t.Fatalf("first delivery failed: %v", err)
		}
		if err := handler.ProcessSingleMessage(context.Background(), msg); err != nil {
			t.Fatalf("replayed delivery failed: %v", err)
		}

		mockClient.mu.Lock()
		defer mockClient.mu.Unlock()
		if len(mockClient.calledEvents) < 2 {
			t.Fatalf("expected 2 calls, got %d", len(mockClient.calledEvents))
		}
		first := mockClient.calledEvents[len(mockClient.calledEvents)-2].TraceId
		second := mockClient.calledEvents[len(mockClient.calledEvents)-1].TraceId
		if first != "producer-key-77" || second != "producer-key-77" {
			t.Fatalf("expected producer-key-77 on both deliveries, got %q and %q", first, second)
		}
	})

	t.Run("omitted trace_id derives deterministic kafka coordinate key across replays", func(t *testing.T) {
		msg := &sarama.ConsumerMessage{
			Topic:     "events",
			Partition: 4,
			Offset:    901,
			Value:     []byte(`{"user_id":"u-2","event_type":"txn","value":55.0,"timestamp":1700000000}`),
		}

		if err := handler.ProcessSingleMessage(context.Background(), msg); err != nil {
			t.Fatalf("first delivery failed: %v", err)
		}
		if err := handler.ProcessSingleMessage(context.Background(), msg); err != nil {
			t.Fatalf("replayed delivery failed: %v", err)
		}

		mockClient.mu.Lock()
		defer mockClient.mu.Unlock()
		first := mockClient.calledEvents[len(mockClient.calledEvents)-2].TraceId
		second := mockClient.calledEvents[len(mockClient.calledEvents)-1].TraceId
		if first == "" || first != second {
			t.Fatalf("expected identical non-empty deterministic trace_id on replay, got %q vs %q", first, second)
		}
	})
}

type nilRespProcessingClient struct{}

func (n *nilRespProcessingClient) ProcessEvent(ctx context.Context, in *eventpb.Event, opts ...grpc.CallOption) (*eventpb.ProcessResponse, error) {
	return nil, nil
}

func TestProcessSingleMessage_NilResponseDoesNotPanic(t *testing.T) {
	handler := NewIngestionHandler(&nilRespProcessingClient{}, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, &ReadinessTracker{})
	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 0,
		Offset:    1,
		Value:     []byte(`{"user_id":"u-nil","event_type":"txn","value":10.0,"timestamp":1700000000}`),
	}

	err := handler.ProcessSingleMessage(context.Background(), msg)
	if err == nil {
		t.Fatal("expected error when gRPC client returns (nil, nil), got nil")
	}
}

func TestProcessSingleMessage_NilGuardsAndClosingReadiness(t *testing.T) {
	handler := NewIngestionHandler(&mockProcessingClient{}, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, &ReadinessTracker{})
	if err := handler.ProcessSingleMessage(context.Background(), nil); err == nil {
		t.Fatal("expected error for nil ConsumerMessage")
	}

	nilClientHandler := NewIngestionHandler(nil, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, &ReadinessTracker{})
	if err := nilClientHandler.ProcessSingleMessage(context.Background(), &sarama.ConsumerMessage{
		Topic: "events",
		Value: []byte(`{"user_id":"u1","event_type":"txn","value":10,"timestamp":1700000000}`),
	}); err == nil {
		t.Fatal("expected error for nil processing client")
	}

	rt := &ReadinessTracker{}
	rt.SetSessionActive(true)
	if !rt.IsReady() {
		t.Fatal("expected ready before closing")
	}
	rt.SetClosing()
	rt.SetSessionActive(true)
	if rt.IsReady() {
		t.Fatal("expected SetSessionActive(true) to stay false after SetClosing()")
	}
}

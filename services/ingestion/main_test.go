package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"surges-entry/pkg/platform"

	"github.com/IBM/sarama"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestIngestionHealthProbes_LivezAndReadyz(t *testing.T) {
	readiness := &ReadinessTracker{}
	var isLive atomic.Bool
	isLive.Store(true)

	srv := platform.NewHealthServer("8080", isLive.Load, func(context.Context) error {
		if !readiness.IsReady() {
			return errors.New("ingestion consumer not ready")
		}
		return nil
	})
	if srv == nil {
		t.Fatal("expected non-nil server")
	}
	if srv.Addr != ":8080" {
		t.Errorf("expected addr :8080, got %s", srv.Addr)
	}

	// /livez when live -> 200
	liveRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(liveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if liveRec.Code != http.StatusOK {
		t.Errorf("expected /livez status 200, got %d", liveRec.Code)
	}

	// /readyz before Setup() -> 503
	readyRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(readyRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if readyRec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /readyz status 503 before session active, got %d", readyRec.Code)
	}

	// /readyz after Setup() -> 200
	readiness.SetSessionActive(true)
	readyRec2 := httptest.NewRecorder()
	srv.Handler.ServeHTTP(readyRec2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if readyRec2.Code != http.StatusOK {
		t.Errorf("expected /readyz status 200 when session active, got %d", readyRec2.Code)
	}

	// /readyz when degraded -> 503, /livez stays 200
	readiness.EnterDegraded()
	degradedReadyRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(degradedReadyRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if degradedReadyRec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /readyz status 503 while degraded, got %d", degradedReadyRec.Code)
	}
	degradedLiveRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(degradedLiveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if degradedLiveRec.Code != http.StatusOK {
		t.Errorf("expected /livez to remain 200 during backoff, got %d", degradedLiveRec.Code)
	}

	// /readyz after recovery -> 200
	readiness.ExitDegraded()
	recoveredRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(recoveredRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if recoveredRec.Code != http.StatusOK {
		t.Errorf("expected /readyz status 200 after recovery, got %d", recoveredRec.Code)
	}

	// /livez when isLive is false -> 503
	isLive.Store(false)
	notLiveRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(notLiveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if notLiveRec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /livez status 503 when isLive is false, got %d", notLiveRec.Code)
	}
}

type mockSyncProducer struct {
	mu       sync.Mutex
	messages []*sarama.ProducerMessage
	sendErr  error
}

func (m *mockSyncProducer) SendMessage(msg *sarama.ProducerMessage) (partition int32, offset int64, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.messages = append(m.messages, msg)
	if m.sendErr != nil {
		return 0, 0, m.sendErr
	}
	return 0, 1, nil
}

func (m *mockSyncProducer) SendMessages(msgs []*sarama.ProducerMessage) error { return nil }
func (m *mockSyncProducer) Close() error                                      { return nil }
func (m *mockSyncProducer) TxnStatus() sarama.ProducerTxnStatusFlag           { return 0 }
func (m *mockSyncProducer) IsTransactional() bool                             { return false }
func (m *mockSyncProducer) BeginTxn() error                                   { return nil }
func (m *mockSyncProducer) CommitTxn() error                                  { return nil }
func (m *mockSyncProducer) AbortTxn() error                                   { return nil }
func (m *mockSyncProducer) AddOffsetsToTxn(map[string][]*sarama.PartitionOffsetMetadata, string) error {
	return nil
}
func (m *mockSyncProducer) AddMessageToTxn(*sarama.ConsumerMessage, string, *string) error {
	return nil
}

func TestSaramaDLQProducer_PublishDLQ(t *testing.T) {
	sp := &mockSyncProducer{}
	dlq := NewSaramaDLQProducer(sp)

	msg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 3,
		Offset:    42,
		Key:       []byte("user-99"),
		Value:     []byte(`{"bad":"payload"}`),
	}

	if err := dlq.PublishDLQ(context.Background(), "events.dlq", msg, "malformed json", "trace-xyz"); err != nil {
		t.Fatalf("unexpected PublishDLQ error: %v", err)
	}
	if len(sp.messages) != 1 {
		t.Fatalf("expected 1 produced DLQ message, got %d", len(sp.messages))
	}

	pm := sp.messages[0]
	if pm.Topic != "events.dlq" {
		t.Errorf("expected topic events.dlq, got %q", pm.Topic)
	}
	keyBytes, _ := pm.Key.Encode()
	if string(keyBytes) != "user-99" {
		t.Errorf("expected preserved key user-99, got %q", string(keyBytes))
	}
	valBytes, _ := pm.Value.Encode()
	if string(valBytes) != `{"bad":"payload"}` {
		t.Errorf("expected preserved value, got %q", string(valBytes))
	}

	headers := make(map[string]string, len(pm.Headers))
	for _, h := range pm.Headers {
		headers[string(h.Key)] = string(h.Value)
	}
	expectedHeaders := map[string]string{
		"dlq-reason":             "malformed json",
		"dlq-original-topic":     "events",
		"dlq-original-partition": "3",
		"dlq-original-offset":    "42",
		"dlq-trace-id":           "trace-xyz",
	}
	for k, want := range expectedHeaders {
		if got := headers[k]; got != want {
			t.Errorf("header %s: expected %q, got %q", k, want, got)
		}
	}
	if _, err := time.Parse(time.RFC3339Nano, headers["dlq-timestamp"]); err != nil {
		t.Errorf("expected valid RFC3339Nano dlq-timestamp header, got %q: %v", headers["dlq-timestamp"], err)
	}

	// Error propagation
	sp.sendErr = errors.New("broker down")
	if err := dlq.PublishDLQ(context.Background(), "events.dlq", msg, "reason", "trace"); err == nil {
		t.Fatal("expected error when sync producer fails, got nil")
	}

	// Oversized payload is bounded/truncated with diagnostic headers so DLQ never exceeds MaxMessageBytes
	sp.sendErr = nil
	sp.messages = nil
	huge := make([]byte, 2*1024*1024)
	for i := range huge {
		huge[i] = 'a'
	}
	hugeMsg := &sarama.ConsumerMessage{
		Topic:     "events",
		Partition: 1,
		Offset:    99,
		Value:     huge,
	}
	if err := dlq.PublishDLQ(context.Background(), "events.dlq", hugeMsg, "oversized", "trace-huge"); err != nil {
		t.Fatalf("expected oversized DLQ publish to succeed with bounded payload, got %v", err)
	}
	if len(sp.messages) != 1 {
		t.Fatalf("expected 1 DLQ message for oversized payload, got %d", len(sp.messages))
	}
	hugeVal, _ := sp.messages[0].Value.Encode()
	if len(hugeVal) > dlqMaxPayloadBytes {
		t.Fatalf("expected truncated DLQ value <= %d bytes, got %d", dlqMaxPayloadBytes, len(hugeVal))
	}
	hugeHeaders := make(map[string]string, len(sp.messages[0].Headers))
	for _, h := range sp.messages[0].Headers {
		hugeHeaders[string(h.Key)] = string(h.Value)
	}
	if hugeHeaders["dlq-payload-truncated"] != "true" {
		t.Errorf("expected dlq-payload-truncated=true header, got %q", hugeHeaders["dlq-payload-truncated"])
	}
	if hugeHeaders["dlq-original-bytes"] != "2097152" {
		t.Errorf("expected dlq-original-bytes=2097152, got %q", hugeHeaders["dlq-original-bytes"])
	}
	if hugeHeaders["dlq-payload-sha256"] == "" {
		t.Error("expected non-empty dlq-payload-sha256 header")
	}
}

func TestInitDLQProducer_Error(t *testing.T) {
	if _, err := initDLQProducer([]string{}); err == nil {
		t.Fatal("expected error with empty brokers, got nil")
	}
}

type mockSaramaConsumerGroup struct {
	errChan      chan error
	consumeCount int
	consumeErr   error
}

func (m *mockSaramaConsumerGroup) Consume(ctx context.Context, topics []string, handler sarama.ConsumerGroupHandler) error {
	m.consumeCount++
	<-ctx.Done()
	return m.consumeErr
}

func (m *mockSaramaConsumerGroup) Errors() <-chan error                 { return m.errChan }
func (m *mockSaramaConsumerGroup) Close() error                         { return nil }
func (m *mockSaramaConsumerGroup) Pause(partitions map[string][]int32)  {}
func (m *mockSaramaConsumerGroup) Resume(partitions map[string][]int32) {}
func (m *mockSaramaConsumerGroup) PauseAll()                            {}
func (m *mockSaramaConsumerGroup) ResumeAll()                           {}

func TestRunConsumerLoops(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cg := &mockSaramaConsumerGroup{
		errChan: make(chan error, 2),
	}
	cg.errChan <- errors.New("sample error")

	readiness := &ReadinessTracker{}
	handler := NewIngestionHandler(&mockProcessingClient{}, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, readiness)
	wg := runConsumerLoops(ctx, cg, "events", handler, testLogger(), readiness)

	time.Sleep(50 * time.Millisecond)
	cancel()
	wg.Wait()

	if cg.consumeCount == 0 {
		t.Errorf("expected consume to be called at least once")
	}
}

func TestInitGRPCClient(t *testing.T) {
	conn, err := initGRPCClient(
		"localhost:50051",
		platform.AuthConfig{Token: "test-token"},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if conn == nil {
		t.Fatal("expected non-nil grpc conn")
	}
	defer conn.Close()
}

func TestInitConsumerGroup_Error(t *testing.T) {
	cfg := newSaramaConfig()
	_, err := initConsumerGroup([]string{}, "group", cfg)
	if err == nil {
		t.Error("expected error with empty brokers, got nil")
	}
}

func TestRun_FailsClosedWhenAuthUnset(t *testing.T) {
	t.Setenv("INTERNAL_AUTH_TOKEN", "")
	t.Setenv("ALLOW_INSECURE_DEV_AUTH", "")
	t.Setenv("ALLOW_INSECURE_GRPC", "true")

	cfg := Config{
		KafkaBrokers:     []string{"localhost:9092"},
		ConsumerGroupID:  "test-group",
		ProcessingTarget: "localhost:50051",
		GRPCTimeout:      time.Second,
	}
	err := run(context.Background(), cfg, testLogger())
	if err == nil {
		t.Fatal("expected run to fail closed when INTERNAL_AUTH_TOKEN is unset, got nil")
	}
	if !strings.Contains(err.Error(), "INTERNAL_AUTH_TOKEN") {
		t.Errorf("expected error mentioning INTERNAL_AUTH_TOKEN, got %v", err)
	}
}

func TestRun_FailsClosedWhenTLSUnset(t *testing.T) {
	t.Setenv("INTERNAL_AUTH_TOKEN", "test-secret")
	t.Setenv("GRPC_TLS_CA_FILE", "")
	t.Setenv("GRPC_TLS_CERT_FILE", "")
	t.Setenv("GRPC_TLS_KEY_FILE", "")
	t.Setenv("ALLOW_INSECURE_GRPC", "")

	cfg := Config{
		KafkaBrokers:     []string{"localhost:9092"},
		ConsumerGroupID:  "test-group",
		ProcessingTarget: "localhost:50051",
		GRPCTimeout:      time.Second,
	}
	err := run(context.Background(), cfg, testLogger())
	if err == nil {
		t.Fatal("expected run to fail closed when TLS config is unset, got nil")
	}
}

func TestRun_InvalidKafkaBrokers(t *testing.T) {
	t.Setenv("ALLOW_INSECURE_DEV_AUTH", "true")
	t.Setenv("ALLOW_INSECURE_GRPC", "true")

	cfg := Config{
		KafkaBrokers:     []string{},
		ConsumerGroupID:  "test-group",
		ProcessingTarget: "localhost:50051",
		GRPCTimeout:      time.Second,
	}

	err := run(context.Background(), cfg, testLogger())
	if err == nil {
		t.Error("expected error from run with invalid brokers, got nil")
	}
}

type failingConsumerGroup struct {
	errChan chan error
	calls   atomic.Int32
	err     error
}

func (f *failingConsumerGroup) Consume(ctx context.Context, topics []string, handler sarama.ConsumerGroupHandler) error {
	f.calls.Add(1)
	return f.err
}
func (f *failingConsumerGroup) Errors() <-chan error      { return f.errChan }
func (f *failingConsumerGroup) Close() error              { return nil }
func (f *failingConsumerGroup) Pause(map[string][]int32)  {}
func (f *failingConsumerGroup) Resume(map[string][]int32) {}
func (f *failingConsumerGroup) PauseAll()                 {}
func (f *failingConsumerGroup) ResumeAll()                {}

func TestRunConsumerLoops_BackoffDegradesReadinessNotLiveness(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cg := &failingConsumerGroup{
		errChan: make(chan error, 1),
		err:     errors.New("broker unavailable"),
	}

	readiness := &ReadinessTracker{}
	readiness.SetSessionActive(true)

	var isLive atomic.Bool
	isLive.Store(true)

	handler := NewIngestionHandler(&mockProcessingClient{}, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, readiness)
	wg := runConsumerLoops(ctx, cg, "events", handler, testLogger(), readiness, &isLive)

	time.Sleep(900 * time.Millisecond)

	// During transient broker errors, readiness MUST be false, while isLive MUST stay true
	if readiness.IsReady() {
		cancel()
		wg.Wait()
		t.Fatal("expected readiness.IsReady() == false during cg.Consume backoff")
	}
	if !isLive.Load() {
		cancel()
		wg.Wait()
		t.Fatal("expected isLive to remain true during transient cg.Consume backoff")
	}

	cancel()
	wg.Wait()

	calls := cg.calls.Load()
	if calls < 2 || calls > 6 {
		t.Fatalf("expected exponential backoff to bound retries (2..6 calls in 900ms), got %d", calls)
	}
	if isLive.Load() {
		t.Fatal("expected isLive=false only after consumer loop exits")
	}
}

func TestRunConsumerLoops_NilConsumeReturnPausesBeforeLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cg := &failingConsumerGroup{
		errChan: make(chan error, 1),
		err:     nil,
	}

	readiness := &ReadinessTracker{}
	handler := NewIngestionHandler(&mockProcessingClient{}, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, readiness)
	wg := runConsumerLoops(ctx, cg, "events", handler, testLogger(), readiness)

	time.Sleep(350 * time.Millisecond)
	cancel()
	wg.Wait()

	calls := cg.calls.Load()
	if calls > 3 {
		t.Fatalf("expected 250ms minimum pause to prevent tight loop on nil Consume return, got %d calls in 350ms", calls)
	}
}

func TestRunConsumerLoops_ExitsCleanlyOnClosedConsumerGroup(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cg := &failingConsumerGroup{
		errChan: make(chan error, 1),
		err:     sarama.ErrClosedConsumerGroup,
	}

	readiness := &ReadinessTracker{}
	readiness.SetSessionActive(true)

	var isLive atomic.Bool
	isLive.Store(true)

	handler := NewIngestionHandler(&mockProcessingClient{}, &mockDLQProducer{}, "events.dlq", testLogger(), time.Second, readiness)
	wg := runConsumerLoops(ctx, cg, "events", handler, testLogger(), readiness, &isLive)

	time.Sleep(50 * time.Millisecond)
	cancel()
	wg.Wait()

	if cg.calls.Load() != 1 {
		t.Fatalf("expected exactly 1 Consume call before exiting on ErrClosedConsumerGroup, got %d", cg.calls.Load())
	}
	if readiness.IsReady() {
		t.Fatal("expected readiness.IsReady()=false after consumer loop exits")
	}
	if isLive.Load() {
		t.Fatal("expected isLive=false after consumer loop exits")
	}
}

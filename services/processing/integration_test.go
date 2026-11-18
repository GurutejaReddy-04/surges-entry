//go:build integration

package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"testing"
	"time"

	eventpb "surges-entry/proto/gen/event"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func integrationLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(io.Discard, nil))
}

type recordingNotificationServer struct {
	eventpb.UnimplementedNotificationServiceServer
	receivedAlerts chan *eventpb.AlertRequest
}

func (s *recordingNotificationServer) SendAlert(ctx context.Context, req *eventpb.AlertRequest) (*eventpb.AlertResponse, error) {
	s.receivedAlerts <- req
	return &eventpb.AlertResponse{
		Success: true,
		Message: "alert recorded",
	}, nil
}

func TestIntegration_RedisTxPipelineAndWindowEvolution(t *testing.T) {
	cfg := LoadConfig()
	ctx := context.Background()

	// 1. Verify Redis is reachable
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis unavailable at %s: %v", cfg.RedisAddr, err)
	}
	defer rdb.Close()

	hotState := NewRedisHotStateStore(cfg.RedisAddr, 10, integrationLogger())
	defer hotState.Close()

	userID := fmt.Sprintf("integ-user-%d", time.Now().UnixNano())
	key := windowKey(userID)
	defer rdb.Del(ctx,
		key,
		dedupKey(userID, "trace-window-0"),
		dedupKey(userID, "trace-window-1"),
		dedupKey(userID, "trace-window-2"),
	)

	// Feed 3 values: 10, 20, 30 using ComputeAverage (pre-write read) + CommitEvent.
	// Prior to committing 30, the historical window contains [10, 20], yielding (10 + 20) / 2 = 15.0.
	vals := []float64{10.0, 20.0, 30.0}
	var lastAvg *float64
	for i, v := range vals {
		traceID := fmt.Sprintf("trace-window-%d", i)
		lastAvg = hotState.ComputeAverage(ctx, userID, traceID)
		if err := hotState.CommitEvent(ctx, userID, v, false, traceID); err != nil {
			t.Fatalf("CommitEvent %d failed: %v", i, err)
		}
	}

	if lastAvg == nil {
		t.Fatalf("expected non-nil rolling average")
	}
	if *lastAvg != 15.0 {
		t.Errorf("expected pre-write rolling average 15.0, got %f", *lastAvg)
	}

	// Verify idempotent CommitEvent with duplicate traceID does not double-push
	if err := hotState.CommitEvent(ctx, userID, 9999.0, false, "trace-window-2"); err != nil {
		t.Fatalf("duplicate CommitEvent failed: %v", err)
	}

	// Verify post-commit rolling average across all 3 items (10, 20, 30) is still 20.0
	committedAvg := hotState.ComputeAverage(ctx, userID, "trace-window-verify")
	if committedAvg == nil || *committedAvg != 20.0 {
		t.Errorf("expected committed rolling average 20.0, got %v", committedAvg)
	}

	// Verify TTL was set on the key
	ttl, err := rdb.TTL(ctx, key).Result()
	if err != nil {
		t.Fatalf("failed to query TTL: %v", err)
	}
	if ttl <= 0 || ttl > 3600*time.Second {
		t.Errorf("expected TTL up to 3600s, got %v", ttl)
	}

	// Feed 15 values to test LTRIM capping at 10
	capKeys := make([]string, 0, 15)
	defer func() {
		if len(capKeys) > 0 {
			rdb.Del(ctx, capKeys...)
		}
	}()
	for i := 1; i <= 15; i++ {
		tid := fmt.Sprintf("trace-cap-%d", i)
		capKeys = append(capKeys, dedupKey(userID, tid))
		if err := hotState.CommitEvent(ctx, userID, 100.0, false, tid); err != nil {
			t.Fatalf("CommitEvent cap %d failed: %v", i, err)
		}
	}

	listLen, err := rdb.LLen(ctx, key).Result()
	if err != nil {
		t.Fatalf("failed to get list length: %v", err)
	}
	if listLen != 10 {
		t.Errorf("expected list length capped at 10, got %d", listLen)
	}
}

func TestIntegration_LivePipeline_Redis_Postgres_Notification(t *testing.T) {
	cfg := LoadConfig()
	ctx := context.Background()

	// 1. Check Redis & Postgres
	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis not running: %v", err)
	}
	rdb.Close()

	pool, err := pgxpool.New(ctx, cfg.PostgresDSN)
	if err != nil {
		t.Skipf("Postgres pool init failed: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("Postgres ping failed: %v", err)
	}
	defer pool.Close()

	// 2. Start mock Notification Service on dynamic port
	notifLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed to listen on dynamic port: %v", err)
	}
	defer notifLis.Close()

	notifServer := grpc.NewServer()
	recNotif := &recordingNotificationServer{
		receivedAlerts: make(chan *eventpb.AlertRequest, 10),
	}
	eventpb.RegisterNotificationServiceServer(notifServer, recNotif)
	go func() { _ = notifServer.Serve(notifLis) }()
	defer notifServer.Stop()

	notifConn, err := grpc.NewClient(
		notifLis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("failed to dial notification server: %v", err)
	}
	defer notifConn.Close()
	notifClient := eventpb.NewNotificationServiceClient(notifConn)

	// 3. Setup real components
	hotState := NewRedisHotStateStore(cfg.RedisAddr, cfg.RedisWindowSize, integrationLogger())
	defer hotState.Close()

	repo, err := NewPostgresEventRepository(ctx, cfg.PostgresDSN, integrationLogger())
	if err != nil {
		t.Fatalf("failed to create repo: %v", err)
	}
	defer repo.Close()

	outboxRelay := NewOutboxRelay(repo, notifClient, integrationLogger())
	outboxRelay.Start()
	defer outboxRelay.Stop()

	processor := NewEventProcessor(hotState, repo, outboxRelay, cfg, integrationLogger())

	userID := fmt.Sprintf("integ-flow-%d", time.Now().UnixNano())
	anomalyTraceID := fmt.Sprintf("trace-anomaly-%d", time.Now().UnixNano())
	defer func() {
		keysToDelete := []string{windowKey(userID), dedupKey(userID, anomalyTraceID)}
		for i := 0; i < 5; i++ {
			keysToDelete = append(keysToDelete, dedupKey(userID, fmt.Sprintf("trace-baseline-%d", i)))
		}
		cleanupRdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
		cleanupRdb.Del(ctx, keysToDelete...)
		cleanupRdb.Close()
	}()

	// Feed baseline events: 5 events at 100.0 (rolling avg = 100.0)
	for i := 0; i < 5; i++ {
		_, err := processor.ProcessEvent(ctx, &eventpb.Event{
			UserId:    userID,
			EventType: "baseline",
			Value:     100.0,
			Timestamp: time.Now().Unix(),
			TraceId:   fmt.Sprintf("trace-baseline-%d", i),
		})
		if err != nil {
			t.Fatalf("baseline event %d failed: %v", i, err)
		}
	}

	// Verify no alerts dispatched during baseline
	if len(recNotif.receivedAlerts) != 0 {
		t.Errorf("expected 0 alerts during baseline, got %d", len(recNotif.receivedAlerts))
	}

	// Feed anomalous event: value 200.0 > 100.0 * 1.5 (150.0)
	res, err := processor.ProcessEvent(ctx, &eventpb.Event{
		UserId:    userID,
		EventType: "spike",
		Value:     200.0,
		Timestamp: time.Now().Unix(),
		TraceId:   anomalyTraceID,
	})
	if err != nil {
		t.Fatalf("process anomalous event failed: %v", err)
	}

	if !res.Success {
		t.Errorf("expected success=true")
	}
	if !res.IsAnomaly {
		t.Errorf("expected is_anomaly=true for spike value 200.0")
	}

	// Verify Notification Service received the alert
	select {
	case alert := <-recNotif.receivedAlerts:
		if alert.UserId != userID || alert.EventValue != 200.0 || alert.TraceId != anomalyTraceID {
			t.Errorf("notification alert mismatch: %+v", alert)
		}
		t.Logf("verified alert received by Notification Service: %+v", alert)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for anomaly alert to reach Notification Service")
	}

	// 4. Verify record was durably written to PostgreSQL
	var (
		dbUserID     string
		dbEventType  string
		dbValue      float64
		dbRollingAvg *float64
		dbIsAnomaly  bool
		dbTraceID    string
	)

	query := `
		SELECT user_id, event_type, event_value, rolling_avg, is_anomaly, trace_id
		FROM processed_events
		WHERE trace_id = $1;
	`
	row := pool.QueryRow(ctx, query, anomalyTraceID)
	err = row.Scan(&dbUserID, &dbEventType, &dbValue, &dbRollingAvg, &dbIsAnomaly, &dbTraceID)
	if err != nil {
		t.Fatalf("failed to query saved event from postgres: %v", err)
	}

	if dbUserID != userID || dbEventType != "spike" || dbValue != 200.0 {
		t.Errorf("db values mismatch: user=%s type=%s val=%f", dbUserID, dbEventType, dbValue)
	}
	if !dbIsAnomaly {
		t.Errorf("expected db is_anomaly=true")
	}
	if dbRollingAvg == nil {
		t.Errorf("expected non-nil rolling_avg in db")
	} else {
		t.Logf("verified postgres row: user=%s, value=%.2f, rolling_avg=%.2f, is_anomaly=%v, trace=%s",
			dbUserID, dbValue, *dbRollingAvg, dbIsAnomaly, dbTraceID)
	}
}

func TestIntegration_GracefulDegradation_WhenRedisIsDown(t *testing.T) {
	cfg := LoadConfig()
	ctx := context.Background()

	// Check Postgres
	pool, err := pgxpool.New(ctx, cfg.PostgresDSN)
	if err != nil {
		t.Skipf("Postgres pool init failed: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("Postgres ping failed: %v", err)
	}
	defer pool.Close()

	repo, err := NewPostgresEventRepository(ctx, cfg.PostgresDSN, integrationLogger())
	if err != nil {
		t.Fatalf("failed to create repo: %v", err)
	}
	defer repo.Close()

	// Point Redis to an unreachable port to simulate outage
	deadRedisStore := NewRedisHotStateStore("127.0.0.1:59999", 10, integrationLogger())
	defer deadRedisStore.Close()

	mockNotif := &scriptedNotificationClient{}
	outboxRelay := NewOutboxRelay(repo, mockNotif, integrationLogger())
	outboxRelay.Start()
	defer outboxRelay.Stop()

	processor := NewEventProcessor(deadRedisStore, repo, outboxRelay, cfg, integrationLogger())

	// Event 1: Value 150.0 < fallback threshold 1000.0 -> is_anomaly = false
	traceNormal := fmt.Sprintf("trace-degrade-norm-%d", time.Now().UnixNano())
	resNormal, err := processor.ProcessEvent(ctx, &eventpb.Event{
		UserId:    "user-degraded",
		EventType: "transaction",
		Value:     150.0,
		Timestamp: time.Now().Unix(),
		TraceId:   traceNormal,
	})
	if err != nil {
		t.Fatalf("expected gRPC call to succeed despite Redis failure, got %v", err)
	}
	if resNormal.IsAnomaly {
		t.Errorf("expected is_anomaly=false for value 150.0 under fallback threshold")
	}

	// Event 2: Value 1500.0 > fallback threshold 1000.0 -> is_anomaly = true
	traceAnomaly := fmt.Sprintf("trace-degrade-anom-%d", time.Now().UnixNano())
	resAnomaly, err := processor.ProcessEvent(ctx, &eventpb.Event{
		UserId:    "user-degraded",
		EventType: "transaction",
		Value:     1500.0,
		Timestamp: time.Now().Unix(),
		TraceId:   traceAnomaly,
	})
	if err != nil {
		t.Fatalf("expected gRPC call to succeed, got %v", err)
	}
	if !resAnomaly.IsAnomaly {
		t.Errorf("expected is_anomaly=true for value 1500.0 exceeding fallback threshold")
	}

	// Verify alert dispatched for the fallback anomaly via OutboxRelay
	var alertsCount int
	for retries := 0; retries < 100; retries++ {
		mockNotif.mu.Lock()
		alertsCount = len(mockNotif.sentReqs)
		mockNotif.mu.Unlock()
		if alertsCount >= 1 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if alertsCount != 1 {
		t.Errorf("expected 1 alert dispatched for fallback anomaly, got %d", alertsCount)
	}

	// Verify both rows in Postgres have rolling_avg IS NULL
	var countNull int
	checkQuery := `
		SELECT COUNT(*) FROM processed_events
		WHERE trace_id IN ($1, $2) AND rolling_avg IS NULL;
	`
	err = pool.QueryRow(ctx, checkQuery, traceNormal, traceAnomaly).Scan(&countNull)
	if err != nil {
		t.Fatalf("failed to query degraded events in postgres: %v", err)
	}
	if countNull != 2 {
		t.Errorf("expected 2 events with NULL rolling_avg in postgres, got %d", countNull)
	}
	t.Logf("successfully verified graceful degradation: 2 events persisted with NULL rolling_avg and fallback anomaly detection")
}

func TestIntegration_ReplayRecoveryAndOutboxLease(t *testing.T) {
	cfg := LoadConfig()
	ctx := context.Background()

	rdb := redis.NewClient(&redis.Options{Addr: cfg.RedisAddr})
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("Redis unavailable at %s: %v", cfg.RedisAddr, err)
	}
	defer rdb.Close()

	pool, err := pgxpool.New(ctx, cfg.PostgresDSN)
	if err != nil {
		t.Skipf("Postgres pool init failed: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Skipf("Postgres ping failed: %v", err)
	}
	defer pool.Close()

	repo, err := NewPostgresEventRepository(ctx, cfg.PostgresDSN, integrationLogger())
	if err != nil {
		t.Fatalf("failed to create repo: %v", err)
	}
	defer repo.Close()

	hotState := NewRedisHotStateStore(cfg.RedisAddr, cfg.RedisWindowSize, integrationLogger())
	defer hotState.Close()

	now := time.Now().UTC()
	suffix := time.Now().UnixNano()
	userID := fmt.Sprintf("integ-replay-user-%d", suffix)
	traceID := fmt.Sprintf("trace-replay-lease-%d", suffix)

	defer func() {
		_, _ = pool.Exec(ctx, `DELETE FROM alert_outbox WHERE trace_id = $1`, traceID)
		_, _ = pool.Exec(ctx, `DELETE FROM processed_events WHERE trace_id = $1`, traceID)
		_ = rdb.Del(ctx, windowKey(userID), dedupKey(userID, traceID)).Err()
	}()

	rollingAvg := 100.0
	rec := &ProcessedEventRecord{
		UserID:         userID,
		EventType:      "spike",
		EventValue:     250.0,
		RollingAvg:     &rollingAvg,
		IsAnomaly:      true,
		TraceID:        traceID,
		EventTimestamp: now,
	}
	alert := &OutboxAlert{
		TraceID:        traceID,
		UserID:         userID,
		EventType:      "spike",
		EventValue:     250.0,
		EventTimestamp: now,
		Traceparent:    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
		Tracestate:     "congo=t61rcWkgMzE",
	}

	// 1. Initial insert persists processed_events + alert_outbox with redis_committed = false
	res1, err := repo.SaveProcessedEvent(ctx, rec, alert)
	if err != nil {
		t.Fatalf("initial SaveProcessedEvent failed: %v", err)
	}
	if !res1.Inserted || res1.RedisCommitted {
		t.Fatalf("expected Inserted=true, RedisCommitted=false; got %+v", res1)
	}

	// 2. Duplicate trace_id before MarkRedisCommitted reports Inserted=false, RedisCommitted=false
	res2, err := repo.SaveProcessedEvent(ctx, rec, alert)
	if err != nil {
		t.Fatalf("duplicate SaveProcessedEvent before MarkRedisCommitted failed: %v", err)
	}
	if res2.Inserted || res2.RedisCommitted {
		t.Fatalf("expected Inserted=false, RedisCommitted=false before MarkRedisCommitted; got %+v", res2)
	}

	// 3. Recover Redis commit and mark committed in Postgres
	if err := hotState.CommitEvent(ctx, userID, rec.EventValue, rec.IsAnomaly, traceID); err != nil {
		t.Fatalf("hotState.CommitEvent recovery failed: %v", err)
	}
	if err := repo.MarkRedisCommitted(ctx, traceID); err != nil {
		t.Fatalf("MarkRedisCommitted failed: %v", err)
	}

	// 4. Duplicate trace_id after MarkRedisCommitted reports Inserted=false, RedisCommitted=true
	res3, err := repo.SaveProcessedEvent(ctx, rec, alert)
	if err != nil {
		t.Fatalf("duplicate SaveProcessedEvent after MarkRedisCommitted failed: %v", err)
	}
	if res3.Inserted || !res3.RedisCommitted {
		t.Fatalf("expected Inserted=false, RedisCommitted=true after MarkRedisCommitted; got %+v", res3)
	}

	// 5. Outbox lease reclamation + completion + late reschedule fencing
	var outboxID int64
	if err := pool.QueryRow(ctx, `SELECT id FROM alert_outbox WHERE trace_id = $1`, traceID).Scan(&outboxID); err != nil {
		t.Fatalf("failed to look up outbox row id: %v", err)
	}

	// Simulate crashed worker holding an expired in_flight lease
	if _, err := pool.Exec(ctx, `
		UPDATE alert_outbox
		SET status = 'in_flight',
		    lease_expires_at = NOW() - INTERVAL '5 seconds',
		    next_attempt_at = TIMESTAMPTZ '2000-01-01 00:00:00Z'
		WHERE id = $1
	`, outboxID); err != nil {
		t.Fatalf("failed to set expired in_flight lease: %v", err)
	}

	claimed, err := repo.ClaimAlertOutbox(ctx, 16, 30*time.Second)
	if err != nil {
		t.Fatalf("ClaimAlertOutbox failed: %v", err)
	}
	var (
		reclaimed  bool
		firstToken int64
	)
	for _, c := range claimed {
		if c.ID == outboxID {
			reclaimed = true
			firstToken = c.LeaseToken
			if c.TraceID != traceID {
				t.Errorf("expected claimed trace_id %q, got %q", traceID, c.TraceID)
			}
			if c.LeaseToken != 1 {
				t.Errorf("expected initial claimed lease_token=1, got %d", c.LeaseToken)
			}
			break
		}
	}
	if !reclaimed {
		t.Fatalf("expected ClaimAlertOutbox to reclaim expired in_flight row id=%d, got %+v", outboxID, claimed)
	}

	// Expire the active lease and reclaim again to simulate a stalled worker.
	if _, err := pool.Exec(ctx, `
		UPDATE alert_outbox
		SET lease_expires_at = NOW() - INTERVAL '5 seconds'
		WHERE id = $1
	`, outboxID); err != nil {
		t.Fatalf("failed to expire active in_flight lease: %v", err)
	}

	reclaimedBatch, err := repo.ClaimAlertOutbox(ctx, 16, 30*time.Second)
	if err != nil {
		t.Fatalf("second ClaimAlertOutbox failed: %v", err)
	}
	var (
		reclaimedAgain bool
		secondToken    int64
	)
	for _, c := range reclaimedBatch {
		if c.ID == outboxID {
			reclaimedAgain = true
			secondToken = c.LeaseToken
			if c.LeaseToken != firstToken+1 {
				t.Errorf("expected monotonic lease_token=%d, got %d", firstToken+1, c.LeaseToken)
			}
			break
		}
	}
	if !reclaimedAgain {
		t.Fatalf("expected second ClaimAlertOutbox to reclaim row id=%d, got %+v", outboxID, reclaimedBatch)
	}

	// Stale first worker must not complete or reschedule while row is in_flight under secondToken.
	if err := repo.CompleteAlertOutbox(ctx, outboxID, firstToken); err != nil {
		t.Fatalf("stale CompleteAlertOutbox failed: %v", err)
	}
	if err := repo.RescheduleAlertOutbox(ctx, outboxID, firstToken, 1, time.Now().UTC().Add(time.Minute), "stale active worker error", false); err != nil {
		t.Fatalf("stale RescheduleAlertOutbox failed: %v", err)
	}

	var midStatus string
	var midToken int64
	if err := pool.QueryRow(ctx, `SELECT status, lease_token FROM alert_outbox WHERE id = $1`, outboxID).Scan(&midStatus, &midToken); err != nil {
		t.Fatalf("failed to inspect mid-lease state: %v", err)
	}
	if midStatus != OutboxStatusInFlight || midToken != secondToken {
		t.Fatalf("stale lease token modified in_flight row: status=%q lease_token=%d (want %q, %d)", midStatus, midToken, OutboxStatusInFlight, secondToken)
	}

	if err := repo.CompleteAlertOutbox(ctx, outboxID, secondToken); err != nil {
		t.Fatalf("CompleteAlertOutbox failed: %v", err)
	}

	// Late reschedule using secondToken after completion must be fenced out by status = 'in_flight'.
	if err := repo.RescheduleAlertOutbox(ctx, outboxID, secondToken, 1, time.Now().UTC().Add(time.Minute), "stale worker error", false); err != nil {
		t.Fatalf("RescheduleAlertOutbox failed: %v", err)
	}

	var (
		status    string
		attempts  int
		lastError string
		leaseNil  bool
	)
	if err := pool.QueryRow(ctx, `
		SELECT status, attempts, last_error, (lease_expires_at IS NULL)
		FROM alert_outbox
		WHERE id = $1
	`, outboxID).Scan(&status, &attempts, &lastError, &leaseNil); err != nil {
		t.Fatalf("failed to query final alert_outbox state: %v", err)
	}
	if status != OutboxStatusSent {
		t.Errorf("expected status=%q after CompleteAlertOutbox + late RescheduleAlertOutbox, got %q", OutboxStatusSent, status)
	}
	if attempts != 0 || lastError != "" || !leaseNil {
		t.Errorf("expected late reschedule to leave row untouched (attempts=0, last_error='', lease_expires_at IS NULL), got attempts=%d last_error=%q leaseNil=%v",
			attempts, lastError, leaseNil)
	}
}

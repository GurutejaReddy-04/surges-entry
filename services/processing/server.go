package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"hash/fnv"
	"io"
	"log/slog"
	"math"
	"strings"
	"time"

	eventpb "surges-entry/proto/gen/event"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const userLockStripes = 256

type NotificationClient interface {
	SendAlert(ctx context.Context, in *eventpb.AlertRequest, opts ...grpc.CallOption) (*eventpb.AlertResponse, error)
}

type AlertNotifier interface {
	Notify()
}

type EventProcessor struct {
	eventpb.UnimplementedProcessingServiceServer
	hotState      HotStateStore
	repo          EventRepository
	alertNotifier AlertNotifier
	config        Config
	logger        *slog.Logger
	userLocks     [userLockStripes]chan struct{}
}

func generateFallbackTraceID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%032x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func NewEventProcessor(
	hotState HotStateStore,
	repo EventRepository,
	alertNotifier AlertNotifier,
	config Config,
	logger *slog.Logger,
) *EventProcessor {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}

	p := &EventProcessor{
		hotState:      hotState,
		repo:          repo,
		alertNotifier: alertNotifier,
		config:        config,
		logger:        logger,
	}

	for i := range p.userLocks {
		p.userLocks[i] = make(chan struct{}, 1)
	}

	return p
}

// acquireUserLock serializes Read->Evaluate->Persist->Commit per user stripe
// with zero unbounded map growth and full context cancellation support.
func (s *EventProcessor) acquireUserLock(ctx context.Context, userID string) (func(), error) {
	h := fnv.New32a()
	_, _ = h.Write([]byte(userID))
	stripe := s.userLocks[h.Sum32()&(userLockStripes-1)]
	if stripe == nil {
		return func() {}, nil
	}

	select {
	case stripe <- struct{}{}:
		return func() { <-stripe }, nil
	case <-ctx.Done():
		return nil, status.Errorf(codes.Canceled, "context canceled waiting for user state lock: %v", ctx.Err())
	}
}

func (s *EventProcessor) ProcessEvent(ctx context.Context, req *eventpb.Event) (*eventpb.ProcessResponse, error) {
	if req == nil {
		return nil, status.Error(codes.InvalidArgument, "empty request payload")
	}

	if strings.TrimSpace(req.UserId) == "" || strings.IndexByte(req.UserId, 0) >= 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid or missing user_id in event")
	}

	if strings.TrimSpace(req.EventType) == "" || strings.IndexByte(req.EventType, 0) >= 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid or missing event_type in event")
	}

	if strings.IndexByte(req.TraceId, 0) >= 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid trace_id containing NUL byte")
	}

	// Poison pill protection: Prevent out-of-range floats from crashing PostgreSQL DECIMAL(10,2)
	if math.IsNaN(req.Value) || math.IsInf(req.Value, 0) || math.Abs(req.Value) > 99999999.99 {
		return nil, status.Error(codes.InvalidArgument, "value out of supported numeric range [-99999999.99, 99999999.99]")
	}

	// Preserve caller-provided idempotency/trace ID (critical for PostgreSQL ON CONFLICT deduplication
	// across Kafka replays). Only fall back to OTel span TraceID or random ID when absent.
	span := trace.SpanFromContext(ctx)
	var otelTraceID string
	if span.SpanContext().IsValid() {
		tid := span.SpanContext().TraceID().String()
		if tid != "" && tid != "00000000000000000000000000000000" {
			otelTraceID = tid
		}
	}

	traceID := strings.TrimSpace(req.TraceId)
	if traceID == "" {
		if otelTraceID != "" {
			traceID = otelTraceID
		} else {
			traceID = generateFallbackTraceID()
		}
	}

	// Serialize per-user Read -> Evaluate -> Persist -> Commit to eliminate concurrent
	// rolling-window baseline races for the same user_id.
	unlock, err := s.acquireUserLock(ctx, req.UserId)
	if err != nil {
		return nil, err
	}
	defer unlock()

	// 1. Hot-state cache: Read rolling average BEFORE persistence.
	// Never mutates Redis state prior to DB confirmation, preventing dual-write duplication on retries.
	// Returns nil if Redis is unavailable or on user cold start.
	rollingAvg := s.hotState.ComputeAverage(ctx, req.UserId, traceID)

	// 2. Anomaly detection: Two-tier evaluation against pre-existing window
	isAnomaly := DetermineAnomaly(req.Value, rollingAvg, s.config.DeviationMultiplier, s.config.FallbackThreshold)

	// 3. PostgreSQL transactional persistence: Processed event + alert_outbox in one ACID transaction
	var eventTime time.Time
	if req.Timestamp > 0 {
		eventTime = time.Unix(req.Timestamp, 0).UTC()
	} else {
		eventTime = time.Now().UTC()
	}

	record := &ProcessedEventRecord{
		UserID:         req.UserId,
		EventType:      req.EventType,
		EventValue:     req.Value,
		RollingAvg:     rollingAvg,
		IsAnomaly:      isAnomaly,
		TraceID:        traceID,
		EventTimestamp: eventTime,
	}

	var outboxAlert *OutboxAlert
	if isAnomaly {
		carrier := propagation.MapCarrier{}
		otel.GetTextMapPropagator().Inject(ctx, carrier)
		outboxAlert = &OutboxAlert{
			TraceID:        traceID,
			UserID:         req.UserId,
			EventType:      req.EventType,
			EventValue:     req.Value,
			EventTimestamp: eventTime,
			Traceparent:    carrier.Get("traceparent"),
			Tracestate:     carrier.Get("tracestate"),
		}
	}

	var saveRes SaveResult
	var dbErr error
	backoff := 50 * time.Millisecond
	maxAttempts := 3

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		saveRes, dbErr = s.repo.SaveProcessedEvent(ctx, record, outboxAlert)
		if dbErr == nil {
			break
		}

		s.logger.WarnContext(ctx, "failed to persist processed event to database, retrying",
			"attempt", attempt,
			"max_attempts", maxAttempts,
			"user_id", req.UserId,
			"trace_id", traceID,
			"error", dbErr,
		)

		if attempt < maxAttempts {
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, status.Errorf(codes.Canceled, "context canceled during db retry: %v", ctx.Err())
			case <-timer.C:
				backoff *= 2
			}
		}
	}

	if dbErr != nil {
		s.logger.ErrorContext(ctx, "failed to persist processed event after retries; returning gRPC error to prevent offset commit",
			"user_id", req.UserId,
			"trace_id", traceID,
			"error", dbErr,
		)
		return nil, status.Errorf(codes.Unavailable, "database persistence failed: %v", dbErr)
	}

	// On duplicate replay, preserve PostgreSQL's persisted is_anomaly verdict so recovery
	// commits to Redis and ProcessResponse remain consistent with the original decision.
	if !saveRes.Inserted {
		isAnomaly = saveRes.IsAnomaly
	}

	redisCommitted := saveRes.RedisCommitted

	// 4. Redis Hot State Commit: Execute on initial insert OR on replay recovery when redis_committed is still false.
	if saveRes.Inserted || !saveRes.RedisCommitted {
		var commitErr error
		commitBackoff := 50 * time.Millisecond
	commitLoop:
		for attempt := 1; attempt <= 3; attempt++ {
			commitErr = s.hotState.CommitEvent(ctx, req.UserId, req.Value, isAnomaly, traceID)
			if commitErr == nil {
				break
			}
			if attempt < 3 {
				timer := time.NewTimer(commitBackoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					break commitLoop
				case <-timer.C:
					commitBackoff *= 2
				}
			}
		}

		if commitErr != nil {
			s.logger.WarnContext(ctx, "failed to commit event to redis hot state window after retries (audit record safely in postgres)",
				"user_id", req.UserId,
				"trace_id", traceID,
				"error", commitErr,
			)
		} else if markErr := s.repo.MarkRedisCommitted(ctx, traceID); markErr != nil {
			s.logger.WarnContext(ctx, "failed to mark redis_committed in postgres (hot state already committed)",
				"user_id", req.UserId,
				"trace_id", traceID,
				"error", markErr,
			)
		} else {
			redisCommitted = true
		}
	} else {
		s.logger.InfoContext(ctx, "skipping redis hot state commit and alert dispatch for duplicate replayed event",
			"user_id", req.UserId,
			"trace_id", traceID,
		)
	}

	// 5. Outbox relay wake-up: Notify ONLY for newly inserted anomalies (prevents duplicate alerts on replay)
	if saveRes.Inserted && isAnomaly && s.alertNotifier != nil {
		s.alertNotifier.Notify()
	}

	logAttrs := []any{
		"trace_id", traceID,
		"user_id", req.UserId,
		"event_type", req.EventType,
		"value", req.Value,
		"rolling_avg", rollingAvg,
		"is_anomaly", isAnomaly,
		"inserted", saveRes.Inserted,
		"redis_committed", redisCommitted,
	}
	if otelTraceID != "" {
		logAttrs = append(logAttrs, "otel_trace_id", otelTraceID)
	}
	s.logger.InfoContext(ctx, "event processed", logAttrs...)

	return &eventpb.ProcessResponse{
		Success:     true,
		Message:     "event processed successfully",
		ProcessedAt: time.Now().Unix(),
		IsAnomaly:   isAnomaly,
	}, nil
}

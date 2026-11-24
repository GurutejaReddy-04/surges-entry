package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	eventpb "surges-entry/proto/gen/event"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	defaultDLQTopic        = "events.dlq"
	defaultBaseBackoff     = 250 * time.Millisecond
	defaultMaxBackoff      = 10 * time.Second
	maxPayloadPreviewBytes = 256
)

type ProcessingClient interface {
	ProcessEvent(ctx context.Context, in *eventpb.Event, opts ...grpc.CallOption) (*eventpb.ProcessResponse, error)
}

// DLQProducer publishes unrecoverable poison-pill messages to a dead-letter topic.
type DLQProducer interface {
	PublishDLQ(ctx context.Context, topic string, msg *sarama.ConsumerMessage, reason string, traceID string) error
}

// ReadinessTracker tracks consumer session activity and active degraded partition claims
// so /readyz returns 503 whenever no session is active or any claimed partition is in backoff.
type ReadinessTracker struct {
	sessionActive  atomic.Bool
	closing        atomic.Bool
	degradedClaims atomic.Int32
}

// SetSessionActive updates session liveness and resets any stale degraded claim count
// across consumer group rebalances or session restarts. During shutdown (SetClosing),
// activating the session is ignored so readiness cannot flip back to true.
func (r *ReadinessTracker) SetSessionActive(active bool) {
	r.degradedClaims.Store(0)
	if active && r.closing.Load() {
		return
	}
	r.sessionActive.Store(active)
}

// SetClosing marks the service as shutting down so readiness remains false permanently.
func (r *ReadinessTracker) SetClosing() {
	r.closing.Store(true)
	r.degradedClaims.Store(0)
	r.sessionActive.Store(false)
}

// EnterDegraded increments the count of partitions currently retrying in backoff.
func (r *ReadinessTracker) EnterDegraded() {
	r.degradedClaims.Add(1)
}

// ExitDegraded atomically decrements the degraded claim count, clamping at zero.
func (r *ReadinessTracker) ExitDegraded() {
	for {
		cur := r.degradedClaims.Load()
		if cur <= 0 {
			return
		}
		if r.degradedClaims.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

// IsReady reports true only when a consumer session is active and no claimed partition is degraded.
func (r *ReadinessTracker) IsReady() bool {
	return r.sessionActive.Load() && r.degradedClaims.Load() == 0
}

type IngestionHandler struct {
	client      ProcessingClient
	dlq         DLQProducer
	dlqTopic    string
	logger      *slog.Logger
	timeout     time.Duration
	readiness   *ReadinessTracker
	baseBackoff time.Duration
	maxBackoff  time.Duration
}

func NewIngestionHandler(
	client ProcessingClient,
	dlq DLQProducer,
	dlqTopic string,
	logger *slog.Logger,
	timeout time.Duration,
	readiness *ReadinessTracker,
) *IngestionHandler {
	if strings.TrimSpace(dlqTopic) == "" {
		dlqTopic = defaultDLQTopic
	}
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	return &IngestionHandler{
		client:      client,
		dlq:         dlq,
		dlqTopic:    dlqTopic,
		logger:      logger,
		timeout:     timeout,
		readiness:   readiness,
		baseBackoff: defaultBaseBackoff,
		maxBackoff:  defaultMaxBackoff,
	}
}

// truncateUTF8 truncates b at a valid UTF-8 rune boundary <= maxBytes,
// sanitizing any malformed byte sequences and appending "...(truncated)" when b exceeds maxBytes.
func truncateUTF8(b []byte, maxBytes int) string {
	const suffix = "...(truncated)"
	if maxBytes <= 0 || len(b) == 0 {
		return ""
	}
	if len(b) <= maxBytes {
		return strings.ToValidUTF8(string(b), "")
	}
	limit := maxBytes - len(suffix)
	if limit <= 0 {
		end := maxBytes
		for end > 0 && !utf8.RuneStart(b[end]) {
			end--
		}
		return strings.ToValidUTF8(string(b[:end]), "")
	}
	end := limit
	for end > 0 && !utf8.RuneStart(b[end]) {
		end--
	}
	return strings.ToValidUTF8(string(b[:end]), "") + suffix
}

func payloadSHA256(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func jitteredBackoff(d time.Duration) time.Duration {
	if d <= 0 {
		return time.Millisecond
	}
	// +/- 20% jitter to avoid thundering-herd retries across partitions.
	factor := 0.8 + rand.Float64()*0.4
	jittered := time.Duration(float64(d) * factor)
	if jittered < time.Millisecond {
		return time.Millisecond
	}
	return jittered
}

// deterministicKafkaTraceID derives a stable 32-hex-char idempotency key from immutable
// Kafka message coordinates so crash-replays and offset rewinds produce the exact same
// key even when the upstream producer omits trace_id.
func deterministicKafkaTraceID(msg *sarama.ConsumerMessage) string {
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s:%d:%d", msg.Topic, msg.Partition, msg.Offset)))
	return hex.EncodeToString(sum[:16])
}

func (h *IngestionHandler) Setup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("kafka consumer group session setup initiated",
		"member_id", session.MemberID(),
		"generation_id", session.GenerationID(),
		"claims", session.Claims(),
	)
	if session.Context() != nil && session.Context().Err() != nil {
		return nil
	}
	if h.readiness != nil {
		h.readiness.SetSessionActive(true)
	}
	return nil
}

func (h *IngestionHandler) Cleanup(session sarama.ConsumerGroupSession) error {
	h.logger.Info("kafka consumer group session cleanup initiated",
		"member_id", session.MemberID(),
		"generation_id", session.GenerationID(),
	)
	if h.readiness != nil {
		h.readiness.SetSessionActive(false)
	}
	return nil
}

func (h *IngestionHandler) routeToDLQ(ctx context.Context, msg *sarama.ConsumerMessage, reason string, traceID string) error {
	h.logger.WarnContext(ctx, "routing unrecoverable message to dead-letter queue",
		"partition", msg.Partition,
		"offset", msg.Offset,
		"dlq_topic", h.dlqTopic,
		"trace_id", traceID,
		"reason", reason,
		"payload_bytes", len(msg.Value),
		"payload_sha256", payloadSHA256(msg.Value),
		"payload_preview", truncateUTF8(msg.Value, maxPayloadPreviewBytes),
	)

	if h.dlq == nil {
		return errors.New("dlq producer is not configured")
	}

	if err := h.dlq.PublishDLQ(ctx, h.dlqTopic, msg, reason, traceID); err != nil {
		h.logger.ErrorContext(ctx, "failed to publish poison pill to dead-letter queue",
			"partition", msg.Partition,
			"offset", msg.Offset,
			"dlq_topic", h.dlqTopic,
			"trace_id", traceID,
			"error", err,
		)
		return fmt.Errorf("publish to dlq topic %q: %w", h.dlqTopic, err)
	}
	return nil
}

func (h *IngestionHandler) ProcessSingleMessage(ctx context.Context, msg *sarama.ConsumerMessage) error {
	if msg == nil {
		return errors.New("cannot process nil kafka message")
	}
	if h.client == nil {
		return errors.New("processing client is not initialized")
	}
	fallbackID := deterministicKafkaTraceID(msg)
	var fallbackTS int64
	if !msg.Timestamp.IsZero() {
		fallbackTS = msg.Timestamp.Unix()
	}
	event, err := ParseAndValidateEvent(msg.Value, fallbackID, fallbackTS)
	if err != nil {
		return h.routeToDLQ(ctx, msg, err.Error(), fallbackID)
	}

	tracer := otel.Tracer("ingestion-service")
	spanCtx, span := tracer.Start(ctx, "ingestion.consume_event",
		trace.WithAttributes(
			attribute.String("user_id", event.UserId),
			attribute.String("event_type", event.EventType),
			attribute.String("event.idempotency_key", event.TraceId),
			attribute.Int("partition", int(msg.Partition)),
			attribute.Int64("offset", msg.Offset),
		),
	)
	defer span.End()

	// Preserve deterministic event.TraceId across replays; never overwrite with an ephemeral
	// per-attempt OTel span TraceID (which would bypass PostgreSQL ON CONFLICT deduplication).
	// W3C traceparent headers still propagate the OTel span context over gRPC automatically.

	// Fast retry loop (3 attempts: 50ms, 100ms) for transient gRPC forwarding failures
	var forwardErr error
	var resp *eventpb.ProcessResponse
	backoff := 50 * time.Millisecond
	maxAttempts := 3

	for attempt := 1; attempt <= maxAttempts; attempt++ {
		rpcCtx, cancel := context.WithTimeout(spanCtx, h.timeout)
		resp, forwardErr = h.client.ProcessEvent(rpcCtx, event)
		cancel()

		if forwardErr == nil && resp != nil && resp.Success {
			break
		}

		if forwardErr == nil && resp == nil {
			forwardErr = errors.New("processing service returned nil response")
		} else if forwardErr == nil && !resp.Success {
			forwardErr = fmt.Errorf("processing service rejected event: %s", resp.Message)
		}

		// Poison pill defense: route explicitly rejected InvalidArgument messages to DLQ.
		if forwardErr != nil {
			st, ok := status.FromError(forwardErr)
			if ok && st.Code() == codes.InvalidArgument {
				return h.routeToDLQ(spanCtx, msg, forwardErr.Error(), event.TraceId)
			}
		}

		if attempt < maxAttempts {
			h.logger.WarnContext(spanCtx, "forward to processing service failed, retrying",
				"attempt", attempt,
				"max_attempts", maxAttempts,
				"backoff_ms", backoff.Milliseconds(),
				"user_id", event.UserId,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"error", forwardErr,
			)
			timer := time.NewTimer(backoff)
			select {
			case <-ctx.Done():
				timer.Stop()
				return fmt.Errorf("context canceled during retry: %w", ctx.Err())
			case <-timer.C:
				backoff *= 2
			}
		} else {
			h.logger.WarnContext(spanCtx, "forward to processing service failed",
				"attempt", attempt,
				"max_attempts", maxAttempts,
				"user_id", event.UserId,
				"partition", msg.Partition,
				"offset", msg.Offset,
				"error", forwardErr,
			)
		}
	}

	if forwardErr != nil {
		return fmt.Errorf("forward to processing service failed after %d attempts: %w", maxAttempts, forwardErr)
	}

	h.logger.InfoContext(spanCtx, "event successfully forwarded to processing service",
		"trace_id", event.TraceId,
		"user_id", event.UserId,
		"event_type", event.EventType,
		"value", event.Value,
		"partition", msg.Partition,
		"offset", msg.Offset,
		"processed_at", resp.ProcessedAt,
	)

	return nil
}

func (h *IngestionHandler) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	degraded := false
	defer func() {
		if degraded && h.readiness != nil {
			h.readiness.ExitDegraded()
		}
	}()

	baseBackoff := h.baseBackoff
	if baseBackoff <= 0 {
		baseBackoff = defaultBaseBackoff
	}
	maxBackoff := h.maxBackoff
	if maxBackoff <= 0 {
		maxBackoff = defaultMaxBackoff
	}

	for {
		if session.Context().Err() != nil {
			return nil
		}

		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				return nil
			}

			err := h.ProcessSingleMessage(session.Context(), msg)
			if err == nil {
				session.MarkMessage(msg, "")
				continue
			}

			// Retry in-place without returning an error from ConsumeClaim, preventing Sarama
			// from tearing down the consumer group session and tight-looping rebalances.
			if !degraded {
				degraded = true
				if h.readiness != nil {
					h.readiness.EnterDegraded()
				}
			}

			backoff := baseBackoff
			for {
				if session.Context().Err() != nil {
					return nil
				}

				wait := jitteredBackoff(backoff)
				h.logger.WarnContext(session.Context(), "message processing failed; backing off in-place before retry",
					"partition", msg.Partition,
					"offset", msg.Offset,
					"backoff_ms", wait.Milliseconds(),
					"error", err,
				)

				timer := time.NewTimer(wait)
				select {
				case <-session.Context().Done():
					timer.Stop()
					return nil
				case <-timer.C:
				}

				err = h.ProcessSingleMessage(session.Context(), msg)
				if err == nil {
					if degraded {
						degraded = false
						if h.readiness != nil {
							h.readiness.ExitDegraded()
						}
					}
					session.MarkMessage(msg, "")
					break
				}

				backoff *= 2
				if backoff > maxBackoff {
					backoff = maxBackoff
				}
			}

		case <-session.Context().Done():
			return nil
		}
	}
}

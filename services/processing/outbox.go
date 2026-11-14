package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"sync"
	"time"

	eventpb "surges-entry/proto/gen/event"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/propagation"
)

const (
	defaultOutboxWorkers      = 4
	defaultOutboxBatchSize    = 4
	defaultOutboxLeaseTTL     = 30 * time.Second
	defaultOutboxPollInterval = 1 * time.Second
	defaultOutboxRPCTimeout   = 3 * time.Second
	defaultOutboxDBTimeout    = 2 * time.Second
	defaultOutboxMaxAttempts  = 10
	defaultOutboxBaseBackoff  = 250 * time.Millisecond
	defaultOutboxMaxBackoff   = 30 * time.Second
)

// OutboxStore defines the persistence operations required by OutboxRelay.
type OutboxStore interface {
	ClaimAlertOutbox(ctx context.Context, limit int, leaseTTL time.Duration) ([]OutboxAlertRecord, error)
	CompleteAlertOutbox(ctx context.Context, id int64, leaseToken int64) error
	RescheduleAlertOutbox(ctx context.Context, id int64, leaseToken int64, attempts int, nextAttempt time.Time, lastErr string, dead bool) error
}

// OutboxRelay asynchronously claims persisted anomaly alerts using short DB
// leases and dispatches them to NotificationService with W3C trace propagation.
type OutboxRelay struct {
	store        OutboxStore
	client       NotificationClient
	logger       *slog.Logger
	workers      int
	batchSize    int
	leaseTTL     time.Duration
	pollInterval time.Duration
	rpcTimeout   time.Duration
	maxAttempts  int
	baseBackoff  time.Duration
	maxBackoff   time.Duration

	notifyCh  chan struct{}
	ctx       context.Context
	cancel    context.CancelFunc
	startOnce sync.Once
	stopOnce  sync.Once
	wg        sync.WaitGroup
}

// NewOutboxRelay constructs an OutboxRelay with production defaults.
func NewOutboxRelay(store OutboxStore, client NotificationClient, logger *slog.Logger) *OutboxRelay {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &OutboxRelay{
		store:        store,
		client:       client,
		logger:       logger,
		workers:      defaultOutboxWorkers,
		batchSize:    defaultOutboxBatchSize,
		leaseTTL:     defaultOutboxLeaseTTL,
		pollInterval: defaultOutboxPollInterval,
		rpcTimeout:   defaultOutboxRPCTimeout,
		maxAttempts:  defaultOutboxMaxAttempts,
		baseBackoff:  defaultOutboxBaseBackoff,
		maxBackoff:   defaultOutboxMaxBackoff,
		notifyCh:     make(chan struct{}, 1),
		ctx:          ctx,
		cancel:       cancel,
	}
}

// Start launches the relay worker goroutines. Calling Start multiple times is safe and idempotent.
func (r *OutboxRelay) Start() {
	if r == nil {
		return
	}
	r.startOnce.Do(func() {
		if r.store == nil || r.client == nil {
			return
		}
		workers := r.workers
		if workers <= 0 {
			workers = defaultOutboxWorkers
		}
		for i := 0; i < workers; i++ {
			r.wg.Add(1)
			go r.runWorker()
		}
	})
}

// Notify wakes a relay worker immediately to drain pending outbox rows without blocking.
func (r *OutboxRelay) Notify() {
	if r == nil {
		return
	}
	select {
	case r.notifyCh <- struct{}{}:
	default:
	}
}

// Stop cancels the relay context and waits for all workers to exit. Calling Stop multiple times is idempotent.
func (r *OutboxRelay) Stop() {
	if r == nil {
		return
	}
	r.stopOnce.Do(func() {
		if r.cancel != nil {
			r.cancel()
		}
		r.wg.Wait()
	})
}

func (r *OutboxRelay) runWorker() {
	defer r.wg.Done()

	pollInterval := r.pollInterval
	if pollInterval <= 0 {
		pollInterval = defaultOutboxPollInterval
	}
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-r.ctx.Done():
			return
		case <-r.notifyCh:
			r.drain(r.ctx)
		case <-ticker.C:
			r.drain(r.ctx)
		}
	}
}

func (r *OutboxRelay) drain(ctx context.Context) {
	batchSize := r.batchSize
	if batchSize <= 0 {
		batchSize = defaultOutboxBatchSize
	}

	for {
		if ctx.Err() != nil {
			return
		}

		claimCtx, claimCancel := context.WithTimeout(ctx, r.effectiveRPCTimeout())
		batch, err := r.store.ClaimAlertOutbox(claimCtx, batchSize, r.effectiveLeaseTTL())
		claimCancel()
		if err != nil {
			if ctx.Err() == nil {
				r.logger.WarnContext(ctx, "failed to claim alert outbox batch", "error", err)
			}
			return
		}
		if len(batch) == 0 {
			return
		}

		for _, rec := range batch {
			if ctx.Err() != nil {
				return
			}
			r.dispatchRecord(ctx, rec)
		}

		if len(batch) < batchSize {
			return
		}
	}
}

func (r *OutboxRelay) dispatchRecord(ctx context.Context, rec OutboxAlertRecord) {
	rpcTimeout := r.effectiveRPCTimeout()
	rpcCtx, rpcCancel := context.WithTimeout(ctx, rpcTimeout)
	defer rpcCancel()

	if rec.Traceparent != "" {
		carrier := propagation.MapCarrier{
			"traceparent": rec.Traceparent,
			"tracestate":  rec.Tracestate,
		}
		rpcCtx = otel.GetTextMapPropagator().Extract(rpcCtx, carrier)
	}

	req := &eventpb.AlertRequest{
		UserId:     rec.UserID,
		EventType:  rec.EventType,
		EventValue: rec.EventValue,
		IsAnomaly:  true,
		TraceId:    rec.TraceID,
		Timestamp:  rec.EventTimestamp.Unix(),
	}

	resp, err := r.client.SendAlert(rpcCtx, req)
	if err == nil && (resp == nil || !resp.Success) {
		err = fmt.Errorf("notification service rejected alert (resp=%v)", resp)
	}

	if err == nil {
		// Persist completion with a bounded independent context even if Stop() cancelled
		// r.ctx after SendAlert succeeded, preventing duplicate re-dispatch on lease expiry.
		opCtx, opCancel := context.WithTimeout(context.Background(), defaultOutboxDBTimeout)
		defer opCancel()

		if completeErr := r.store.CompleteAlertOutbox(opCtx, rec.ID, rec.LeaseToken); completeErr != nil {
			r.logger.WarnContext(rpcCtx, "failed to mark alert outbox row as sent",
				"outbox_id", rec.ID,
				"trace_id", rec.TraceID,
				"error", completeErr,
			)
			return
		}
		r.logger.InfoContext(rpcCtx, "anomaly alert dispatched from outbox",
			"outbox_id", rec.ID,
			"user_id", rec.UserID,
			"trace_id", rec.TraceID,
		)
		return
	}

	// If the relay is shutting down, skip rescheduling so the expired lease
	// lets another worker or restart reclaim the row without inflating attempts.
	if ctx.Err() != nil {
		return
	}

	opCtx, opCancel := context.WithTimeout(context.Background(), defaultOutboxDBTimeout)
	defer opCancel()

	nextAttempts := rec.Attempts + 1
	maxAttempts := r.maxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultOutboxMaxAttempts
	}
	dead := nextAttempts >= maxAttempts
	nextAttemptAt := time.Now().UTC().Add(r.computeBackoff(rec.Attempts))

	if reschedErr := r.store.RescheduleAlertOutbox(opCtx, rec.ID, rec.LeaseToken, nextAttempts, nextAttemptAt, err.Error(), dead); reschedErr != nil {
		r.logger.WarnContext(rpcCtx, "failed to reschedule alert outbox row",
			"outbox_id", rec.ID,
			"trace_id", rec.TraceID,
			"attempts", nextAttempts,
			"dead", dead,
			"error", reschedErr,
		)
		return
	}

	r.logger.WarnContext(rpcCtx, "failed to dispatch alert from outbox; rescheduled",
		"outbox_id", rec.ID,
		"user_id", rec.UserID,
		"trace_id", rec.TraceID,
		"attempts", nextAttempts,
		"dead", dead,
		"next_attempt_at", nextAttemptAt,
		"error", err,
	)
}

func (r *OutboxRelay) computeBackoff(attempts int) time.Duration {
	base := r.baseBackoff
	if base <= 0 {
		base = defaultOutboxBaseBackoff
	}
	maxB := r.maxBackoff
	if maxB <= 0 {
		maxB = defaultOutboxMaxBackoff
	}
	if maxB < base {
		maxB = base
	}

	backoff := base
	for i := 0; i < attempts && backoff < maxB; i++ {
		backoff *= 2
		if backoff > maxB {
			backoff = maxB
			break
		}
	}

	// Apply +/- 20% jitter
	jitterFactor := 0.8 + rand.Float64()*0.4
	delay := time.Duration(float64(backoff) * jitterFactor)
	if delay <= 0 {
		return time.Millisecond
	}
	return delay
}

func (r *OutboxRelay) effectiveRPCTimeout() time.Duration {
	if r.rpcTimeout <= 0 {
		return defaultOutboxRPCTimeout
	}
	return r.rpcTimeout
}

func (r *OutboxRelay) effectiveLeaseTTL() time.Duration {
	if r.leaseTTL <= 0 {
		return defaultOutboxLeaseTTL
	}
	return r.leaseTTL
}

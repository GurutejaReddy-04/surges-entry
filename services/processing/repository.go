package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

const (
	OutboxStatusPending  = "pending"
	OutboxStatusInFlight = "in_flight"
	OutboxStatusSent     = "sent"
	OutboxStatusDead     = "dead"
)

type SaveResult struct {
	Inserted       bool
	RedisCommitted bool
	IsAnomaly      bool
}

type OutboxAlert struct {
	TraceID        string
	UserID         string
	EventType      string
	EventValue     float64
	EventTimestamp time.Time
	Traceparent    string
	Tracestate     string
}

type OutboxAlertRecord struct {
	ID int64
	OutboxAlert
	Attempts   int
	LeaseToken int64
}

type ProcessedEventRecord struct {
	UserID         string
	EventType      string
	EventValue     float64
	RollingAvg     *float64
	IsAnomaly      bool
	TraceID        string
	EventTimestamp time.Time
}

type EventRepository interface {
	SaveProcessedEvent(ctx context.Context, record *ProcessedEventRecord, alert *OutboxAlert) (SaveResult, error)
	Ping(ctx context.Context) error
	MarkRedisCommitted(ctx context.Context, traceID string) error
	ClaimAlertOutbox(ctx context.Context, limit int, leaseTTL time.Duration) ([]OutboxAlertRecord, error)
	CompleteAlertOutbox(ctx context.Context, id int64, leaseToken int64) error
	RescheduleAlertOutbox(ctx context.Context, id int64, leaseToken int64, attempts int, nextAttempt time.Time, lastErr string, dead bool) error
	Close()
}

type PostgresEventRepository struct {
	pool   *pgxpool.Pool
	logger *slog.Logger
}

func NewPostgresEventRepository(ctx context.Context, dsn string, logger *slog.Logger) (*PostgresEventRepository, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("failed to parse postgres dsn: %w", err)
	}

	cfg.MaxConns = 15
	cfg.MinConns = 2
	cfg.MaxConnLifetime = 30 * time.Minute

	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to postgres pool: %w", err)
	}

	// Verify connection; close pool on failure to avoid leaking background connections
	pingCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	if err := pool.Ping(pingCtx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("postgres ping check failed: %w", err)
	}

	return &PostgresEventRepository{
		pool:   pool,
		logger: logger,
	}, nil
}

func (r *PostgresEventRepository) Close() {
	if r.pool != nil {
		r.pool.Close()
	}
}

func (r *PostgresEventRepository) Ping(ctx context.Context) error {
	if r.pool == nil {
		return fmt.Errorf("postgres connection pool is not initialized")
	}
	return r.pool.Ping(ctx)
}

const (
	insertProcessedEventQuery = `
		INSERT INTO processed_events (
			user_id,
			event_type,
			event_value,
			rolling_avg,
			is_anomaly,
			trace_id,
			event_timestamp,
			ingested_at
		) VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
		ON CONFLICT (trace_id) DO NOTHING
		RETURNING id;
	`

	insertAlertOutboxQuery = `
		INSERT INTO alert_outbox (
			trace_id,
			user_id,
			event_type,
			event_value,
			event_timestamp,
			traceparent,
			tracestate
		) VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (trace_id) DO NOTHING;
	`

	selectRedisCommittedQuery = `
		SELECT redis_committed, is_anomaly FROM processed_events WHERE trace_id = $1;
	`
)

func (r *PostgresEventRepository) SaveProcessedEvent(ctx context.Context, record *ProcessedEventRecord, alert *OutboxAlert) (SaveResult, error) {
	if r.pool == nil {
		return SaveResult{}, fmt.Errorf("postgres connection pool is not initialized")
	}
	if record == nil {
		return SaveResult{}, fmt.Errorf("processed event record is nil")
	}

	eventTS := record.EventTimestamp.UTC()
	if record.EventTimestamp.IsZero() {
		eventTS = time.Now().UTC()
	}

	tx, err := r.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return SaveResult{}, fmt.Errorf("begin save processed event tx: %w", err)
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	var id int64
	err = tx.QueryRow(ctx, insertProcessedEventQuery,
		record.UserID,
		record.EventType,
		record.EventValue,
		record.RollingAvg,
		record.IsAnomaly,
		record.TraceID,
		eventTS,
	).Scan(&id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			// Duplicate event: inspect redis_committed and persisted is_anomaly verdict inside the same transaction
			var (
				redisCommitted bool
				isAnomaly      bool
			)
			if selectErr := tx.QueryRow(ctx, selectRedisCommittedQuery, record.TraceID).Scan(&redisCommitted, &isAnomaly); selectErr != nil {
				return SaveResult{}, fmt.Errorf("select redis_committed failed: %w", selectErr)
			}
			if commitErr := tx.Commit(ctx); commitErr != nil {
				return SaveResult{}, fmt.Errorf("commit duplicate save processed event tx: %w", commitErr)
			}
			return SaveResult{Inserted: false, RedisCommitted: redisCommitted, IsAnomaly: isAnomaly}, nil
		}
		return SaveResult{}, fmt.Errorf("db insert failed: %w", err)
	}

	if alert != nil {
		alertTS := alert.EventTimestamp.UTC()
		if alert.EventTimestamp.IsZero() {
			alertTS = eventTS
		}
		if _, execErr := tx.Exec(ctx, insertAlertOutboxQuery,
			alert.TraceID,
			alert.UserID,
			alert.EventType,
			alert.EventValue,
			alertTS,
			alert.Traceparent,
			alert.Tracestate,
		); execErr != nil {
			return SaveResult{}, fmt.Errorf("alert outbox insert failed: %w", execErr)
		}
	}

	if commitErr := tx.Commit(ctx); commitErr != nil {
		return SaveResult{}, fmt.Errorf("commit save processed event tx: %w", commitErr)
	}

	return SaveResult{Inserted: true, RedisCommitted: false, IsAnomaly: record.IsAnomaly}, nil
}

func (r *PostgresEventRepository) MarkRedisCommitted(ctx context.Context, traceID string) error {
	if r.pool == nil {
		return fmt.Errorf("postgres connection pool is not initialized")
	}

	const query = `
		UPDATE processed_events
		SET redis_committed = TRUE
		WHERE trace_id = $1;
	`
	if _, err := r.pool.Exec(ctx, query, traceID); err != nil {
		return fmt.Errorf("mark redis committed failed: %w", err)
	}
	return nil
}

// ClaimAlertOutbox leases claimable outbox rows inside a short transaction and
// commits before returning so no DB lock is held across downstream network RPCs.
func (r *PostgresEventRepository) ClaimAlertOutbox(ctx context.Context, limit int, leaseTTL time.Duration) ([]OutboxAlertRecord, error) {
	if r.pool == nil {
		return nil, fmt.Errorf("postgres connection pool is not initialized")
	}
	if limit <= 0 {
		limit = 16
	}
	leaseMillis := leaseTTL.Milliseconds()
	if leaseMillis <= 0 {
		leaseMillis = 30000
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin claim alert outbox tx: %w", err)
	}
	defer func() {
		rollbackCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_ = tx.Rollback(rollbackCtx)
	}()

	rows, err := tx.Query(ctx, claimAlertOutboxQuery, limit, leaseMillis)
	if err != nil {
		return nil, fmt.Errorf("claim alert outbox query failed: %w", err)
	}

	var records []OutboxAlertRecord
	for rows.Next() {
		var rec OutboxAlertRecord
		if scanErr := rows.Scan(
			&rec.ID,
			&rec.TraceID,
			&rec.UserID,
			&rec.EventType,
			&rec.EventValue,
			&rec.EventTimestamp,
			&rec.Traceparent,
			&rec.Tracestate,
			&rec.Attempts,
			&rec.LeaseToken,
		); scanErr != nil {
			rows.Close()
			return nil, fmt.Errorf("scan claimed alert outbox row: %w", scanErr)
		}
		records = append(records, rec)
	}
	if rowsErr := rows.Err(); rowsErr != nil {
		rows.Close()
		return nil, fmt.Errorf("iterate claimed alert outbox rows: %w", rowsErr)
	}
	rows.Close()

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit claim alert outbox tx: %w", err)
	}

	return records, nil
}

const (
	claimAlertOutboxQuery = `
		WITH claimed AS (
			SELECT id
			FROM alert_outbox
			WHERE (status = 'pending' AND next_attempt_at <= NOW())
			   OR (status = 'in_flight' AND lease_expires_at < NOW())
			ORDER BY next_attempt_at ASC, id ASC
			LIMIT $1
			FOR UPDATE SKIP LOCKED
		)
		UPDATE alert_outbox o
		SET status = 'in_flight',
		    lease_token = o.lease_token + 1,
		    lease_expires_at = NOW() + ($2 * INTERVAL '1 millisecond'),
		    updated_at = NOW()
		FROM claimed
		WHERE o.id = claimed.id
		RETURNING o.id, o.trace_id, o.user_id, o.event_type, o.event_value, o.event_timestamp, o.traceparent, o.tracestate, o.attempts, o.lease_token;
	`

	completeAlertOutboxQuery = `
		UPDATE alert_outbox
		SET status = 'sent',
		    lease_expires_at = NULL,
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'in_flight'
		  AND lease_token = $2;
	`

	rescheduleAlertOutboxQuery = `
		UPDATE alert_outbox
		SET status = $5,
		    attempts = $2,
		    next_attempt_at = $3,
		    lease_expires_at = NULL,
		    last_error = $4,
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'in_flight'
		  AND lease_token = $6;
	`
)

func (r *PostgresEventRepository) CompleteAlertOutbox(ctx context.Context, id int64, leaseToken int64) error {
	if r.pool == nil {
		return fmt.Errorf("postgres connection pool is not initialized")
	}

	tag, err := r.pool.Exec(ctx, completeAlertOutboxQuery, id, leaseToken)
	if err != nil {
		return fmt.Errorf("complete alert outbox failed: %w", err)
	}
	if tag.RowsAffected() == 0 && r.logger != nil {
		r.logger.WarnContext(ctx, "ignored stale alert outbox completion; lease expired or superseded",
			"outbox_id", id,
			"lease_token", leaseToken,
		)
	}
	return nil
}

func (r *PostgresEventRepository) RescheduleAlertOutbox(ctx context.Context, id int64, leaseToken int64, attempts int, nextAttempt time.Time, lastErr string, dead bool) error {
	if r.pool == nil {
		return fmt.Errorf("postgres connection pool is not initialized")
	}

	nextStatus := OutboxStatusPending
	if dead {
		nextStatus = OutboxStatusDead
	}

	tag, err := r.pool.Exec(ctx, rescheduleAlertOutboxQuery, id, attempts, nextAttempt.UTC(), lastErr, nextStatus, leaseToken)
	if err != nil {
		return fmt.Errorf("reschedule alert outbox failed: %w", err)
	}
	if tag.RowsAffected() == 0 && r.logger != nil {
		r.logger.WarnContext(ctx, "ignored stale alert outbox reschedule; lease expired or superseded",
			"outbox_id", id,
			"lease_token", leaseToken,
		)
	}
	return nil
}

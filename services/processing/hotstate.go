package main

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	defaultRedisWindowSize = 10
	windowTTLSeconds       = 3600
	dedupTTLSeconds        = 86400

	computeAverageLua = `
local vals = redis.call("LRANGE", KEYS[1], 0, tonumber(ARGV[1]) - 1)
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[2]))
return vals
`

	commitEventLua = `
if #KEYS >= 2 then
	if redis.call("EXISTS", KEYS[2]) == 1 then
		return 0
	end
	redis.call("SET", KEYS[2], "1", "EX", tonumber(ARGV[5]))
end
if ARGV[2] == "0" then
	redis.call("LPUSH", KEYS[1], ARGV[1])
	redis.call("LTRIM", KEYS[1], 0, tonumber(ARGV[3]) - 1)
end
redis.call("EXPIRE", KEYS[1], tonumber(ARGV[4]))
return 1
`
)

// computeAverageScript atomically fetches up to ARGV[1] items from KEYS[1] and refreshes TTL.
var computeAverageScript = redis.NewScript(computeAverageLua)

// commitEventScript atomically enforces trace-level idempotency and updates the rolling window.
// KEYS[1] = window:{userID}
// KEYS[2] = window_dedup:{userID}:traceID (omitted when traceID is empty)
// ARGV[1] = formatted float value
// ARGV[2] = isAnomaly ("1" or "0")
// ARGV[3] = window size
// ARGV[4] = window TTL seconds
// ARGV[5] = dedup TTL seconds
var commitEventScript = redis.NewScript(commitEventLua)

type HotStateStore interface {
	ComputeAverage(ctx context.Context, userID string, traceID string) *float64
	CommitEvent(ctx context.Context, userID string, value float64, isAnomaly bool, traceID string) error
	Close() error
}

type RedisHotStateStore struct {
	client     *redis.Client
	windowSize int
	logger     *slog.Logger
}

var hashTagReplacer = strings.NewReplacer("%", "%25", "{", "%7B", "}", "%7D")

func windowKey(userID string) string {
	return fmt.Sprintf("window:{%s}", hashTagReplacer.Replace(userID))
}

func dedupKey(userID, traceID string) string {
	return fmt.Sprintf("window_dedup:{%s}:%s", hashTagReplacer.Replace(userID), traceID)
}

func NewRedisHotStateStore(addr string, windowSize int, logger *slog.Logger) *RedisHotStateStore {
	if windowSize <= 0 {
		windowSize = defaultRedisWindowSize
	}

	rdb := redis.NewClient(&redis.Options{
		Addr:         addr,
		DialTimeout:  2 * time.Second,
		ReadTimeout:  2 * time.Second,
		WriteTimeout: 2 * time.Second,
	})

	return &RedisHotStateStore{
		client:     rdb,
		windowSize: windowSize,
		logger:     logger,
	}
}

func (s *RedisHotStateStore) Close() error {
	return s.client.Close()
}

func (s *RedisHotStateStore) effectiveWindowSize() int {
	if s.windowSize <= 0 {
		return defaultRedisWindowSize
	}
	return s.windowSize
}

// ComputeAverage calculates the rolling average from the Redis window atomically.
// Returns nil if the window is empty or Redis is unavailable.
func (s *RedisHotStateStore) ComputeAverage(ctx context.Context, userID string, traceID string) *float64 {
	winSize := s.effectiveWindowSize()
	vals, err := computeAverageScript.Run(
		ctx,
		s.client,
		[]string{windowKey(userID)},
		winSize,
		windowTTLSeconds,
	).StringSlice()
	if err != nil {
		if s.logger != nil {
			s.logger.WarnContext(ctx, "redis read lua script failed; degrading gracefully to fallback mode",
				"user_id", userID,
				"trace_id", traceID,
				"error", err,
			)
		}
		return nil
	}

	return computeAverageFromStrings(vals, s.logger, ctx, userID, traceID)
}

// CommitEvent atomically updates Redis hot state after PostgreSQL persistence succeeds.
// Architectural Guarantees:
//  1. Idempotency: Duplicate traceIDs are suppressed via window_dedup:{userID}:traceID.
//  2. Outlier baseline protection: Anomalies ("1") refresh session TTL without polluting the window.
func (s *RedisHotStateStore) CommitEvent(ctx context.Context, userID string, value float64, isAnomaly bool, traceID string) error {
	keys := []string{windowKey(userID)}
	if strings.TrimSpace(traceID) != "" {
		keys = append(keys, dedupKey(userID, traceID))
	}

	isAnomalyFlag := "0"
	if isAnomaly {
		isAnomalyFlag = "1"
	}

	valueStr := strconv.FormatFloat(value, 'f', -1, 64)
	winSize := s.effectiveWindowSize()

	_, err := commitEventScript.Run(
		ctx,
		s.client,
		keys,
		valueStr,
		isAnomalyFlag,
		winSize,
		windowTTLSeconds,
		dedupTTLSeconds,
	).Int64()
	if err != nil {
		if s.logger != nil {
			s.logger.WarnContext(ctx, "failed to commit event to redis hot state window",
				"user_id", userID,
				"trace_id", traceID,
				"value", value,
				"is_anomaly", isAnomaly,
				"error", err,
			)
		}
		return err
	}

	return nil
}

func computeAverageFromStrings(vals []string, logger *slog.Logger, ctx context.Context, userID, traceID string) *float64 {
	if len(vals) == 0 {
		return nil
	}

	var sum float64
	var count int
	for _, vStr := range vals {
		v, parseErr := strconv.ParseFloat(vStr, 64)
		if parseErr != nil || math.IsNaN(v) || math.IsInf(v, 0) {
			if logger != nil {
				logger.WarnContext(ctx, "skipping malformed cached float in redis window",
					"value_str", vStr,
					"user_id", userID,
					"trace_id", traceID,
				)
			}
			continue
		}
		sum += v
		count++
	}

	if count == 0 {
		return nil
	}

	avg := sum / float64(count)
	return &avg
}

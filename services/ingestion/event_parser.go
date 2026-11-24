package main

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	eventpb "surges-entry/proto/gen/event"
)

type rawEvent struct {
	UserID    string          `json:"user_id"`
	EventType string          `json:"event_type"`
	Value     float64         `json:"value"`
	Timestamp json.RawMessage `json:"timestamp"`
	TraceID   string          `json:"trace_id"`
}

func generateTraceID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%032x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func normalizeUnixTimestamp(n int64) int64 {
	// Normalize nanoseconds, microseconds, or milliseconds to Unix seconds
	if n > 1e16 { // nanoseconds
		return n / 1e9
	}
	if n > 1e14 { // microseconds
		return n / 1e6
	}
	if n > 1e11 { // milliseconds
		return n / 1e3
	}
	return n
}

func defaultTimestamp(fallbackTS int64) int64 {
	if fallbackTS > 0 {
		return normalizeUnixTimestamp(fallbackTS)
	}
	return time.Now().Unix()
}

func parseTimestamp(raw json.RawMessage, fallbackTS int64) int64 {
	if len(raw) == 0 {
		return defaultTimestamp(fallbackTS)
	}

	str := strings.TrimSpace(strings.Trim(string(raw), "\""))
	if str == "" || str == "null" {
		return defaultTimestamp(fallbackTS)
	}

	if n, err := strconv.ParseInt(str, 10, 64); err == nil && n > 0 {
		return normalizeUnixTimestamp(n)
	}

	if f, err := strconv.ParseFloat(str, 64); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f > 0 && f < float64(math.MaxInt64) {
		return normalizeUnixTimestamp(int64(f))
	}

	// Try RFC3339 / RFC3339Nano (e.g. from simulator)
	if t, err := time.Parse(time.RFC3339Nano, str); err == nil {
		return t.Unix()
	}
	if t, err := time.Parse(time.RFC3339, str); err == nil {
		return t.Unix()
	}

	return defaultTimestamp(fallbackTS)
}

// ParseAndValidateEvent parses and validates a JSON event payload.
// When the payload omits trace_id or timestamp, fallbackTraceID and fallbackTimestamp
// (when > 0) are used so Kafka consumer retries and replays remain deterministic.
func ParseAndValidateEvent(data []byte, fallbackTraceID string, fallbackTimestamp int64) (*eventpb.Event, error) {
	if len(data) == 0 {
		return nil, errors.New("event payload is empty")
	}

	var raw rawEvent
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("malformed event json: %w", err)
	}

	if strings.TrimSpace(raw.UserID) == "" {
		return nil, errors.New("event validation failed: missing user_id")
	}
	if strings.IndexByte(raw.UserID, 0) >= 0 {
		return nil, errors.New("event validation failed: user_id contains NUL byte")
	}

	if strings.TrimSpace(raw.EventType) == "" {
		return nil, errors.New("event validation failed: missing event_type")
	}
	if strings.IndexByte(raw.EventType, 0) >= 0 {
		return nil, errors.New("event validation failed: event_type contains NUL byte")
	}

	if strings.IndexByte(raw.TraceID, 0) >= 0 {
		return nil, errors.New("event validation failed: trace_id contains NUL byte")
	}

	// Poison pill protection: Prevent out-of-range floats from causing PostgreSQL DECIMAL(10,2) overflow
	if math.IsNaN(raw.Value) || math.IsInf(raw.Value, 0) || math.Abs(raw.Value) > 99999999.99 {
		return nil, fmt.Errorf("event validation failed: value %v out of supported numeric range [-99999999.99, 99999999.99]", raw.Value)
	}

	traceID := strings.TrimSpace(raw.TraceID)
	if traceID == "" {
		if fb := strings.TrimSpace(fallbackTraceID); fb != "" {
			traceID = fb
		} else {
			traceID = generateTraceID()
		}
	}

	ts := parseTimestamp(raw.Timestamp, fallbackTimestamp)

	return &eventpb.Event{
		UserId:    raw.UserID,
		EventType: raw.EventType,
		Value:     raw.Value,
		Timestamp: ts,
		TraceId:   traceID,
	}, nil
}

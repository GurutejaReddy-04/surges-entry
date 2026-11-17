package main

import (
	"context"
	"io"
	"log/slog"
	"strings"
	"testing"
)

func TestHotStateKeys_HashTagged(t *testing.T) {
	if got := windowKey("u1"); got != "window:{u1}" {
		t.Fatalf("expected windowKey('u1') = 'window:{u1}', got %q", got)
	}
	if got := dedupKey("u1", "t1"); got != "window_dedup:{u1}:t1" {
		t.Fatalf("expected dedupKey('u1', 't1') = 'window_dedup:{u1}:t1', got %q", got)
	}
	// Hash tag must escape braces so a leading '}' cannot trigger Redis Cluster CROSSSLOT errors.
	if got := windowKey("}u1"); got != "window:{%7Du1}" {
		t.Fatalf("expected escaped windowKey('}u1') = 'window:{%%7Du1}', got %q", got)
	}
	if got := dedupKey("}u1", "t1"); got != "window_dedup:{%7Du1}:t1" {
		t.Fatalf("expected escaped dedupKey('}u1', 't1') = 'window_dedup:{%%7Du1}:t1', got %q", got)
	}
}

func TestHotStateScripts_Definitions(t *testing.T) {
	if computeAverageScript == nil || computeAverageScript.Hash() == "" {
		t.Fatal("expected non-nil computeAverageScript with valid SHA1 hash")
	}
	if commitEventScript == nil || commitEventScript.Hash() == "" {
		t.Fatal("expected non-nil commitEventScript with valid SHA1 hash")
	}
	if windowTTLSeconds != 3600 {
		t.Fatalf("expected windowTTLSeconds = 3600, got %d", windowTTLSeconds)
	}
	if dedupTTLSeconds != 86400 {
		t.Fatalf("expected dedupTTLSeconds = 86400, got %d", dedupTTLSeconds)
	}

	for _, token := range []string{"LRANGE", "EXPIRE", "KEYS[1]"} {
		if !strings.Contains(computeAverageLua, token) {
			t.Errorf("expected computeAverageLua to contain %q, got:\n%s", token, computeAverageLua)
		}
	}

	for _, token := range []string{"EXISTS", "SET", "LPUSH", "LTRIM", "EXPIRE", "KEYS[1]", "KEYS[2]"} {
		if !strings.Contains(commitEventLua, token) {
			t.Errorf("expected commitEventLua to contain %q, got:\n%s", token, commitEventLua)
		}
	}
}

func TestRedisHotStateStore_UnreachableGracefulDegradation(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	// Unreachable Redis address to test graceful degradation error branch
	store := NewRedisHotStateStore("127.0.0.1:54321", 10, logger)
	defer store.Close()

	// Test ComputeAverage on unreachable Redis returns nil
	avg := store.ComputeAverage(context.Background(), "user-test", "trace-test")
	if avg != nil {
		t.Errorf("expected nil rolling average on unreachable redis from ComputeAverage, got %v", *avg)
	}

	// Test CommitEvent normal on unreachable Redis returns error
	errNormal := store.CommitEvent(context.Background(), "user-test", 100.0, false, "trace-test")
	if errNormal == nil {
		t.Errorf("expected error from CommitEvent on unreachable redis, got nil")
	}

	// Test CommitEvent anomaly (TTL renewal) on unreachable Redis returns error
	errAnomaly := store.CommitEvent(context.Background(), "user-test", 100.0, true, "trace-test")
	if errAnomaly == nil {
		t.Errorf("expected error from CommitEvent (anomaly) on unreachable redis, got nil")
	}
}

func TestComputeAverageFromStrings(t *testing.T) {
	logger := slog.New(slog.NewJSONHandler(io.Discard, nil))
	ctx := context.Background()

	tests := []struct {
		name     string
		vals     []string
		expected *float64
	}{
		{
			name:     "empty slice returns nil",
			vals:     []string{},
			expected: nil,
		},
		{
			name: "valid floats calculate correct mean",
			vals: []string{"10.5", "20.5"},
			expected: func() *float64 {
				v := 15.5
				return &v
			}(),
		},
		{
			name: "skips malformed strings and averages remainder",
			vals: []string{"invalid", "30.0"},
			expected: func() *float64 {
				v := 30.0
				return &v
			}(),
		},
		{
			name:     "all malformed strings returns nil",
			vals:     []string{"bad1", "bad2"},
			expected: nil,
		},
		{
			name: "skips NaN and Inf cached values",
			vals: []string{"NaN", "Inf", "-Inf", "25.0"},
			expected: func() *float64 {
				v := 25.0
				return &v
			}(),
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			result := computeAverageFromStrings(tc.vals, logger, ctx, "user-1", "trace-1")
			if tc.expected == nil {
				if result != nil {
					t.Fatalf("expected nil, got %v", *result)
				}
			} else {
				if result == nil {
					t.Fatalf("expected %v, got nil", *tc.expected)
				}
				if *result != *tc.expected {
					t.Fatalf("expected %v, got %v", *tc.expected, *result)
				}
			}
		})
	}
}

package platform

import (
	"context"
	"math"
	"testing"
)

func TestParseSampleRateFromEnv(t *testing.T) {
	t.Run("defaults to 1.0 when unset", func(t *testing.T) {
		t.Setenv("OTEL_TRACES_SAMPLER_ARG", "")
		rate, err := ParseSampleRateFromEnv()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if rate != 1.0 {
			t.Fatalf("expected 1.0, got %v", rate)
		}
	})

	t.Run("parses valid fractions and boundaries", func(t *testing.T) {
		cases := []struct {
			raw  string
			want float64
		}{
			{"0", 0.0},
			{"0.0", 0.0},
			{"0.1", 0.1},
			{"0.25", 0.25},
			{"1", 1.0},
			{"1.0", 1.0},
		}
		for _, tc := range cases {
			t.Setenv("OTEL_TRACES_SAMPLER_ARG", tc.raw)
			got, err := ParseSampleRateFromEnv()
			if err != nil {
				t.Fatalf("raw=%q: unexpected error: %v", tc.raw, err)
			}
			if math.Abs(got-tc.want) > 1e-9 {
				t.Fatalf("raw=%q: expected %v, got %v", tc.raw, tc.want, got)
			}
		}
	})

	t.Run("rejects invalid sample rates", func(t *testing.T) {
		invalid := []string{"-0.1", "1.01", "2", "NaN", "nan", "Inf", "+Inf", "-Inf", "abc"}
		for _, raw := range invalid {
			t.Setenv("OTEL_TRACES_SAMPLER_ARG", raw)
			if _, err := ParseSampleRateFromEnv(); err == nil {
				t.Fatalf("raw=%q: expected error, got nil", raw)
			}
		}
	})
}

func TestInitTelemetry(t *testing.T) {
	t.Run("returns error on invalid sample rate", func(t *testing.T) {
		t.Setenv("OTEL_TRACES_SAMPLER_ARG", "1.5")
		if _, err := InitTelemetry(context.Background(), "test-svc", testDiscardLogger()); err == nil {
			t.Fatal("expected error for invalid sample rate")
		}
	})

	t.Run("initializes and shuts down cleanly", func(t *testing.T) {
		t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.1")
		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "127.0.0.1:4317")
		t.Setenv("OTEL_SERVICE_NAME", "custom-svc")

		shutdown, err := InitTelemetry(context.Background(), "default-svc", nil)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if shutdown == nil {
			t.Fatal("expected non-nil shutdown func")
		}
		if err := shutdown(context.Background()); err != nil {
			t.Fatalf("shutdown error: %v", err)
		}
	})

	t.Run("accepts scheme-prefixed OTLP endpoint URLs and rejects invalid URLs", func(t *testing.T) {
		for _, ep := range []string{"http://127.0.0.1:4317", "https://otel-collector.monitoring:4317"} {
			t.Setenv("OTEL_TRACES_SAMPLER_ARG", "0.5")
			t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", ep)
			shutdown, err := InitTelemetry(context.Background(), "scheme-svc", testDiscardLogger())
			if err != nil {
				t.Fatalf("endpoint=%q: unexpected error: %v", ep, err)
			}
			if err := shutdown(context.Background()); err != nil {
				t.Fatalf("endpoint=%q: shutdown error: %v", ep, err)
			}
		}

		t.Setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "http://")
		if _, err := InitTelemetry(context.Background(), "bad-url-svc", testDiscardLogger()); err == nil {
			t.Fatal("expected error for invalid scheme-prefixed OTLP endpoint URL")
		}
	})
}

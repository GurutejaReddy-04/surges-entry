package platform

import (
	"context"
	"fmt"
	"log/slog"
	"math"
	"net/url"
	"os"
	"strconv"
	"strings"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
)

// ParseSampleRateFromEnv parses OTEL_TRACES_SAMPLER_ARG as a sampling ratio in [0.0, 1.0].
// When unset or empty, it defaults to 1.0.
func ParseSampleRateFromEnv() (float64, error) {
	raw := strings.TrimSpace(os.Getenv("OTEL_TRACES_SAMPLER_ARG"))
	if raw == "" {
		return 1.0, nil
	}
	rate, err := strconv.ParseFloat(raw, 64)
	if err != nil || math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0.0 || rate > 1.0 {
		return 0, fmt.Errorf("invalid OTEL_TRACES_SAMPLER_ARG %q: must be a finite number in [0.0, 1.0]", raw)
	}
	return rate, nil
}

// InitTelemetry initializes OpenTelemetry tracing with an OTLP gRPC exporter and
// a parent-based ratio sampler configured via OTEL_TRACES_SAMPLER_ARG.
func InitTelemetry(ctx context.Context, defaultServiceName string, logger *slog.Logger) (func(context.Context) error, error) {
	sampleRate, err := ParseSampleRateFromEnv()
	if err != nil {
		return nil, err
	}

	endpoint := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT"))
	if endpoint == "" {
		endpoint = "localhost:4317"
	}

	serviceName := strings.TrimSpace(os.Getenv("OTEL_SERVICE_NAME"))
	if serviceName == "" {
		serviceName = defaultServiceName
	}

	res, err := resource.New(ctx,
		resource.WithAttributes(
			semconv.ServiceNameKey.String(serviceName),
			semconv.ServiceVersionKey.String("1.0.0"),
		),
	)
	if err != nil {
		return nil, fmt.Errorf("failed to create otel resource: %w", err)
	}

	insecureEnv := strings.TrimSpace(os.Getenv("OTEL_EXPORTER_OTLP_INSECURE"))
	var exporterOpts []otlptracegrpc.Option
	if strings.Contains(endpoint, "://") {
		parsed, parseErr := url.Parse(endpoint)
		if parseErr != nil || parsed.Host == "" {
			return nil, fmt.Errorf("invalid OTEL_EXPORTER_OTLP_ENDPOINT URL %q", endpoint)
		}
		exporterOpts = append(exporterOpts, otlptracegrpc.WithEndpointURL(endpoint))
		if (parsed.Scheme == "http" || parsed.Scheme == "unix") && !strings.EqualFold(insecureEnv, "false") {
			exporterOpts = append(exporterOpts, otlptracegrpc.WithInsecure())
		}
	} else {
		exporterOpts = append(exporterOpts, otlptracegrpc.WithEndpoint(endpoint))
		if !strings.EqualFold(insecureEnv, "false") {
			exporterOpts = append(exporterOpts, otlptracegrpc.WithInsecure())
		}
	}

	exporter, err := otlptracegrpc.New(ctx, exporterOpts...)
	if err != nil {
		return nil, fmt.Errorf("failed to create otlp trace exporter: %w", err)
	}

	bsp := sdktrace.NewBatchSpanProcessor(exporter)
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(sampleRate))),
		sdktrace.WithResource(res),
		sdktrace.WithSpanProcessor(bsp),
	)

	otel.SetTracerProvider(tp)
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	if logger != nil {
		logger.Info("opentelemetry tracer initialized",
			"service", serviceName,
			"otlp_endpoint", endpoint,
			"sample_rate", sampleRate,
		)
	}

	return tp.Shutdown, nil
}

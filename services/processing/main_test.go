package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"surges-entry/pkg/platform"
	eventpb "surges-entry/proto/gen/event"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

func TestProcessingHealthProbes_LivezAndReadyz(t *testing.T) {
	healthServer := health.NewServer()
	healthServer.SetServingStatus(eventpb.ProcessingService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	repo := &mockEventRepository{}

	var isLive atomic.Bool
	isLive.Store(true)

	srv := platform.NewHealthServer("8080", isLive.Load, newProcessingReadyCheck(healthServer, repo))
	if srv == nil {
		t.Fatal("expected non-nil server")
	}
	if srv.Addr != ":8080" {
		t.Errorf("expected addr :8080, got %s", srv.Addr)
	}

	// /livez when live
	liveReq := httptest.NewRequest(http.MethodGet, "/livez", nil)
	liveRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(liveRec, liveReq)
	if liveRec.Code != http.StatusOK {
		t.Errorf("expected /livez status 200, got %d", liveRec.Code)
	}

	// /readyz when SERVING and Postgres Ping succeeds
	readyReq := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	readyRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(readyRec, readyReq)
	if readyRec.Code != http.StatusOK {
		t.Errorf("expected /readyz status 200, got %d", readyRec.Code)
	}

	// /readyz when Postgres Ping fails -> 503
	repo.mu.Lock()
	repo.pingErr = errors.New("postgres unreachable")
	repo.mu.Unlock()
	failPingRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(failPingRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if failPingRec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /readyz status 503 when postgres ping fails, got %d", failPingRec.Code)
	}

	// /readyz when gRPC health status is NOT_SERVING -> 503 even if Ping recovers
	repo.mu.Lock()
	repo.pingErr = nil
	repo.mu.Unlock()
	healthServer.SetServingStatus(eventpb.ProcessingService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	notServingRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(notServingRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if notServingRec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /readyz status 503 when NOT_SERVING, got %d", notServingRec.Code)
	}

	// /livez when isLive is false -> 503
	isLive.Store(false)
	notLiveRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(notLiveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if notLiveRec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /livez status 503 when not live, got %d", notLiveRec.Code)
	}
}

func TestInitNotificationClient(t *testing.T) {
	conn, client, err := initNotificationClient(
		"localhost:50052",
		platform.AuthConfig{Token: "test-token"},
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("unexpected error initializing notification client: %v", err)
	}
	if conn == nil {
		t.Fatal("expected non-nil conn")
	}
	if client == nil {
		t.Fatal("expected non-nil client")
	}
	_ = conn.Close()
}

func TestSetupProcessingGRPCServer(t *testing.T) {
	healthServer := health.NewServer()
	processor := NewEventProcessor(&mockHotStateStore{}, &mockEventRepository{}, &mockAlertNotifier{}, Config{}, nil)

	server, listener, err := setupProcessingGRPCServer(
		"0",
		processor,
		healthServer,
		platform.AuthConfig{Token: "test-token"},
		testLogger(),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if server == nil {
		t.Fatal("expected non-nil server")
	}
	if listener == nil {
		t.Fatal("expected non-nil listener")
	}
	server.Stop()
	_ = listener.Close()
}

func TestRun_FailsClosedWhenAuthUnset(t *testing.T) {
	t.Setenv("INTERNAL_AUTH_TOKEN", "")
	t.Setenv("ALLOW_INSECURE_DEV_AUTH", "")
	t.Setenv("ALLOW_INSECURE_GRPC", "true")

	cfg := Config{
		PostgresDSN: "postgres://user:pass@127.0.0.1:5432/db",
	}
	err := run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("expected run to fail closed when INTERNAL_AUTH_TOKEN is unset, got nil")
	}
	if !strings.Contains(err.Error(), "INTERNAL_AUTH_TOKEN") {
		t.Errorf("expected error mentioning INTERNAL_AUTH_TOKEN, got %v", err)
	}
}

func TestRun_FailsClosedWhenTLSUnset(t *testing.T) {
	t.Setenv("INTERNAL_AUTH_TOKEN", "test-secret")
	t.Setenv("GRPC_TLS_CERT_FILE", "")
	t.Setenv("GRPC_TLS_KEY_FILE", "")
	t.Setenv("GRPC_TLS_CA_FILE", "")
	t.Setenv("ALLOW_INSECURE_GRPC", "")

	cfg := Config{
		PostgresDSN: "postgres://user:pass@127.0.0.1:5432/db",
	}
	err := run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Fatal("expected run to fail closed when TLS config is unset, got nil")
	}
}

func TestRun_InvalidPostgresDSN(t *testing.T) {
	t.Setenv("ALLOW_INSECURE_DEV_AUTH", "true")
	t.Setenv("ALLOW_INSECURE_GRPC", "true")

	cfg := Config{
		PostgresDSN: "invalid:::dsn",
	}
	err := run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Error("expected error from run with invalid postgres dsn, got nil")
	}
}

func TestRun_EmptyPostgresDSN(t *testing.T) {
	t.Setenv("ALLOW_INSECURE_DEV_AUTH", "true")
	t.Setenv("ALLOW_INSECURE_GRPC", "true")

	cfg := Config{
		PostgresDSN: "",
	}
	err := run(context.Background(), cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err == nil {
		t.Error("expected error from run with empty postgres dsn, got nil")
	}
}

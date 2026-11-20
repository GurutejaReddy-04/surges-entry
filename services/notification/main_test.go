package main

import (
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"surges-entry/pkg/platform"
	eventpb "surges-entry/proto/gen/event"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestGetEnv(t *testing.T) {
	t.Setenv("TEST_KEY_NOTIF", "custom_val")
	if val := getEnv("TEST_KEY_NOTIF", "default"); val != "custom_val" {
		t.Errorf("expected custom_val, got %s", val)
	}
	if val := getEnv("TEST_NON_EXISTENT", "default"); val != "default" {
		t.Errorf("expected default, got %s", val)
	}
}

func TestNotificationHealthProbes_LivezAndReadyz(t *testing.T) {
	healthServer := health.NewServer()
	healthServer.SetServingStatus(eventpb.NotificationService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)

	var isLive atomic.Bool
	isLive.Store(true)

	srv := platform.NewHealthServer("8080", isLive.Load, newNotificationReadyCheck(healthServer))
	if srv == nil {
		t.Fatal("expected non-nil server")
	}
	if srv.Addr != ":8080" {
		t.Errorf("expected addr :8080, got %s", srv.Addr)
	}

	// /livez when live -> 200
	liveRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(liveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if liveRec.Code != http.StatusOK {
		t.Errorf("expected /livez status 200, got %d", liveRec.Code)
	}

	// /readyz when SERVING -> 200
	readyRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(readyRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if readyRec.Code != http.StatusOK {
		t.Errorf("expected /readyz status 200, got %d", readyRec.Code)
	}

	// /readyz when NOT_SERVING -> 503
	healthServer.SetServingStatus(eventpb.NotificationService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	notServingRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(notServingRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if notServingRec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /readyz status 503 when NOT_SERVING, got %d", notServingRec.Code)
	}

	// /livez when not live -> 503
	isLive.Store(false)
	notLiveRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(notLiveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if notLiveRec.Code != http.StatusServiceUnavailable {
		t.Errorf("expected /livez status 503 when not live, got %d", notLiveRec.Code)
	}
}

func TestSetupNotificationGRPCServer(t *testing.T) {
	healthServer := health.NewServer()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := NewNotificationServer(logger)

	grpcServer, listener, err := setupNotificationGRPCServer(
		"0",
		server,
		healthServer,
		platform.AuthConfig{Token: "test-token"},
		logger,
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if grpcServer == nil || listener == nil {
		t.Fatal("expected non-nil grpcServer and listener")
	}
	grpcServer.Stop()
	_ = listener.Close()
}

func TestRunNotificationServer_GracefulShutdown(t *testing.T) {
	t.Setenv("INTERNAL_AUTH_TOKEN", "")
	t.Setenv("ALLOW_INSECURE_DEV_AUTH", "true")
	t.Setenv("GRPC_TLS_CERT_FILE", "")
	t.Setenv("GRPC_TLS_KEY_FILE", "")
	t.Setenv("GRPC_TLS_CA_FILE", "")
	t.Setenv("ALLOW_INSECURE_GRPC", "true")

	ctx, cancel := context.WithCancel(context.Background())
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	errChan := make(chan error, 1)
	go func() {
		// Use port 0 to avoid conflicts
		errChan <- run(ctx, "0", "0", logger)
	}()

	// Allow server to spin up
	time.Sleep(100 * time.Millisecond)
	cancel()

	select {
	case err := <-errChan:
		if err != nil {
			t.Fatalf("expected nil error on clean shutdown, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for notification server to shut down")
	}
}

func TestRunNotificationServer_FailsClosedWithoutAuthOrTLS(t *testing.T) {
	t.Run("fails closed when auth is unset", func(t *testing.T) {
		t.Setenv("INTERNAL_AUTH_TOKEN", "")
		t.Setenv("ALLOW_INSECURE_DEV_AUTH", "")
		t.Setenv("ALLOW_INSECURE_GRPC", "true")

		err := run(context.Background(), "0", "0", slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err == nil {
			t.Fatal("expected run to fail closed when INTERNAL_AUTH_TOKEN is unset")
		}
	})

	t.Run("fails closed when TLS is unset", func(t *testing.T) {
		t.Setenv("INTERNAL_AUTH_TOKEN", "test-secret")
		t.Setenv("GRPC_TLS_CERT_FILE", "")
		t.Setenv("GRPC_TLS_KEY_FILE", "")
		t.Setenv("GRPC_TLS_CA_FILE", "")
		t.Setenv("ALLOW_INSECURE_GRPC", "")

		err := run(context.Background(), "0", "0", slog.New(slog.NewTextHandler(io.Discard, nil)))
		if err == nil {
			t.Fatal("expected run to fail closed when TLS config is unset")
		}
	})
}

func TestNotificationAuthAndRecoveryInterceptors(t *testing.T) {
	authInt := platform.AuthUnaryServerInterceptor(
		platform.AuthConfig{Token: "notif-secret"},
		slog.New(slog.NewJSONHandler(io.Discard, nil)),
	)

	okHandler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return "ok", nil
	}

	if _, err := authInt(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/event.NotificationService/SendAlert"}, okHandler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	badCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(platform.InternalAuthHeader, "wrong"))
	if _, err := authInt(badCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/event.NotificationService/SendAlert"}, okHandler); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated, got %v", err)
	}

	goodCtx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(platform.InternalAuthHeader, "notif-secret"))
	if _, err := authInt(goodCtx, nil, &grpc.UnaryServerInfo{FullMethod: "/event.NotificationService/SendAlert"}, okHandler); err != nil {
		t.Fatalf("expected valid token to pass, got %v", err)
	}

	recInt := platform.RecoveryUnaryServerInterceptor(slog.New(slog.NewJSONHandler(io.Discard, nil)))
	_, err := recInt(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/event.NotificationService/SendAlert"}, func(ctx context.Context, req interface{}) (interface{}, error) {
		panic("unexpected crash")
	})
	if status.Code(err) != codes.Internal {
		t.Fatalf("expected codes.Internal on recovered panic, got %v", err)
	}
}

func TestNewNotificationReadyCheck_NilServer(t *testing.T) {
	check := newNotificationReadyCheck(nil)
	if err := check(context.Background()); err == nil {
		t.Fatal("expected error when healthServer is nil")
	}
}

func TestNotificationGRPCServer_SendAlertUnaryRoundTrip(t *testing.T) {
	healthServer := health.NewServer()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	server := NewNotificationServer(logger)

	grpcServer, listener, err := setupNotificationGRPCServer(
		"0",
		server,
		healthServer,
		platform.AuthConfig{Token: "roundtrip-secret"},
		logger,
	)
	if err != nil {
		t.Fatalf("setupNotificationGRPCServer failed: %v", err)
	}
	defer grpcServer.Stop()

	go func() {
		_ = grpcServer.Serve(listener)
	}()

	req := &eventpb.AlertRequest{
		UserId:     "user-notif-1",
		EventType:  "spike",
		EventValue: 250.0,
		IsAnomaly:  true,
		Timestamp:  time.Now().Unix(),
		TraceId:    "trace-notif-roundtrip",
	}

	unauthConn, err := grpc.NewClient(
		listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial unauth client: %v", err)
	}
	defer unauthConn.Close()

	_, err = eventpb.NewNotificationServiceClient(unauthConn).SendAlert(context.Background(), req)
	if status.Code(err) != codes.Unauthenticated {
		t.Fatalf("expected Unauthenticated without auth token, got %v (err=%v)", status.Code(err), err)
	}

	authConn, err := grpc.NewClient(
		listener.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(platform.AuthUnaryClientInterceptor(platform.AuthConfig{Token: "roundtrip-secret"})),
	)
	if err != nil {
		t.Fatalf("dial auth client: %v", err)
	}
	defer authConn.Close()

	resp, err := eventpb.NewNotificationServiceClient(authConn).SendAlert(context.Background(), req)
	if err != nil {
		t.Fatalf("authenticated SendAlert failed: %v", err)
	}
	if !resp.GetSuccess() {
		t.Fatalf("expected SendAlert Success=true, got false (msg=%q)", resp.GetMessage())
	}
}

type blockingNotificationServer struct {
	eventpb.UnimplementedNotificationServiceServer
	started chan struct{}
	release chan struct{}
}

func (b *blockingNotificationServer) SendAlert(ctx context.Context, req *eventpb.AlertRequest) (*eventpb.AlertResponse, error) {
	close(b.started)
	select {
	case <-b.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return &eventpb.AlertResponse{Success: true, Message: "drained"}, nil
}

func TestGracefulDrain_KeepsLivez200AndDropsReadyzUntilDrainCompletes(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	healthServer := health.NewServer()
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(eventpb.NotificationService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)

	var isLive atomic.Bool
	isLive.Store(true)
	probeSrv := platform.NewHealthServer("0", isLive.Load, newNotificationReadyCheck(healthServer))

	blockingSrv := &blockingNotificationServer{
		started: make(chan struct{}),
		release: make(chan struct{}),
	}
	drainServer := grpc.NewServer()
	eventpb.RegisterNotificationServiceServer(drainServer, blockingSrv)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	go func() {
		_ = drainServer.Serve(ln)
	}()

	conn, err := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()

	rpcDone := make(chan error, 1)
	go func() {
		_, callErr := eventpb.NewNotificationServiceClient(conn).SendAlert(context.Background(), &eventpb.AlertRequest{UserId: "u-drain"})
		rpcDone <- callErr
	}()

	<-blockingSrv.started

	drainDone := make(chan struct{})
	go func() {
		gracefulDrain(drainServer, healthServer, &isLive, 2*time.Second, logger)
		close(drainDone)
	}()

	// Wait briefly for gracefulDrain to set NOT_SERVING while RPC is still in flight.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		rec := httptest.NewRecorder()
		probeSrv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
		if rec.Code == http.StatusServiceUnavailable {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	readyRec := httptest.NewRecorder()
	probeSrv.Handler.ServeHTTP(readyRec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if readyRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /readyz 503 immediately on drain start, got %d", readyRec.Code)
	}

	liveRec := httptest.NewRecorder()
	probeSrv.Handler.ServeHTTP(liveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if liveRec.Code != http.StatusOK {
		t.Fatalf("expected /livez to stay 200 during active gRPC drain, got %d", liveRec.Code)
	}

	close(blockingSrv.release)
	if rpcErr := <-rpcDone; rpcErr != nil {
		t.Fatalf("expected in-flight RPC to complete cleanly during graceful drain, got %v", rpcErr)
	}
	<-drainDone

	postLiveRec := httptest.NewRecorder()
	probeSrv.Handler.ServeHTTP(postLiveRec, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if postLiveRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected /livez 503 after graceful drain completes, got %d", postLiveRec.Code)
	}
}

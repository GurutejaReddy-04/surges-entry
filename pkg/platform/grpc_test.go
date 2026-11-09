package platform

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestRecoveryUnaryServerInterceptor(t *testing.T) {
	t.Run("returns handler result when no panic", func(t *testing.T) {
		interceptor := RecoveryUnaryServerInterceptor(testDiscardLogger())
		resp, err := interceptor(context.Background(), "req", &grpc.UnaryServerInfo{FullMethod: "/test/Call"},
			func(ctx context.Context, req interface{}) (interface{}, error) {
				return "ok", nil
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp != "ok" {
			t.Fatalf("expected ok, got %v", resp)
		}
	})

	t.Run("recovers from panic and returns Internal", func(t *testing.T) {
		interceptor := RecoveryUnaryServerInterceptor(nil)
		resp, err := interceptor(context.Background(), "req", &grpc.UnaryServerInfo{FullMethod: "/test/Panic"},
			func(ctx context.Context, req interface{}) (interface{}, error) {
				panic("boom")
			},
		)
		if resp != nil {
			t.Fatalf("expected nil response, got %v", resp)
		}
		if status.Code(err) != codes.Internal {
			t.Fatalf("expected codes.Internal, got %v", status.Code(err))
		}
	})
}

func TestDefaultServerKeepaliveOption(t *testing.T) {
	opt := DefaultServerKeepaliveOption()
	if opt == nil {
		t.Fatal("expected non-nil keepalive ServerOption")
	}
	srv := grpc.NewServer(opt)
	srv.Stop()
}

func TestGracefulStopGRPC(t *testing.T) {
	t.Run("stops cleanly when idle", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		srv := grpc.NewServer()
		go func() { _ = srv.Serve(lis) }()

		GracefulStopGRPC(srv, time.Second, testDiscardLogger())
		_ = lis.Close()
	})

	t.Run("forces stop on timeout when RPC is inflight", func(t *testing.T) {
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = lis.Close() }()

		started := make(chan struct{})
		release := make(chan struct{})
		defer close(release)

		srv := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
			close(started)
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-release:
				return handler(ctx, req)
			}
		}))
		hs := health.NewServer()
		grpc_health_v1.RegisterHealthServer(srv, hs)
		go func() { _ = srv.Serve(lis) }()

		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()

		go func() {
			_, _ = grpc_health_v1.NewHealthClient(conn).Check(context.Background(), &grpc_health_v1.HealthCheckRequest{})
		}()

		<-started
		start := time.Now()
		GracefulStopGRPC(srv, 50*time.Millisecond, testDiscardLogger())
		elapsed := time.Since(start)
		if elapsed > time.Second {
			t.Fatalf("expected forced stop near 50ms timeout, took %v", elapsed)
		}
	})
}

func TestShutdownOnServerError(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = lis.Close() }()

	srv := grpc.NewServer()
	hs := health.NewServer()
	hs.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	hs.SetServingStatus("surges.TestService", grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(srv, hs)

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(lis)
	}()

	conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()

	// Confirm gRPC server is actively serving before error shutdown.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "surges.TestService"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("expected SERVING before ShutdownOnServerError, got resp=%v err=%v", resp, err)
	}

	var isLive atomic.Bool
	isLive.Store(true)
	rootErr := errors.New("probe listener closed")

	returnedErr := ShutdownOnServerError(srv, hs, "surges.TestService", &isLive, rootErr)
	if !errors.Is(returnedErr, rootErr) {
		t.Fatalf("expected returned error to wrap %v, got %v", rootErr, returnedErr)
	}
	if isLive.Load() {
		t.Fatal("expected isLive to be false after ShutdownOnServerError")
	}

	for _, svc := range []string{"", "surges.TestService"} {
		st, err := hs.Check(context.Background(), &grpc_health_v1.HealthCheckRequest{Service: svc})
		if err != nil {
			t.Fatalf("unexpected health Check error for %q: %v", svc, err)
		}
		if st.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
			t.Fatalf("expected NOT_SERVING for %q, got %v", svc, st.GetStatus())
		}
	}

	// Verify grpcServer.Serve unblocks and stops accepting RPCs (no leaked gRPC server).
	select {
	case <-serveDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for grpcServer.Serve to exit after ShutdownOnServerError")
	}

	postCtx, postCancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer postCancel()
	if _, err := grpc_health_v1.NewHealthClient(conn).Check(postCtx, &grpc_health_v1.HealthCheckRequest{}); err == nil {
		t.Fatal("expected RPC after ShutdownOnServerError to fail once gRPC server stopped")
	}
}

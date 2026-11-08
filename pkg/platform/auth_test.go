package platform

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func testDiscardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestLoadAuthConfigFromEnv(t *testing.T) {
	t.Run("fails closed when token is unset and dev auth disabled", func(t *testing.T) {
		t.Setenv("INTERNAL_AUTH_TOKEN", "")
		t.Setenv("ALLOW_INSECURE_DEV_AUTH", "")

		_, err := LoadAuthConfigFromEnv()
		if err == nil {
			t.Fatal("expected error when INTERNAL_AUTH_TOKEN is empty and ALLOW_INSECURE_DEV_AUTH is unset")
		}
	})

	t.Run("fails closed when token is whitespace only", func(t *testing.T) {
		t.Setenv("INTERNAL_AUTH_TOKEN", "   \t\n  ")
		t.Setenv("ALLOW_INSECURE_DEV_AUTH", "false")

		_, err := LoadAuthConfigFromEnv()
		if err == nil {
			t.Fatal("expected error when INTERNAL_AUTH_TOKEN is whitespace only")
		}
	})

	t.Run("allows empty token when ALLOW_INSECURE_DEV_AUTH is true", func(t *testing.T) {
		t.Setenv("INTERNAL_AUTH_TOKEN", "")
		t.Setenv("ALLOW_INSECURE_DEV_AUTH", "true")

		cfg, err := LoadAuthConfigFromEnv()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Token != "" || !cfg.AllowInsecureDev {
			t.Fatalf("expected empty token and AllowInsecureDev=true, got %+v", cfg)
		}
	})

	t.Run("trims token from environment", func(t *testing.T) {
		t.Setenv("INTERNAL_AUTH_TOKEN", "  super-secret-token  ")
		t.Setenv("ALLOW_INSECURE_DEV_AUTH", "")

		cfg, err := LoadAuthConfigFromEnv()
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Token != "super-secret-token" || cfg.AllowInsecureDev {
			t.Fatalf("unexpected config: %+v", cfg)
		}
	})
}

func TestAuthUnaryServerInterceptor(t *testing.T) {
	okHandler := func(ctx context.Context, req interface{}) (interface{}, error) {
		return "ok", nil
	}

	t.Run("bypasses grpc health checks", func(t *testing.T) {
		interceptor := AuthUnaryServerInterceptor(AuthConfig{Token: "secret"}, testDiscardLogger())
		resp, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{
			FullMethod: "/grpc.health.v1.Health/Check",
		}, okHandler)
		if err != nil {
			t.Fatalf("expected health check bypass, got error: %v", err)
		}
		if resp != "ok" {
			t.Fatalf("expected ok response, got %v", resp)
		}
	})

	t.Run("passes through only when AllowInsecureDev is true and token is empty", func(t *testing.T) {
		interceptor := AuthUnaryServerInterceptor(AuthConfig{AllowInsecureDev: true}, testDiscardLogger())
		resp, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{
			FullMethod: "/surges.EventService/Process",
		}, okHandler)
		if err != nil {
			t.Fatalf("expected passthrough in insecure dev mode, got error: %v", err)
		}
		if resp != "ok" {
			t.Fatalf("expected ok response, got %v", resp)
		}
	})

	t.Run("rejects empty config when AllowInsecureDev is false", func(t *testing.T) {
		interceptor := AuthUnaryServerInterceptor(AuthConfig{}, nil)
		_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{
			FullMethod: "/surges.EventService/Process",
		}, okHandler)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated, got %v (err=%v)", status.Code(err), err)
		}
	})

	t.Run("returns Unauthenticated when metadata is missing", func(t *testing.T) {
		interceptor := AuthUnaryServerInterceptor(AuthConfig{Token: "secret"}, testDiscardLogger())
		_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{
			FullMethod: "/surges.EventService/Process",
		}, okHandler)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated, got %v", status.Code(err))
		}
	})

	t.Run("returns Unauthenticated when header is missing", func(t *testing.T) {
		interceptor := AuthUnaryServerInterceptor(AuthConfig{Token: "secret"}, testDiscardLogger())
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("other-header", "val"))
		_, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{
			FullMethod: "/surges.EventService/Process",
		}, okHandler)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated, got %v", status.Code(err))
		}
	})

	t.Run("returns Unauthenticated on invalid token", func(t *testing.T) {
		interceptor := AuthUnaryServerInterceptor(AuthConfig{Token: "secret"}, testDiscardLogger())
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(InternalAuthHeader, "wrong"))
		_, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{
			FullMethod: "/surges.EventService/Process",
		}, okHandler)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated (never PermissionDenied), got %v", status.Code(err))
		}
	})

	t.Run("returns Unauthenticated on duplicate auth headers", func(t *testing.T) {
		interceptor := AuthUnaryServerInterceptor(AuthConfig{Token: "secret"}, testDiscardLogger())
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(
			InternalAuthHeader, "secret",
			InternalAuthHeader, "secret",
		))
		_, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{
			FullMethod: "/surges.EventService/Process",
		}, okHandler)
		if status.Code(err) != codes.Unauthenticated {
			t.Fatalf("expected Unauthenticated on duplicate headers, got %v", status.Code(err))
		}
	})

	t.Run("allows valid token", func(t *testing.T) {
		interceptor := AuthUnaryServerInterceptor(AuthConfig{Token: "secret"}, testDiscardLogger())
		ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs(InternalAuthHeader, "secret"))
		resp, err := interceptor(ctx, nil, &grpc.UnaryServerInfo{
			FullMethod: "/surges.EventService/Process",
		}, okHandler)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if resp != "ok" {
			t.Fatalf("expected ok response, got %v", resp)
		}
	})
}

func TestAuthUnaryClientInterceptor(t *testing.T) {
	t.Run("attaches token when configured", func(t *testing.T) {
		interceptor := AuthUnaryClientInterceptor(AuthConfig{Token: "client-secret"})
		var capturedCtx context.Context
		err := interceptor(context.Background(), "/test.Svc/Call", nil, nil, nil,
			func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
				capturedCtx = ctx
				return nil
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		md, ok := metadata.FromOutgoingContext(capturedCtx)
		if !ok {
			t.Fatal("expected outgoing metadata")
		}
		vals := md.Get(InternalAuthHeader)
		if len(vals) != 1 || vals[0] != "client-secret" {
			t.Fatalf("expected token header %q, got %v", "client-secret", vals)
		}
	})

	t.Run("does not attach token when empty", func(t *testing.T) {
		interceptor := AuthUnaryClientInterceptor(AuthConfig{AllowInsecureDev: true})
		var capturedCtx context.Context
		err := interceptor(context.Background(), "/test.Svc/Call", nil, nil, nil,
			func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
				capturedCtx = ctx
				return nil
			},
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		md, _ := metadata.FromOutgoingContext(capturedCtx)
		if vals := md.Get(InternalAuthHeader); len(vals) != 0 {
			t.Fatalf("expected no auth header, got %v", vals)
		}
	})
}

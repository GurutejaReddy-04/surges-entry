// Package platform provides shared security, telemetry, health, and gRPC
// infrastructure primitives for SurgesEntry services.
package platform

import (
	"context"
	"crypto/subtle"
	"errors"
	"log/slog"
	"os"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// InternalAuthHeader is the gRPC metadata key carrying the shared inter-service token.
const InternalAuthHeader = "x-surges-internal-token"

// AuthConfig holds inter-service authentication configuration loaded from environment variables.
type AuthConfig struct {
	Token            string
	AllowInsecureDev bool
}

// LoadAuthConfigFromEnv loads INTERNAL_AUTH_TOKEN and ALLOW_INSECURE_DEV_AUTH.
// It fails closed by returning an error when INTERNAL_AUTH_TOKEN is empty unless
// ALLOW_INSECURE_DEV_AUTH is explicitly set to "true".
func LoadAuthConfigFromEnv() (AuthConfig, error) {
	token := strings.TrimSpace(os.Getenv("INTERNAL_AUTH_TOKEN"))
	allowInsecure := os.Getenv("ALLOW_INSECURE_DEV_AUTH") == "true"
	if token == "" && !allowInsecure {
		return AuthConfig{}, errors.New("INTERNAL_AUTH_TOKEN must be set unless ALLOW_INSECURE_DEV_AUTH=true")
	}
	return AuthConfig{
		Token:            token,
		AllowInsecureDev: allowInsecure,
	}, nil
}

// AuthUnaryServerInterceptor validates the inter-service auth token on incoming unary RPCs.
// Standard gRPC health probe methods bypass authentication.
func AuthUnaryServerInterceptor(cfg AuthConfig, logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if strings.HasPrefix(info.FullMethod, "/grpc.health.v1.Health/") {
			return handler(ctx, req)
		}
		if cfg.Token == "" {
			if cfg.AllowInsecureDev {
				return handler(ctx, req)
			}
			return nil, status.Error(codes.Unauthenticated, "inter-service authentication is not configured")
		}

		md, ok := metadata.FromIncomingContext(ctx)
		if !ok {
			if logger != nil {
				logger.WarnContext(ctx, "rejected unauthenticated gRPC request: missing metadata", "method", info.FullMethod)
			}
			return nil, status.Error(codes.Unauthenticated, "missing metadata")
		}

		vals := md.Get(InternalAuthHeader)
		if len(vals) != 1 || subtle.ConstantTimeCompare([]byte(vals[0]), []byte(cfg.Token)) != 1 {
			if logger != nil {
				logger.WarnContext(ctx, "rejected unauthenticated gRPC request: invalid token", "method", info.FullMethod)
			}
			return nil, status.Error(codes.Unauthenticated, "invalid inter-service auth token")
		}

		return handler(ctx, req)
	}
}

// AuthUnaryClientInterceptor attaches the configured inter-service auth token to outgoing unary RPCs.
func AuthUnaryClientInterceptor(cfg AuthConfig) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if cfg.Token != "" {
			ctx = metadata.AppendToOutgoingContext(ctx, InternalAuthHeader, cfg.Token)
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}

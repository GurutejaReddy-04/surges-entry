package platform

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime/debug"
	"sync/atomic"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// RecoveryUnaryServerInterceptor recovers from panics in unary gRPC handlers,
// logs stack traces when logger is non-nil, and returns codes.Internal.
func RecoveryUnaryServerInterceptor(logger *slog.Logger) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
		defer func() {
			if r := recover(); r != nil {
				if logger != nil {
					logger.ErrorContext(ctx, "recovered panic in gRPC handler",
						"method", info.FullMethod,
						"panic", fmt.Sprint(r),
						"stack", string(debug.Stack()),
					)
				}
				err = status.Error(codes.Internal, "internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

// GracefulStopGRPC attempts a graceful gRPC server stop and forces Stop if timeout elapses.
func GracefulStopGRPC(grpcServer *grpc.Server, timeout time.Duration, logger *slog.Logger) {
	if grpcServer == nil {
		return
	}

	done := make(chan struct{})
	go func() {
		grpcServer.GracefulStop()
		close(done)
	}()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	select {
	case <-done:
	case <-timer.C:
		if logger != nil {
			logger.Warn("gRPC graceful stop timed out; forcing immediate stop", "timeout", timeout.String())
		}
		grpcServer.Stop()
		<-done
	}
}

// DefaultServerKeepaliveOption returns standard gRPC server keepalive parameters
// to recycle long-lived connections gracefully.
func DefaultServerKeepaliveOption() grpc.ServerOption {
	return grpc.KeepaliveParams(keepalive.ServerParameters{
		MaxConnectionAge:      5 * time.Minute,
		MaxConnectionAgeGrace: 30 * time.Second,
	})
}

// ShutdownOnServerError marks liveness and gRPC health statuses unhealthy and forces
// grpcServer.Stop() so active RPCs unwind before backing dependencies are closed.
func ShutdownOnServerError(
	grpcServer *grpc.Server,
	healthServer *health.Server,
	serviceName string,
	isLive *atomic.Bool,
	err error,
) error {
	if isLive != nil {
		isLive.Store(false)
	}
	if healthServer != nil {
		healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		if serviceName != "" {
			healthServer.SetServingStatus(serviceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		}
	}
	if grpcServer != nil {
		grpcServer.Stop()
	}
	if err == nil {
		return errors.New("server runtime error")
	}
	return fmt.Errorf("server runtime error: %w", err)
}

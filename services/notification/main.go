// Package main provides the SurgesEntry Notification Service.
// This service receives anomaly alerts over gRPC and emits structured alert telemetry.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync/atomic"
	"syscall"
	"time"

	"surges-entry/pkg/platform"
	eventpb "surges-entry/proto/gen/event"

	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

const grpcShutdownTimeout = 10 * time.Second

func getEnv(key, fallback string) string {
	if val := os.Getenv(key); val != "" {
		return val
	}
	return fallback
}

func newNotificationReadyCheck(healthServer *health.Server) func(context.Context) error {
	return func(ctx context.Context) error {
		if healthServer == nil {
			return fmt.Errorf("grpc health server not initialized")
		}
		resp, err := healthServer.Check(ctx, &grpc_health_v1.HealthCheckRequest{
			Service: eventpb.NotificationService_ServiceDesc.ServiceName,
		})
		if err != nil || resp.Status != grpc_health_v1.HealthCheckResponse_SERVING {
			return fmt.Errorf("notification service not serving")
		}
		return nil
	}
}

func setupNotificationGRPCServer(
	port string,
	server *NotificationServer,
	healthServer *health.Server,
	authCfg platform.AuthConfig,
	logger *slog.Logger,
	extraOpts ...grpc.ServerOption,
) (*grpc.Server, net.Listener, error) {
	addr := fmt.Sprintf(":%s", port)
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to listen on tcp port %s: %w", port, err)
	}

	if logger == nil && server != nil {
		logger = server.logger
	}

	serverOpts := make([]grpc.ServerOption, 0, 3+len(extraOpts))
	serverOpts = append(serverOpts,
		platform.DefaultServerKeepaliveOption(),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(
			platform.RecoveryUnaryServerInterceptor(logger),
			platform.AuthUnaryServerInterceptor(authCfg, logger),
		),
	)
	serverOpts = append(serverOpts, extraOpts...)

	grpcServer := grpc.NewServer(serverOpts...)

	eventpb.RegisterNotificationServiceServer(grpcServer, server)

	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(eventpb.NotificationService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(grpcServer, healthServer)

	return grpcServer, listener, nil
}

func run(ctx context.Context, port, healthPort string, logger *slog.Logger) error {
	// Fail closed on startup if security configs are missing or invalid
	authCfg, err := platform.LoadAuthConfigFromEnv()
	if err != nil {
		return fmt.Errorf("failed to load inter-service auth config: %w", err)
	}
	tlsOpts, err := platform.LoadServerTLSOptionsFromEnv(logger)
	if err != nil {
		return fmt.Errorf("failed to load gRPC server TLS config: %w", err)
	}

	// Initialize OpenTelemetry TracerProvider
	shutdownTracer, err := platform.InitTelemetry(ctx, "notification-service", logger)
	if err != nil {
		logger.Warn("failed to initialize tracer provider; running without telemetry", "error", err)
	} else {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTracer(shutdownCtx)
		}()
	}

	server := NewNotificationServer(logger)
	healthServer := health.NewServer()

	grpcServer, listener, err := setupNotificationGRPCServer(port, server, healthServer, authCfg, logger, tlsOpts...)
	if err != nil {
		return fmt.Errorf("failed to setup notification grpc server: %w", err)
	}

	var isLive atomic.Bool
	isLive.Store(true)

	serverErr := make(chan error, 2)
	httpHealthServer := platform.NewHealthServer(healthPort, isLive.Load, newNotificationReadyCheck(healthServer))
	if err := platform.StartHealthServer(httpHealthServer, serverErr, logger); err != nil {
		grpcServer.Stop()
		return err
	}
	defer platform.ShutdownHealthServer(httpHealthServer, 5*time.Second, logger)

	go func() {
		logger.Info("notification service gRPC server started", "addr", listener.Addr().String(), "health_port", healthPort)
		if err := grpcServer.Serve(listener); err != nil && err != grpc.ErrServerStopped {
			serverErr <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("shutting down notification service gracefully")
		gracefulDrain(grpcServer, healthServer, &isLive, grpcShutdownTimeout, logger)
		logger.Info("notification service stopped")
		return nil
	case err := <-serverErr:
		return platform.ShutdownOnServerError(grpcServer, healthServer, eventpb.NotificationService_ServiceDesc.ServiceName, &isLive, err)
	}
}

func gracefulDrain(
	grpcServer *grpc.Server,
	healthServer *health.Server,
	isLive *atomic.Bool,
	timeout time.Duration,
	logger *slog.Logger,
) {
	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	healthServer.SetServingStatus(eventpb.NotificationService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	platform.GracefulStopGRPC(grpcServer, timeout, logger)
	isLive.Store(false)
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	port := getEnv("GRPC_PORT", "50052")
	healthPort := getEnv("HEALTH_PORT", "8080")

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, port, healthPort, logger); err != nil {
		logger.Error("notification server runtime error", "error", err)
		os.Exit(1)
	}
}

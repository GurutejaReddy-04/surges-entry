// Package main provides the SurgesEntry Processing Service.
// This service evaluates real-time sliding window statistics, executes two-tier anomaly detection, and logs audit events.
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

func initNotificationClient(addr string, authCfg platform.AuthConfig, tlsOpt grpc.DialOption) (*grpc.ClientConn, eventpb.NotificationServiceClient, error) {
	opts := []grpc.DialOption{
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithUnaryInterceptor(platform.AuthUnaryClientInterceptor(authCfg)),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin":{}}]}`),
	}
	if tlsOpt != nil {
		opts = append([]grpc.DialOption{tlsOpt}, opts...)
	}

	notifConn, err := grpc.NewClient(addr, opts...)
	if err != nil {
		return nil, nil, err
	}
	return notifConn, eventpb.NewNotificationServiceClient(notifConn), nil
}

func setupProcessingGRPCServer(
	port string,
	processor *EventProcessor,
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

	if logger == nil && processor != nil {
		logger = processor.logger
	}

	opts := []grpc.ServerOption{
		platform.DefaultServerKeepaliveOption(),
		grpc.StatsHandler(otelgrpc.NewServerHandler()),
		grpc.ChainUnaryInterceptor(
			platform.RecoveryUnaryServerInterceptor(logger),
			platform.AuthUnaryServerInterceptor(authCfg, logger),
		),
	}
	opts = append(opts, extraOpts...)

	grpcServer := grpc.NewServer(opts...)

	eventpb.RegisterProcessingServiceServer(grpcServer, processor)

	healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	healthServer.SetServingStatus(eventpb.ProcessingService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	grpc_health_v1.RegisterHealthServer(grpcServer, healthServer)

	return grpcServer, listener, nil
}

func newProcessingReadyCheck(healthServer *health.Server, repo interface{ Ping(context.Context) error }) func(context.Context) error {
	return func(ctx context.Context) error {
		if healthServer == nil {
			return fmt.Errorf("grpc health server not initialized")
		}
		resp, err := healthServer.Check(ctx, &grpc_health_v1.HealthCheckRequest{
			Service: eventpb.ProcessingService_ServiceDesc.ServiceName,
		})
		if err != nil || resp.Status != grpc_health_v1.HealthCheckResponse_SERVING {
			return fmt.Errorf("processing service not serving")
		}
		if repo == nil {
			return fmt.Errorf("postgres repository not initialized")
		}
		pingCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
		defer cancel()
		if err := repo.Ping(pingCtx); err != nil {
			return fmt.Errorf("postgres readiness ping failed: %w", err)
		}
		return nil
	}
}

func run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	logger.Info("starting processing service",
		"grpc_port", cfg.GRPCPort,
		"redis_addr", cfg.RedisAddr,
		"postgres_dsn_configured", cfg.PostgresDSN != "",
		"notification_addr", cfg.NotificationAddr,
		"deviation_multiplier", cfg.DeviationMultiplier,
		"fallback_threshold", cfg.FallbackThreshold,
		"redis_window_size", cfg.RedisWindowSize,
	)

	// Fail closed on startup if security configs are missing or invalid
	authCfg, err := platform.LoadAuthConfigFromEnv()
	if err != nil {
		return fmt.Errorf("failed to load inter-service auth config: %w", err)
	}
	serverTLSOpts, err := platform.LoadServerTLSOptionsFromEnv(logger)
	if err != nil {
		return fmt.Errorf("failed to load gRPC server TLS config: %w", err)
	}
	clientTLSDialOpt, err := platform.LoadClientTLSOptionsFromEnv(logger)
	if err != nil {
		return fmt.Errorf("failed to load gRPC client TLS config: %w", err)
	}

	// Initialize OpenTelemetry TracerProvider
	shutdownTracer, err := platform.InitTelemetry(ctx, "processing-service", logger)
	if err != nil {
		logger.Warn("failed to initialize tracer provider; running without telemetry", "error", err)
	} else {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTracer(shutdownCtx)
		}()
	}

	// Initialize Redis hot state store
	hotState := NewRedisHotStateStore(cfg.RedisAddr, cfg.RedisWindowSize, logger)
	defer hotState.Close()

	// Initialize PostgreSQL repository
	if cfg.PostgresDSN == "" {
		return fmt.Errorf("POSTGRES_DSN environment variable is required")
	}

	initCtx, initCancel := context.WithTimeout(ctx, 5*time.Second)
	defer initCancel()
	repo, err := NewPostgresEventRepository(initCtx, cfg.PostgresDSN, logger)
	if err != nil {
		return fmt.Errorf("failed to connect to postgresql database: %w", err)
	}
	defer repo.Close()

	// Initialize Notification gRPC client and transactional OutboxRelay
	var alertNotifier AlertNotifier
	notifConn, notifClient, err := initNotificationClient(cfg.NotificationAddr, authCfg, clientTLSDialOpt)
	if err != nil {
		logger.Warn("failed to initialize notification client; outbox alerts will remain pending until reachable", "error", err)
	} else {
		defer notifConn.Close()
		outboxRelay := NewOutboxRelay(repo, notifClient, logger)
		outboxRelay.Start()
		defer outboxRelay.Stop()
		alertNotifier = outboxRelay
	}

	// Initialize gRPC processor and server
	processor := NewEventProcessor(hotState, repo, alertNotifier, cfg, logger)

	healthServer := health.NewServer()
	grpcServer, listener, err := setupProcessingGRPCServer(cfg.GRPCPort, processor, healthServer, authCfg, logger, serverTLSOpts...)
	if err != nil {
		return fmt.Errorf("failed to setup grpc server: %w", err)
	}

	// Lightweight HTTP health probe (/livez + /readyz) for container orchestrators
	var isLive atomic.Bool
	isLive.Store(true)
	serverErr := make(chan error, 2)
	healthPort := getEnv("HEALTH_PORT", "8080")
	httpHealthServer := platform.NewHealthServer(healthPort, isLive.Load, newProcessingReadyCheck(healthServer, repo))
	if err := platform.StartHealthServer(httpHealthServer, serverErr, logger); err != nil {
		grpcServer.Stop()
		return err
	}
	defer platform.ShutdownHealthServer(httpHealthServer, 5*time.Second, logger)

	go func() {
		logger.Info("processing service gRPC server is listening", "addr", listener.Addr().String(), "health_port", healthPort)
		if err := grpcServer.Serve(listener); err != nil && err != grpc.ErrServerStopped {
			serverErr <- err
		}
	}()

	select {
	case <-ctx.Done():
		logger.Info("gracefully terminating processing service")
		healthServer.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		healthServer.SetServingStatus(eventpb.ProcessingService_ServiceDesc.ServiceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		platform.GracefulStopGRPC(grpcServer, grpcShutdownTimeout, logger)
		isLive.Store(false)
		logger.Info("processing service shutdown complete")
		return nil
	case err := <-serverErr:
		return platform.ShutdownOnServerError(grpcServer, healthServer, eventpb.ProcessingService_ServiceDesc.ServiceName, &isLive, err)
	}
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg := LoadConfig()

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("server encountered fatal runtime error", "error", err)
		os.Exit(1)
	}
}

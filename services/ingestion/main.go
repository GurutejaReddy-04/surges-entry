// Package main provides the SurgesEntry Ingestion Service.
// This service consumes events from Kafka and forwards them to the Processing Service via gRPC.
package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"surges-entry/pkg/platform"
	eventpb "surges-entry/proto/gen/event"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
)

const (
	initialConsumeBackoff = 250 * time.Millisecond
	maxConsumeBackoff     = 10 * time.Second
	dlqMaxPayloadBytes    = 512 * 1024
	dlqMaxKeyBytes        = 64 * 1024
)

// SaramaDLQProducer implements DLQProducer using a synchronous Sarama producer.
type SaramaDLQProducer struct {
	producer sarama.SyncProducer
}

func NewSaramaDLQProducer(producer sarama.SyncProducer) *SaramaDLQProducer {
	return &SaramaDLQProducer{producer: producer}
}

func (p *SaramaDLQProducer) PublishDLQ(ctx context.Context, topic string, msg *sarama.ConsumerMessage, reason string, traceID string) error {
	if p == nil || p.producer == nil {
		return errors.New("dlq sync producer is not initialized")
	}
	if ctx != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	if msg == nil {
		return errors.New("cannot publish nil consumer message to dlq")
	}

	pm := &sarama.ProducerMessage{
		Topic: topic,
		Headers: []sarama.RecordHeader{
			{Key: []byte("dlq-reason"), Value: []byte(reason)},
			{Key: []byte("dlq-original-topic"), Value: []byte(msg.Topic)},
			{Key: []byte("dlq-original-partition"), Value: []byte(strconv.FormatInt(int64(msg.Partition), 10))},
			{Key: []byte("dlq-original-offset"), Value: []byte(strconv.FormatInt(msg.Offset, 10))},
			{Key: []byte("dlq-trace-id"), Value: []byte(traceID)},
			{Key: []byte("dlq-timestamp"), Value: []byte(time.Now().UTC().Format(time.RFC3339Nano))},
		},
	}
	if msg.Key != nil {
		key := msg.Key
		if len(key) > dlqMaxKeyBytes {
			key = key[:dlqMaxKeyBytes]
		}
		pm.Key = sarama.ByteEncoder(key)
	}
	if msg.Value != nil {
		val := msg.Value
		if len(val) > dlqMaxPayloadBytes {
			sum := sha256.Sum256(val)
			pm.Headers = append(pm.Headers,
				sarama.RecordHeader{Key: []byte("dlq-payload-truncated"), Value: []byte("true")},
				sarama.RecordHeader{Key: []byte("dlq-original-bytes"), Value: []byte(strconv.Itoa(len(val)))},
				sarama.RecordHeader{Key: []byte("dlq-payload-sha256"), Value: []byte(hex.EncodeToString(sum[:]))},
			)
			val = val[:dlqMaxPayloadBytes]
		}
		pm.Value = sarama.ByteEncoder(val)
	}

	if _, _, err := p.producer.SendMessage(pm); err != nil {
		return fmt.Errorf("send dlq message to topic %q: %w", topic, err)
	}
	return nil
}

func initDLQProducer(brokers []string) (sarama.SyncProducer, error) {
	cfg := sarama.NewConfig()
	cfg.Version = sarama.V2_8_0_0
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Return.Successes = true
	cfg.Producer.Retry.Max = 3
	cfg.Producer.MaxMessageBytes = 2 * 1024 * 1024
	return sarama.NewSyncProducer(brokers, cfg)
}

func newSaramaConfig() *sarama.Config {
	config := sarama.NewConfig()
	config.Version = sarama.V2_8_0_0
	config.Consumer.Return.Errors = true
	config.Consumer.Offsets.Initial = sarama.OffsetOldest
	config.Consumer.Group.Rebalance.GroupStrategies = []sarama.BalanceStrategy{
		sarama.NewBalanceStrategyRoundRobin(),
	}
	return config
}

func runConsumerLoops(
	ctx context.Context,
	cg sarama.ConsumerGroup,
	topic string,
	handler sarama.ConsumerGroupHandler,
	logger *slog.Logger,
	readiness *ReadinessTracker,
	liveFlag ...*atomic.Bool,
) *sync.WaitGroup {
	if logger == nil {
		logger = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}
	var isLive *atomic.Bool
	if len(liveFlag) > 0 {
		isLive = liveFlag[0]
	}

	var wg sync.WaitGroup

	// Consumer error listener with graceful context termination
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case err, ok := <-cg.Errors():
				if !ok {
					return
				}
				logger.Error("consumer group error", "error", err)
			}
		}
	}()

	// Ingestion consumption loop with exponential backoff; degrades readiness (not liveness) on broker errors.
	wg.Add(1)
	go func() {
		defer wg.Done()
		defer func() {
			if readiness != nil {
				readiness.SetSessionActive(false)
			}
			if isLive != nil {
				isLive.Store(false)
			}
		}()

		backoff := initialConsumeBackoff

		for {
			err := cg.Consume(ctx, []string{topic}, handler)
			if err != nil {
				if readiness != nil {
					readiness.SetSessionActive(false)
				}
				if ctx.Err() != nil || errors.Is(err, sarama.ErrClosedConsumerGroup) {
					return
				}

				logger.Error("error during partition consumption; backing off before rejoin",
					"error", err,
					"backoff_ms", backoff.Milliseconds(),
				)

				timer := time.NewTimer(backoff)
				select {
				case <-ctx.Done():
					timer.Stop()
					return
				case <-timer.C:
				}

				backoff *= 2
				if backoff > maxConsumeBackoff {
					backoff = maxConsumeBackoff
				}
				continue
			}

			// Clean consume cycle (e.g. normal rebalance): reset backoff
			backoff = initialConsumeBackoff
			if ctx.Err() != nil {
				return
			}

			// Guard against hot-spin if cg.Consume returns nil unexpectedly without ctx.Err().
			pauseTimer := time.NewTimer(initialConsumeBackoff)
			select {
			case <-ctx.Done():
				pauseTimer.Stop()
				return
			case <-pauseTimer.C:
			}
		}
	}()

	return &wg
}

func initGRPCClient(target string, authCfg platform.AuthConfig, tlsOpt grpc.DialOption) (*grpc.ClientConn, error) {
	opts := []grpc.DialOption{
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithUnaryInterceptor(platform.AuthUnaryClientInterceptor(authCfg)),
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig": [{"round_robin":{}}]}`),
	}
	if tlsOpt != nil {
		opts = append([]grpc.DialOption{tlsOpt}, opts...)
	}
	return grpc.NewClient(target, opts...)
}

func initConsumerGroup(brokers []string, groupID string, cfg *sarama.Config) (sarama.ConsumerGroup, error) {
	return sarama.NewConsumerGroup(brokers, groupID, cfg)
}

func run(ctx context.Context, cfg Config, logger *slog.Logger) error {
	// Fail closed on startup if security configs are missing or invalid
	authCfg, err := platform.LoadAuthConfigFromEnv()
	if err != nil {
		return fmt.Errorf("failed to load inter-service auth config: %w", err)
	}
	tlsDialOpt, err := platform.LoadClientTLSOptionsFromEnv(logger)
	if err != nil {
		return fmt.Errorf("failed to load gRPC client TLS config: %w", err)
	}

	// Initialize OpenTelemetry TracerProvider
	shutdownTracer, err := platform.InitTelemetry(ctx, "ingestion-service", logger)
	if err != nil {
		logger.Warn("failed to initialize tracer provider; running without telemetry", "error", err)
	} else {
		defer func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = shutdownTracer(shutdownCtx)
		}()
	}

	// Establish gRPC connection to Processing Service with OpenTelemetry client stats handler
	grpcConn, err := initGRPCClient(cfg.ProcessingTarget, authCfg, tlsDialOpt)
	if err != nil {
		return fmt.Errorf("failed to create grpc client connection: %w", err)
	}

	// Initialize synchronous DLQ Kafka producer before starting consumer
	dlqSyncProducer, err := initDLQProducer(cfg.KafkaBrokers)
	if err != nil {
		_ = grpcConn.Close()
		return fmt.Errorf("failed to create dlq sync producer: %w", err)
	}
	dlqProducer := NewSaramaDLQProducer(dlqSyncProducer)

	readiness := &ReadinessTracker{}
	var isLive atomic.Bool
	isLive.Store(true)

	processingClient := eventpb.NewProcessingServiceClient(grpcConn)
	handler := NewIngestionHandler(processingClient, dlqProducer, cfg.DLQTopic, logger, cfg.GRPCTimeout, readiness)

	// Initialize Kafka Consumer Group
	saramaCfg := newSaramaConfig()
	consumerGroup, err := initConsumerGroup(cfg.KafkaBrokers, cfg.ConsumerGroupID, saramaCfg)
	if err != nil {
		_ = dlqSyncProducer.Close()
		_ = grpcConn.Close()
		return fmt.Errorf("failed to create sarama consumer group: %w", err)
	}

	// Lightweight HTTP health probe (/livez + /readyz) for container orchestrators
	healthErrCh := make(chan error, 1)
	healthPort := getEnv("HEALTH_PORT", "8080")
	httpHealthServer := platform.NewHealthServer(healthPort, isLive.Load, func(context.Context) error {
		if !readiness.IsReady() {
			return errors.New("ingestion consumer not ready")
		}
		return nil
	})
	if err := platform.StartHealthServer(httpHealthServer, healthErrCh, logger); err != nil {
		_ = consumerGroup.Close()
		_ = dlqSyncProducer.Close()
		_ = grpcConn.Close()
		return err
	}
	defer platform.ShutdownHealthServer(httpHealthServer, 5*time.Second, logger)

	loopCtx, cancelLoops := context.WithCancel(ctx)
	defer cancelLoops()

	wg := runConsumerLoops(loopCtx, consumerGroup, cfg.KafkaTopic, handler, logger, readiness, &isLive)

	logger.Info("ingestion service is actively consuming messages", "health_port", healthPort, "dlq_topic", handler.dlqTopic)
	var runtimeErr error
	select {
	case <-ctx.Done():
		logger.Info("shutting down ingestion service gracefully")
	case err := <-healthErrCh:
		runtimeErr = fmt.Errorf("http health server runtime error: %w", err)
		logger.Error("shutting down ingestion service due to health probe failure", "error", err)
		cancelLoops()
	}

	readiness.SetClosing()

	// Clean shutdown sequence:
	// 1. Close consumer group to stop receiving new Kafka messages and signal cg.Consume to exit
	_ = consumerGroup.Close()

	// 2. Wait for consumer loops to exit cleanly, ensuring in-flight messages finish processing before marking /livez unhealthy
	wg.Wait()
	isLive.Store(false)

	// 3. Close DLQ producer and gRPC client connection
	_ = dlqSyncProducer.Close()
	_ = grpcConn.Close()

	return runtimeErr
}

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{
		Level: slog.LevelInfo,
	}))

	cfg := LoadConfig()

	logger.Info("starting ingestion service",
		"kafka_brokers", cfg.KafkaBrokers,
		"topic", cfg.KafkaTopic,
		"dlq_topic", cfg.DLQTopic,
		"group_id", cfg.ConsumerGroupID,
		"processing_target", cfg.ProcessingTarget,
	)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, cfg, logger); err != nil {
		logger.Error("ingestion service failed", "error", err)
		os.Exit(1)
	}
}

package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/consumer"
	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/grpc/server"
	"github.com/swagathprakash/distributed-job-scheduler/internal/handlers"
	"github.com/swagathprakash/distributed-job-scheduler/internal/httpserver"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/outbox"
	"github.com/swagathprakash/distributed-job-scheduler/internal/reaper"
	"github.com/swagathprakash/distributed-job-scheduler/internal/recovery"
	"github.com/swagathprakash/distributed-job-scheduler/internal/repository"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

func main() {
	startTime := time.Now().UTC()
	cfg, err := config.LoadSchedulerConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "failed to load scheduler config: %v\n", err)
		os.Exit(1)
	}

	log := logger.New(logger.Config{
		Level:  cfg.LogLevel,
		Format: cfg.LogFormat,
	})

	resilience.ConfigurePresets(resilience.PresetConfig{
		Quick:            resilience.RetryConfig{MaxAttempts: cfg.Retry.Presets.Quick.MaxAttempts, InitialInterval: cfg.Retry.Presets.Quick.InitialInterval, MaxInterval: cfg.Retry.Presets.Quick.MaxInterval, Multiplier: cfg.Retry.Presets.Quick.Multiplier},
		Commit:           resilience.RetryConfig{MaxAttempts: cfg.Retry.Presets.Commit.MaxAttempts, InitialInterval: cfg.Retry.Presets.Commit.InitialInterval, MaxInterval: cfg.Retry.Presets.Commit.MaxInterval, Multiplier: cfg.Retry.Presets.Commit.Multiplier},
		FetchBackoff:     resilience.RetryConfig{InitialInterval: cfg.Retry.Presets.FetchBackoff.InitialInterval, MaxInterval: cfg.Retry.Presets.FetchBackoff.MaxInterval, Multiplier: cfg.Retry.Presets.FetchBackoff.Multiplier, RandomizationFactor: cfg.Retry.Presets.FetchBackoff.RandomizationFactor},
		WorkerRegister:   resilience.RetryConfig{MaxAttempts: cfg.Retry.Presets.WorkerRegister.MaxAttempts, InitialInterval: cfg.Retry.Presets.WorkerRegister.InitialInterval, MaxInterval: cfg.Retry.Presets.WorkerRegister.MaxInterval, Multiplier: cfg.Retry.Presets.WorkerRegister.Multiplier},
		WorkerReRegister: resilience.RetryConfig{MaxAttempts: cfg.Retry.Presets.WorkerReRegister.MaxAttempts, InitialInterval: cfg.Retry.Presets.WorkerReRegister.InitialInterval, MaxInterval: cfg.Retry.Presets.WorkerReRegister.MaxInterval, Multiplier: cfg.Retry.Presets.WorkerReRegister.Multiplier},
	})

	log.Info("Starting Scheduler service...",
		"grpc_port", cfg.GRPCPort,
		"http_port", cfg.HTTPPort,
		"kafka_brokers", cfg.KafkaBrokers,
		"retry_enabled", cfg.Retry.Enabled,
		"max_job_attempts", cfg.Retry.MaxJobAttempts,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// 1. Initialize PostgreSQL database connection
	dbConn, err := db.Open(db.Config{
		URL: cfg.DatabaseURL,
	})
	if err != nil {
		log.Error("Failed to connect to database", "error", err)
		os.Exit(1)
	}
	defer dbConn.Close()
	log.Info("Connected to PostgreSQL database successfully")

	// 2. Ensure system Kafka topics exist
	topics := []string{
		cfg.JobSubmissionTopic,
		cfg.JobSubmissionDLQTopic,
		cfg.JobResultTopic,
		cfg.JobResultDLQTopic,
		cfg.JobStatusTopic,
	}
	topicInitCtx, cancelTopicInit := context.WithTimeout(ctx, cfg.Timeouts.TopicInit)
	defer cancelTopicInit()

	if err := kafka.EnsureTopics(topicInitCtx, cfg.KafkaBrokers, topics, kafka.TopicConfig{
		NumPartitions:     1,
		ReplicationFactor: 1,
	}); err != nil {
		log.Warn("Failed to ensure Kafka topics at startup (Kafka might still be starting)", "error", err)
	} else {
		log.Info("Ensured required Kafka topics exist", "topics", topics)
	}

	// 3. Initialize Repositories, Registry, Kafka Producer, and UseCase
	producer := kafka.NewProducerWithConfig(kafka.ProducerConfig{
		Brokers: cfg.KafkaBrokers,
		Retry: kafka.ProducerRetryConfig{
			MaxAttempts:     cfg.Retry.KafkaPublishMaxAttempts,
			InitialInterval: cfg.Retry.KafkaPublishInitialInterval,
			MaxInterval:     cfg.Retry.KafkaPublishMaxInterval,
		},
		CircuitBreaker: kafka.ProducerCircuitBreakerConfig{
			FailureThreshold: cfg.CircuitBreaker.KafkaFailureThreshold,
			SuccessThreshold: cfg.CircuitBreaker.KafkaSuccessThreshold,
			OpenTimeout:      cfg.CircuitBreaker.KafkaOpenTimeout,
		},
	})
	defer func() {
		if err := producer.Close(); err != nil {
			log.Warn("Failed to close Kafka producer", "error", err)
		}
	}()

	jobRepo := repository.NewJobRepository(dbConn)
	workerRepo := repository.NewWorkerRepository(dbConn)
	capabilityRepo := repository.NewCapabilityRepository(dbConn)
	outboxRepo := repository.NewOutboxRepository(dbConn)
	inMemoryRegistry := worker_registry.NewRegistry()

	schedulerUseCase := usecase.NewSchedulerUseCase(usecase.UseCaseConfig{
		DB:             dbConn,
		JobRepo:        jobRepo,
		WorkerRepo:     workerRepo,
		CapabilityRepo: capabilityRepo,
		OutboxRepo:     outboxRepo,
		Registry:       inMemoryRegistry,
		KafkaBrokers:    cfg.KafkaBrokers,
		JobStatusTopic:  cfg.JobStatusTopic,
		Producer:        producer,
		Logger:         log,
		Retry: usecase.RetryConfig{
			Enabled:              cfg.Retry.Enabled,
			MaxAttempts:          cfg.Retry.MaxJobAttempts,
			DispatchClaimTimeout: cfg.Recovery.DispatchClaimTimeout,
		},
	})

	// Run initial job lease recovery on scheduler startup
	log.Info("Running initial job lease recovery on startup...")
	startupRecoverCtx, cancelStartupRecover := context.WithTimeout(ctx, cfg.Timeouts.StartupRecovery)
	if err := schedulerUseCase.RecoverExpiredLeases(startupRecoverCtx); err != nil {
		log.Error("Initial job lease recovery on startup encountered an error", "error", err)
	} else {
		log.Info("Initial job lease recovery on startup completed successfully")
	}
	cancelStartupRecover()

	// 4. Initialize Scheduler gRPC Handler & Server
	handler := handlers.NewSchedulerHandler(handlers.HandlerConfig{
		SchedulerUseCase: schedulerUseCase,
		Logger:           log,
	})

	grpcServer, err := server.New(server.Config{
		Port:    cfg.GRPCPort,
		Handler: handler,
		Logger:  log,
	})
	if err != nil {
		log.Error("Failed to initialize gRPC server", "error", err)
		os.Exit(1)
	}

	// 5. Initialize HTTP Status Server
	httpServer, err := httpserver.New(httpserver.Config{
		Port:         cfg.HTTPPort,
		DB:           dbConn,
		KafkaBrokers: cfg.KafkaBrokers,
		Registry:     inMemoryRegistry,
		OutboxRepo:   outboxRepo,
		Config:       cfg,
		Logger:       log,
		StartTime:    startTime,
	})
	if err != nil {
		log.Error("Failed to initialize HTTP status server", "error", err)
		os.Exit(1)
	}

	// 6. Initialize Job Submission Kafka Consumer
	consumerFatal := func(name string) func(error) {
		return func(err error) {
			log.Error("Fatal consumer error; shutting down scheduler", "consumer", name, "error", err)
			cancel()
		}
	}
	submissionConsumer := consumer.NewSubmissionConsumer(consumer.SubmissionConsumerConfig{
		Brokers:                   cfg.KafkaBrokers,
		Topic:                     cfg.JobSubmissionTopic,
		GroupID:                   "scheduler",
		DLQTopic:                  cfg.JobSubmissionDLQTopic,
		Producer:                  producer,
		SchedulerUseCase:          schedulerUseCase,
		Logger:                    log,
		OnFatal:                   consumerFatal("job-submission"),
		ProcessingMaxAttempts:     cfg.Retry.ProcessingMaxAttempts,
		ProcessingInitialInterval: cfg.Retry.ProcessingInitialInterval,
		ProcessingMaxInterval:     cfg.Retry.ProcessingMaxInterval,
		DLQPublishMaxAttempts:     cfg.Retry.DLQPublishMaxAttempts,
		DLQPublishInitialInterval: cfg.Retry.DLQPublishInitialInterval,
		DLQPublishMaxInterval:     cfg.Retry.DLQPublishMaxInterval,
	})

	// 7. Initialize Job Result Kafka Consumer
	resultConsumer := consumer.NewResultConsumer(consumer.ResultConsumerConfig{
		Brokers:                   cfg.KafkaBrokers,
		Topic:                     cfg.JobResultTopic,
		GroupID:                   "scheduler-results",
		DLQTopic:                  cfg.JobResultDLQTopic,
		Producer:                  producer,
		SchedulerUseCase:          schedulerUseCase,
		Logger:                    log,
		OnFatal:                   consumerFatal("job-result"),
		ProcessingMaxAttempts:     cfg.Retry.ProcessingMaxAttempts,
		ProcessingInitialInterval: cfg.Retry.ProcessingInitialInterval,
		ProcessingMaxInterval:     cfg.Retry.ProcessingMaxInterval,
		DLQPublishMaxAttempts:     cfg.Retry.DLQPublishMaxAttempts,
		DLQPublishInitialInterval: cfg.Retry.DLQPublishInitialInterval,
		DLQPublishMaxInterval:     cfg.Retry.DLQPublishMaxInterval,
	})

	// 8. Initialize Outbox Publisher
	outboxPublisher := outbox.NewPublisher(outbox.PublisherConfig{
		OutboxRepo:     outboxRepo,
		Producer:       producer,
		Logger:         log,
		PollInterval:   cfg.Outbox.PollInterval,
		BatchSize:      cfg.Outbox.BatchSize,
		MaxRetries:     cfg.Outbox.MaxRetries,
		PublishTimeout: cfg.Outbox.PublishTimeout,
		MarkTimeout:    cfg.Outbox.MarkTimeout,
	})

	// Start gRPC server in background
	go func() {
		if err := grpcServer.Start(); err != nil {
			log.Error("gRPC server encountered an error", "error", err)
		}
	}()

	// Start HTTP status server in background
	go func() {
		if err := httpServer.Start(); err != nil {
			log.Error("HTTP status server encountered an error", "error", err)
		}
	}()

	// Start submission consumer loop in background
	go func() {
		if err := submissionConsumer.Start(ctx); err != nil {
			log.Error("Job submission consumer encountered an error", "error", err)
		}
	}()

	// Start result consumer loop in background
	go func() {
		if err := resultConsumer.Start(ctx); err != nil {
			log.Error("Job result consumer encountered an error", "error", err)
		}
	}()

	// Start outbox publisher loop in background
	go outboxPublisher.Start(ctx)
	log.Info("Outbox publisher goroutine started", "poll_interval", "2s")

	// 9. Initialize Worker Reaper Background Service
	workerReaper := reaper.New(reaper.ReaperConfig{
		SchedulerUseCase: schedulerUseCase,
		CheckInterval:    cfg.Recovery.ReaperInterval,
		StaleTimeout:     cfg.Recovery.ReaperStaleTimeout,
		Logger:           log,
	})
	go workerReaper.Start(ctx)

	// 10. Initialize Job Lease Recovery Background Service
	leaseRecovery := recovery.New(recovery.Config{
		SchedulerUseCase: schedulerUseCase,
		CheckInterval:    cfg.Recovery.LeaseRecoveryInterval,
		Logger:           log,
	})
	go leaseRecovery.Start(ctx)

	// 11. Initialize Pending Job Dispatch Reconciliation Background Service
	pendingDispatch := recovery.NewPendingDispatch(recovery.PendingDispatchConfig{
		SchedulerUseCase: schedulerUseCase,
		CheckInterval:    cfg.Recovery.PendingDispatchInterval,
		Logger:           log,
	})
	go pendingDispatch.Start(ctx)

	<-ctx.Done()
	log.Info("Shutdown signal received, shutting down scheduler gracefully...")

	// Stop components
	grpcServer.Stop()

	httpShutdownCtx, cancelHTTP := context.WithTimeout(context.Background(), cfg.Timeouts.Shutdown)
	defer cancelHTTP()
	if err := httpServer.Stop(httpShutdownCtx); err != nil {
		log.Warn("Error stopping HTTP status server", "error", err)
	}

	if err := submissionConsumer.Close(); err != nil {
		log.Warn("Error closing submission consumer", "error", err)
	}
	if err := resultConsumer.Close(); err != nil {
		log.Warn("Error closing result consumer", "error", err)
	}
	if err := producer.Close(); err != nil {
		log.Warn("Error closing Kafka producer", "error", err)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.Timeouts.Shutdown)
	defer cancel()

	<-shutdownCtx.Done()
	log.Info("Scheduler stopped successfully.")
}

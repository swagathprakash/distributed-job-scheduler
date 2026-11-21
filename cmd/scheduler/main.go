package main

import (
	"context"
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
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

func main() {
	startTime := time.Now().UTC()
	cfg := config.LoadSchedulerConfig()

	log := logger.New(logger.Config{
		Level:  cfg.LogLevel,
		Format: cfg.LogFormat,
	})

	log.Info("Starting Scheduler service...",
		"grpc_port", cfg.GRPCPort,
		"http_port", cfg.HTTPPort,
		"kafka_brokers", cfg.KafkaBrokers,
		"retry_enabled", cfg.RetryEnabled,
		"max_retry_attempts", cfg.MaxRetryAttempts,
	)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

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
	}
	topicInitCtx, cancelTopicInit := context.WithTimeout(ctx, 10*time.Second)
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
	producer := kafka.NewProducer(cfg.KafkaBrokers)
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
		KafkaBrokers:   cfg.KafkaBrokers,
		Producer:       producer,
		Logger:         log,
		Retry: usecase.RetryConfig{
			Enabled:     cfg.RetryEnabled,
			MaxAttempts: cfg.MaxRetryAttempts,
		},
	})

	// Run initial job lease recovery on scheduler startup
	log.Info("Running initial job lease recovery on startup...")
	startupRecoverCtx, cancelStartupRecover := context.WithTimeout(ctx, 10*time.Second)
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
	submissionConsumer := consumer.NewSubmissionConsumer(consumer.SubmissionConsumerConfig{
		Brokers:          cfg.KafkaBrokers,
		Topic:            cfg.JobSubmissionTopic,
		GroupID:          "scheduler",
		DLQTopic:         cfg.JobSubmissionDLQTopic,
		Producer:         producer,
		SchedulerUseCase: schedulerUseCase,
		Logger:           log,
	})

	// 7. Initialize Job Result Kafka Consumer
	resultConsumer := consumer.NewResultConsumer(consumer.ResultConsumerConfig{
		Brokers:          cfg.KafkaBrokers,
		Topic:            cfg.JobResultTopic,
		GroupID:          "scheduler-results",
		DLQTopic:         cfg.JobResultDLQTopic,
		Producer:         producer,
		SchedulerUseCase: schedulerUseCase,
		Logger:           log,
	})

	// 8. Initialize Outbox Publisher
	outboxPublisher := outbox.NewPublisher(outbox.PublisherConfig{
		OutboxRepo:   outboxRepo,
		Producer:     producer,
		Logger:       log,
		PollInterval: 2 * time.Second,
		BatchSize:    50,
		MaxRetries:   cfg.OutboxMaxRetries,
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
		CheckInterval:    5 * time.Second,
		StaleTimeout:     15 * time.Second,
		Logger:           log,
	})
	go workerReaper.Start(ctx)

	// 10. Initialize Job Lease Recovery Background Service
	leaseRecovery := recovery.New(recovery.Config{
		SchedulerUseCase: schedulerUseCase,
		CheckInterval:    5 * time.Second,
		Logger:           log,
	})
	go leaseRecovery.Start(ctx)

	// 11. Initialize Pending Job Dispatch Reconciliation Background Service
	pendingDispatch := recovery.NewPendingDispatch(recovery.PendingDispatchConfig{
		SchedulerUseCase: schedulerUseCase,
		CheckInterval:    5 * time.Second,
		Logger:           log,
	})
	go pendingDispatch.Start(ctx)

	<-ctx.Done()
	log.Info("Shutdown signal received, shutting down scheduler gracefully...")

	// Stop components
	grpcServer.Stop()

	httpShutdownCtx, cancelHTTP := context.WithTimeout(context.Background(), 5*time.Second)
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

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	<-shutdownCtx.Done()
	log.Info("Scheduler stopped successfully.")
}

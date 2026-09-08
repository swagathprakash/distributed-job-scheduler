package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/grpc/server"
	"github.com/swagathprakash/distributed-job-scheduler/internal/handlers"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/repository"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker_registry"
)

func main() {
	cfg := config.LoadSchedulerConfig()

	log := logger.New(logger.Config{
		Level:  cfg.LogLevel,
		Format: cfg.LogFormat,
	})

	log.Info("Starting Scheduler service...", "grpc_port", cfg.GRPCPort, "kafka_brokers", cfg.KafkaBrokers)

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
	topics := []string{cfg.JobSubmissionTopic, cfg.JobResultTopic}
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

	// 3. Initialize Repositories, Registry, and UseCase
	jobRepo := repository.NewJobRepository(dbConn)
	workerRepo := repository.NewWorkerRepository(dbConn)
	capabilityRepo := repository.NewCapabilityRepository(dbConn)
	inMemoryRegistry := worker_registry.NewRegistry()

	schedulerUseCase := usecase.NewSchedulerUseCase(usecase.UseCaseConfig{
		DB:             dbConn,
		JobRepo:        jobRepo,
		WorkerRepo:     workerRepo,
		CapabilityRepo: capabilityRepo,
		Registry:       inMemoryRegistry,
		KafkaBrokers:   cfg.KafkaBrokers,
		Logger:         log,
	})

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

	// Start gRPC server in background
	go func() {
		if err := grpcServer.Start(); err != nil {
			log.Error("gRPC server encountered an error", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("Shutdown signal received, shutting down scheduler gracefully...")

	// Stop components
	grpcServer.Stop()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	<-shutdownCtx.Done()
	log.Info("Scheduler stopped successfully.")
}

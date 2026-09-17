package main

import (
	"context"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/grpc/client"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/worker"
	pb "github.com/swagathprakash/distributed-job-scheduler/proto"
)

func main() {
	cfg := config.LoadWorkerConfig()

	log := logger.New(logger.Config{
		Level:  cfg.LogLevel,
		Format: cfg.LogFormat,
	})

	log.Info("Starting Worker service...", "worker_id", cfg.WorkerID, "capabilities", cfg.Capabilities, "concurrency", cfg.Concurrency)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 1. Connect to Scheduler gRPC service
	grpcClient, err := client.New(client.Config{
		Target: cfg.SchedulerTarget,
		Logger: log,
	})
	if err != nil {
		log.Error("Failed to initialize gRPC client", "error", err)
		os.Exit(1)
	}
	defer grpcClient.Close()

	// 2. Parse capabilities
	rawCaps := strings.Split(cfg.Capabilities, ",")
	var capabilities []string
	for _, c := range rawCaps {
		trimmed := strings.TrimSpace(c)
		if trimmed != "" {
			capabilities = append(capabilities, trimmed)
		}
	}

	hostname, _ := os.Hostname()
	if hostname == "" {
		hostname = cfg.WorkerID
	}

	// 3. Register worker with scheduler
	regCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	resp, err := grpcClient.RegisterWorker(regCtx, &pb.RegisterWorkerRequest{
		WorkerId:     cfg.WorkerID,
		Hostname:     hostname,
		Capabilities: capabilities,
		Concurrency:  int32(cfg.Concurrency),
		Version:      "v1.0.0",
		Metadata: map[string]string{
			"environment": "local",
		},
	})
	if err != nil {
		log.Error("Failed to register worker with scheduler", "error", err)
		os.Exit(1)
	}

	if !resp.GetSuccess() {
		log.Error("Scheduler rejected worker registration", "message", resp.GetMessage())
		os.Exit(1)
	}

	log.Info("Worker successfully registered with scheduler", "message", resp.GetMessage())

	// 4. Start Kafka consumption for worker capabilities
	consumerMgr := worker.NewConsumerManager(worker.ConsumerManagerConfig{
		WorkerID:              cfg.WorkerID,
		Brokers:               cfg.KafkaBrokers,
		ResultTopic:           cfg.JobResultTopic,
		Capabilities:          capabilities,
		Concurrency:           cfg.Concurrency,
		MockExecutionDuration: 1 * time.Second,
		Logger:                log,
	})

	go func() {
		if err := consumerMgr.Start(ctx); err != nil {
			log.Error("Worker consumer manager encountered an error", "error", err)
		}
	}()

	<-ctx.Done()
	log.Info("Shutdown signal received, shutting down worker gracefully...")

	if err := consumerMgr.Stop(5 * time.Second); err != nil {
		log.Warn("Error stopping consumer manager", "error", err)
	}

	log.Info("Worker stopped successfully.")
}


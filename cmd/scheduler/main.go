package main

import (
	"context"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/config"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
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

	// Ensure system topics exist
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

	<-ctx.Done()
	log.Info("Shutdown signal received, shutting down scheduler gracefully...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	<-shutdownCtx.Done()
	log.Info("Scheduler stopped successfully.")
}

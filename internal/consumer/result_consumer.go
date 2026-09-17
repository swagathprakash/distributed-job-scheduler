package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
)

// ResultConsumerConfig holds configuration for the job result consumer.
type ResultConsumerConfig struct {
	Brokers          string
	Topic            string
	GroupID          string
	SchedulerUseCase usecase.SchedulerUseCase
	Logger           logger.Logger
}

// ResultConsumer consumes job execution results from Kafka and passes them to the use case.
type ResultConsumer struct {
	consumer kafka.Consumer
	useCase  usecase.SchedulerUseCase
	logger   logger.Logger
}

// NewResultConsumer creates a new ResultConsumer instance.
func NewResultConsumer(cfg ResultConsumerConfig) *ResultConsumer {
	groupID := cfg.GroupID
	if groupID == "" {
		groupID = "scheduler-results"
	}

	topic := cfg.Topic
	if topic == "" {
		topic = "job-results"
	}

	c := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: cfg.Brokers,
		Topic:   topic,
		GroupID: groupID,
	})

	return &ResultConsumer{
		consumer: c,
		useCase:  cfg.SchedulerUseCase,
		logger:   cfg.Logger,
	}
}

// Start begins the consumption loop in a blocking manner until the context is canceled.
func (rc *ResultConsumer) Start(ctx context.Context) error {
	rc.logger.Info("Starting Scheduler job result consumer loop...")

	for {
		select {
		case <-ctx.Done():
			rc.logger.Info("Context canceled, exiting job result consumer loop")
			return nil
		default:
		}

		msg, err := rc.consumer.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return nil
			}
			rc.logger.Error("Failed to fetch message from result topic", "error", err)
			// Wait briefly before retrying to prevent tight loop on transient network errors
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}

		rc.logger.Debug("Received result message", "key", string(msg.Key), "offset", msg.Offset, "partition", msg.Partition)

		var result kafka.JobResultMessage
		if err := json.Unmarshal(msg.Value, &result); err != nil {
			rc.logger.Error("Malformed job result message received; committing offset to avoid stalling",
				"error", err,
				"payload", string(msg.Value),
				"offset", msg.Offset,
			)
			if commitErr := rc.consumer.CommitMessages(ctx, msg); commitErr != nil {
				rc.logger.Warn("Failed to commit offset for malformed message", "error", commitErr)
			}
			continue
		}

		if err := rc.useCase.ProcessJobResult(ctx, result); err != nil {
			rc.logger.Error("Failed to process job result", "job_id", result.JobID, "error", err)
		}

		if err := rc.consumer.CommitMessages(ctx, msg); err != nil {
			rc.logger.Warn("Failed to commit result message offset", "job_id", result.JobID, "error", err)
		}
	}
}

// Close closes the underlying Kafka consumer.
func (rc *ResultConsumer) Close() error {
	rc.logger.Info("Closing Scheduler job result consumer...")
	return rc.consumer.Close()
}

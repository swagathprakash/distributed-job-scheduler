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

// SubmissionConsumerConfig holds configuration for the job submission consumer.
type SubmissionConsumerConfig struct {
	Brokers          string
	Topic            string
	GroupID          string
	SchedulerUseCase usecase.SchedulerUseCase
	Logger           logger.Logger
}

// SubmissionConsumer consumes job submissions from Kafka and passes them to the use case.
type SubmissionConsumer struct {
	consumer kafka.Consumer
	useCase  usecase.SchedulerUseCase
	logger   logger.Logger
}

// NewSubmissionConsumer creates a new SubmissionConsumer instance.
func NewSubmissionConsumer(cfg SubmissionConsumerConfig) *SubmissionConsumer {
	groupID := cfg.GroupID
	if groupID == "" {
		groupID = "scheduler"
	}

	c := kafka.NewConsumer(kafka.ConsumerConfig{
		Brokers: cfg.Brokers,
		Topic:   cfg.Topic,
		GroupID: groupID,
	})

	return &SubmissionConsumer{
		consumer: c,
		useCase:  cfg.SchedulerUseCase,
		logger:   cfg.Logger,
	}
}

// Start begins the consumption loop in a blocking manner until the context is canceled.
func (sc *SubmissionConsumer) Start(ctx context.Context) error {
	sc.logger.Info("Starting Scheduler job submission consumer loop...")

	for {
		select {
		case <-ctx.Done():
			sc.logger.Info("Context canceled, exiting job submission consumer loop")
			return nil
		default:
		}

		msg, err := sc.consumer.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return nil
			}
			sc.logger.Error("Failed to fetch message from submission topic", "error", err)
			// Wait briefly before retrying to prevent tight loop on transient network errors
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}

		sc.logger.Debug("Received submission message", "key", string(msg.Key), "offset", msg.Offset, "partition", msg.Partition)

		var submission kafka.JobSubmissionMessage
		if err := json.Unmarshal(msg.Value, &submission); err != nil {
			sc.logger.Error("Malformed job submission message received; committing offset to avoid stalling",
				"error", err,
				"payload", string(msg.Value),
				"offset", msg.Offset,
			)
			// Commit malformed message so consumer isn't poisoned
			if commitErr := sc.consumer.CommitMessages(ctx, msg); commitErr != nil {
				sc.logger.Warn("Failed to commit offset for malformed message", "error", commitErr)
			}
			continue
		}

		// Process submission through scheduler usecase
		if err := sc.useCase.ProcessJobSubmission(ctx, submission); err != nil {
			sc.logger.Error("Failed to process job submission", "job_id", submission.JobID, "error", err)
			// Note: V1 commits even if rejected to keep progress.
		}

		if err := sc.consumer.CommitMessages(ctx, msg); err != nil {
			sc.logger.Warn("Failed to commit message offset", "job_id", submission.JobID, "error", err)
		}
	}
}

// Close closes the underlying Kafka consumer.
func (sc *SubmissionConsumer) Close() error {
	sc.logger.Info("Closing Scheduler job submission consumer...")
	return sc.consumer.Close()
}

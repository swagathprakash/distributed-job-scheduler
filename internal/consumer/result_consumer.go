package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
)

// ResultConsumerConfig holds configuration for the job result consumer.
type ResultConsumerConfig struct {
	Brokers          string
	Topic            string
	GroupID          string
	Consumer         kafka.Consumer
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

	c := cfg.Consumer
	if c == nil {
		c = kafka.NewConsumer(kafka.ConsumerConfig{
			Brokers: cfg.Brokers,
			Topic:   topic,
			GroupID: groupID,
		})
	}

	return &ResultConsumer{
		consumer: c,
		useCase:  cfg.SchedulerUseCase,
		logger:   cfg.Logger,
	}
}

// Start begins the consumption loop in a blocking manner until the context is canceled.
func (rc *ResultConsumer) Start(ctx context.Context) error {
	rc.logger.Info("Starting Scheduler job result consumer loop...")

	backoff := resilience.NewExponentialBackoff(resilience.RetryConfig{
		InitialInterval:     500 * time.Millisecond,
		MaxInterval:         30 * time.Second,
		Multiplier:          1.5,
		RandomizationFactor: 0.1,
	})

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
			delay := backoff.NextBackoff()
			rc.logger.Error("Failed to fetch message from Kafka; backing off",
				"error", err,
				"next_retry_backoff", delay.String(),
			)
			if sleepErr := backoff.Sleep(ctx, delay); sleepErr != nil {
				return nil
			}
			continue
		}

		// Reset backoff on successful fetch
		backoff.Reset()

		rc.logger.Debug("Received result message", "key", string(msg.Key), "offset", msg.Offset, "partition", msg.Partition)

		var result kafka.JobResultMessage
		if err := json.Unmarshal(msg.Value, &result); err != nil {
			rc.logger.Error("Malformed job result message received; committing offset to avoid stalling",
				"error", err,
				"payload", string(msg.Value),
				"offset", msg.Offset,
			)
			commitErr := resilience.Retry(ctx, resilience.RetryConfig{
				MaxAttempts:     3,
				InitialInterval: 100 * time.Millisecond,
			}, func(rCtx context.Context) error {
				return rc.consumer.CommitMessages(rCtx, msg)
			})
			if commitErr != nil {
				rc.logger.Warn("Failed to commit offset for malformed message", "error", commitErr)
			}
			continue
		}

		if err := rc.useCase.ProcessJobResult(ctx, result); err != nil {
			rc.logger.Error("Failed to process job result", "job_id", result.JobID, "error", err)
		}

		commitErr := resilience.Retry(ctx, resilience.RetryConfig{
			MaxAttempts:     3,
			InitialInterval: 100 * time.Millisecond,
		}, func(rCtx context.Context) error {
			return rc.consumer.CommitMessages(rCtx, msg)
		})
		if commitErr != nil {
			rc.logger.Warn("Failed to commit result message offset", "job_id", result.JobID, "error", commitErr)
		}
	}
}

// Close closes the underlying Kafka consumer.
func (rc *ResultConsumer) Close() error {
	rc.logger.Info("Closing Scheduler job result consumer...")
	return rc.consumer.Close()
}

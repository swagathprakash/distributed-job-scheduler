package consumer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	kafkaGo "github.com/segmentio/kafka-go"
	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
	"github.com/swagathprakash/distributed-job-scheduler/internal/usecase"
)

// DeadLetterMessage wraps an unprocessable message routed to DLQ with metadata.
type DeadLetterMessage struct {
	OriginalTopic     string    `json:"original_topic"`
	OriginalKey       string    `json:"original_key"`
	OriginalPayload   string    `json:"original_payload"`
	OriginalOffset    int64     `json:"original_offset"`
	OriginalPartition int       `json:"original_partition"`
	Reason            string    `json:"reason"`
	FailedAt          time.Time `json:"failed_at"`
}

// SubmissionConsumerConfig holds configuration for the job submission consumer.
type SubmissionConsumerConfig struct {
	Brokers          string
	Topic            string
	GroupID          string
	DLQTopic         string
	Producer         kafka.Producer
	Consumer         kafka.Consumer
	SchedulerUseCase usecase.SchedulerUseCase
	Logger           logger.Logger
}

// SubmissionConsumer consumes job submissions from Kafka and passes them to the use case.
type SubmissionConsumer struct {
	consumer kafka.Consumer
	producer kafka.Producer
	dlqTopic string
	useCase  usecase.SchedulerUseCase
	logger   logger.Logger
}

// NewSubmissionConsumer creates a new SubmissionConsumer instance.
func NewSubmissionConsumer(cfg SubmissionConsumerConfig) *SubmissionConsumer {
	groupID := cfg.GroupID
	if groupID == "" {
		groupID = "scheduler"
	}

	dlqTopic := cfg.DLQTopic
	if dlqTopic == "" && cfg.Topic != "" {
		dlqTopic = cfg.Topic + "-dlq"
	}

	c := cfg.Consumer
	if c == nil {
		c = kafka.NewConsumer(kafka.ConsumerConfig{
			Brokers: cfg.Brokers,
			Topic:   cfg.Topic,
			GroupID: groupID,
		})
	}

	return &SubmissionConsumer{
		consumer: c,
		producer: cfg.Producer,
		dlqTopic: dlqTopic,
		useCase:  cfg.SchedulerUseCase,
		logger:   cfg.Logger,
	}
}

// routeToDLQ publishes an invalid or unprocessable message to the DLQ topic.
func (sc *SubmissionConsumer) routeToDLQ(ctx context.Context, msg kafkaGo.Message, reason string) {
	if sc.producer == nil || sc.dlqTopic == "" {
		sc.logger.Warn("DLQ producer not configured; invalid message preserved in logs only",
			"topic", msg.Topic,
			"key", string(msg.Key),
			"offset", msg.Offset,
			"reason", reason,
		)
		return
	}

	dlqMsg := DeadLetterMessage{
		OriginalTopic:     msg.Topic,
		OriginalKey:       string(msg.Key),
		OriginalPayload:   string(msg.Value),
		OriginalOffset:    msg.Offset,
		OriginalPartition: msg.Partition,
		Reason:            reason,
		FailedAt:          time.Now().UTC(),
	}

	dlqBytes, err := json.Marshal(dlqMsg)
	if err != nil {
		sc.logger.Error("Failed to marshal DLQ message", "error", err)
		return
	}

	err = resilience.Retry(ctx, resilience.RetryConfig{
		MaxAttempts:     3,
		InitialInterval: 100 * time.Millisecond,
	}, func(rCtx context.Context) error {
		return sc.producer.PublishRaw(rCtx, sc.dlqTopic, string(msg.Key), dlqBytes)
	})
	if err != nil {
		sc.logger.Error("Failed to route invalid message to DLQ topic", "dlq_topic", sc.dlqTopic, "error", err)
	} else {
		sc.logger.Info("Routed invalid message to DLQ topic", "dlq_topic", sc.dlqTopic, "key", string(msg.Key), "offset", msg.Offset)
	}
}

// Start begins the consumption loop in a blocking manner until the context is canceled.
func (sc *SubmissionConsumer) Start(ctx context.Context) error {
	sc.logger.Info("Starting Scheduler job submission consumer loop...")

	backoff := resilience.NewExponentialBackoff(resilience.RetryConfig{
		InitialInterval:     500 * time.Millisecond,
		MaxInterval:         30 * time.Second,
		Multiplier:          1.5,
		RandomizationFactor: 0.1,
	})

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
			delay := backoff.NextBackoff()
			sc.logger.Error("Failed to fetch message from Kafka; backing off",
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

		sc.logger.Debug("Received submission message", "key", string(msg.Key), "offset", msg.Offset, "partition", msg.Partition)

		var submission kafka.JobSubmissionMessage
		if err := json.Unmarshal(msg.Value, &submission); err != nil {
			sc.logger.Error("Malformed job submission message received; routing to DLQ and committing offset",
				"error", err,
				"payload", string(msg.Value),
				"offset", msg.Offset,
			)
			sc.routeToDLQ(ctx, msg, fmt.Sprintf("malformed json: %v", err))

			// Commit malformed message so consumer isn't poisoned
			_ = resilience.Retry(ctx, resilience.RetryConfig{
				MaxAttempts:     3,
				InitialInterval: 100 * time.Millisecond,
			}, func(rCtx context.Context) error {
				return sc.consumer.CommitMessages(rCtx, msg)
			})
			continue
		}

		// Process submission through scheduler usecase
		err = sc.useCase.ProcessJobSubmission(ctx, submission)
		if err != nil {
			if errors.Is(err, usecase.ErrInvalidMessage) {
				sc.logger.Error("Invalid job submission message; routing to DLQ and committing offset",
					"job_id", submission.JobID,
					"error", err,
					"offset", msg.Offset,
				)
				sc.routeToDLQ(ctx, msg, err.Error())

				_ = resilience.Retry(ctx, resilience.RetryConfig{
					MaxAttempts:     3,
					InitialInterval: 100 * time.Millisecond,
				}, func(rCtx context.Context) error {
					return sc.consumer.CommitMessages(rCtx, msg)
				})
				continue
			}

			// Temporary DB/processing error: do NOT commit offset!
			// Retry with reasonable backoff until successful or context canceled.
			sc.logger.Error("Temporary processing error for job submission; retrying without committing offset",
				"job_id", submission.JobID,
				"error", err,
				"offset", msg.Offset,
			)

			retryBackoff := resilience.NewExponentialBackoff(resilience.RetryConfig{
				InitialInterval:     500 * time.Millisecond,
				MaxInterval:         10 * time.Second,
				Multiplier:          1.5,
				RandomizationFactor: 0.1,
			})

			for {
				delay := retryBackoff.NextBackoff()
				if sleepErr := retryBackoff.Sleep(ctx, delay); sleepErr != nil {
					return nil // context canceled, exit cleanly without committing offset
				}

				err = sc.useCase.ProcessJobSubmission(ctx, submission)
				if err == nil {
					sc.logger.Info("Successfully recovered and processed job submission on retry", "job_id", submission.JobID)
					break
				}

				if errors.Is(err, usecase.ErrInvalidMessage) {
					sc.logger.Error("Job submission failed permanently on retry; routing to DLQ",
						"job_id", submission.JobID,
						"error", err,
					)
					sc.routeToDLQ(ctx, msg, err.Error())
					break
				}

				sc.logger.Error("Retry failed for job submission; continuing backoff without committing offset",
					"job_id", submission.JobID,
					"error", err,
					"next_retry_backoff", delay.String(),
				)
			}
		}

		// Commit Kafka offset ONLY after successful processing (or terminal DLQ routing)
		commitErr := resilience.Retry(ctx, resilience.RetryConfig{
			MaxAttempts:     3,
			InitialInterval: 100 * time.Millisecond,
		}, func(rCtx context.Context) error {
			return sc.consumer.CommitMessages(rCtx, msg)
		})
		if commitErr != nil {
			sc.logger.Warn("Failed to commit message offset", "job_id", submission.JobID, "error", commitErr)
		}
	}
}

// Close closes the underlying Kafka consumer.
func (sc *SubmissionConsumer) Close() error {
	sc.logger.Info("Closing Scheduler job submission consumer...")
	return sc.consumer.Close()
}

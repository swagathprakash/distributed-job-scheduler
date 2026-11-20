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

// ResultConsumerConfig holds configuration for the job result consumer.
type ResultConsumerConfig struct {
	Brokers          string
	Topic            string
	GroupID          string
	DLQTopic         string
	Producer         kafka.Producer
	Consumer         kafka.Consumer
	SchedulerUseCase usecase.SchedulerUseCase
	Logger           logger.Logger
}

// ResultConsumer consumes job execution results from Kafka and passes them to the use case.
type ResultConsumer struct {
	consumer kafka.Consumer
	producer kafka.Producer
	dlqTopic string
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

	dlqTopic := cfg.DLQTopic
	if dlqTopic == "" && topic != "" {
		dlqTopic = topic + "-dlq"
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
		producer: cfg.Producer,
		dlqTopic: dlqTopic,
		useCase:  cfg.SchedulerUseCase,
		logger:   cfg.Logger,
	}
}

// routeToDLQ publishes an invalid or unprocessable message to the DLQ topic.
func (rc *ResultConsumer) routeToDLQ(ctx context.Context, msg kafkaGo.Message, reason string) {
	if rc.producer == nil || rc.dlqTopic == "" {
		rc.logger.Warn("DLQ producer not configured; invalid result message preserved in logs only",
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
		rc.logger.Error("Failed to marshal DLQ message for result", "error", err)
		return
	}

	err = resilience.Retry(ctx, resilience.RetryConfig{
		MaxAttempts:     3,
		InitialInterval: 100 * time.Millisecond,
	}, func(rCtx context.Context) error {
		return rc.producer.PublishRaw(rCtx, rc.dlqTopic, string(msg.Key), dlqBytes)
	})
	if err != nil {
		rc.logger.Error("Failed to route invalid result message to DLQ topic", "dlq_topic", rc.dlqTopic, "error", err)
	} else {
		rc.logger.Info("Routed invalid result message to DLQ topic", "dlq_topic", rc.dlqTopic, "key", string(msg.Key), "offset", msg.Offset)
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
			rc.logger.Error("Malformed job result message received; routing to DLQ and committing offset",
				"error", err,
				"payload", string(msg.Value),
				"offset", msg.Offset,
			)
			rc.routeToDLQ(ctx, msg, fmt.Sprintf("malformed json: %v", err))

			_ = resilience.Retry(ctx, resilience.RetryConfig{
				MaxAttempts:     3,
				InitialInterval: 100 * time.Millisecond,
			}, func(rCtx context.Context) error {
				return rc.consumer.CommitMessages(rCtx, msg)
			})
			continue
		}

		err = rc.useCase.ProcessJobResult(ctx, result)
		if err != nil {
			if errors.Is(err, usecase.ErrInvalidMessage) {
				rc.logger.Error("Invalid job result message; routing to DLQ and committing offset",
					"job_id", result.JobID,
					"error", err,
					"offset", msg.Offset,
				)
				rc.routeToDLQ(ctx, msg, err.Error())

				_ = resilience.Retry(ctx, resilience.RetryConfig{
					MaxAttempts:     3,
					InitialInterval: 100 * time.Millisecond,
				}, func(rCtx context.Context) error {
					return rc.consumer.CommitMessages(rCtx, msg)
				})
				continue
			}

			// Temporary DB/processing error: do NOT commit offset!
			// Retry with reasonable backoff until successful or context canceled.
			rc.logger.Error("Temporary processing error for job result; retrying without committing offset",
				"job_id", result.JobID,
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

				err = rc.useCase.ProcessJobResult(ctx, result)
				if err == nil {
					rc.logger.Info("Successfully recovered and processed job result on retry", "job_id", result.JobID)
					break
				}

				if errors.Is(err, usecase.ErrInvalidMessage) {
					rc.logger.Error("Job result failed permanently on retry; routing to DLQ",
						"job_id", result.JobID,
						"error", err,
					)
					rc.routeToDLQ(ctx, msg, err.Error())
					break
				}

				rc.logger.Error("Retry failed for job result; continuing backoff without committing offset",
					"job_id", result.JobID,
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

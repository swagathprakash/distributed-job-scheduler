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
func (rc *ResultConsumer) routeToDLQ(ctx context.Context, msg kafkaGo.Message, reason string) error {
	if rc.producer == nil || rc.dlqTopic == "" {
		rc.logger.Warn("DLQ producer not configured; invalid result message preserved in logs only",
			"topic", msg.Topic,
			"key", string(msg.Key),
			"offset", msg.Offset,
			"reason", reason,
		)
		return fmt.Errorf("dlq not configured for topic %s", msg.Topic)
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
		return err
	}

	err = resilience.Retry(ctx, resilience.RetryConfig{
		MaxAttempts:     5,
		InitialInterval: 200 * time.Millisecond,
		MaxInterval:     2 * time.Second,
		Multiplier:      2.0,
	}, func(rCtx context.Context) error {
		return rc.producer.PublishRaw(rCtx, rc.dlqTopic, string(msg.Key), dlqBytes)
	})
	if err != nil {
		rc.logger.Error("Failed to route invalid result message to DLQ topic", "dlq_topic", rc.dlqTopic, "error", err)
		return err
	}
	rc.logger.Info("Routed invalid result message to DLQ topic", "dlq_topic", rc.dlqTopic, "key", string(msg.Key), "offset", msg.Offset)
	return nil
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
			rc.logger.Error("Failed to fetch result message from Kafka; backing off",
				"error", err,
				"next_retry_backoff", delay.String(),
			)
			if sleepErr := backoff.Sleep(ctx, delay); sleepErr != nil {
				return nil
			}
			// fatal after sustained fetch failures
			if backoff.CurrentInterval() >= 30*time.Second {
				return fmt.Errorf("result consumer sustained fetch failures: %w", err)
			}
			continue
		}

		// Reset backoff on successful fetch
		backoff.Reset()

		rc.logger.Debug("Received result message", "key", string(msg.Key), "offset", msg.Offset, "partition", msg.Partition)

		var result kafka.JobResultMessage
		if err := json.Unmarshal(msg.Value, &result); err != nil {
			rc.logger.Error("Malformed job result message received; routing to DLQ",
				"error", err,
				"payload", string(msg.Value),
				"offset", msg.Offset,
			)
			if dlqErr := rc.routeToDLQ(ctx, msg, fmt.Sprintf("malformed json: %v", err)); dlqErr != nil {
				if sleepErr := backoff.Sleep(ctx, backoff.NextBackoff()); sleepErr != nil {
					return nil
				}
				continue
			}
			if commitErr := rc.consumer.CommitMessages(ctx, msg); commitErr != nil {
				rc.logger.Warn("Failed to commit offset for DLQ-routed malformed result", "offset", msg.Offset, "error", commitErr)
				continue
			}
			backoff.Reset()
			continue
		}

		if err := rc.processWithRetry(ctx, msg, result); err != nil {
			if sleepErr := backoff.Sleep(ctx, backoff.NextBackoff()); sleepErr != nil {
				return nil
			}
			continue
		}

		if commitErr := rc.consumer.CommitMessages(ctx, msg); commitErr != nil {
			rc.logger.Warn("Failed to commit result message offset; retrying message", "job_id", result.JobID, "error", commitErr)
			if sleepErr := backoff.Sleep(ctx, backoff.NextBackoff()); sleepErr != nil {
				return nil
			}
			continue
		}
		backoff.Reset()
	}
}

func (rc *ResultConsumer) processWithRetry(ctx context.Context, msg kafkaGo.Message, result kafka.JobResultMessage) error {
	retryBackoff := resilience.NewExponentialBackoff(resilience.RetryConfig{
		InitialInterval:     500 * time.Millisecond,
		MaxInterval:         10 * time.Second,
		Multiplier:          1.5,
		RandomizationFactor: 0.1,
	})

	for attempt := 1; attempt <= maxProcessingAttempts; attempt++ {
		err := rc.useCase.ProcessJobResult(ctx, result)
		if err == nil {
			return nil
		}

		if errors.Is(err, usecase.ErrInvalidMessage) {
			return rc.routeToDLQ(ctx, msg, err.Error())
		}

		rc.logger.Error("Temporary processing error for job result",
			"job_id", result.JobID,
			"attempt", attempt,
			"max_attempts", maxProcessingAttempts,
			"error", err,
			"offset", msg.Offset,
		)

		if attempt == maxProcessingAttempts {
			reason := fmt.Sprintf("processing failed after %d attempts: %v", maxProcessingAttempts, err)
			if dlqErr := rc.routeToDLQ(ctx, msg, reason); dlqErr != nil {
				return dlqErr
			}
			return nil
		}

		if sleepErr := retryBackoff.Sleep(ctx, retryBackoff.NextBackoff()); sleepErr != nil {
			return sleepErr
		}
	}
	return nil
}

// Close closes the underlying Kafka consumer.
func (rc *ResultConsumer) Close() error {
	rc.logger.Info("Closing Scheduler job result consumer...")
	return rc.consumer.Close()
}

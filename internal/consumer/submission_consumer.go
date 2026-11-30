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

const (
	defaultProcessingMaxAttempts     = 5
	defaultProcessingInitialInterval = 500 * time.Millisecond
	defaultProcessingMaxInterval     = 10 * time.Second
	defaultDLQPublishMaxAttempts     = 5
	defaultDLQPublishInitialInterval = 200 * time.Millisecond
	defaultDLQPublishMaxInterval     = 2 * time.Second
)

// SubmissionConsumerConfig holds configuration for the job submission consumer.
type SubmissionConsumerConfig struct {
	Brokers                   string
	Topic                     string
	GroupID                   string
	DLQTopic                  string
	Producer                  kafka.Producer
	Consumer                  kafka.Consumer
	SchedulerUseCase          usecase.SchedulerUseCase
	Logger                    logger.Logger
	OnFatal                   func(error)
	ProcessingMaxAttempts     int
	ProcessingInitialInterval time.Duration
	ProcessingMaxInterval     time.Duration
	DLQPublishMaxAttempts     int
	DLQPublishInitialInterval time.Duration
	DLQPublishMaxInterval     time.Duration
}

// SubmissionConsumer consumes job submissions from Kafka and passes them to the use case.
type SubmissionConsumer struct {
	consumer                  kafka.Consumer
	producer                  kafka.Producer
	dlqTopic                  string
	useCase                   usecase.SchedulerUseCase
	logger                    logger.Logger
	onFatal                   func(error)
	processingMaxAttempts     int
	processingInitialInterval time.Duration
	processingMaxInterval     time.Duration
	dlqPublishMaxAttempts     int
	dlqPublishInitialInterval time.Duration
	dlqPublishMaxInterval     time.Duration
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

	maxAttempts := cfg.ProcessingMaxAttempts
	if maxAttempts <= 0 {
		maxAttempts = defaultProcessingMaxAttempts
	}
	procInit := cfg.ProcessingInitialInterval
	if procInit <= 0 {
		procInit = defaultProcessingInitialInterval
	}
	procMax := cfg.ProcessingMaxInterval
	if procMax <= 0 {
		procMax = defaultProcessingMaxInterval
	}
	dlqAttempts := cfg.DLQPublishMaxAttempts
	if dlqAttempts <= 0 {
		dlqAttempts = defaultDLQPublishMaxAttempts
	}
	dlqInit := cfg.DLQPublishInitialInterval
	if dlqInit <= 0 {
		dlqInit = defaultDLQPublishInitialInterval
	}
	dlqMax := cfg.DLQPublishMaxInterval
	if dlqMax <= 0 {
		dlqMax = defaultDLQPublishMaxInterval
	}
	return &SubmissionConsumer{
		consumer:                  c,
		producer:                  cfg.Producer,
		dlqTopic:                  dlqTopic,
		useCase:                   cfg.SchedulerUseCase,
		logger:                    cfg.Logger,
		onFatal:                   cfg.OnFatal,
		processingMaxAttempts:     maxAttempts,
		processingInitialInterval: procInit,
		processingMaxInterval:     procMax,
		dlqPublishMaxAttempts:     dlqAttempts,
		dlqPublishInitialInterval: dlqInit,
		dlqPublishMaxInterval:     dlqMax,
	}
}

// routeToDLQ publishes an invalid or unprocessable message to the DLQ topic.
func (sc *SubmissionConsumer) routeToDLQ(ctx context.Context, msg kafkaGo.Message, reason string) error {
	if sc.producer == nil || sc.dlqTopic == "" {
		sc.logger.Warn("DLQ producer not configured; invalid message preserved in logs only",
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
		sc.logger.Error("Failed to marshal DLQ message", "error", err)
		return err
	}

	err = resilience.Retry(ctx, resilience.RetryConfig{
		MaxAttempts:     sc.dlqPublishMaxAttempts,
		InitialInterval: sc.dlqPublishInitialInterval,
		MaxInterval:     sc.dlqPublishMaxInterval,
		Multiplier:      2.0,
	}, func(rCtx context.Context) error {
		return sc.producer.PublishRaw(rCtx, sc.dlqTopic, string(msg.Key), dlqBytes)
	})
	if err != nil {
		sc.logger.Error("Failed to route invalid message to DLQ topic", "dlq_topic", sc.dlqTopic, "error", err)
		return err
	}
	sc.logger.Info("Routed invalid message to DLQ topic", "dlq_topic", sc.dlqTopic, "key", string(msg.Key), "offset", msg.Offset)
	return nil
}

// Start begins the consumption loop in a blocking manner until the context is canceled.
func (sc *SubmissionConsumer) Start(ctx context.Context) error {
	sc.logger.Info("Starting Scheduler job submission consumer loop...")

	backoff := resilience.NewExponentialBackoff(resilience.FetchBackoffConfig())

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
			sc.logger.Error("Malformed job submission message received; routing to DLQ",
				"error", err,
				"payload", string(msg.Value),
				"offset", msg.Offset,
			)
			if dlqErr := sc.routeToDLQ(ctx, msg, fmt.Sprintf("malformed json: %v", err)); dlqErr != nil {
				if sleepErr := backoff.Sleep(ctx, backoff.NextBackoff()); sleepErr != nil {
					return nil
				}
				continue
			}
			if commitErr := sc.consumer.CommitMessages(ctx, msg); commitErr != nil {
				sc.logger.Error("Failed to commit offset for DLQ-routed malformed message", "offset", msg.Offset, "error", commitErr)
				continue
			}
			backoff.Reset()
			continue
		}

		if err := sc.processWithRetry(ctx, msg, submission); err != nil {
			if sleepErr := backoff.Sleep(ctx, backoff.NextBackoff()); sleepErr != nil {
				return nil
			}
			continue
		}

		if commitErr := sc.consumer.CommitMessages(ctx, msg); commitErr != nil {
			sc.logger.Warn("Failed to commit message offset; retrying message", "job_id", submission.JobID, "error", commitErr)
			if sleepErr := backoff.Sleep(ctx, backoff.NextBackoff()); sleepErr != nil {
				return nil
			}
			continue
		}
		backoff.Reset()
	}
}

func (sc *SubmissionConsumer) processWithRetry(ctx context.Context, msg kafkaGo.Message, submission kafka.JobSubmissionMessage) error {
	retryBackoff := resilience.NewExponentialBackoff(resilience.ProcessingBackoffConfig(sc.processingInitialInterval, sc.processingMaxInterval))

	for attempt := 1; attempt <= sc.processingMaxAttempts; attempt++ {
		err := sc.useCase.ProcessJobSubmission(ctx, submission)
		if err == nil {
			return nil
		}

		if errors.Is(err, usecase.ErrInvalidMessage) {
			return sc.routeToDLQ(ctx, msg, err.Error())
		}

		sc.logger.Error("Temporary processing error for job submission",
			"job_id", submission.JobID,
			"attempt", attempt,
			"max_attempts", sc.processingMaxAttempts,
			"error", err,
			"offset", msg.Offset,
		)

		if attempt == sc.processingMaxAttempts {
			reason := fmt.Sprintf("processing failed after %d attempts: %v", sc.processingMaxAttempts, err)
			if dlqErr := sc.routeToDLQ(ctx, msg, reason); dlqErr != nil {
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
func (sc *SubmissionConsumer) Close() error {
	sc.logger.Info("Closing Scheduler job submission consumer...")
	return sc.consumer.Close()
}

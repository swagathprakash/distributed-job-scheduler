package worker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
	schedulerKafka "github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
)

// ConsumerManagerConfig holds dependencies and configuration for capability consumers.
type ConsumerManagerConfig struct {
	WorkerID              string
	Brokers               string
	ResultTopic           string
	Capabilities          []string
	Concurrency           int
	MockExecutionDuration time.Duration
	Producer              schedulerKafka.Producer
	Logger                logger.Logger
}

type capabilityConsumer struct {
	capability string
	topic      string
	groupID    string
	consumer   schedulerKafka.Consumer
}

// ConsumerManager manages Kafka consumption for all worker capabilities.
type ConsumerManager struct {
	workerID              string
	brokers               string
	resultTopic           string
	capabilities          []string
	concurrency           int
	mockExecutionDuration time.Duration
	logger                logger.Logger
	consumers             []*capabilityConsumer
	producer              schedulerKafka.Producer
	sem                   chan struct{}
	inFlightWg            sync.WaitGroup
	activeJobsMu          sync.RWMutex
	activeJobs            map[string]struct{}
}

// NewConsumerManager creates a new ConsumerManager.
func NewConsumerManager(cfg ConsumerManagerConfig) *ConsumerManager {
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		concurrency = 1
	}

	mockDuration := cfg.MockExecutionDuration
	if mockDuration <= 0 {
		mockDuration = 1 * time.Second
	}

	resultTopic := cfg.ResultTopic
	if resultTopic == "" {
		resultTopic = "job-results"
	}

	producer := cfg.Producer
	if producer == nil && cfg.Brokers != "" {
		producer = schedulerKafka.NewProducer(cfg.Brokers)
	}

	var consumers []*capabilityConsumer
	for _, cap := range cfg.Capabilities {
		topic := schedulerKafka.CapabilityTopic(cap)
		groupID := schedulerKafka.WorkerConsumerGroup(cap)

		c := schedulerKafka.NewConsumer(schedulerKafka.ConsumerConfig{
			Brokers: cfg.Brokers,
			Topic:   topic,
			GroupID: groupID,
		})

		consumers = append(consumers, &capabilityConsumer{
			capability: cap,
			topic:      topic,
			groupID:    groupID,
			consumer:   c,
		})
	}

	return &ConsumerManager{
		workerID:              cfg.WorkerID,
		brokers:               cfg.Brokers,
		resultTopic:           resultTopic,
		capabilities:          cfg.Capabilities,
		concurrency:           concurrency,
		mockExecutionDuration: mockDuration,
		logger:                cfg.Logger,
		consumers:             consumers,
		producer:              producer,
		sem:                   make(chan struct{}, concurrency),
		activeJobs:            make(map[string]struct{}),
	}
}

// Start launches consumption loops for all worker capabilities. Blocks until ctx is canceled.
func (m *ConsumerManager) Start(ctx context.Context) error {
	m.logger.Info("Starting worker capability consumer loops",
		"worker_id", m.workerID,
		"capabilities", m.capabilities,
		"concurrency", m.concurrency,
	)

	var wg sync.WaitGroup

	for _, cc := range m.consumers {
		wg.Add(1)
		go func(c *capabilityConsumer) {
			defer wg.Done()
			m.runConsumer(ctx, c)
		}(cc)
	}

	wg.Wait()
	m.logger.Info("All capability consumer loops stopped")
	return nil
}

func (m *ConsumerManager) runConsumer(ctx context.Context, c *capabilityConsumer) {
	m.logger.Info("Listening for assignments",
		"worker_id", m.workerID,
		"capability", c.capability,
		"topic", c.topic,
		"group", c.groupID,
	)

	backoff := resilience.NewExponentialBackoff(resilience.RetryConfig{
		InitialInterval:     500 * time.Millisecond,
		MaxInterval:         30 * time.Second,
		Multiplier:          1.5,
		RandomizationFactor: 0.1,
	})

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		msg, err := c.consumer.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) || errors.Is(err, io.EOF) {
				return
			}
			delay := backoff.NextBackoff()
			m.logger.Error("Failed to fetch message from Kafka; backing off",
				"capability", c.capability,
				"topic", c.topic,
				"error", err,
				"next_retry_backoff", delay.String(),
			)
			if sleepErr := backoff.Sleep(ctx, delay); sleepErr != nil {
				return
			}
			continue
		}

		// Reset backoff on successful message fetch
		backoff.Reset()

		var assignment schedulerKafka.JobAssignmentMessage
		if err := json.Unmarshal(msg.Value, &assignment); err != nil {
			m.logger.Error("Malformed job assignment received",
				"capability", c.capability,
				"error", err,
				"payload", string(msg.Value),
			)
			// Commit malformed message to avoid poisoning the partition
			commitErr := resilience.Retry(ctx, resilience.RetryConfig{
				MaxAttempts:     3,
				InitialInterval: 100 * time.Millisecond,
			}, func(rCtx context.Context) error {
				return c.consumer.CommitMessages(rCtx, msg)
			})
			if commitErr != nil {
				m.logger.Warn("Failed to commit offset for malformed assignment", "error", commitErr)
			}
			continue
		}

		if err := assignment.Validate(); err != nil {
			m.logger.Error("Invalid job assignment received", "error", err, "job_id", assignment.JobID)
			commitErr := resilience.Retry(ctx, resilience.RetryConfig{
				MaxAttempts:     3,
				InitialInterval: 100 * time.Millisecond,
			}, func(rCtx context.Context) error {
				return c.consumer.CommitMessages(rCtx, msg)
			})
			if commitErr != nil {
				m.logger.Warn("Failed to commit offset for invalid assignment", "error", commitErr)
			}
			continue
		}

		// Acquire concurrency semaphore
		select {
		case <-ctx.Done():
			return
		case m.sem <- struct{}{}:
		}

		m.inFlightWg.Add(1)
		go func(targetConsumer schedulerKafka.Consumer, targetMsg kafka.Message, job schedulerKafka.JobAssignmentMessage) {
			defer func() {
				<-m.sem
				m.inFlightWg.Done()
			}()

			m.executeMockJob(ctx, targetConsumer, targetMsg, job)
		}(c.consumer, msg, assignment)
	}
}

// executeMockJob executes a mock job, publishes the outcome to job-results, and commits the offset.
func (m *ConsumerManager) executeMockJob(ctx context.Context, consumer schedulerKafka.Consumer, msg kafka.Message, job schedulerKafka.JobAssignmentMessage) {
	m.addActiveJob(job.JobID)
	defer m.removeActiveJob(job.JobID)

	startTime := time.Now().UTC()
	m.logger.Info("Started executing job",
		"job_id", job.JobID,
		"job_type", job.JobType,
		"attempt", job.Attempt,
		"worker_id", m.workerID,
		"started_at", startTime,
	)

	// Check if payload requests simulated failure
	var payloadMap map[string]any
	simulateFailure := false
	var failureReason string
	if len(job.Payload) > 0 {
		if err := json.Unmarshal(job.Payload, &payloadMap); err == nil {
			if val, ok := payloadMap["simulate_failure"].(bool); ok && val {
				simulateFailure = true
			}
			if val, ok := payloadMap["fail"].(bool); ok && val {
				simulateFailure = true
			}
			if val, ok := payloadMap["fail_until_attempt"].(float64); ok {
				if float64(job.Attempt) <= val {
					simulateFailure = true
					failureReason = fmt.Sprintf("mock execution simulated failure for attempt %d (fail_until_attempt %d)", job.Attempt, int(val))
				}
			}
			if reason, ok := payloadMap["error_message"].(string); ok && failureReason == "" {
				failureReason = reason
			}
		}
	}
	if simulateFailure && failureReason == "" {
		failureReason = "mock execution simulated failure"
	}

	// Simulate work
	select {
	case <-ctx.Done():
		m.logger.Warn("Job execution interrupted by shutdown", "job_id", job.JobID)
		return
	case <-time.After(m.mockExecutionDuration):
	}

	completedTime := time.Now().UTC()
	duration := completedTime.Sub(startTime)

	status := "SUCCEEDED"
	var result json.RawMessage
	var errorPtr *string

	if simulateFailure {
		status = "FAILED"
		errorPtr = &failureReason
		m.logger.Warn("Mock job execution failed",
			"job_id", job.JobID,
			"job_type", job.JobType,
			"attempt", job.Attempt,
			"worker_id", m.workerID,
			"error", failureReason,
			"duration", duration.String(),
		)
	} else {
		status = "SUCCEEDED"
		result = json.RawMessage(fmt.Sprintf(`{"status":"completed","output":"processed job %s"}`, job.JobID))
		m.logger.Info("Finished executing job successfully",
			"job_id", job.JobID,
			"job_type", job.JobType,
			"attempt", job.Attempt,
			"worker_id", m.workerID,
			"duration", duration.String(),
		)
	}

	// Publish job result to Kafka
	resultMsg := schedulerKafka.JobResultMessage{
		JobID:       job.JobID,
		JobType:     job.JobType,
		WorkerID:    m.workerID,
		Attempt:     job.Attempt,
		Status:      status,
		Result:      result,
		Error:       errorPtr,
		StartedAt:   startTime,
		CompletedAt: completedTime,
	}

	if m.producer != nil {
		publishCtx, cancelPublish := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelPublish()

		if err := m.producer.Publish(publishCtx, m.resultTopic, job.JobID, resultMsg); err != nil {
			if errors.Is(err, resilience.ErrCircuitOpen) {
				m.logger.Warn("Circuit breaker is OPEN; failed to publish job result to Kafka",
					"job_id", job.JobID,
					"topic", m.resultTopic,
					"error", err,
				)
			} else {
				m.logger.Error("Failed to publish job result to Kafka",
					"job_id", job.JobID,
					"topic", m.resultTopic,
					"error", err,
				)
			}
		} else {
			m.logger.Info("Successfully published job result to Kafka",
				"job_id", job.JobID,
				"topic", m.resultTopic,
				"status", status,
				"attempt", job.Attempt,
				"worker_id", m.workerID,
			)
		}
	} else {
		m.logger.Warn("Kafka producer is not configured on worker; skipping result publication", "job_id", job.JobID)
	}

	// Commit message offset with retry
	commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	commitErr := resilience.Retry(commitCtx, resilience.RetryConfig{
		MaxAttempts:     3,
		InitialInterval: 100 * time.Millisecond,
	}, func(rCtx context.Context) error {
		return consumer.CommitMessages(rCtx, msg)
	})
	if commitErr != nil {
		m.logger.Error("Failed to commit message after job execution", "job_id", job.JobID, "error", commitErr)
	}
}

// Stop cleanly stops consumers, producer, and waits for in-flight jobs to finish with a timeout.
func (m *ConsumerManager) Stop(timeout time.Duration) error {
	m.logger.Info("Shutting down worker capability consumers...")

	// Close all consumers so FetchMessage unblocks
	var closeErrors []error
	for _, cc := range m.consumers {
		if err := cc.consumer.Close(); err != nil {
			closeErrors = append(closeErrors, err)
		}
	}

	// Wait for in-flight jobs to complete
	done := make(chan struct{})
	go func() {
		m.inFlightWg.Wait()
		close(done)
	}()

	select {
	case <-done:
		m.logger.Info("All in-flight jobs completed successfully")
	case <-time.After(timeout):
		m.logger.Warn("Timed out waiting for in-flight jobs to complete during shutdown")
	}

	if m.producer != nil {
		if err := m.producer.Close(); err != nil {
			closeErrors = append(closeErrors, err)
		}
	}

	if len(closeErrors) > 0 {
		return fmt.Errorf("errors closing worker resources: %v", closeErrors)
	}
	return nil
}

func (m *ConsumerManager) addActiveJob(jobID string) {
	m.activeJobsMu.Lock()
	defer m.activeJobsMu.Unlock()
	m.activeJobs[jobID] = struct{}{}
}

func (m *ConsumerManager) removeActiveJob(jobID string) {
	m.activeJobsMu.Lock()
	defer m.activeJobsMu.Unlock()
	delete(m.activeJobs, jobID)
}

// GetStats returns the currently active job IDs, max concurrency, and current active concurrency count.
func (m *ConsumerManager) GetStats() (activeJobIDs []string, maxConcurrency int, currentConcurrency int) {
	m.activeJobsMu.RLock()
	defer m.activeJobsMu.RUnlock()

	jobIDs := make([]string, 0, len(m.activeJobs))
	for id := range m.activeJobs {
		jobIDs = append(jobIDs, id)
	}
	return jobIDs, m.concurrency, len(jobIDs)
}

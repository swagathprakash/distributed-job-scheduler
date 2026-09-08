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
)

// ConsumerManagerConfig holds dependencies and configuration for capability consumers.
type ConsumerManagerConfig struct {
	WorkerID              string
	Brokers               string
	Capabilities          []string
	Concurrency           int
	MockExecutionDuration time.Duration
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
	capabilities          []string
	concurrency           int
	mockExecutionDuration time.Duration
	logger                logger.Logger
	consumers             []*capabilityConsumer
	sem                   chan struct{}
	inFlightWg            sync.WaitGroup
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
		capabilities:          cfg.Capabilities,
		concurrency:           concurrency,
		mockExecutionDuration: mockDuration,
		logger:                cfg.Logger,
		consumers:             consumers,
		sem:                   make(chan struct{}, concurrency),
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
			m.logger.Error("Error fetching message from capability topic",
				"capability", c.capability,
				"topic", c.topic,
				"error", err,
			)
			select {
			case <-ctx.Done():
				return
			case <-time.After(500 * time.Millisecond):
				continue
			}
		}

		var assignment schedulerKafka.JobAssignmentMessage
		if err := json.Unmarshal(msg.Value, &assignment); err != nil {
			m.logger.Error("Malformed job assignment received",
				"capability", c.capability,
				"error", err,
				"payload", string(msg.Value),
			)
			// Commit malformed message to avoid poisoning the partition
			if commitErr := c.consumer.CommitMessages(ctx, msg); commitErr != nil {
				m.logger.Warn("Failed to commit offset for malformed assignment", "error", commitErr)
			}
			continue
		}

		if err := assignment.Validate(); err != nil {
			m.logger.Error("Invalid job assignment received", "error", err, "job_id", assignment.JobID)
			if commitErr := c.consumer.CommitMessages(ctx, msg); commitErr != nil {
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

// executeMockJob executes a mock job and commits the offset upon completion.
func (m *ConsumerManager) executeMockJob(ctx context.Context, consumer schedulerKafka.Consumer, msg kafka.Message, job schedulerKafka.JobAssignmentMessage) {
	startTime := time.Now().UTC()
	m.logger.Info("Started executing job",
		"job_id", job.JobID,
		"job_type", job.JobType,
		"attempt", job.Attempt,
		"worker_id", m.workerID,
		"started_at", startTime,
	)

	// Simulate work
	select {
	case <-ctx.Done():
		m.logger.Warn("Job execution interrupted by shutdown", "job_id", job.JobID)
		return
	case <-time.After(m.mockExecutionDuration):
	}

	completedTime := time.Now().UTC()
	duration := completedTime.Sub(startTime)

	m.logger.Info("Finished executing job successfully",
		"job_id", job.JobID,
		"job_type", job.JobType,
		"attempt", job.Attempt,
		"worker_id", m.workerID,
		"duration", duration.String(),
	)

	// Commit message offset
	commitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := consumer.CommitMessages(commitCtx, msg); err != nil {
		m.logger.Error("Failed to commit message after job execution", "job_id", job.JobID, "error", err)
	}
}

// Stop cleanly stops consumers and waits for in-flight jobs to finish with a timeout.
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

	if len(closeErrors) > 0 {
		return fmt.Errorf("errors closing consumers: %v", closeErrors)
	}
	return nil
}

package outbox

import (
	"context"
	"errors"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/kafka"
	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/models"
	"github.com/swagathprakash/distributed-job-scheduler/internal/repository"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
)

// Publisher polls the outbox table and publishes pending events to Kafka.
// It is the only component that calls kafka.Producer.PublishRaw() for assignments.
// It runs as a background goroutine in the scheduler process.
type Publisher struct {
	outboxRepo   repository.OutboxRepository
	producer     kafka.Producer
	logger       logger.Logger
	pollInterval time.Duration
	batchSize    int
}

// PublisherConfig holds dependencies for the OutboxPublisher.
type PublisherConfig struct {
	OutboxRepo   repository.OutboxRepository
	Producer     kafka.Producer
	Logger       logger.Logger
	PollInterval time.Duration // How often to poll. Default: 2 seconds.
	BatchSize    int           // How many rows to process per poll. Default: 50.
}

// NewPublisher creates a new OutboxPublisher.
func NewPublisher(cfg PublisherConfig) *Publisher {
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = 10 * time.Second
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 50
	}
	return &Publisher{
		outboxRepo:   cfg.OutboxRepo,
		producer:     cfg.Producer,
		logger:       cfg.Logger,
		pollInterval: pollInterval,
		batchSize:    batchSize,
	}
}

// Start runs the outbox polling loop until the context is cancelled.
// Call this in a goroutine: go publisher.Start(ctx)
func (p *Publisher) Start(ctx context.Context) {
	p.logger.Info("Outbox publisher started",
		"poll_interval", p.pollInterval,
		"batch_size", p.batchSize,
	)

	ticker := time.NewTicker(p.pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			p.logger.Info("Outbox publisher stopped")
			return
		case <-ticker.C:
			p.publishPendingBatch(ctx)
		}
	}
}

// publishPendingBatch fetches a batch of PENDING outbox events and publishes each to Kafka.
func (p *Publisher) publishPendingBatch(ctx context.Context) {
	// If the producer's circuit breaker is currently open, skip DB poll to avoid thrashing
	if p.producer != nil && p.producer.CircuitBreaker() != nil && p.producer.CircuitBreaker().State() == resilience.StateOpen {
		p.logger.Warn("Outbox publisher circuit breaker is OPEN; skipping poll cycle until cooldown expires")
		return
	}

	fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var events []models.OutboxEvent
	err := resilience.Retry(fetchCtx, resilience.RetryConfig{
		MaxAttempts:     3,
		InitialInterval: 100 * time.Millisecond,
		MaxInterval:     1 * time.Second,
	}, func(rCtx context.Context) error {
		var fetchErr error
		events, fetchErr = p.outboxRepo.FetchPending(rCtx, p.batchSize)
		return fetchErr
	})

	if err != nil {
		p.logger.Error("Outbox publisher failed to fetch pending events", "error", err)
		return
	}

	if len(events) == 0 {
		return // Nothing to publish
	}

	p.logger.Info("Outbox publisher processing batch", "count", len(events))

	for _, event := range events {
		if !p.publishEvent(ctx, event) {
			// If publishEvent encountered an open circuit breaker, halt remaining batch
			break
		}
	}
}

// publishEvent publishes a single outbox event to Kafka and updates its status.
// Returns false if the circuit breaker is open (signaling the batch loop to halt).
func (p *Publisher) publishEvent(ctx context.Context, event models.OutboxEvent) bool {
	pubCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	// Publish the raw JSON payload directly — protected by circuit breaker and retry.
	err := p.producer.PublishRaw(pubCtx, event.Topic, event.AggregateID, event.Payload)
	if err != nil {
		if errors.Is(err, resilience.ErrCircuitOpen) {
			p.logger.Warn("Outbox publisher circuit breaker open; halting batch publish",
				"outbox_id", event.ID,
				"error", err,
			)
			return false
		}

		p.logger.Error("Outbox publisher failed to publish event to Kafka; will retry next poll",
			"outbox_id", event.ID,
			"aggregate_id", event.AggregateID,
			"topic", event.Topic,
			"retry_count", event.RetryCount,
			"error", err,
		)
		markCtx, markCancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer markCancel()
		_ = p.outboxRepo.MarkFailed(markCtx, event.ID)
		return true
	}

	// Kafka confirmed the message — mark the outbox row as PUBLISHED.
	markCtx, markCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer markCancel()
	markErr := resilience.Retry(markCtx, resilience.RetryConfig{
		MaxAttempts:     3,
		InitialInterval: 50 * time.Millisecond,
	}, func(rCtx context.Context) error {
		return p.outboxRepo.MarkPublished(rCtx, event.ID)
	})
	if markErr != nil {
		p.logger.Error("Outbox publisher published to Kafka but failed to mark row PUBLISHED",
			"outbox_id", event.ID,
			"error", markErr,
		)
		return true
	}

	p.logger.Info("Outbox publisher successfully published event",
		"outbox_id", event.ID,
		"aggregate_id", event.AggregateID,
		"topic", event.Topic,
	)
	return true
}

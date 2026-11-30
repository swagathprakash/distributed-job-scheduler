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
	outboxRepo     repository.OutboxRepository
	producer       kafka.Producer
	logger         logger.Logger
	pollInterval   time.Duration
	batchSize      int
	maxRetries     int
	baseBackoff    time.Duration
	maxBackoff     time.Duration
	publishTimeout time.Duration
	markTimeout    time.Duration
}

// PublisherConfig holds dependencies for the OutboxPublisher.
type PublisherConfig struct {
	OutboxRepo     repository.OutboxRepository
	Producer       kafka.Producer
	Logger         logger.Logger
	PollInterval   time.Duration // Default: 2s.
	BatchSize      int           // Default: 50.
	MaxRetries     int           // Default: 5.
	BaseBackoff    time.Duration // Default: 1s.
	MaxBackoff     time.Duration // Default: 60s.
	PublishTimeout time.Duration // Default: 5s.
	MarkTimeout    time.Duration // Default: 3s.
}

// NewPublisher creates a new OutboxPublisher.
func NewPublisher(cfg PublisherConfig) *Publisher {
	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = 5 * time.Second
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 50
	}
	maxRetries := cfg.MaxRetries
	if maxRetries <= 0 {
		maxRetries = 5
	}
	baseBackoff := cfg.BaseBackoff
	if baseBackoff <= 0 {
		baseBackoff = 1 * time.Second
	}
	maxBackoff := cfg.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = 60 * time.Second
	}
	publishTimeout := cfg.PublishTimeout
	if publishTimeout <= 0 {
		publishTimeout = 5 * time.Second
	}
	markTimeout := cfg.MarkTimeout
	if markTimeout <= 0 {
		markTimeout = 3 * time.Second
	}
	return &Publisher{
		outboxRepo:     cfg.OutboxRepo,
		producer:       cfg.Producer,
		logger:         cfg.Logger,
		pollInterval:   pollInterval,
		batchSize:      batchSize,
		maxRetries:     maxRetries,
		baseBackoff:    baseBackoff,
		maxBackoff:     maxBackoff,
		publishTimeout: publishTimeout,
		markTimeout:    markTimeout,
	}
}

// Start runs the outbox polling loop until the context is cancelled.
// Call this in a goroutine: go publisher.Start(ctx)
func (p *Publisher) Start(ctx context.Context) {
	p.logger.Info("Outbox publisher started",
		"poll_interval", p.pollInterval,
		"batch_size", p.batchSize,
		"max_retries", p.maxRetries,
		"base_backoff", p.baseBackoff,
		"max_backoff", p.maxBackoff,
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

// publishPendingBatch fetches a batch of PENDING or retryable FAILED outbox events and publishes each to Kafka.
func (p *Publisher) publishPendingBatch(ctx context.Context) {
	// If the producer's circuit breaker is currently open, skip DB poll to avoid thrashing
	if p.producer != nil && p.producer.CircuitBreaker() != nil && p.producer.CircuitBreaker().State() == resilience.StateOpen {
		p.logger.Warn("Outbox publisher circuit breaker is OPEN; skipping poll cycle until cooldown expires")
		return
	}

	fetchCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	var events []models.OutboxEvent
	err := resilience.Retry(fetchCtx, resilience.QuickRetryConfig(), func(rCtx context.Context) error {
		var fetchErr error
		events, fetchErr = p.outboxRepo.FetchPending(rCtx, p.batchSize, p.maxRetries)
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
	pubCtx, cancel := context.WithTimeout(ctx, p.publishTimeout)
	defer cancel()

	// Publish the raw JSON payload directly — protected by circuit breaker and retry.
	err := p.producer.PublishRaw(pubCtx, event.Topic, event.AggregateID, event.Payload)
	if err != nil {
		if errors.Is(err, resilience.ErrCircuitOpen) {
			// Do not consume the event's retry budget for a failure that is global
			// to the producer rather than specific to this event. The event stays
			// pending and is picked up again once the breaker closes.
			p.logger.Warn("Outbox publisher circuit breaker open; halting batch publish",
				"outbox_id", event.ID,
				"aggregate_id", event.AggregateID,
				"topic", event.Topic,
				"error", err,
			)
			return false
		}

		nextRetryCount := event.RetryCount + 1
		var nextRetryAt *time.Time

		if nextRetryCount >= p.maxRetries {
			p.logger.Error("Outbox event reached maximum retry attempts; permanently marked FAILED for manual investigation",
				"outbox_id", event.ID,
				"aggregate_id", event.AggregateID,
				"topic", event.Topic,
				"retry_count", nextRetryCount,
				"max_retries", p.maxRetries,
				"error", err,
			)
		} else {
			backoff := p.calculateBackoff(nextRetryCount)
			retryTime := time.Now().UTC().Add(backoff)
			nextRetryAt = &retryTime
			p.logger.Warn("Outbox publisher failed to publish event to Kafka; scheduled for retry with backoff",
				"outbox_id", event.ID,
				"aggregate_id", event.AggregateID,
				"topic", event.Topic,
				"retry_count", nextRetryCount,
				"max_retries", p.maxRetries,
				"retry_in", backoff,
				"error", err,
			)
		}

		markCtx, markCancel := context.WithTimeout(context.Background(), p.markTimeout)
		defer markCancel()
		markErr := resilience.Retry(markCtx, resilience.CommitRetryConfig(), func(rCtx context.Context) error {
			return p.outboxRepo.MarkFailed(rCtx, event.ID, err.Error(), nextRetryAt)
		})
		if markErr != nil {
			p.logger.Error("Outbox publisher failed to mark event FAILED after publish error; halting batch to avoid tight redelivery loop",
				"outbox_id", event.ID,
				"aggregate_id", event.AggregateID,
				"topic", event.Topic,
				"publish_error", err,
				"mark_error", markErr,
			)
			return false
		}
		return true
	}

	// Kafka confirmed the message — mark the outbox row as PUBLISHED.
	markCtx, markCancel := context.WithTimeout(context.Background(), p.markTimeout)
	defer markCancel()
	markErr := resilience.Retry(markCtx, resilience.CommitRetryConfig(), func(rCtx context.Context) error {
		return p.outboxRepo.MarkPublished(rCtx, event.ID)
	})
	if markErr != nil {
		p.logger.Error("Outbox publisher published to Kafka but failed to mark row PUBLISHED; halting batch to avoid duplicate publish",
			"outbox_id", event.ID,
			"aggregate_id", event.AggregateID,
			"topic", event.Topic,
			"error", markErr,
		)
		return false
	}

	p.logger.Info("Outbox publisher successfully published event",
		"outbox_id", event.ID,
		"aggregate_id", event.AggregateID,
		"topic", event.Topic,
	)
	return true
}

func (p *Publisher) calculateBackoff(attempt int) time.Duration {
	if attempt <= 1 {
		return p.baseBackoff
	}
	shift := attempt - 1
	if shift > 10 {
		shift = 10
	}
	backoff := p.baseBackoff * time.Duration(1<<shift)
	if backoff > p.maxBackoff {
		return p.maxBackoff
	}
	return backoff
}

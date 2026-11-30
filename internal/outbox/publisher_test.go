package outbox_test

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/logger"
	"github.com/swagathprakash/distributed-job-scheduler/internal/models"
	"github.com/swagathprakash/distributed-job-scheduler/internal/outbox"
	"github.com/swagathprakash/distributed-job-scheduler/internal/resilience"
)

type mockProducer struct {
	mu           sync.Mutex
	publishCalls int
	publishErr   error
	cb           *resilience.CircuitBreaker
}

func (m *mockProducer) Publish(ctx context.Context, topic, key string, payload any) error {
	return nil
}

func (m *mockProducer) PublishRaw(ctx context.Context, topic, key string, payload []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishCalls++

	if m.cb != nil {
		return m.cb.Execute(ctx, func(c context.Context) error {
			return m.publishErr
		})
	}
	return m.publishErr
}

func (m *mockProducer) CircuitBreaker() *resilience.CircuitBreaker {
	return m.cb
}

func (m *mockProducer) Close() error {
	return nil
}

type mockOutboxRepo struct {
	mu             sync.Mutex
	fetchCalls     int
	publishedCalls int
	failedCalls    int
	events         []models.OutboxEvent
}

func (m *mockOutboxRepo) FetchPending(ctx context.Context, limit int, maxRetries int) ([]models.OutboxEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.fetchCalls++
	return m.events, nil
}

func (m *mockOutboxRepo) MarkPublished(ctx context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.publishedCalls++
	return nil
}

func (m *mockOutboxRepo) MarkFailed(ctx context.Context, id string, lastErr string, nextRetryAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.failedCalls++
	return nil
}

func (m *mockOutboxRepo) CreateEvent(ctx context.Context, tx *sql.Tx, aggregateType, aggregateID, topic string, payload []byte) error {
	return nil
}

func (m *mockOutboxRepo) CountStranded(ctx context.Context, maxRetries int) (int, error) {
	return 0, nil
}

func (m *mockOutboxRepo) FetchStranded(ctx context.Context, maxRetries int, limit int) ([]models.OutboxEvent, error) {
	return nil, nil
}

func init() {
	resilience.ConfigurePresets(resilience.PresetConfig{
		Quick:            resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		Commit:           resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		FetchBackoff:     resilience.RetryConfig{InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 1.5, RandomizationFactor: 0.1},
		WorkerRegister:   resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
		WorkerReRegister: resilience.RetryConfig{MaxAttempts: 3, InitialInterval: 10 * time.Millisecond, MaxInterval: 50 * time.Millisecond, Multiplier: 2.0},
	})
}

func TestPublisher_CircuitBreakerHaltsBatch(t *testing.T) {
	cb := resilience.NewCircuitBreaker(resilience.CircuitBreakerConfig{
		Name:             "test-outbox-cb",
		FailureThreshold: 2,
		OpenTimeout:      1 * time.Second,
	})

	mockProd := &mockProducer{
		cb:         cb,
		publishErr: errors.New("kafka unavailable"),
	}

	mockRepo := &mockOutboxRepo{
		events: []models.OutboxEvent{
			{ID: "evt-1", Topic: "jobs.video", AggregateID: "job-1", Payload: []byte(`{}`)},
			{ID: "evt-2", Topic: "jobs.video", AggregateID: "job-2", Payload: []byte(`{}`)},
			{ID: "evt-3", Topic: "jobs.video", AggregateID: "job-3", Payload: []byte(`{}`)},
			{ID: "evt-4", Topic: "jobs.video", AggregateID: "job-4", Payload: []byte(`{}`)},
		},
	}

	log := logger.New(logger.Config{Level: "error", Format: "text"})

	pub := outbox.NewPublisher(outbox.PublisherConfig{
		OutboxRepo:   mockRepo,
		Producer:     mockProd,
		Logger:       log,
		PollInterval: 50 * time.Millisecond,
		BatchSize:    10,
	})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	go pub.Start(ctx)

	// Wait 100ms for first poll cycle
	time.Sleep(100 * time.Millisecond)
	cancel()

	// After 2 failures, the circuit breaker tripped open.
	// The 3rd call failed fast with ErrCircuitOpen and halted the rest of the batch (job 4 never attempted).
	if cb.State() != resilience.StateOpen {
		t.Fatalf("expected circuit breaker to be OPEN, got %s", cb.State())
	}

	mockProd.mu.Lock()
	defer mockProd.mu.Unlock()

	// Should not have attempted unbounded publishes once open
	if mockProd.publishCalls > 3 {
		t.Errorf("expected at most 3 publish attempts before circuit halted, got %d", mockProd.publishCalls)
	}
}

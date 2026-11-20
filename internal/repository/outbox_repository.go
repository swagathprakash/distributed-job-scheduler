package repository

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/models"
)

// OutboxRepository handles all database operations for the outbox table.
type OutboxRepository interface {
	// CreateEvent inserts a new outbox event inside an existing transaction (tx must not be nil).
	CreateEvent(ctx context.Context, tx *sql.Tx, aggregateType, aggregateID, topic string, payload []byte) error

	// FetchPending returns up to `limit` outbox events with status = 'PENDING' or retryable 'FAILED'
	// where next_retry_at has elapsed, ordered by created_at ASC.
	FetchPending(ctx context.Context, limit int, maxRetries int) ([]models.OutboxEvent, error)

	// MarkPublished sets the status of an outbox event to 'PUBLISHED' and records the publish timestamp.
	MarkPublished(ctx context.Context, id string) error

	// MarkFailed increments retry_count, persists last_error, and updates next_retry_at for exponential backoff.
	MarkFailed(ctx context.Context, id string, lastErr string, nextRetryAt *time.Time) error

	// CountStranded returns the count of outbox events that have permanently failed (retry_count >= maxRetries).
	CountStranded(ctx context.Context, maxRetries int) (int, error)

	// FetchStranded returns events that exceeded maxRetries for manual inspection.
	FetchStranded(ctx context.Context, maxRetries int, limit int) ([]models.OutboxEvent, error)
}

type outboxRepository struct {
	db db.DB
}

// NewOutboxRepository creates a new OutboxRepository instance.
func NewOutboxRepository(d db.DB) OutboxRepository {
	return &outboxRepository{db: d}
}

// CreateEvent inserts an outbox event within the provided transaction tx.
// The caller is responsible for committing or rolling back the transaction.
func (r *outboxRepository) CreateEvent(ctx context.Context, tx *sql.Tx, aggregateType, aggregateID, topic string, payload []byte) error {
	query := `
		INSERT INTO outbox (aggregate_type, aggregate_id, topic, payload, status, retry_count, next_retry_at, created_at)
		VALUES ($1, $2, $3, $4, 'PENDING', 0, NOW(), NOW())
	`
	exec := r.db.GetExecutor(tx)
	_, err := exec.ExecContext(ctx, query, aggregateType, aggregateID, topic, payload)
	if err != nil {
		return fmt.Errorf("failed to insert outbox event for %s: %w", aggregateID, err)
	}
	return nil
}

// FetchPending retrieves PENDING or retryable FAILED outbox events ordered oldest-first.
func (r *outboxRepository) FetchPending(ctx context.Context, limit int, maxRetries int) ([]models.OutboxEvent, error) {
	if maxRetries <= 0 {
		maxRetries = 5
	}
	query := `
		SELECT id, aggregate_type, aggregate_id, topic, payload, status, retry_count, last_error, next_retry_at, created_at, published_at
		FROM outbox
		WHERE (status = 'PENDING' OR (status = 'FAILED' AND retry_count < $2))
		  AND (next_retry_at IS NULL OR next_retry_at <= NOW())
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`
	// FOR UPDATE SKIP LOCKED prevents concurrent scheduler replicas from fetching the same outbox row.
	rows, err := r.db.QueryContext(ctx, query, limit, maxRetries)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch pending outbox events: %w", err)
	}
	defer rows.Close()

	var events []models.OutboxEvent
	for rows.Next() {
		var e models.OutboxEvent
		if err := rows.Scan(
			&e.ID, &e.AggregateType, &e.AggregateID, &e.Topic,
			&e.Payload, &e.Status, &e.RetryCount, &e.LastError, &e.NextRetryAt,
			&e.CreatedAt, &e.PublishedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan outbox event row: %w", err)
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// MarkPublished marks an outbox event as successfully published to Kafka.
func (r *outboxRepository) MarkPublished(ctx context.Context, id string) error {
	now := time.Now().UTC()
	_, err := r.db.ExecContext(ctx,
		`UPDATE outbox SET status = 'PUBLISHED', published_at = $1, last_error = NULL WHERE id = $2`,
		now, id,
	)
	if err != nil {
		return fmt.Errorf("failed to mark outbox event %s as published: %w", id, err)
	}
	return nil
}

// MarkFailed increments retry_count, records last_error, and updates next_retry_at for an outbox event.
func (r *outboxRepository) MarkFailed(ctx context.Context, id string, lastErr string, nextRetryAt *time.Time) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE outbox SET status = 'FAILED', retry_count = retry_count + 1, last_error = $1, next_retry_at = $2 WHERE id = $3`,
		lastErr, nextRetryAt, id,
	)
	if err != nil {
		return fmt.Errorf("failed to mark outbox event %s as failed: %w", id, err)
	}
	return nil
}

// CountStranded returns the count of outbox events that have exhausted retry attempts.
func (r *outboxRepository) CountStranded(ctx context.Context, maxRetries int) (int, error) {
	if maxRetries <= 0 {
		maxRetries = 5
	}
	var count int
	query := `SELECT COUNT(*) FROM outbox WHERE status = 'FAILED' AND retry_count >= $1`
	err := r.db.QueryRowContext(ctx, query, maxRetries).Scan(&count)
	if err != nil {
		return 0, fmt.Errorf("failed to count stranded outbox events: %w", err)
	}
	return count, nil
}

// FetchStranded returns up to `limit` outbox events that exceeded maxRetries for manual investigation.
func (r *outboxRepository) FetchStranded(ctx context.Context, maxRetries int, limit int) ([]models.OutboxEvent, error) {
	if maxRetries <= 0 {
		maxRetries = 5
	}
	if limit <= 0 {
		limit = 20
	}
	query := `
		SELECT id, aggregate_type, aggregate_id, topic, payload, status, retry_count, last_error, next_retry_at, created_at, published_at
		FROM outbox
		WHERE status = 'FAILED' AND retry_count >= $1
		ORDER BY created_at DESC
		LIMIT $2
	`
	rows, err := r.db.QueryContext(ctx, query, maxRetries, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch stranded outbox events: %w", err)
	}
	defer rows.Close()

	var events []models.OutboxEvent
	for rows.Next() {
		var e models.OutboxEvent
		if err := rows.Scan(
			&e.ID, &e.AggregateType, &e.AggregateID, &e.Topic,
			&e.Payload, &e.Status, &e.RetryCount, &e.LastError, &e.NextRetryAt,
			&e.CreatedAt, &e.PublishedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan stranded outbox event row: %w", err)
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

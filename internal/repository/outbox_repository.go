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

	// FetchPending returns up to `limit` outbox events with status = 'PENDING', ordered by created_at ASC.
	FetchPending(ctx context.Context, limit int) ([]models.OutboxEvent, error)

	// MarkPublished sets the status of an outbox event to 'PUBLISHED' and records the publish timestamp.
	MarkPublished(ctx context.Context, id string) error

	// MarkFailed increments retry_count and sets status to 'FAILED' for a given outbox event ID.
	MarkFailed(ctx context.Context, id string) error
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
		INSERT INTO outbox (aggregate_type, aggregate_id, topic, payload, status, retry_count, created_at)
		VALUES ($1, $2, $3, $4, 'PENDING', 0, NOW())
	`
	exec := r.db.GetExecutor(tx)
	_, err := exec.ExecContext(ctx, query, aggregateType, aggregateID, topic, payload)
	if err != nil {
		return fmt.Errorf("failed to insert outbox event for %s: %w", aggregateID, err)
	}
	return nil
}

// FetchPending retrieves PENDING outbox events ordered oldest-first.
func (r *outboxRepository) FetchPending(ctx context.Context, limit int) ([]models.OutboxEvent, error) {
	query := `
		SELECT id, aggregate_type, aggregate_id, topic, payload, status, retry_count, created_at, published_at
		FROM outbox
		WHERE status = 'PENDING'
		ORDER BY created_at ASC
		LIMIT $1
		FOR UPDATE SKIP LOCKED
	`
	// FOR UPDATE SKIP LOCKED prevents concurrent scheduler replicas from fetching the same outbox row.
	rows, err := r.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch pending outbox events: %w", err)
	}
	defer rows.Close()

	var events []models.OutboxEvent
	for rows.Next() {
		var e models.OutboxEvent
		if err := rows.Scan(
			&e.ID, &e.AggregateType, &e.AggregateID, &e.Topic,
			&e.Payload, &e.Status, &e.RetryCount, &e.CreatedAt, &e.PublishedAt,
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
		`UPDATE outbox SET status = 'PUBLISHED', published_at = $1 WHERE id = $2`,
		now, id,
	)
	if err != nil {
		return fmt.Errorf("failed to mark outbox event %s as published: %w", id, err)
	}
	return nil
}

// MarkFailed increments retry_count and marks the outbox event as FAILED.
func (r *outboxRepository) MarkFailed(ctx context.Context, id string) error {
	_, err := r.db.ExecContext(ctx,
		`UPDATE outbox SET status = 'FAILED', retry_count = retry_count + 1 WHERE id = $1`,
		id,
	)
	if err != nil {
		return fmt.Errorf("failed to mark outbox event %s as failed: %w", id, err)
	}
	return nil
}

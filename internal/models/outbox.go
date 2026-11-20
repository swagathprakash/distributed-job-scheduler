package models

import "time"

// OutboxEvent represents a pending Kafka publish event stored in PostgreSQL.
// It is written atomically alongside the job state update and published
// to Kafka by the background OutboxPublisher goroutine.
type OutboxEvent struct {
	ID            string     `db:"id"`
	AggregateType string     `db:"aggregate_type"` // e.g. "job"
	AggregateID   string     `db:"aggregate_id"`   // e.g. job_id
	Topic         string     `db:"topic"`
	Payload       []byte     `db:"payload"` // JSON-encoded Kafka message
	Status        string     `db:"status"`  // PENDING | PUBLISHED | FAILED
	RetryCount    int        `db:"retry_count"`
	LastError     *string    `db:"last_error"`
	NextRetryAt   *time.Time `db:"next_retry_at"`
	CreatedAt     time.Time  `db:"created_at"`
	PublishedAt   *time.Time `db:"published_at"`
}

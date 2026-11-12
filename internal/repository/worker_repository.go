package repository

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/models"
)

// WorkerRepository handles database operations for workers.
type WorkerRepository interface {
	UpsertWorker(ctx context.Context, tx *sql.Tx, worker models.Worker) error
	UpdateWorkerStatus(ctx context.Context, tx *sql.Tx, workerID string, status string) error
}

// workerRepository implements WorkerRepository.
type workerRepository struct {
	db db.DB
}

// NewWorkerRepository creates a new WorkerRepository instance.
func NewWorkerRepository(d db.DB) WorkerRepository {
	return &workerRepository{db: d}
}

// UpsertWorker inserts or updates a worker record. Supports execution within a transaction if tx is provided.
func (r *workerRepository) UpsertWorker(ctx context.Context, tx *sql.Tx, worker models.Worker) error {
	query := `
		INSERT INTO workers (worker_id, hostname, version, concurrency, status, metadata, registered_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (worker_id) DO UPDATE SET
			hostname = EXCLUDED.hostname,
			version = EXCLUDED.version,
			concurrency = EXCLUDED.concurrency,
			status = EXCLUDED.status,
			metadata = EXCLUDED.metadata,
			updated_at = EXCLUDED.updated_at
	`

	now := time.Now().UTC()
	registeredAt := worker.RegisteredAt
	if registeredAt.IsZero() {
		registeredAt = now
	}
	updatedAt := worker.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = now
	}

	exec := r.db.GetExecutor(tx)
	_, err := exec.ExecContext(ctx, query,
		worker.WorkerID,
		worker.Hostname,
		worker.Version,
		worker.Concurrency,
		worker.Status,
		worker.Metadata,
		registeredAt,
		updatedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to upsert worker: %w", err)
	}

	return nil
}

// UpdateWorkerStatus updates the status and updated_at timestamp of a worker.
func (r *workerRepository) UpdateWorkerStatus(ctx context.Context, tx *sql.Tx, workerID string, status string) error {
	query := `
		UPDATE workers
		SET status = $1, updated_at = $2
		WHERE worker_id = $3
	`

	exec := r.db.GetExecutor(tx)
	_, err := exec.ExecContext(ctx, query, status, time.Now().UTC(), workerID)
	if err != nil {
		return fmt.Errorf("failed to update worker status: %w", err)
	}

	return nil
}

package repository

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/models"
)

// JobRepository handles database operations for jobs.
type JobRepository interface {
	CreateJob(ctx context.Context, tx *sql.Tx, job models.Job) error
	GetJobByID(ctx context.Context, jobID string) (*models.Job, error)
	ListJobs(ctx context.Context, jobID *string) ([]models.Job, error)
	UpdateJobStatus(ctx context.Context, tx *sql.Tx, jobID string, status string, attempt int, workerID *string) error
}

// jobRepository implements JobRepository.
type jobRepository struct {
	db db.DB
}

// NewJobRepository creates a new JobRepository instance.
func NewJobRepository(d db.DB) JobRepository {
	return &jobRepository{db: d}
}

// CreateJob inserts a new job into the jobs table. If a job with the same ID already exists, it is ignored (idempotent).
func (r *jobRepository) CreateJob(ctx context.Context, tx *sql.Tx, job models.Job) error {
	query := `
		INSERT INTO jobs (job_id, job_type, payload, status, worker_id, attempt, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
		ON CONFLICT (job_id) DO NOTHING
	`

	now := time.Now().UTC()
	createdAt := job.CreatedAt
	if createdAt.IsZero() {
		createdAt = now
	}
	updatedAt := job.UpdatedAt
	if updatedAt.IsZero() {
		updatedAt = now
	}

	exec := r.db.GetExecutor(tx)
	_, err := exec.ExecContext(ctx, query,
		job.JobID,
		job.JobType,
		job.Payload,
		job.Status,
		job.WorkerID,
		job.Attempt,
		createdAt,
		updatedAt,
	)
	if err != nil {
		return fmt.Errorf("failed to insert job: %w", err)
	}

	return nil
}

// GetJobByID retrieves a single job by its ID.
func (r *jobRepository) GetJobByID(ctx context.Context, jobID string) (*models.Job, error) {
	query := `
		SELECT job_id, job_type, payload, status, worker_id, attempt, created_at, updated_at
		FROM jobs
		WHERE job_id = $1
	`

	var j models.Job
	err := r.db.QueryRowContext(ctx, query, jobID).Scan(
		&j.JobID,
		&j.JobType,
		&j.Payload,
		&j.Status,
		&j.WorkerID,
		&j.Attempt,
		&j.CreatedAt,
		&j.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get job by id %s: %w", jobID, err)
	}

	return &j, nil
}

// ListJobs retrieves jobs from the database, optionally filtering by jobID.
func (r *jobRepository) ListJobs(ctx context.Context, jobID *string) ([]models.Job, error) {
	query := `
		SELECT job_id, job_type, payload, status, worker_id, attempt, created_at, updated_at
		FROM jobs
	`
	var rows *sql.Rows
	var err error

	if jobID != nil && *jobID != "" {
		query += " WHERE job_id = $1 ORDER BY created_at DESC"
		rows, err = r.db.QueryContext(ctx, query, *jobID)
	} else {
		query += " ORDER BY created_at DESC"
		rows, err = r.db.QueryContext(ctx, query)
	}

	if err != nil {
		return nil, fmt.Errorf("failed to query jobs: %w", err)
	}
	defer rows.Close()

	var jobs []models.Job
	for rows.Next() {
		var j models.Job
		if err := rows.Scan(
			&j.JobID,
			&j.JobType,
			&j.Payload,
			&j.Status,
			&j.WorkerID,
			&j.Attempt,
			&j.CreatedAt,
			&j.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan job row: %w", err)
		}
		jobs = append(jobs, j)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("error iterating job rows: %w", err)
	}

	return jobs, nil
}

// UpdateJobStatus updates the status, attempt count, optional worker_id, and updated_at for a job.
func (r *jobRepository) UpdateJobStatus(ctx context.Context, tx *sql.Tx, jobID string, status string, attempt int, workerID *string) error {
	query := `
		UPDATE jobs
		SET status = $1, attempt = $2, worker_id = $3, updated_at = $4
		WHERE job_id = $5
	`

	now := time.Now().UTC()
	exec := r.db.GetExecutor(tx)
	res, err := exec.ExecContext(ctx, query, status, attempt, workerID, now, jobID)
	if err != nil {
		return fmt.Errorf("failed to update job status for %s: %w", jobID, err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}
	if rows == 0 {
		return fmt.Errorf("job not found: %s", jobID)
	}

	return nil
}

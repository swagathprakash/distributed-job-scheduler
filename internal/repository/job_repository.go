package repository

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/swagathprakash/distributed-job-scheduler/internal/db"
	"github.com/swagathprakash/distributed-job-scheduler/internal/models"
)

// JobRepository handles database operations for jobs.
type JobRepository interface {
	ListJobs(ctx context.Context, jobID *string) ([]models.Job, error)
}

// jobRepository implements JobRepository.
type jobRepository struct {
	db db.DB
}

// NewJobRepository creates a new JobRepository instance.
func NewJobRepository(d db.DB) JobRepository {
	return &jobRepository{db: d}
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

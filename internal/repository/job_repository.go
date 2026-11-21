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
	CreateJob(ctx context.Context, tx *sql.Tx, job models.Job) (bool, error)
	GetJobByID(ctx context.Context, jobID string) (*models.Job, error)
	UpdateJobStatus(ctx context.Context, tx *sql.Tx, jobID string, expectedStatus string, expectedAttempt int, newStatus string, newAttempt int, workerID *string, leaseExpiry *time.Time, leaseExpiryBefore *time.Time) (bool, error)
	// Lease tracking for worker disappearance recovery.
	ClaimJob(ctx context.Context, tx *sql.Tx, jobID string, workerID string, leaseDuration time.Duration) (claimed bool, attempt int, leaseExpiry time.Time, err error)
	RenewLease(ctx context.Context, tx *sql.Tx, jobID string, workerID string, leaseDuration time.Duration) (renewed bool, leaseExpiry time.Time, err error)
	FetchExpiredLeases(ctx context.Context, expiredBefore time.Time, limit int) ([]models.JobLease, error)
	FetchPendingJobs(ctx context.Context, limit int) ([]models.Job, error)
}

// jobRepository implements JobRepository.
type jobRepository struct {
	db db.DB
}

// NewJobRepository creates a new JobRepository instance.
func NewJobRepository(d db.DB) JobRepository {
	return &jobRepository{db: d}
}

// CreateJob inserts a new job into the jobs table. If a job with the same ID already exists,
// it is ignored (idempotent) and returns (false, nil). Returns (true, nil) if newly created.
func (r *jobRepository) CreateJob(ctx context.Context, tx *sql.Tx, job models.Job) (bool, error) {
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
	res, err := exec.ExecContext(ctx, query,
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
		return false, fmt.Errorf("failed to insert job: %w", err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rows > 0, nil
}

// GetJobByID retrieves a single job by its ID.
func (r *jobRepository) GetJobByID(ctx context.Context, jobID string) (*models.Job, error) {
	query := `
		SELECT job_id, job_type, payload, status, worker_id, attempt, assigned_worker, attempt_started_at, lease_expiry, created_at, updated_at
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
		&j.AssignedWorker,
		&j.AttemptStartedAt,
		&j.LeaseExpiry,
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

// UpdateJobStatus updates job status/attempt/worker and lease fields only if the
// expected status and attempt match. If leaseExpiry is non-nil, lease_expiry is set; when
// workerID is provided, worker/assigned_worker/attempt_started_at are also set (worker lease).
// When workerID is nil, worker/lease-owner fields are cleared (dispatch lease). If leaseExpiry is
// nil, lease fields are cleared. If leaseExpiryBefore is provided, it also requires the lease to be
// expired at that timestamp, preventing recovery races.
// Returns true if the status was updated, false if the current state did not match or job not found.
func (r *jobRepository) UpdateJobStatus(ctx context.Context, tx *sql.Tx, jobID string, expectedStatus string, expectedAttempt int, newStatus string, newAttempt int, workerID *string, leaseExpiry *time.Time, leaseExpiryBefore *time.Time) (bool, error) {
	now := time.Now().UTC()
	var assignedWorker any
	var attemptStartedAt any
	var leaseExpiryValue any
	if leaseExpiry != nil {
		leaseExpiryValue = leaseExpiry.UTC()
		if workerID != nil && *workerID != "" {
			assignedWorker = *workerID
			attemptStartedAt = now
		}
	}

	query := `
		UPDATE jobs
		SET status = $1, attempt = $2, worker_id = $3,
		    assigned_worker = $4, attempt_started_at = $5, lease_expiry = $6,
		    updated_at = $7
		WHERE job_id = $8 AND status = $9 AND attempt = $10
	`
	args := []any{newStatus, newAttempt, workerID, assignedWorker, attemptStartedAt, leaseExpiryValue, now, jobID, expectedStatus, expectedAttempt}
	if leaseExpiryBefore != nil {
		query += " AND lease_expiry IS NOT NULL AND lease_expiry < $11"
		args = append(args, leaseExpiryBefore.UTC())
	}

	exec := r.db.GetExecutor(tx)
	res, err := exec.ExecContext(ctx, query, args...)
	if err != nil {
		return false, fmt.Errorf("failed to update job status for %s from %s/%d to %s/%d: %w", jobID, expectedStatus, expectedAttempt, newStatus, newAttempt, err)
	}

	rows, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rows > 0, nil
}

// ClaimJob attempts to claim a DISPATCHED job for a worker, setting it to PROCESSING with a worker lease.
// If the job is not claimable or dispatch lease has expired, it returns (false, 0, zeroTime, nil).
func (r *jobRepository) ClaimJob(ctx context.Context, tx *sql.Tx, jobID string, workerID string, leaseDuration time.Duration) (bool, int, time.Time, error) {
	now := time.Now().UTC()
	expiry := now.Add(leaseDuration)
	query := `
		UPDATE jobs
		SET status = 'PROCESSING', assigned_worker = $1, worker_id = $1,
		    attempt_started_at = $2, lease_expiry = $3, updated_at = $2
		WHERE job_id = $4 AND status = 'DISPATCHED' AND lease_expiry IS NOT NULL AND lease_expiry >= $2
		RETURNING attempt, lease_expiry
	`
	exec := r.db.GetExecutor(tx)
	var attempt int
	var actualExpiry time.Time
	err := exec.QueryRowContext(ctx, query, workerID, now, expiry, jobID).Scan(&attempt, &actualExpiry)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, 0, time.Time{}, nil
		}
		return false, 0, time.Time{}, fmt.Errorf("failed to claim job %s: %w", jobID, err)
	}
	return true, attempt, actualExpiry, nil
}

// RenewLease extends the lease for a job currently claimed by the specified worker.
// Safe against expired leases or jobs reassigned to other workers.
func (r *jobRepository) RenewLease(ctx context.Context, tx *sql.Tx, jobID string, workerID string, leaseDuration time.Duration) (bool, time.Time, error) {
	now := time.Now().UTC()
	expiry := now.Add(leaseDuration)
	query := `
		UPDATE jobs
		SET lease_expiry = $1, updated_at = $2
		WHERE job_id = $3 AND assigned_worker = $4 AND status = 'PROCESSING' AND lease_expiry >= $2
		RETURNING lease_expiry
	`
	exec := r.db.GetExecutor(tx)
	var actualExpiry time.Time
	err := exec.QueryRowContext(ctx, query, expiry, now, jobID, workerID).Scan(&actualExpiry)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return false, time.Time{}, nil
		}
		return false, time.Time{}, fmt.Errorf("failed to renew lease for %s: %w", jobID, err)
	}
	return true, actualExpiry, nil
}

// FetchExpiredLeases returns jobs with expired leases in DISPATCHED or PROCESSING status.
// DISPATCHED expiry means no worker claimed in time; PROCESSING expiry means worker lease was lost.
func (r *jobRepository) FetchExpiredLeases(ctx context.Context, expiredBefore time.Time, limit int) ([]models.JobLease, error) {
	query := `
		SELECT job_id, COALESCE(assigned_worker, ''), attempt, COALESCE(attempt_started_at, created_at), COALESCE(lease_expiry, created_at), job_type, status, payload
		FROM jobs
		WHERE lease_expiry IS NOT NULL AND lease_expiry < $1 AND status IN ('DISPATCHED', 'PROCESSING')
		ORDER BY lease_expiry ASC
		LIMIT $2
	`
	rows, err := r.db.QueryContext(ctx, query, expiredBefore, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch expired leases: %w", err)
	}
	defer rows.Close()

	var out []models.JobLease
	for rows.Next() {
		var jl models.JobLease
		var started, expiry time.Time
		if err := rows.Scan(&jl.JobID, &jl.AssignedWorker, &jl.Attempt, &started, &expiry, &jl.JobType, &jl.Status, &jl.Payload); err != nil {
			return nil, err
		}
		jl.AttemptStartedAt = started
		jl.LeaseExpiry = expiry
		out = append(out, jl)
	}
	return out, rows.Err()
}

// FetchPendingJobs returns jobs in PENDING status that need dispatch/reconciliation.
func (r *jobRepository) FetchPendingJobs(ctx context.Context, limit int) ([]models.Job, error) {
	query := `
		SELECT job_id, job_type, payload, status, worker_id, attempt, assigned_worker, attempt_started_at, lease_expiry, created_at, updated_at
		FROM jobs
		WHERE status = 'PENDING'
		ORDER BY created_at ASC
		LIMIT $1
	`
	rows, err := r.db.QueryContext(ctx, query, limit)
	if err != nil {
		return nil, fmt.Errorf("failed to fetch pending jobs: %w", err)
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
			&j.AssignedWorker,
			&j.AttemptStartedAt,
			&j.LeaseExpiry,
			&j.CreatedAt,
			&j.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("failed to scan pending job row: %w", err)
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

-- +goose Up
-- +goose StatementBegin
-- Add job lease tracking fields for worker disappearance recovery.
-- These fields support the job lease mechanism: a worker claims a job for a
-- limited time and periodically renews the lease. If the lease expires, the
-- scheduler recovery loop can detect that the attempt was abandoned and either
-- retry the job or mark it FAILED when retries are exhausted.

ALTER TABLE jobs
    ADD COLUMN IF NOT EXISTS assigned_worker TEXT,
    ADD COLUMN IF NOT EXISTS attempt_started_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS lease_expiry TIMESTAMPTZ;

CREATE INDEX IF NOT EXISTS idx_jobs_lease_expiry
    ON jobs(lease_expiry)
    WHERE status = 'ASSIGNED';
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP INDEX IF EXISTS idx_jobs_lease_expiry;
ALTER TABLE jobs
    DROP COLUMN IF EXISTS assigned_worker,
    DROP COLUMN IF EXISTS attempt_started_at,
    DROP COLUMN IF EXISTS lease_expiry;
-- +goose StatementEnd
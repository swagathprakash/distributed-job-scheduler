-- +goose Up
-- +goose StatementBegin
-- DISPATCHED jobs carry a dispatch-claim lease (no worker owner). If unclaimed before expiry,
-- lease recovery can redispatch/fail them. PROCESSING jobs carry worker-owned execution leases.
DROP INDEX IF EXISTS idx_jobs_lease_expiry;

CREATE INDEX IF NOT EXISTS idx_jobs_dispatched_lease_expiry
    ON jobs(lease_expiry)
    WHERE status = 'DISPATCHED';

CREATE INDEX IF NOT EXISTS idx_jobs_processing_lease_expiry
    ON jobs(lease_expiry)
    WHERE status = 'PROCESSING';
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP INDEX IF EXISTS idx_jobs_dispatched_lease_expiry;
DROP INDEX IF EXISTS idx_jobs_processing_lease_expiry;

CREATE INDEX IF NOT EXISTS idx_jobs_lease_expiry
    ON jobs(lease_expiry)
    WHERE status = 'ASSIGNED';
-- +goose StatementEnd

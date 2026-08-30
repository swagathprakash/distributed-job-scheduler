-- +goose Up
-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS worker_capabilities (
    worker_id TEXT NOT NULL REFERENCES workers(worker_id) ON DELETE CASCADE,
    job_type TEXT NOT NULL,
    PRIMARY KEY (worker_id, job_type)
);

CREATE INDEX IF NOT EXISTS idx_worker_capabilities_job_type ON worker_capabilities(job_type);
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS worker_capabilities;
-- +goose StatementEnd

-- +goose Up
-- +goose StatementBegin
CREATE TABLE IF NOT EXISTS outbox (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type  TEXT  NOT NULL, -- 'job'
    aggregate_id    TEXT NOT NULL,  -- job_id value
    topic           TEXT NOT NULL,  -- Kafka topic to publish to
    payload         JSONB        NOT NULL,  -- full JobAssignmentMessage JSON
    status          TEXT  NOT NULL DEFAULT 'PENDING',  -- PENDING | PUBLISHED | FAILED
    retry_count     INT          NOT NULL DEFAULT 0,
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT CURRENT_TIMESTAMP,
    published_at    TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_pending
    ON outbox(status, created_at)
    WHERE status = 'PENDING';
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS outbox;
-- +goose StatementEnd

-- +goose Up
-- +goose StatementBegin
-- Add last_error and next_retry_at fields to support outbox failure recovery with exponential backoff.
-- Events that fail to publish to Kafka can be retried automatically after backoff.
-- Stranded events (exceeding retry limits) retain their last error for manual investigation.

ALTER TABLE outbox
    ADD COLUMN IF NOT EXISTS last_error TEXT,
    ADD COLUMN IF NOT EXISTS next_retry_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP;

CREATE INDEX IF NOT EXISTS idx_outbox_recoverable
    ON outbox(status, next_retry_at, created_at)
    WHERE status = 'PENDING' OR status = 'FAILED';
-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP INDEX IF EXISTS idx_outbox_recoverable;
ALTER TABLE outbox
    DROP COLUMN IF EXISTS last_error,
    DROP COLUMN IF EXISTS next_retry_at;
-- +goose StatementEnd

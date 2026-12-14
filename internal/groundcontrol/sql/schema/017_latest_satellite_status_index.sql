-- +goose NO TRANSACTION
-- +goose Up
CREATE INDEX CONCURRENTLY idx_satellite_status_latest
    ON satellite_status (satellite_id, created_at DESC, id DESC);

-- +goose Down
DROP INDEX CONCURRENTLY idx_satellite_status_latest;

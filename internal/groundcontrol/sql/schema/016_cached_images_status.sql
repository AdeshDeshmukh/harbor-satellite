-- +goose Up
CREATE TABLE satellite_inventory_reports (
    status_id INTEGER PRIMARY KEY REFERENCES satellite_status(id) ON DELETE CASCADE,
    coverage TEXT NOT NULL CHECK (coverage IN ('complete', 'partial'))
);

-- +goose Down
DROP TABLE satellite_inventory_reports;

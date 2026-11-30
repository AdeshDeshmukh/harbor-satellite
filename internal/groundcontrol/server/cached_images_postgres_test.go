package server

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/container-registry/harbor-satellite/internal/groundcontrol/database"
	migrations "github.com/container-registry/harbor-satellite/internal/groundcontrol/sql"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestGetCachedImagesPostgres(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run the PostgreSQL regression test")
	}

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })

	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() {
		if err := tx.Rollback(); err != nil && !errors.Is(err, sql.ErrTxDone) {
			t.Errorf("rollback PostgreSQL test fixture: %v", err)
		}
	}()

	// Run the relevant migrations in a schema that is rolled back with the test.
	schema := pq.QuoteIdentifier("cached_images_" + strings.ToLower(rand.Text()))
	_, err = tx.ExecContext(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "SET LOCAL search_path TO "+schema)
	require.NoError(t, err)
	for _, file := range []string{
		"001_satellites.sql",
		"008_satellite_status.sql",
		"009_satellites_last_seen.sql",
		"015_artifacts.sql",
	} {
		src, err := migrations.Schema.ReadFile("schema/" + file)
		require.NoError(t, err)
		up, _, ok := strings.Cut(string(src), "-- +goose Down")
		require.True(t, ok, "migration %s has no Down section", file)
		_, err = tx.ExecContext(ctx, up)
		require.NoError(t, err, "apply %s", file)
	}

	_, err = tx.ExecContext(ctx, `
		INSERT INTO satellites (id, name) VALUES (1, 'edge-01'), (2, 'edge-02');
		INSERT INTO artifacts (id, reference, size_bytes) VALUES
			(10, 'library/old:v1', 10),
			(11, 'library/alpine:v1', 11),
			(12, 'library/nginx:v1', 12),
			(13, 'library/other-edge:v1', 13);
		INSERT INTO satellite_status (id, satellite_id, activity, reported_at, created_at, artifact_ids) VALUES
			(1, 1, 'old', '2026-01-01 00:00:00', '2026-01-01 00:00:00', ARRAY[10]),
			(2, 1, 'same time, lower id', '2026-01-01 00:01:00', '2026-01-01 00:01:00', ARRAY[10]),
			(3, 1, 'latest', '2026-01-01 00:01:00', '2026-01-01 00:01:00', ARRAY[12, 11]),
			(4, 2, 'other satellite', '2026-01-01 00:02:00', '2026-01-01 00:02:00', ARRAY[13]);
	`)
	require.NoError(t, err)

	s := &Server{dbQueries: database.New(tx)}
	request := httptest.NewRequest(http.MethodGet, "/api/satellites/edge-01/images", nil).
		WithContext(ctx)
	type cachedImage struct {
		Reference string `json:"Reference"`
		SizeBytes int64  `json:"SizeBytes"`
	}
	readInventory := func() []cachedImage {
		t.Helper()
		response := httptest.NewRecorder()
		s.GetCachedImages(response, request, "edge-01")
		require.Equal(t, http.StatusOK, response.Code, response.Body.String())
		var items []cachedImage
		require.NoError(t, json.Unmarshal(response.Body.Bytes(), &items))
		return items
	}

	items := readInventory()
	require.Len(t, items, 2)
	require.Equal(t, "library/alpine:v1", items[0].Reference)
	require.Equal(t, int64(11), items[0].SizeBytes)
	require.Equal(t, "library/nginx:v1", items[1].Reference)

	_, err = tx.ExecContext(ctx, `
		INSERT INTO satellite_status (id, satellite_id, activity, reported_at, created_at, artifact_ids)
		VALUES (5, 1, 'no inventory', '2026-01-01 00:03:00', '2026-01-01 00:03:00', NULL)
	`)
	require.NoError(t, err)
	require.Empty(t, readInventory())

	_, err = tx.ExecContext(ctx, "UPDATE satellite_status SET artifact_ids = '{}' WHERE id = 5")
	require.NoError(t, err)
	require.Empty(t, readInventory())
}

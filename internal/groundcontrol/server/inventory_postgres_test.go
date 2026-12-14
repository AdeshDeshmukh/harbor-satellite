package server

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/container-registry/harbor-satellite/internal/groundcontrol/database"
	migrations "github.com/container-registry/harbor-satellite/internal/groundcontrol/sql"
	"github.com/container-registry/harbor-satellite/internal/satellite/state"
	"github.com/container-registry/harbor-satellite/internal/satellite/store"
	"github.com/container-registry/harbor-satellite/pkg/config"
	"github.com/google/go-containerregistry/pkg/crane"
	"github.com/google/go-containerregistry/pkg/registry"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/lib/pq"
	"github.com/stretchr/testify/require"
)

func TestSyncInventoryPostgres(t *testing.T) {
	tx := inventoryTestDB(t)
	ctx := t.Context()
	_, err := tx.ExecContext(ctx, `INSERT INTO satellites (name) VALUES ('edge-one'), ('edge-two')`)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, `INSERT INTO robot_accounts (robot_name, robot_secret_hash, robot_id, satellite_id)
		SELECT 'robot-' || name, 'test-hash', name, id FROM satellites`)
	require.NoError(t, err)

	const ref = "team/app:latest@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	images := `[{"reference":"` + ref + `","size_bytes":123}]`
	tests := []struct {
		name     string
		sat      string
		body     string
		coverage string
		image    bool
		empty    bool
	}{
		{name: "first complete report", sat: "edge-one", body: `,"cached_images_status":"complete","cached_images":` + images, coverage: "complete", image: true},
		{name: "second complete report", sat: "edge-two", body: `,"cached_images_status":"complete","cached_images":` + images, coverage: "complete", image: true},
		{name: "legacy report with images", sat: "edge-one", body: `,"cached_images":` + images, image: true},
		{name: "legacy or failed scan", sat: "edge-one"},
		{name: "complete empty after populated report", sat: "edge-two", body: `,"cached_images_status":"complete","cached_images":[]`, coverage: "complete", empty: true},
		{name: "partial with positive evidence", sat: "edge-one", body: `,"cached_images_status":"partial","cached_images":` + images, coverage: "partial", image: true},
		{name: "partial without verified images", sat: "edge-one", body: `,"cached_images_status":"partial","cached_images":[]`, coverage: "partial", empty: true},
	}
	srv := &Server{dbQueries: database.New(tx)}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			body := fmt.Sprintf(`{"name":%q,"state_report_interval":"@every 30s"%s}`, tc.sat, tc.body)
			resp := httptest.NewRecorder()
			srv.SyncSatellite(resp, httptest.NewRequest(http.MethodPost, "/api/satellites/sync", strings.NewReader(body)))
			require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())

			report := latestInventoryReport(t, tx, tc.sat)
			require.Equal(t, sql.NullString{String: tc.coverage, Valid: tc.coverage != ""}, report.coverage)
			switch tc.coverage {
			case "partial":
				require.False(t, report.imageCount.Valid)
			case "complete":
				require.Equal(t, sql.NullInt32{Valid: true, Int32: int32(len(report.refs))}, report.imageCount)
			}
			switch {
			case tc.image:
				require.Equal(t, []string{ref}, report.refs)
			case tc.empty:
				require.Equal(t, []int32{}, report.ids)
			default:
				require.Nil(t, report.ids)
			}
		})
	}

	_, err = tx.ExecContext(ctx, `DELETE FROM satellite_status`)
	require.NoError(t, err)
	var count int
	require.NoError(t, tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM satellite_inventory_reports`).Scan(&count))
	require.Zero(t, count, "coverage expires with its heartbeat")
}

func TestOCIInventoryTwoSatelliteHeartbeatsPostgres(t *testing.T) {
	tx := inventoryTestDB(t)
	ctx := t.Context()
	_, err := tx.ExecContext(ctx, `INSERT INTO satellites (name) VALUES ('edge-one'), ('edge-two')`)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, `INSERT INTO robot_accounts (robot_name, robot_secret_hash, robot_id, satellite_id)
		SELECT 'robot-' || name, 'test-hash', name, id FROM satellites`)
	require.NoError(t, err)

	gc := &Server{dbQueries: database.New(tx)}
	heartbeat := httptest.NewServer(http.HandlerFunc(gc.SyncSatellite))
	t.Cleanup(heartbeat.Close)
	source := httptest.NewServer(registry.New())
	t.Cleanup(source.Close)
	const image = "team/app:latest"
	require.NoError(t, crane.Push(empty.Image, strings.TrimPrefix(source.URL, "http://")+"/"+image, crane.Insecure))
	digest, err := empty.Image.Digest()
	require.NoError(t, err)
	remote, err := store.NewRegistryStore(store.RegistryOptions{Endpoint: source.URL, PlainHTTP: true})
	require.NoError(t, err)

	artifact := store.Artifact{Name: "team/app", Tag: "latest"}
	var firstStore *store.OCIStore
	var firstReporter *state.StatusReportingProcess
	for _, name := range []string{"edge-one", "edge-two"} {
		local, err := store.NewOCIStore(t.TempDir())
		require.NoError(t, err)
		require.NoError(t, local.Replicate(ctx, remote, []store.Artifact{artifact}))
		dir := t.TempDir()
		cm, err := config.NewConfigManager(filepath.Join(dir, "config.json"), filepath.Join(dir, "prev.json"),
			"test-token", heartbeat.URL, false, &config.Config{
				StateConfig: config.StateConfig{StateURL: "http://registry/satellite/satellite-state/" + name + "/state:latest"},
				AppConfig:   config.AppConfig{GroundControlURL: config.URL(heartbeat.URL), HeartbeatInterval: "@every 30s", UseUnsecure: true},
			})
		require.NoError(t, err)
		reporter := state.NewStatusReportingProcess(cm, nil, local)
		require.NoError(t, reporter.Execute(ctx))
		if name == "edge-one" {
			firstStore, firstReporter = local, reporter
		}
	}

	for _, name := range []string{"edge-one", "edge-two"} {
		report := latestInventoryReport(t, tx, name)
		require.Equal(t, sql.NullString{String: "complete", Valid: true}, report.coverage)
		require.Equal(t, []string{image + "@" + digest.String()}, report.refs)
	}
	require.NoError(t, firstStore.Delete(ctx, []store.Artifact{artifact}))
	require.NoError(t, firstReporter.Execute(ctx))

	report := latestInventoryReport(t, tx, "edge-one")
	require.Equal(t, sql.NullString{String: "complete", Valid: true}, report.coverage)
	require.Equal(t, []int32{}, report.ids)
	require.Equal(t, sql.NullInt32{Valid: true}, report.imageCount)
	require.Equal(t, []string{image + "@" + digest.String()}, latestInventoryReport(t, tx, "edge-two").refs)
}

type storedInventoryReport struct {
	coverage   sql.NullString
	imageCount sql.NullInt32
	ids        []int32
	refs       []string
}

func latestInventoryReport(t *testing.T, tx *sql.Tx, name string) storedInventoryReport {
	t.Helper()
	var report storedInventoryReport
	err := tx.QueryRowContext(t.Context(), `
		SELECT i.coverage, ss.image_count, ss.artifact_ids,
		       ARRAY(SELECT reference FROM artifacts WHERE id = ANY(ss.artifact_ids))
		FROM satellite_status ss JOIN satellites s ON s.id = ss.satellite_id
		LEFT JOIN satellite_inventory_reports i ON i.status_id = ss.id
		WHERE s.name = $1 ORDER BY ss.id DESC LIMIT 1`, name).
		Scan(&report.coverage, &report.imageCount, pq.Array(&report.ids), pq.Array(&report.refs))
	require.NoError(t, err)
	return report
}

func inventoryTestDB(t *testing.T) *sql.Tx {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL is required for the PostgreSQL inventory test")
	}
	db, err := sql.Open("postgres", dsn)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, db.Close()) })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	tx, err := db.BeginTx(ctx, nil)
	require.NoError(t, err)
	t.Cleanup(func() {
		if err := tx.Rollback(); !errors.Is(err, sql.ErrTxDone) {
			require.NoError(t, err)
		}
	})
	schema := pq.QuoteIdentifier(fmt.Sprintf("test_inventory_%d", time.Now().UnixNano()))
	_, err = tx.ExecContext(ctx, "CREATE SCHEMA "+schema)
	require.NoError(t, err)
	_, err = tx.ExecContext(ctx, "SET LOCAL search_path TO "+schema)
	require.NoError(t, err)

	for _, name := range []string{"001_satellites", "002_groups", "003_satellite_groups", "004_robot_accounts", "008_satellite_status", "009_satellites_last_seen", "010_users", "012_sessions", "015_artifacts", "016_cached_images_status"} {
		migration, err := migrations.Schema.ReadFile("schema/" + name + ".sql")
		require.NoError(t, err)
		up, _, _ := strings.Cut(string(migration), "-- +goose Down")
		_, err = tx.ExecContext(ctx, up)
		require.NoError(t, err, name)
	}
	return tx
}

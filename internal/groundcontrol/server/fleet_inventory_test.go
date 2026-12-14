package server

import (
	"database/sql"
	"encoding/csv"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/container-registry/harbor-satellite/internal/groundcontrol/database"
	"github.com/stretchr/testify/require"
)

const fleetInventoryPath = "/api/images/distribution"

func TestFleetInventoryRouteRequiresAuthentication(t *testing.T) {
	s := &Server{}
	resp := httptest.NewRecorder()
	s.RegisterRoutes().ServeHTTP(resp, httptest.NewRequest(http.MethodGet, fleetInventoryPath, nil))
	require.Equal(t, http.StatusUnauthorized, resp.Code)
}

func TestFleetInventoryPostgres(t *testing.T) {
	tx := inventoryTestDB(t)
	srv := &Server{dbQueries: database.New(tx)}
	route := srv.RegisterRoutes()
	seedFleetInventory(t, tx)
	request := func(query string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, fleetInventoryPath+query, nil)
		req.Header.Set("Authorization", "Bearer fleet-test-session")
		res := httptest.NewRecorder()
		route.ServeHTTP(res, req)
		return res
	}
	readPage := func(query string) FleetImageDistributionResponse {
		t.Helper()
		res := request(query)
		require.Equal(t, http.StatusOK, res.Code, res.Body.String())
		var page FleetImageDistributionResponse
		require.NoError(t, json.Unmarshal(res.Body.Bytes(), &page))
		return page
	}

	t.Run("counts distinct fresh sites by repository and digest", func(t *testing.T) {
		page := readPage("")
		require.Equal(t, FleetInventoryCoverage{Total: 5, Complete: 1, Partial: 1, Stale: 1, Unknown: 2}, page.Coverage)
		require.Len(t, page.Images, 3)
		require.Equal(t, "registry.example:5000/team/app:blue", page.Images[0].Reference)
		require.Equal(t, "team/app:blue", page.Images[1].Reference)
		require.Equal(t, []string{"edge-a", "edge-b"}, page.Images[1].Satellites)
		require.EqualValues(t, 2, page.Images[1].SatelliteCount)
		require.Equal(t, digestFor("a"), page.Images[1].Digest)
		require.Equal(t, digestFor("b"), page.Images[2].Digest)
		require.False(t, page.Images[1].LastSeen.IsZero())
	})

	t.Run("filters intersect without discarding aliases or coverage", func(t *testing.T) {
		page := readPage("?group=west&satellite=edge-b&image=STABLE")
		require.Equal(t, FleetInventoryCoverage{Total: 1, Partial: 1}, page.Coverage)
		require.Len(t, page.Images, 1)
		require.Equal(t, []string{"edge-b"}, page.Images[0].Satellites)
		page = readPage("?group=west&image=STABLE")
		require.Len(t, page.Images, 1)
		require.Equal(t, []string{"edge-a", "edge-b"}, page.Images[0].Satellites)
		require.Equal(t, FleetInventoryCoverage{Total: 3, Complete: 1, Partial: 1, Stale: 1}, page.Coverage)
		require.Empty(t, readPage("?image=%25").Images, "percent is a literal substring")
		require.Equal(t, FleetInventoryCoverage{}, readPage("?group=missing").Coverage)
	})

	t.Run("JSON and CSV agree on a bounded page", func(t *testing.T) {
		const query = "?limit=1&offset=1"
		page := readPage(query)
		require.True(t, page.HasMore)
		require.Len(t, page.Images, 1)
		res := request(query + "&format=csv")
		require.Equal(t, http.StatusOK, res.Code, res.Body.String())
		require.Equal(t, "true", res.Header().Get("X-Has-More"))
		require.Contains(t, res.Header().Get("Content-Type"), "text/csv")
		records, err := csv.NewReader(strings.NewReader(res.Body.String())).ReadAll()
		require.NoError(t, err)
		require.Len(t, records, 2)
		require.Equal(t, []string{"reference", "digest", "satellite_count", "satellites", "last_seen"}, records[0])
		require.Equal(t, page.Images[0].Reference, records[1][0])
		require.Equal(t, page.Images[0].Digest, records[1][1])
		require.Equal(t, "2", records[1][2])
		require.JSONEq(t, `["edge-a","edge-b"]`, records[1][3])
		empty := readPage("?offset=10")
		require.Equal(t, page.Coverage, empty.Coverage)
		require.NotNil(t, empty.Images)
		require.Empty(t, empty.Images)
		require.False(t, empty.HasMore)
	})

	t.Run("validates input", func(t *testing.T) {
		for _, query := range []string{"?limit=0", "?limit=101", "?offset=-1", "?format=xml", "?offset=abc"} {
			require.Equal(t, http.StatusBadRequest, request(query).Code, query)
		}
	})

	t.Run("a newer empty heartbeat supersedes the old image", func(t *testing.T) {
		insertFleetInventoryReport(t, tx, "edge-b", Complete, 0)
		page := readPage("?group=west&image=stable")
		require.Len(t, page.Images, 1)
		require.Equal(t, []string{"edge-a"}, page.Images[0].Satellites)
		require.EqualValues(t, 1, page.Images[0].SatelliteCount)
		require.Equal(t, FleetInventoryCoverage{Total: 3, Complete: 2, Stale: 1}, page.Coverage)
	})
}

func seedFleetInventory(t *testing.T, tx *sql.Tx) {
	t.Helper()
	_, err := tx.ExecContext(t.Context(), `
		INSERT INTO users (username, password_hash, role) VALUES ('fleet-operator', 'unused', 'admin');
		INSERT INTO sessions (user_id, token, expires_at)
		    SELECT id, 'fleet-test-session', NOW() + INTERVAL '1 hour' FROM users;
		INSERT INTO satellites (name, heartbeat_interval)
		    SELECT name, '@every 00h00m30s'
		    FROM unnest(ARRAY['edge-a','edge-b','edge-stale','edge-legacy','edge-never']) AS name;
		INSERT INTO groups (group_name, registry_url, projects)
		    VALUES ('west', 'https://west.example.com', '{}'), ('east', 'https://east.example.com', '{}');
		INSERT INTO satellite_groups (satellite_id, group_id)
		    SELECT s.id, g.id FROM satellites s CROSS JOIN groups g
		    WHERE (g.group_name = 'west' AND s.name IN ('edge-a', 'edge-b', 'edge-stale'))
		       OR (g.group_name = 'east' AND s.name IN ('edge-a', 'edge-legacy'));
	`)
	require.NoError(t, err)
	refs := []string{
		"team/app:blue@" + digestFor("a"),
		"team/app:stable@" + digestFor("a"),
		"team/app:blue@" + digestFor("b"),
		"registry.example:5000/team/app:blue@" + digestFor("a"),
	}
	for i, ref := range refs {
		_, err := tx.ExecContext(t.Context(), `INSERT INTO artifacts (id, reference, size_bytes) VALUES ($1, $2, 123)`, i+1, ref)
		require.NoError(t, err)
	}
	insertFleetInventoryReport(t, tx, "edge-a", Complete, 0, 1, 2, 3, 4)
	insertFleetInventoryReport(t, tx, "edge-b", Partial, 0, 2)
	insertFleetInventoryReport(t, tx, "edge-stale", Complete, 2*time.Minute, 1)
	insertFleetInventoryReport(t, tx, "edge-legacy", "", 0, 1)
}

func insertFleetInventoryReport(t *testing.T, tx *sql.Tx, name string, coverage SatelliteStatusRequestCachedImagesStatus, age time.Duration, ids ...int32) {
	t.Helper()
	var satID int32
	require.NoError(t, tx.QueryRowContext(t.Context(), `SELECT id FROM satellites WHERE name = $1`, name).Scan(&satID))
	artifactIDs := append([]int32{}, ids...)
	_, err := database.New(tx).InsertSatelliteStatus(t.Context(), database.InsertSatelliteStatusParams{
		SatelliteID: satID, ReportedAt: time.Now().UTC().Add(-age), ArtifactIds: artifactIDs,
		CachedImagesStatus: sql.NullString{String: string(coverage), Valid: coverage != ""},
	})
	require.NoError(t, err)
}

func digestFor(hexDigit string) string {
	return "sha256:" + strings.Repeat(hexDigit, 64)
}

func TestFleetInventoryCSVQuotesReference(t *testing.T) {
	rec := httptest.NewRecorder()
	writeFleetImagesCSV(rec, []FleetCachedImage{{Reference: "=image", Satellites: []string{"edge,one"}}})
	records, err := csv.NewReader(strings.NewReader(rec.Body.String())).ReadAll()
	require.NoError(t, err)
	require.Len(t, records, 2)
	require.Equal(t, "'=image", records[1][0])
	require.JSONEq(t, `["edge,one"]`, records[1][3])
}

func TestFleetInventoryDatabaseError(t *testing.T) {
	srv, mock := newMockServer(t)
	mock.ExpectQuery("WITH scoped_reports").WillReturnError(sql.ErrConnDone)
	rec := httptest.NewRecorder()
	srv.GetFleetImageDistribution(rec, httptest.NewRequest(http.MethodGet, fleetInventoryPath, nil), GetFleetImageDistributionParams{})
	require.Equal(t, http.StatusInternalServerError, rec.Code)
	require.NoError(t, mock.ExpectationsWereMet())
}

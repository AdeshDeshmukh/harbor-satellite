package server

import (
	"bytes"
	"encoding/csv"
	"encoding/json"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode"

	"github.com/container-registry/harbor-satellite/internal/groundcontrol/database"
	"github.com/container-registry/harbor-satellite/internal/shared/inventory"
)

const (
	defaultFleetPageSize = 50
	maxFleetPageSize     = 100
)

func (s *Server) GetFleetImageDistribution(w http.ResponseWriter, r *http.Request, params GetFleetImageDistributionParams) {
	limit := int32(defaultFleetPageSize)
	if params.Limit != nil {
		limit = *params.Limit
	}
	if limit < 1 || limit > maxFleetPageSize || params.Offset < 0 {
		WriteJSONError(w, "limit must be between 1 and 100 and offset must be nonnegative", http.StatusBadRequest)
		return
	}
	if len(params.Group) > 255 || len(params.Satellite) > 255 || len(params.Image) > inventory.MaxReferenceBytes {
		WriteJSONError(w, "fleet image filter is too long", http.StatusBadRequest)
		return
	}
	if params.Format != "" && params.Format != "json" && params.Format != "csv" {
		WriteJSONError(w, "format must be json or csv", http.StatusBadRequest)
		return
	}

	rows, err := s.dbQueries.ListFleetImageDistribution(r.Context(), database.ListFleetImageDistributionParams{
		GroupName:     params.Group,
		SatelliteName: params.Satellite,
		ImageFilter:   params.Image,
		PageSize:      limit + 1,
		PageOffset:    params.Offset,
	})
	if err != nil {
		log.Printf("Failed to list fleet image distribution: %v", err)
		WriteJSONError(w, "failed to load fleet image distribution", http.StatusInternalServerError)
		return
	}

	page := fleetDistributionPage(rows, limit, params.Offset)
	w.Header().Set("X-Has-More", strconv.FormatBool(page.HasMore))
	if params.Format == "csv" {
		writeFleetImagesCSV(w, page.Images)
		return
	}
	WriteJSONResponse(w, http.StatusOK, page)
}

func fleetDistributionPage(rows []database.ListFleetImageDistributionRow, limit, offset int32) FleetImageDistributionResponse {
	page := FleetImageDistributionResponse{
		Images:  make([]FleetCachedImage, 0, min(len(rows), int(limit))),
		Limit:   limit,
		Offset:  offset,
		HasMore: len(rows) > int(limit),
	}
	if len(rows) == 0 {
		return page
	}

	first := rows[0]
	page.Coverage = FleetInventoryCoverage{
		Total: first.Total, Complete: first.Complete, Partial: first.Partial, Stale: first.Stale, Unknown: first.Unknown,
	}
	for _, row := range rows[:min(len(rows), int(limit))] {
		// An empty page still returns one row with the coverage totals.
		if row.Digest == "" {
			break
		}
		page.Images = append(page.Images, FleetCachedImage{
			Reference: row.Reference, Digest: row.Digest, SatelliteCount: row.SatelliteCount,
			Satellites: row.Satellites, LastSeen: row.LastSeen.UTC(),
		})
	}
	return page
}

func writeFleetImagesCSV(w http.ResponseWriter, images []FleetCachedImage) {
	var body bytes.Buffer
	if err := encodeFleetImagesCSV(&body, images); err != nil {
		log.Printf("Failed to encode fleet image CSV: %v", err)
		WriteJSONError(w, "failed to export fleet image distribution", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/csv; charset=utf-8")
	w.Header().Set("Content-Disposition", `attachment; filename="fleet-image-distribution.csv"`)
	if _, err := w.Write(body.Bytes()); err != nil {
		log.Printf("Failed to write fleet image CSV: %v", err)
	}
}

func encodeFleetImagesCSV(body *bytes.Buffer, images []FleetCachedImage) error {
	writer := csv.NewWriter(body)
	if err := writer.Write([]string{"reference", "digest", "satellite_count", "satellites", "last_seen"}); err != nil {
		return err
	}
	for _, image := range images {
		satellites, err := json.Marshal(image.Satellites)
		if err != nil {
			return err
		}
		reference := image.Reference
		// Avoid interpreting a user-provided reference as a spreadsheet formula.
		if trimmed := strings.TrimLeftFunc(reference, unicode.IsSpace); trimmed != "" && strings.ContainsRune("=+-@", rune(trimmed[0])) {
			reference = "'" + reference
		}
		if err := writer.Write([]string{
			reference, image.Digest, strconv.FormatInt(image.SatelliteCount, 10),
			string(satellites), image.LastSeen.Format(time.RFC3339Nano),
		}); err != nil {
			return err
		}
	}
	writer.Flush()
	return writer.Error()
}

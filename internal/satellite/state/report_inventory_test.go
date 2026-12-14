package state

import (
	"encoding/json"
	"testing"

	"github.com/container-registry/harbor-satellite/internal/shared/inventory"
	"github.com/stretchr/testify/require"
)

func TestEmptyHeartbeatInventoryJSON(t *testing.T) {
	complete, err := json.Marshal(StatusReportParams{
		CachedImages:       []inventory.Image{},
		CachedImagesStatus: inventory.Complete,
	})
	require.NoError(t, err)
	require.Contains(t, string(complete), `"cached_images":[]`)
	require.Contains(t, string(complete), `"cached_images_status":"complete"`)

	unknown, err := json.Marshal(StatusReportParams{})
	require.NoError(t, err)
	require.NotContains(t, string(unknown), `"cached_images"`)
	require.NotContains(t, string(unknown), `"cached_images_status"`)
}

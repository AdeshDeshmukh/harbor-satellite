package state

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/container-registry/harbor-satellite/internal/satellite/store"
	specs "github.com/opencontainers/image-spec/specs-go"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/content/oci"
)

func TestHeartbeatReportsPublishedOCIImage(t *testing.T) {
	ctx := testContext()
	root := t.TempDir()
	layout, err := oci.New(root)
	require.NoError(t, err)
	configBytes := []byte(`{"architecture":"arm64","os":"linux"}`)
	imageConfig := content.NewDescriptorFromBytes(v1.MediaTypeImageConfig, configBytes)
	require.NoError(t, layout.Push(ctx, imageConfig, bytes.NewReader(configBytes)))
	manifestBytes, err := json.Marshal(v1.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: v1.MediaTypeImageManifest,
		Config:    imageConfig,
		Layers:    []v1.Descriptor{},
	})
	require.NoError(t, err)
	manifest := content.NewDescriptorFromBytes(v1.MediaTypeImageManifest, manifestBytes)
	const reference = "team/app:latest"
	require.NoError(t, layout.Push(ctx, manifest, bytes.NewReader(manifestBytes)))
	require.NoError(t, layout.Tag(ctx, manifest, reference))
	localStore, err := store.NewOCIStore(root)
	require.NoError(t, err)
	_, err = localStore.Pull(ctx, store.Artifact{Name: "team/app", Tag: "latest"}, store.PullResourceManifest)
	require.NoError(t, err)

	reports := make(chan StatusReportParams, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var report StatusReportParams
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		reports <- report
		if _, err := w.Write([]byte(`{}`)); err != nil {
			t.Error(err)
		}
	}))
	t.Cleanup(srv.Close)
	process := NewStatusReportingProcess(newReportingTestCM(t, srv.URL), nil, localStore)
	require.NoError(t, process.Execute(ctx))
	received := <-reports
	require.Equal(t, "complete", received.CachedImagesStatus)
	require.Len(t, received.CachedImages, 1)
	require.Equal(t, reference+"@"+manifest.Digest.String(), received.CachedImages[0].Reference)
	require.Equal(t, 1, received.ImageCount)

	require.NoError(t, localStore.Delete(ctx, []store.Artifact{{Name: "team/app", Tag: "latest"}}))
	require.NoError(t, process.Execute(ctx))
	received = <-reports
	require.Equal(t, "complete", received.CachedImagesStatus)
	require.NotNil(t, received.CachedImages, "an empty complete inventory must be sent as []")
	require.Empty(t, received.CachedImages)
	require.Zero(t, received.ImageCount)
}

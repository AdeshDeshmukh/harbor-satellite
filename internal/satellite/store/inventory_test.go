package store

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/container-registry/harbor-satellite/internal/shared/inventory"
	specs "github.com/opencontainers/image-spec/specs-go"
	v1 "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/stretchr/testify/require"
	"oras.land/oras-go/v2/content"
)

func TestOCIInventoryOnlyReportsPublishedImages(t *testing.T) {
	ctx := context.Background()
	remote, payload, manifest, _, layer := testArtifact(t)
	local, err := NewOCIStore(t.TempDir())
	require.NoError(t, err)
	artifact := Artifact{Name: "team/app", Tag: "latest"}
	target, err := remote.targetFor(artifact)
	require.NoError(t, err)
	staged, err := local.stage(ctx, remote, target, artifact)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, staged.cleanup()) })

	before, err := local.Inventory(ctx, "")
	require.NoError(t, err)
	require.True(t, before.Complete)
	require.NotNil(t, before.Images)
	require.Empty(t, before.Images)

	blob := Artifact{Name: "team/app", Digest: layer.Digest.String()}
	require.NoError(t, local.Replicate(ctx, remote, []Artifact{blob, artifact}))
	snapshot, err := local.Inventory(ctx, "")
	require.NoError(t, err)
	require.True(t, snapshot.Complete)
	require.Len(t, snapshot.Images, 1)
	require.Equal(t, "team/app:latest@"+manifest.Digest.String(), snapshot.Images[0].Reference)
	var image v1.Manifest
	require.NoError(t, json.Unmarshal(payload, &image))
	require.Equal(t, layer.Size+image.Config.Size, snapshot.Images[0].SizeBytes)

	require.NoError(t, local.Delete(ctx, []Artifact{artifact}))
	after, err := local.Inventory(ctx, "")
	require.NoError(t, err)
	require.True(t, after.Complete)
	require.Empty(t, after.Images, "a retained standalone blob is not an image")
}

func TestOCIInventoryIndexAndDigestReference(t *testing.T) {
	ctx := context.Background()
	remote, _, manifest, _, _ := testArtifact(t)
	local, err := NewOCIStore(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, local.Replicate(ctx, remote, []Artifact{{Name: "team/app", Tag: "latest"}}))
	indexBytes, err := json.Marshal(v1.Index{
		Versioned: specs.Versioned{SchemaVersion: 2},
		MediaType: v1.MediaTypeImageIndex,
		Manifests: []v1.Descriptor{manifest},
	})
	require.NoError(t, err)
	index := content.NewDescriptorFromBytes(v1.MediaTypeImageIndex, indexBytes)
	require.NoError(t, local.store.Push(ctx, index, bytes.NewReader(indexBytes)))
	reference := "team/index@" + index.Digest.String()
	require.NoError(t, local.store.Tag(ctx, index, reference))

	snapshot, err := local.Inventory(ctx, "")
	require.NoError(t, err)
	require.True(t, snapshot.Complete)
	require.Len(t, snapshot.Images, 2)
	require.Equal(t, reference, snapshot.Images[1].Reference)
	require.Equal(t, snapshot.Images[0].SizeBytes, snapshot.Images[1].SizeBytes)
}

func TestOCIInventoryMissingBlobIsPartial(t *testing.T) {
	ctx := context.Background()
	remote, _, _, _, layer := testArtifact(t)
	local, err := NewOCIStore(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, local.Replicate(ctx, remote, []Artifact{{Name: "team/app", Tag: "latest"}}))
	require.NoError(t, os.Remove(filepath.Join(local.root, v1.ImageBlobsDir, layer.Digest.Algorithm().String(), layer.Digest.Encoded())))

	snapshot, err := local.Inventory(ctx, "")
	require.NoError(t, err)
	require.False(t, snapshot.Complete)
	require.Empty(t, snapshot.Images)
}

func TestOCIInventoryRotatesBoundedReports(t *testing.T) {
	ctx := context.Background()
	remote, _, manifest, _, _ := testArtifact(t)
	local, err := NewOCIStore(t.TempDir())
	require.NoError(t, err)
	require.NoError(t, local.Replicate(ctx, remote, []Artifact{{Name: "team/app", Tag: "latest"}}))
	local.store.AutoSaveIndex = false
	for i := range inventory.MaxImages {
		require.NoError(t, local.store.Tag(ctx, manifest, fmt.Sprintf("team/app:%03d", i)))
	}
	require.NoError(t, local.store.SaveIndex())

	first, err := local.Inventory(ctx, "")
	require.NoError(t, err)
	require.False(t, first.Complete)
	require.Len(t, first.Images, inventory.MaxImages)
	second, err := local.Inventory(ctx, first.Cursor)
	require.NoError(t, err)
	require.False(t, second.Complete)
	require.Len(t, second.Images, inventory.MaxImages)
	require.Equal(t, "team/app:latest@"+manifest.Digest.String(), second.Images[0].Reference)
}

func TestOCIInventoryDuringPublicationAndDeletion(t *testing.T) {
	ctx := t.Context()
	remote, _, manifest, _, _ := testArtifact(t)
	local, err := NewOCIStore(t.TempDir())
	require.NoError(t, err)
	artifact := Artifact{Name: "team/app", Tag: "latest"}

	result := make(chan error, 1)
	go func() {
		for range 8 {
			if err := local.Replicate(ctx, remote, []Artifact{artifact}); err != nil {
				result <- err
				return
			}
			if err := local.Delete(ctx, []Artifact{artifact}); err != nil {
				result <- err
				return
			}
		}
		result <- nil
	}()
	for range 30 {
		snapshot, err := local.Inventory(ctx, "")
		if err != nil {
			require.ErrorContains(t, err, "snapshot busy")
			continue
		}
		for _, image := range snapshot.Images {
			require.Equal(t, "team/app:latest@"+manifest.Digest.String(), image.Reference)
		}
	}
	require.NoError(t, <-result)
}

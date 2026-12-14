package store

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/container-registry/harbor-satellite/internal/shared/inventory"
	digest "github.com/opencontainers/go-digest"
	ocispec "github.com/opencontainers/image-spec/specs-go/v1"
)

const (
	maxInventoryGraphNodes = 4096
	maxInventoryManifest   = 4 << 20
)

// InventorySnapshot contains a bounded sample of published image references.
type InventorySnapshot struct {
	Images   []inventory.Image
	Cursor   string
	Complete bool
}

type inventoryRoot struct {
	reference  string
	descriptor ocispec.Descriptor
}

// Inventory reads published roots from the serving store and checks their local graphs.
// The cursor rotates bounded reports through the published references.
func (s *OCIStore) Inventory(ctx context.Context, after string) (InventorySnapshot, error) {
	roots, complete, err := s.inventoryRoots(ctx, after)
	if err != nil {
		return InventorySnapshot{}, err
	}

	snapshot := InventorySnapshot{Images: make([]inventory.Image, 0, len(roots)), Complete: complete}
	sizes := make(map[digest.Digest]int64)
	seen := make(map[string]struct{}, len(roots))
	for _, root := range roots {
		if ctx.Err() != nil {
			snapshot.Complete = false
			break
		}
		snapshot.Cursor = root.reference
		if !inventoryManifest(root.descriptor.MediaType) {
			continue
		}

		reference := root.reference
		if _, suffix, hasDigest := strings.Cut(reference, "@"); hasDigest {
			if suffix != root.descriptor.Digest.String() {
				snapshot.Complete = false
				continue
			}
		} else {
			reference += "@" + root.descriptor.Digest.String()
		}
		if !inventory.ValidReference(reference) {
			snapshot.Complete = false
			continue
		}

		if _, ok := seen[reference]; ok {
			continue
		}

		size, ok := sizes[root.descriptor.Digest]
		if !ok {
			size, err = s.inventorySize(ctx, root.descriptor)
			if err != nil {
				snapshot.Complete = false
				continue
			}
			sizes[root.descriptor.Digest] = size
		}
		snapshot.Images = append(snapshot.Images, inventory.Image{Reference: reference, SizeBytes: size})
		seen[reference] = struct{}{}
	}
	return snapshot, nil
}

func (s *OCIStore) inventoryRoots(ctx context.Context, after string) ([]inventoryRoot, bool, error) {
	// Retagging and deletion take the same lock. Let a busy writer keep going
	// and release the lock before walking graphs or reading files.
	if !s.mu.TryRLock() {
		return nil, false, errors.New("OCI inventory snapshot busy")
	}
	defer s.mu.RUnlock()

	var tags []string
	if err := s.store.Tags(ctx, "", func(page []string) error {
		tags = append(tags, page...)
		return ctx.Err()
	}); err != nil {
		return nil, false, err
	}
	count := min(len(tags), inventory.MaxImages)
	complete := len(tags) == count
	first := sort.Search(len(tags), func(i int) bool { return tags[i] > after })
	roots := make([]inventoryRoot, 0, count)
	for offset := range count {
		if err := ctx.Err(); err != nil {
			return roots, false, nil
		}
		ref := tags[(first+offset)%len(tags)]
		desc, err := s.store.Resolve(ctx, ref)
		if err != nil {
			complete = false
			continue
		}
		roots = append(roots, inventoryRoot{reference: ref, descriptor: desc})
	}
	return roots, complete, nil
}

func (s *OCIStore) inventorySize(ctx context.Context, root ocispec.Descriptor) (int64, error) {
	var size int64
	var nodes int
	err := walkDescriptorGraph(ctx, s.store, root, func(desc ocispec.Descriptor) error {
		nodes++
		if nodes > maxInventoryGraphNodes {
			return errors.New("OCI inventory graph exceeds node limit")
		}
		if err := desc.Digest.Validate(); err != nil {
			return err
		}
		path := filepath.Join(s.root, ocispec.ImageBlobsDir, desc.Digest.Algorithm().String(), desc.Digest.Encoded())
		info, err := os.Stat(path)
		if err != nil {
			return err
		}
		if !info.Mode().IsRegular() || info.Size() != desc.Size {
			return fmt.Errorf("invalid local content for %s", desc.Digest)
		}
		if inventoryManifest(desc.MediaType) {
			if desc.Size > maxInventoryManifest {
				return errors.New("OCI inventory manifest exceeds size limit")
			}
			return nil
		}
		if desc.Size > math.MaxInt64-size {
			return errors.New("OCI inventory size overflow")
		}
		size += desc.Size
		return nil
	})
	return size, err
}

func inventoryManifest(mediaType string) bool {
	switch mediaType {
	case ocispec.MediaTypeImageManifest, ocispec.MediaTypeImageIndex,
		"application/vnd.docker.distribution.manifest.v2+json",
		"application/vnd.docker.distribution.manifest.list.v2+json":
		return true
	default:
		return false
	}
}

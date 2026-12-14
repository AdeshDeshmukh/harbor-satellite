// Package inventory defines cached image data exchanged in Satellite heartbeats.
package inventory

import (
	"strings"
	"unicode"
	"unicode/utf8"

	digest "github.com/opencontainers/go-digest"
)

const (
	Complete = "complete"
	Partial  = "partial"

	MaxImages         = 256
	MaxReferenceBytes = 512
)

// Image identifies a published image by reference and digest.
type Image struct {
	Reference string `json:"reference"`
	SizeBytes int64  `json:"size_bytes"`
}

// ValidReference reports whether a named digest can be stored as inventory data.
func ValidReference(reference string) bool {
	name, dgst, _ := strings.Cut(reference, "@")
	return len(reference) <= MaxReferenceBytes && name != "" &&
		utf8.ValidString(name) && strings.IndexFunc(name, unicode.IsControl) < 0 &&
		digest.Digest(dgst).Validate() == nil
}

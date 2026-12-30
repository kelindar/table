package version

import (
	"context"
	"errors"
	"fmt"
	"io/fs"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/store"
)

// Object tags identify the on-disk checkpoint root and live coverage.
const (
	LiveRootTag = 19
	CoverageTag = 12
)

// Root is published in checkpoint.bin for both compaction and
// retention. Last survives removal of the final entry and prevents ABA.
type Root[V ~uint64] struct {
	Head     checkpoint.Pointer
	Last     V
	Index    checkpoint.Pointer
	Coverage checkpoint.Pointer // Live-only, never retained by a pin.
	Released V                  // Count of successful releases, including those between polls.
	Swept    V                  // Last release covered by a completed cleanup.
}

func (root Root[V]) validIndex() bool {
	return root.Last != 0 && root.Swept <= root.Released && root.Released <= root.Last && ValidParts(root.Index) && ValidParts(root.Coverage) && (root.Coverage.ID == "" || root.Head.ID != "")
}

// PendingRelease reports the latest release still awaiting cleanup.
func (root Root[V]) PendingRelease() V {
	if root.Swept == root.Released {
		return 0
	}
	return root.Released
}

// Encode publishes one layout for both live and versioned tables.
func (root Root[V]) Encode() ([]byte, error) {
	return codec.Pack(LiveRootTag, root)
}

// DecodeRoot validates the live checkpoint and retention metadata.
func DecodeRoot[V ~uint64](data []byte) (Root[V], bool) {
	var root Root[V]
	if codec.Unpack(LiveRootTag, data, &root) != nil {
		return Root[V]{}, false
	}
	if root.Last == 0 {
		return root, identity.Valid(root.Head.ID) && root == (Root[V]{Head: root.Head})
	}
	return root, root.validIndex() && (root.Head == (checkpoint.Pointer{}) || identity.Valid(root.Head.ID))
}

// ReadRoot loads the current generation and its conditional write token.
func ReadRoot[V ~uint64](ctx context.Context, objects store.Objects, key string) (Root[V], string, error) {
	if err := ctx.Err(); err != nil {
		return Root[V]{}, "", err
	}
	data, etag, err := objects.ReadVersion(ctx, key)
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return Root[V]{}, "", nil
	case err != nil:
		return Root[V]{}, "", fmt.Errorf("table: read checkpoint: %w", err)
	}
	root, ok := DecodeRoot[V](data)
	if !ok {
		return Root[V]{}, "", codec.StorageError(data, checkpoint.ErrInvalidSegment, 4, 6, 8, 11)
	}
	return root, etag, nil
}

// Publish conditionally creates or replaces the durable root.
func (root Root[V]) Publish(ctx context.Context, objects store.Objects, key, etag string) (string, bool, error) {
	data, err := root.Encode()
	if err != nil {
		return "", false, err
	}
	if etag == "" {
		return objects.Create(ctx, key, data)
	}
	return objects.Replace(ctx, key, etag, data)
}

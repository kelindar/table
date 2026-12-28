package version

import (
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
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

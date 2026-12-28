package version

import (
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
)

// Object tags identify the on-disk checkpoint root and live coverage.
const (
	objectCheckpointPointer = 4
	objectRoot              = 8
	previousRoot            = 11
	LiveRootTag             = 19
	CoverageTag             = 12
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

// DecodeRoot accepts pointer-only checkpoints and all published root layouts.
func DecodeRoot[V ~uint64](data []byte) (Root[V], bool) {
	var root Root[V]
	switch {
	case codec.Unpack(LiveRootTag, data, &root) == nil:
		if root.Last == 0 {
			return root, identity.Valid(root.Head.ID) && root == (Root[V]{Head: root.Head})
		}
		return root, root.validIndex() && (root.Head == (checkpoint.Pointer{}) || identity.Valid(root.Head.ID))
	case codec.Unpack(objectCheckpointPointer, data, &root.Head.ID) == nil:
	case codec.Unpack(checkpoint.ShardedPointerTag, data, &root.Head) == nil && root.Head.Parts > 0:
	case root.decode(data) && root.validIndex():
		if root.Head == (checkpoint.Pointer{}) {
			return root, true
		}
	default:
		return Root[V]{}, false
	}
	if !identity.Valid(root.Head.ID) {
		return Root[V]{}, false
	}
	return root, true
}

func (root *Root[V]) decode(data []byte) bool {
	if codec.Unpack(previousRoot, data, root) == nil {
		return true
	}
	// Older live roots ended after Released or Coverage.
	var unswept struct {
		Head            checkpoint.Pointer
		Last            V
		Index, Coverage checkpoint.Pointer
		Released        V
	}
	if codec.Unpack(previousRoot, data, &unswept) == nil {
		*root = Root[V]{Head: unswept.Head, Last: unswept.Last, Index: unswept.Index, Coverage: unswept.Coverage, Released: unswept.Released}
		return true
	}
	var previous struct {
		Head            checkpoint.Pointer
		Last            V
		Index, Coverage checkpoint.Pointer
	}
	if codec.Unpack(previousRoot, data, &previous) == nil {
		*root = Root[V]{Head: previous.Head, Last: previous.Last, Index: previous.Index, Coverage: previous.Coverage}
		return true
	}
	var old struct {
		Head  checkpoint.Pointer
		Last  V
		Index checkpoint.Pointer
	}
	if codec.Unpack(objectRoot, data, &old) != nil {
		return false
	}
	root.Head, root.Last, root.Index = old.Head, old.Last, old.Index
	return true
}

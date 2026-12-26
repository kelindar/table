// Package checkpoint describes immutable checkpoint objects and their hash ranges.
package checkpoint

import (
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"slices"
	"sort"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/zeebo/xxh3"
)

const (
	// ShardedPointerTag identifies a multipart pointer.
	ShardedPointerTag = 6
	// ManifestTag identifies the shard list and metadata.
	ManifestTag = 7
	// Target is the preferred maximum shard size in bytes.
	Target = 8 << 20
)

// Pointer identifies a checkpoint generation. A zero part count denotes the original v9 single-object checkpoint.
type Pointer struct {
	ID    string
	Parts uint32
}

// Manifest lists the ranges covered by a checkpoint.
type Manifest struct {
	Meta   codec.Checkpoint // Only single-object snapshots carry rows here.
	Shards []Shard
	// Appended so earlier readers can still decode the original fields.
	ParentID string
}

// Shard identifies one immutable range of row hashes.
type Shard struct {
	End uint64 // Inclusive upper bound on the row ID hash.
	ID  string
}

// Start derives the first hash from the previous inclusive end.
func Start(shards []Shard, i int) uint64 {
	if i == 0 {
		return 0
	}
	return shards[i-1].End + 1
}

// Changed returns indices in next that need loading. A split can shift every later index.
// Reuse an immutable object only if both ends of its range still match.
func Changed(old, next []Shard) []int {
	var changed []int
	j := 0
	for i, part := range next {
		for j < len(old) && old[j].End < part.End {
			j++
		}
		if j == len(old) || old[j] != part || Start(old, j) != Start(next, i) {
			changed = append(changed, i)
		}
	}
	return changed
}

// Index locates the range containing the hash of id.
func Index(shards []Shard, id string) int {
	hash := xxh3.HashString(id)
	return sort.Search(len(shards), func(i int) bool { return shards[i].End >= hash })
}

// Part returns the object name of a numbered manifest part.
func (p Pointer) Part(i uint32) string {
	return fmt.Sprintf("%s.%d.bin", p.ID, i)
}

// Decode reads current and legacy manifest layouts.
func Decode(data []byte) (Manifest, error) {
	var m Manifest
	if err := codec.Unpack(ManifestTag, data, &m); err != nil {
		// Original v9 manifests end immediately after the shard list.
		var legacy struct {
			Meta   codec.Checkpoint
			Shards []Shard
		}
		if !errors.Is(err, io.EOF) || codec.Unpack(ManifestTag, data, &legacy) != nil {
			return Manifest{}, fmt.Errorf("table: decode checkpoint manifest: %w", err)
		}
		m = Manifest{Meta: legacy.Meta, Shards: legacy.Shards}
	}
	return m, nil
}

// Valid checks that distinct shards cover the full hash space.
func (m Manifest) Valid() bool {
	if len(m.Meta.Records) != 0 || len(m.Shards) == 0 || m.Shards[len(m.Shards)-1].End != math.MaxUint64 {
		return false
	}
	seen := make(map[string]bool, len(m.Shards))
	for i, s := range m.Shards {
		if !identity.Valid(s.ID) || seen[s.ID] || i > 0 && s.End <= m.Shards[i-1].End {
			return false
		}
		seen[s.ID] = true
	}
	return true
}

// Size budgets column slots at their original compressed frame sizes.
// A full table can exceed the codec's 32-bit frame length. Stop at a
// lower bound for large ranges and measure precisely near the split point.
func Size(c codec.Checkpoint) (int64, error) {
	var bytes, frames int64
	for id, r := range c.Records {
		if r.Base != nil {
			// codec.Size sees an empty payload. Allow for its length prefix.
			n := r.Base.FrameSize
			frames += int64(n) + int64((bits.Len32(n)-1)/7)
		}
		bytes += int64(len(id) + len(r.Payload) + len(r.Existence.Actor))
		if bytes+frames > Target && len(c.Records) > 1 {
			return bytes + frames, nil
		}
	}
	size, err := codec.Size(c)
	return size + frames, err
}

// Split moves the lower half of the occupied hash range out of records.
// Equal hashes cannot be split and leave records unchanged.
func Split(records map[string]codec.Record) (uint64, map[string]codec.Record) {
	if len(records) < 2 {
		return 0, nil
	}
	lo, hi := uint64(math.MaxUint64), uint64(0)
	for id := range records {
		h := xxh3.HashString(id)
		lo, hi = min(lo, h), max(hi, h)
	}
	if lo == hi {
		return 0, nil
	}
	mid := lo + (hi-lo)/2
	left := make(map[string]codec.Record, len(records)/2)
	for id, r := range records {
		if xxh3.HashString(id) <= mid {
			left[id] = r
			delete(records, id)
		}
	}
	return mid, left
}

// Unchanged reports whether publication can be skipped.
func (p Pointer) Unchanged(previous Manifest, names []string, objects int) bool {
	// A retry after an interrupted publication must still fence orphaned
	// objects with a fresh CAS, even when the rows have not changed.
	expected := max(1, int(p.Parts)) + len(previous.Shards)
	return p.ID != "" && objects == expected && (len(names) == 0 || slices.Equal(names, previous.Meta.Coverage))
}

// Frame compresses inline JSON rows in place before publication.
func Frame(records map[string]codec.Record) {
	for id, r := range records {
		if len(r.Payload) > 0 && r.Payload[0] == '{' {
			r.Payload = codec.Compress(r.Payload)
			records[id] = r
		}
	}
}

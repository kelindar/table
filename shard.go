package table

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math"
	"regexp"
	"slices"
	"sort"
	"strings"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/zeebo/xxh3"
)

const (
	objectShardedPointer = 6
	objectManifest       = 7
	shardTarget          = 8 << 20
)

// A zero part count denotes the original v9 single-object checkpoint.
type checkpointPointer struct {
	ID    string
	Parts uint32
}

type manifest struct {
	Meta   diskCheckpoint // Only single-object snapshots carry rows here.
	Shards []shard
	// Appended so earlier readers can still decode the original fields.
	ParentID string
}

type shard struct {
	End uint64 // Inclusive upper bound on the row ID hash.
	ID  string
}

// Each manifest stores only the inclusive end of a range.
func shardStart(shards []shard, i int) uint64 {
	if i == 0 {
		return 0
	}
	return shards[i-1].End + 1
}

// Walk both sorted manifests once. A split can shift every later index.
// Reuse an immutable object only if both ends of its range still match.
func changedShards(old, next []shard) []int {
	var changed []int
	j := 0
	for i, part := range next {
		for j < len(old) && old[j].End < part.End {
			j++
		}
		if j == len(old) || old[j] != part || shardStart(old, j) != shardStart(next, i) {
			changed = append(changed, i)
		}
	}
	return changed
}

func shardIndex(shards []shard, id string) int {
	hash := xxh3.HashString(id)
	return sort.Search(len(shards), func(i int) bool { return shards[i].End >= hash })
}

func (t *Table) readCheckpointPointer(ctx context.Context) (checkpointPointer, bool, string, error) {
	data, etag, err := t.store.storage.ReadVersion(ctx, t.key("checkpoint.bin"))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return checkpointPointer{}, false, "", nil
	case err != nil:
		return checkpointPointer{}, false, "", fmt.Errorf("table: read checkpoint: %w", err)
	}
	var head checkpointPointer
	if codec.Unpack(objectCheckpointPointer, data, &head.ID) != nil {
		if codec.Unpack(objectShardedPointer, data, &head) != nil || head.Parts == 0 {
			return checkpointPointer{}, false, "", ErrInvalidSegment
		}
	}
	if !identity.Valid(head.ID) {
		return checkpointPointer{}, false, "", ErrInvalidSegment
	}
	return head, true, etag, nil
}

func (p checkpointPointer) part(i uint32) string {
	return fmt.Sprintf("%s.%d.bin", p.ID, i)
}

func (t *Table) readManifest(ctx context.Context, head checkpointPointer, mode checkpointMode) (manifest, error) {
	switch {
	case head.ID == "":
		return manifest{Meta: diskCheckpoint{SchemaHash: t.hash, Records: make(map[string]recordState)}}, nil
	case head.Parts == 0:
		c, err := t.readCheckpointObject(ctx, head.ID, mode)
		return manifest{Meta: c}, err
	}
	var data []byte
	for i := range head.Parts {
		part, err := t.store.storage.Read(ctx, t.key("checkpoints/"+head.part(i)))
		if err != nil {
			return manifest{}, fmt.Errorf("table: read checkpoint manifest: %w", err)
		}
		if i == 0 {
			data = part
		} else {
			data = append(data, part...)
		}
	}
	return t.decodeManifest(data)
}

func (t *Table) decodeManifest(data []byte) (manifest, error) {
	var m manifest
	if err := codec.Unpack(objectManifest, data, &m); err != nil {
		// Original v9 manifests end immediately after the shard list.
		var legacy struct {
			Meta   diskCheckpoint
			Shards []shard
		}
		if !errors.Is(err, io.EOF) || codec.Unpack(objectManifest, data, &legacy) != nil {
			return manifest{}, fmt.Errorf("table: decode checkpoint manifest: %w", err)
		}
		m = manifest{Meta: legacy.Meta, Shards: legacy.Shards}
	}
	if len(m.Meta.Records) != 0 || len(m.Shards) == 0 || m.Shards[len(m.Shards)-1].End != math.MaxUint64 {
		return manifest{}, ErrInvalidSegment
	}
	if err := t.validateHeader(m.Meta); err != nil {
		return manifest{}, err
	}
	m.Meta.Records = nil
	seen := make(map[string]bool, len(m.Shards))
	for i, s := range m.Shards {
		switch {
		case !identity.Valid(s.ID), seen[s.ID], i > 0 && s.End <= m.Shards[i-1].End:
			return manifest{}, ErrInvalidSegment
		}
		seen[s.ID] = true
	}
	return m, nil
}

func (t *Table) readShard(ctx context.Context, m manifest, i int, mode checkpointMode) (map[string]recordState, error) {
	c, err := t.readCheckpointObject(ctx, m.Shards[i].ID, mode)
	if err != nil {
		return nil, err
	}
	if len(c.Coverage) != 0 || newer(c.MaxClock, m.Meta.MaxClock) {
		return nil, ErrInvalidSegment
	}
	start, end := shardStart(m.Shards, i), m.Shards[i].End
	for id := range c.Records {
		if h := xxh3.HashString(id); h < start || h > end {
			return nil, ErrInvalidSegment
		}
	}
	return c.Records, nil
}

func (t *Table) createPart(ctx context.Context, name string, data []byte) error {
	_, created, err := t.store.storage.Create(ctx, t.key("checkpoints/"+name), data)
	if err != nil {
		return fmt.Errorf("table: publish checkpoint object: %w", err)
	}
	if !created {
		return ErrCheckpointConflict
	}
	return nil
}

func (t *Table) writeManifest(ctx context.Context, m manifest) (checkpointPointer, []byte, error) {
	id, err := identity.New()
	if err != nil {
		return checkpointPointer{}, nil, err
	}
	head := checkpointPointer{ID: id}
	if len(m.Shards) == 0 {
		data, err := codec.Pack(objectCheckpoint, m.Meta)
		if err != nil {
			return head, nil, err
		}
		if err := t.createPart(ctx, id+".bin", data); err != nil {
			return head, nil, err
		}
		pointer, err := codec.Pack(objectCheckpointPointer, id)
		return head, pointer, err
	}
	data, err := codec.Pack(objectManifest, m)
	if err != nil {
		return head, nil, err
	}
	for part := range slices.Chunk(data, int(min(int64(len(data)), t.store.options.MaxObjectBytes))) {
		if err := t.createPart(ctx, head.part(head.Parts), part); err != nil {
			return head, nil, err
		}
		head.Parts++
	}
	pointer, err := codec.Pack(objectShardedPointer, head)
	return head, pointer, err
}

// A full table can exceed the codec's 32-bit frame length. Stop at a
// lower bound for large ranges and measure precisely near the split point.
func shardSize(c diskCheckpoint) (int64, error) {
	var bytes int64
	for id, r := range c.Records {
		bytes += int64(len(id) + len(r.Payload) + len(r.Existence.Actor))
		if bytes > shardTarget && len(c.Records) > 1 {
			return bytes, nil
		}
	}
	return codec.Size(c)
}

// Split only overflowing ranges. Taking the midpoint of the occupied hashes
// guarantees both children get rows, even for a very skewed distribution.
func (t *Table) writeShard(ctx context.Context, m *manifest, end uint64, records map[string]recordState, inline bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c := diskCheckpoint{SchemaHash: t.hash, MaxClock: m.Meta.MaxClock, Records: records}
	if inline {
		c.Coverage = m.Meta.Coverage
	}
	size, err := shardSize(c)
	if err != nil {
		return err
	}
	limit := t.store.options.MaxObjectBytes
	if inline && size <= min(limit, shardTarget) {
		m.Meta.Records = records
		return t.validateCheckpoint(m.Meta, keepFrames)
	}
	if inline {
		c.Coverage = nil
		size, err = shardSize(c)
		if err != nil {
			return err
		}
	}
	if size > min(limit, shardTarget) && len(records) > 1 {
		lo, hi := uint64(math.MaxUint64), uint64(0)
		for id := range records {
			h := xxh3.HashString(id)
			lo, hi = min(lo, h), max(hi, h)
		}
		if lo < hi {
			mid := lo + (hi-lo)/2
			left := make(map[string]recordState, len(records)/2)
			for id, r := range records {
				if xxh3.HashString(id) <= mid {
					left[id] = r
					delete(records, id)
				}
			}
			if err := t.writeShard(ctx, m, mid, left, false); err != nil {
				return err
			}
			return t.writeShard(ctx, m, end, records, false)
		}
	}
	if size > limit {
		return ErrTooLarge
	}
	if err := t.validateCheckpoint(c, keepFrames); err != nil {
		return err
	}
	data, err := codec.Pack(objectCheckpoint, c)
	if err != nil {
		return err
	}
	id, err := identity.New()
	if err != nil {
		return err
	}
	if err := t.createPart(ctx, id+".bin", data); err != nil {
		return err
	}
	m.Shards = append(m.Shards, shard{End: end, ID: id})
	return nil
}

// Only our generated IDs and numbered manifest parts are eligible for deletion.
var checkpointFile = regexp.MustCompile("^[a-zA-Z0-9_-]{21}[AQgw]([.][0-9]+)?[.]bin$")

func (t *Table) collect(ctx context.Context, entries []fs.DirEntry, head checkpointPointer, shards []shard) error {
	live := map[string]bool{head.ID: true}
	for _, s := range shards {
		live[s.ID] = true
	}
	for _, entry := range entries {
		name := entry.Name()
		id, _, _ := strings.Cut(name, ".")
		if entry.IsDir() || live[id] || !checkpointFile.MatchString(name) {
			continue
		}
		if err := t.store.storage.Delete(ctx, t.key("checkpoints/"+name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("table: collect checkpoint %q: %w", name, err)
		}
	}
	return nil
}

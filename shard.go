package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/row"
	"github.com/zeebo/xxh3"
)

func (t *Table) readCheckpointPointer(ctx context.Context) (checkpoint.Pointer, string, error) {
	root, etag, err := t.readRoot(ctx)
	return root.Head, etag, err
}

func (t *Table) readRoot(ctx context.Context) (tableRoot, string, error) {
	data, etag, err := t.store.storage.ReadVersion(ctx, t.key("checkpoint.bin"))
	var root tableRoot
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return root, "", nil
	case err != nil:
		return root, "", fmt.Errorf("table: read checkpoint: %w", err)
	case codec.Unpack(objectCheckpointPointer, data, &root.Head.ID) == nil:
	case codec.Unpack(checkpoint.ShardedPointerTag, data, &root.Head) == nil && root.Head.Parts > 0:
	case root.decode(data) && root.validIndex():
		if root.Head == (checkpoint.Pointer{}) {
			return root, etag, nil
		}
	default:
		return tableRoot{}, "", ErrInvalidSegment
	}
	if !identity.Valid(root.Head.ID) {
		return tableRoot{}, "", ErrInvalidSegment
	}
	return root, etag, nil
}

func (root *tableRoot) decode(data []byte) bool {
	if codec.Unpack(objectLiveRoot, data, root) == nil {
		return true
	}
	// Older live roots ended after Released or Coverage.
	var unswept struct {
		Head            checkpoint.Pointer
		Last            Version
		Index, Coverage checkpoint.Pointer
		Released        Version
	}
	if codec.Unpack(objectLiveRoot, data, &unswept) == nil {
		*root = tableRoot{Head: unswept.Head, Last: unswept.Last, Index: unswept.Index, Coverage: unswept.Coverage, Released: unswept.Released}
		return true
	}
	var previous struct {
		Head            checkpoint.Pointer
		Last            Version
		Index, Coverage checkpoint.Pointer
	}
	if codec.Unpack(objectLiveRoot, data, &previous) == nil {
		*root = tableRoot{Head: previous.Head, Last: previous.Last, Index: previous.Index, Coverage: previous.Coverage}
		return true
	}
	var old struct {
		Head  checkpoint.Pointer
		Last  Version
		Index checkpoint.Pointer
	}
	if codec.Unpack(objectRoot, data, &old) != nil {
		return false
	}
	root.Head, root.Last, root.Index = old.Head, old.Last, old.Index
	return true
}

func (t *Table) readCurrent(ctx context.Context, root tableRoot, mode row.Mode) (checkpoint.Manifest, error) {
	m, err := t.readManifest(ctx, root.Head, mode)
	if err == nil && root.Coverage.ID != "" {
		m.Meta.Coverage, err = t.coverage(ctx, root)
	}
	return m, err
}

func (t *Table) readManifest(ctx context.Context, head checkpoint.Pointer, mode row.Mode) (checkpoint.Manifest, error) {
	switch {
	case head.ID == "":
		return checkpoint.Manifest{Meta: diskCheckpoint{SchemaHash: t.hash, Records: make(map[string]recordState)}}, nil
	case head.Parts == 0:
		c, err := t.readCheckpointObject(ctx, head.ID, mode)
		return checkpoint.Manifest{Meta: c}, err
	}
	data, err := t.readParts(ctx, head)
	if err != nil {
		return checkpoint.Manifest{}, err
	}
	m, err := checkpoint.Decode(data)
	if err != nil {
		return checkpoint.Manifest{}, err
	}
	if !m.Valid() {
		return checkpoint.Manifest{}, ErrInvalidSegment
	}
	if err := checkpoint.ValidateHeader(m.Meta, t.hash); err != nil {
		return checkpoint.Manifest{}, err
	}
	m.Meta.Records = nil
	return m, nil
}

func (t *Table) readParts(ctx context.Context, head checkpoint.Pointer) ([]byte, error) {
	var data []byte
	for i := range head.Parts {
		part, err := t.store.storage.Read(ctx, t.key("checkpoints/"+head.Part(i)))
		if err != nil {
			return nil, fmt.Errorf("table: read checkpoint manifest: %w", err)
		}
		if i == 0 {
			data = part
		} else {
			data = append(data, part...)
		}
	}
	return data, nil
}

func (t *Table) readShard(ctx context.Context, m checkpoint.Manifest, i int, mode row.Mode) (map[string]recordState, error) {
	c, err := t.readCheckpointObject(ctx, m.Shards[i].ID, mode)
	if err != nil {
		return nil, err
	}
	if len(c.Coverage) != 0 || c.MaxClock.Newer(m.Meta.MaxClock) {
		return nil, ErrInvalidSegment
	}
	start, end := checkpoint.Start(m.Shards, i), m.Shards[i].End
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
		return errCheckpointConflict
	}
	return nil
}

func (t *Table) writeManifest(ctx context.Context, m checkpoint.Manifest) (checkpoint.Pointer, error) {
	if len(m.Shards) > 0 {
		return t.writeParts(ctx, checkpoint.ManifestTag, m)
	}
	id, err := identity.New()
	head := checkpoint.Pointer{ID: id}
	if err != nil {
		return head, err
	}
	data, err := t.packCheckpoint(m.Meta)
	if err != nil {
		return head, err
	}
	return head, t.createPart(ctx, id+".bin", data)
}

func (t *Table) writeParts(ctx context.Context, tag byte, value any) (checkpoint.Pointer, error) {
	id, err := identity.New()
	head := checkpoint.Pointer{ID: id}
	if err != nil {
		return head, err
	}
	data, err := codec.Pack(tag, value)
	if err != nil {
		return head, err
	}
	for part := range slices.Chunk(data, int(min(int64(len(data)), t.store.options.MaxObjectBytes))) {
		if err := t.createPart(ctx, head.Part(head.Parts), part); err != nil {
			t.discardParts(ctx, head)
			return checkpoint.Pointer{}, err
		}
		head.Parts++
	}
	return head, nil
}

// Remove only confirmed uploads that cannot become reachable. Readers
// racing a replaced index retry from the new root. Ambiguous publication
// and interrupted cleanup are left to the next checkpoint.
func (t *Table) discardParts(ctx context.Context, head checkpoint.Pointer) {
	for i := range head.Parts {
		if err := t.store.storage.Delete(ctx, t.key("checkpoints/"+head.Part(i))); err != nil {
			return
		}
	}
}

// Split only overflowing ranges.
func (t *Table) writeShard(ctx context.Context, m *checkpoint.Manifest, end uint64, records map[string]recordState, inline bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c := diskCheckpoint{SchemaHash: t.hash, MaxClock: m.Meta.MaxClock, Records: records}
	if inline {
		c.Coverage = m.Meta.Coverage
	}
	size, err := checkpoint.Size(c)
	if err != nil {
		return err
	}
	limit := t.store.options.MaxObjectBytes
	if inline && size <= min(limit, checkpoint.Target) {
		m.Meta.Records = records
		return t.validateCheckpoint(m.Meta, keepFrames)
	}
	if inline {
		c.Coverage = nil
		size, err = checkpoint.Size(c)
		if err != nil {
			return err
		}
	}
	if size > min(limit, checkpoint.Target) {
		if mid, left := checkpoint.Split(records); left != nil {
			if err := t.writeShard(ctx, m, mid, left, false); err != nil {
				return err
			}
			return t.writeShard(ctx, m, end, records, false)
		}
	}
	return t.publishShard(ctx, m, end, c, size)
}

func (t *Table) publishShard(ctx context.Context, m *checkpoint.Manifest, end uint64, c diskCheckpoint, size int64) error {
	if size > t.store.options.MaxObjectBytes {
		return ErrTooLarge
	}
	if err := t.validateCheckpoint(c, keepFrames); err != nil {
		return err
	}
	data, err := t.packCheckpoint(c)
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
	m.Shards = append(m.Shards, checkpoint.Shard{End: end, ID: id})
	return nil
}

// Only our generated IDs and numbered manifest parts are eligible for deletion.
var checkpointFile = regexp.MustCompile("^[a-zA-Z0-9_-]{21}[AQgw]([.][0-9]+)?[.]bin$")

func (t *Table) collect(ctx context.Context, entries []fs.DirEntry, live map[string]int, head checkpoint.Pointer, shards []checkpoint.Shard) error {
	live[head.ID] = 1
	for _, s := range shards {
		live[s.ID] = 1
	}
	for _, entry := range entries {
		name := entry.Name()
		id, _, _ := strings.Cut(name, ".")
		if entry.IsDir() || live[id] != 0 || !checkpointFile.MatchString(name) {
			continue
		}
		if err := t.store.storage.Delete(ctx, t.key("checkpoints/"+name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("table: collect checkpoint %q: %w", name, err)
		}
	}
	return nil
}

package checkpoint

import (
	"context"
	"fmt"
	"path"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/zeebo/xxh3"
)

// Store reads and writes immutable checkpoints for one table.
type Store struct {
	Paged bool
	Parts
	Fields        map[string]schema.Definition
	Hash          uint64
	MaxRowBytes   int64
	MaxValueBytes int
}

func (t Store) readObject(ctx context.Context, id string, mode row.Mode) (codec.Checkpoint, error) {
	data, err := t.Bucket.Read(ctx, path.Join(t.Dir, id+".bin"))
	if err != nil {
		return codec.Checkpoint{}, fmt.Errorf("table: read checkpoint object: %w", err)
	}
	return t.unpackObject(data, mode)
}

func (t Store) unpackObject(data []byte, mode row.Mode) (codec.Checkpoint, error) {
	if len(data) > 5 && data[5] == ObjectColumns {
		return t.UnpackColumns(data)
	}
	var checkpoint codec.Checkpoint
	if err := codec.Unpack(ObjectRows, data, &checkpoint); err != nil {
		return codec.Checkpoint{}, fmt.Errorf("table: decode checkpoint object: %w", err)
	}
	if err := t.Validate(checkpoint, mode); err != nil {
		return codec.Checkpoint{}, err
	}
	return checkpoint, nil
}

// Validate checks a snapshot against the configured schema and size limits.
func (t Store) Validate(c codec.Checkpoint, mode row.Mode) error {
	if err := ValidateHeader(c, t.Hash); err != nil {
		return err
	}
	return ValidateRows(c, t.Fields, t.MaxRowBytes, t.MaxValueBytes, mode)
}

// ReadManifest resolves inline and sharded checkpoints.
func (t Store) ReadManifest(ctx context.Context, head Pointer, mode row.Mode) (Manifest, error) {
	switch {
	case head.ID == "":
		return Manifest{Meta: codec.Checkpoint{SchemaHash: t.Hash, Records: make(map[string]codec.Record)}}, nil
	case head.Parts == 0:
		c, err := t.readObject(ctx, head.ID, mode)
		return Manifest{Meta: c}, err
	}
	data, err := t.Read(ctx, head)
	if err != nil {
		return Manifest{}, err
	}
	return t.decodeManifest(data)
}

func (t Store) decodeManifest(data []byte) (Manifest, error) {
	m, err := Decode(data)
	if err != nil {
		return Manifest{}, err
	}
	if !m.Valid() {
		return Manifest{}, ErrInvalidSegment
	}
	if err := ValidateHeader(m.Meta, t.Hash); err != nil {
		return Manifest{}, err
	}
	m.Meta.Records = nil
	return m, nil
}

// ReadShard verifies the records against their manifest range and clock.
func (t Store) ReadShard(ctx context.Context, m Manifest, i int, mode row.Mode) (map[string]codec.Record, error) {
	key := path.Join(t.Dir, m.Shards[i].ID+".bin")
	// The decoder owns the resulting columns. A scan can release its input
	// mapping as soon as this shard has been decoded.
	if t.Paged {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		switch view, err := store.MapObject(t.Bucket, key, t.Limit); {
		case err != nil:
			return nil, err
		case view != nil:
			defer view.Close()
			return t.decodeShard(ctx, m, i, mode, view.Data)
		}
	}
	data, err := t.Bucket.Read(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("table: read checkpoint object: %w", err)
	}
	return t.decodeShard(ctx, m, i, mode, data)
}

func (t Store) decodeShard(ctx context.Context, m Manifest, i int, mode row.Mode, data []byte) (map[string]codec.Record, error) {
	if len(data) > 5 && data[5] == objectBlocks {
		return t.unpackBlocks(ctx, data, m, i)
	}
	c, err := t.unpackObject(data, mode)
	if err != nil {
		return nil, err
	}
	if len(c.Coverage) != 0 || c.MaxClock.Newer(m.Meta.MaxClock) {
		return nil, ErrInvalidSegment
	}
	start, end := Start(m.Shards, i), m.Shards[i].End
	for id := range c.Records {
		if h := xxh3.HashString(id); h < start || h > end {
			return nil, ErrInvalidSegment
		}
	}
	return c.Records, nil
}

// WriteShard splits overflowing ranges and appends their objects to m.
func (t Store) WriteShard(ctx context.Context, m *Manifest, end uint64, records map[string]codec.Record, inline bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c := codec.Checkpoint{SchemaHash: t.Hash, MaxClock: m.Meta.MaxClock, Records: records}
	if inline {
		c.Coverage = m.Meta.Coverage
	}
	size, err := Size(c)
	if err != nil {
		return err
	}
	limit := t.Limit
	if inline && size <= min(limit, Target) {
		m.Meta.Records = records
		return t.Validate(m.Meta, row.KeepFrames)
	}
	if inline {
		c.Coverage = nil
		size, err = Size(c)
		if err != nil {
			return err
		}
	}
	// Keep individual reads small in dense local binary shards. The on-disk
	// directory remains identical, with fewer rows per block.
	if len(t.Fields) == 1 && store.IsFile(t.Bucket) {
		for _, d := range t.Fields {
			if d.Kind.Binary() {
				limit = min(limit, 3<<20)
			}
		}
	}
	if size > min(limit, Target) {
		if mid, left := Split(records); left != nil {
			if err := t.WriteShard(ctx, m, mid, left, false); err != nil {
				return err
			}
			return t.WriteShard(ctx, m, end, records, false)
		}
	}
	return t.publishShard(ctx, m, end, c, size)
}

func (t Store) publishShard(ctx context.Context, m *Manifest, end uint64, c codec.Checkpoint, size int64) error {
	if size > t.Limit {
		return store.ErrTooLarge
	}
	if err := t.Validate(c, row.KeepFrames); err != nil {
		return err
	}
	head, err := t.writeRows(ctx, c, size)
	if err != nil {
		return err
	}
	m.Shards = append(m.Shards, Shard{End: end, ID: head.ID})
	return nil
}

// WriteManifest writes the immutable objects before the caller updates the root.
func (t Store) WriteManifest(ctx context.Context, m Manifest) (Pointer, error) {
	if len(m.Shards) > 0 {
		return t.Write(ctx, ManifestTag, m)
	}
	return t.writeRows(ctx, m.Meta, 0)
}

func (t Store) writeRows(ctx context.Context, c codec.Checkpoint, size int64) (Pointer, error) {
	id, err := identity.New()
	head := Pointer{ID: id}
	if err != nil {
		return head, err
	}
	data, err := t.packBlocks(c, size)
	if err == nil && data == nil {
		data, err = Pack(c, t.Fields, t.Limit)
	}
	if err != nil {
		return head, err
	}
	return head, t.Create(ctx, id+".bin", data)
}

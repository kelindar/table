package table

import (
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"maps"
	"slices"

	kbinary "github.com/kelindar/binary"
	"github.com/kelindar/bitmap"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/tidwall/gjson"
)

const (
	objectColumns = 18
	maxBlockBytes = 32 << 20
)

// The checkpoint still owns stamps, IDs and coverage. Its per-record payload
// holds the slot and the prior row frame size. This keeps the existing
// shard size budget without recompressing unchanged rows during compaction.
type columnCheckpoint struct {
	Meta  diskCheckpoint
	Block column.Block
}

// Keep the original encoding for tiny shards and when the column frame
// would exceed the existing object limit. The manifest and GC are unchanged.
func (t *Table) packCheckpoint(c diskCheckpoint) ([]byte, error) {
	if n := len(c.Records); n >= 32 && n <= 1<<16 {
		data, err := t.fields.packColumns(c)
		if !errors.Is(err, ErrTooLarge) && int64(len(data)) <= t.store.options.MaxObjectBytes {
			return data, err
		}
	}
	for id, r := range c.Records {
		if r.Base == nil {
			continue
		}
		var raw row.Payload
		if err := raw.LoadRecord(r, t.fields); err != nil {
			return nil, err
		}
		r.Payload, r.Base = raw.Compress(), nil
		c.Records[id] = r
	}
	return codec.Pack(objectCheckpoint, c)
}

func (defs fields) packColumns(c diskCheckpoint) ([]byte, error) {
	ids := slices.Sorted(maps.Keys(c.Records))
	b, err := defs.buildBlock(ids, c.Records)
	if err != nil {
		return nil, err
	}
	meta := c
	meta.Records = make(map[string]recordState, len(ids))
	slots := make([]byte, 8*len(ids))
	for i, id := range ids {
		r := c.Records[id]
		size := uint32(len(r.Payload))
		if r.Base != nil {
			size = r.Base.FrameSize
		}
		r.Payload = slots[i*8 : i*8+8 : i*8+8]
		binary.LittleEndian.PutUint32(r.Payload[4:], size)
		binary.LittleEndian.PutUint32(r.Payload, uint32(i))
		meta.Records[id] = r
	}
	raw, err := kbinary.Marshal(columnCheckpoint{Meta: meta, Block: *b})
	if err != nil {
		return nil, err
	}
	if len(raw) > maxBlockBytes {
		return nil, ErrTooLarge
	}
	return codec.Pack(objectColumns, codec.Compress(raw))
}

func (t *Table) unpackColumns(data []byte) (diskCheckpoint, error) {
	var compressed []byte
	var page columnCheckpoint
	if codec.Unpack(objectColumns, data, &compressed) != nil {
		return diskCheckpoint{}, ErrInvalidSegment
	}
	raw, err := codec.Decompress(compressed, maxBlockBytes)
	if err != nil || kbinary.Unmarshal(raw, &page) != nil {
		return diskCheckpoint{}, ErrInvalidSegment
	}
	if err := t.bindColumns(&page); err != nil {
		return diskCheckpoint{}, err
	}
	return page.Meta, nil
}

// Adopt the validated block for both live readers and compaction.
func (t *Table) bindColumns(page *columnCheckpoint) error {
	c, b := page.Meta, &page.Block
	n := len(c.Records)
	if !t.fields.seal(b, n) {
		return ErrInvalidSegment
	}
	if err := checkpoint.ValidateHeader(c, t.hash); err != nil {
		return err
	}
	refs := make([]column.Ref, n)
	var seen bitmap.Bitmap
	values := 0
	for _, col := range b.Fields {
		values += col.Valid.Count()
	}
	for id, r := range c.Records {
		if !checkpoint.ValidRecord(id, r, c.MaxClock) || len(r.Payload) != 8 {
			return ErrInvalidSegment
		}
		slot := binary.LittleEndian.Uint32(r.Payload)
		if slot >= uint32(n) || seen.Contains(slot) {
			return ErrInvalidSegment
		}
		seen.Set(slot)
		ref := &refs[slot]
		*ref = column.Ref{ID: id, Slot: slot, Block: b, FrameSize: binary.LittleEndian.Uint32(r.Payload[4:])}
		count, err := t.checkSlot(ref, r.Fields, c.MaxClock)
		if err != nil {
			return err
		}
		values -= count
		r.Base, r.Payload = ref, nil
		c.Records[id] = r
	}
	if values != 0 {
		return ErrInvalidSegment
	}
	return nil
}

// Every field stamp must have one value, and no unstamped value may exist.
func (t *Table) checkSlot(ref *column.Ref, stamps map[string]stamp, clock stamp) (int, error) {
	scalars := 0
	if doc, ok := ref.Block.Row.At(ref.Slot); ok {
		if jsontext.Value(doc).Kind() != '{' || !jsontext.Value(doc).IsValid() {
			return 0, ErrInvalidSegment
		}
		gjson.Parse(codec.Borrow(doc)).ForEach(func(_, _ gjson.Result) bool {
			scalars++
			return true
		})
	}
	count := 0
	for name, s := range stamps {
		d := t.fields[name]
		v, _ := row.ColumnCell(ref, name, d)
		if v.Type == 0 || !s.Valid() || s.Newer(clock) || t.validateValue(name, v) != nil {
			return 0, ErrInvalidSegment
		}
		if d.Kind == schema.Boolean {
			ref.Block.IndexBool(name, ref.Slot, v.Integer)
		}
		if !d.Kind.Binary() {
			scalars--
		} else {
			count++
		}
	}
	if scalars != 0 {
		return 0, ErrInvalidSegment
	}
	return count, nil
}

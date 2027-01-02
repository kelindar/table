package checkpoint

import (
	"bytes"
	"encoding/binary"
	"encoding/json/jsontext"
	"errors"
	"maps"
	"slices"

	kbinary "github.com/kelindar/binary"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/tidwall/gjson"
)

// ObjectRows identifies a row checkpoint.
const ObjectRows = 3

// ObjectColumns identifies a compressed column checkpoint.
const ObjectColumns = 18

// The checkpoint still owns stamps, IDs and coverage. Its per-record payload
// holds the slot and the prior row frame size. This keeps the existing
// shard size budget without recompressing unchanged rows during compaction.
type columnCheckpoint struct {
	Meta  codec.Checkpoint
	Block column.Block
}

// PackColumns encodes a checkpoint with slots ordered by record ID.
func PackColumns(c codec.Checkpoint, defs map[string]schema.Definition) ([]byte, error) {
	c.Slots = slices.AppendSeq(make([]string, 0, len(c.Records)), maps.Keys(c.Records))
	slices.Sort(c.Slots)
	b, err := row.BuildBlock(c.Slots, c.Records, defs)
	if err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	buf.Grow(len(c.Slots)*128 + len(b.Row.Data))
	if err := kbinary.MarshalTo(columnCheckpoint{Meta: c, Block: *b}, &buf); err != nil {
		return nil, err
	}
	raw := buf.Bytes()
	if len(raw) > row.MaxBlockBytes {
		return nil, store.ErrTooLarge
	}
	return codec.Pack(ObjectColumns, codec.Compress(raw))
}

// UnpackColumns decodes and validates a column checkpoint.
func (s Store) UnpackColumns(data []byte) (codec.Checkpoint, error) {
	var page columnCheckpoint
	if err := decodeColumns(data, &page); err != nil {
		return codec.Checkpoint{}, err
	}
	page.Block.Paged = s.Paged
	if err := bindColumns(&page, s.Fields, s.Hash, s.MaxValueBytes); err != nil {
		return codec.Checkpoint{}, err
	}
	return page.Meta, nil
}

// Adopt the validated block for both live readers and compaction.
func bindColumns(page *columnCheckpoint, defs map[string]schema.Definition, hash uint64, maxValueBytes int) error {
	// Rows outlive the merge. Give the block its own header so its references
	// cannot keep the decoded shard's entire record map alive.
	c, b := page.Meta, new(page.Block)
	n := len(c.Records)
	if !row.SealBlock(b, n, defs) {
		return ErrInvalidSegment
	}
	if err := ValidateHeader(c, hash); err != nil {
		return err
	}
	b.Refs = make([]column.Ref, n)
	values := 0
	for _, col := range b.Fields {
		values += col.Valid.Count()
	}
	for id, r := range c.Records {
		if !ValidRecord(id, r, c.MaxClock) || len(r.Payload) != 8 {
			return ErrInvalidSegment
		}
		slot := binary.LittleEndian.Uint32(r.Payload)
		if slot >= uint32(n) || b.Refs[slot].Block != nil {
			return ErrInvalidSegment
		}
		ref := &b.Refs[slot]
		*ref = column.Ref{ID: id, Slot: slot, Block: b, FrameSize: binary.LittleEndian.Uint32(r.Payload[4:])}
		count, err := checkSlot(ref, r.Fields, c.MaxClock, defs, maxValueBytes)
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
func checkSlot(ref *column.Ref, stamps codec.Fields, clock codec.Stamp, defs map[string]schema.Definition, maxValueBytes int) (int, error) {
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
	for name, s := range stamps.All {
		d := defs[name]
		v, _ := row.ColumnCell(ref, name, d)
		if v.Type == 0 || !s.Valid() || s.Newer(clock) || !schema.ValidValue(d, v, maxValueBytes) {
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

// InlineCoverage reads the shared metadata prefix of a row or column checkpoint.
// Pins can skip decoding the records and building column indexes.
func InlineCoverage(data []byte) ([]string, error) {
	var header struct {
		SchemaHash uint64
		Coverage   []string
	}
	var err error
	if len(data) > 5 && data[5] == ObjectColumns {
		err = decodeColumns(data, &header)
	} else {
		err = codec.Unpack(ObjectRows, data, &header)
	}
	if err != nil {
		return nil, err
	}
	return header.Coverage, ValidateCoverage(header.Coverage)
}

func decodeColumns(data []byte, dst any) error {
	var compressed []byte
	if codec.Unpack(ObjectColumns, data, &compressed) != nil {
		return ErrInvalidSegment
	}
	raw, err := codec.Decompress(compressed, row.MaxBlockBytes)
	if err != nil || kbinary.Unmarshal(raw, dst) != nil {
		return ErrInvalidSegment
	}

	return nil
}

// Pack encodes a checkpoint, preferring columns when they fit.
// The row fallback materializes base references in c.Records in place.
func Pack(c codec.Checkpoint, defs map[string]schema.Definition, limit int64) ([]byte, error) {
	if n := len(c.Records); n >= 32 && n <= 1<<16 {
		data, err := PackColumns(c, defs)
		if !errors.Is(err, store.ErrTooLarge) && int64(len(data)) <= limit {
			return data, err
		}
	}
	for id, r := range c.Records {
		if r.Base == nil {
			continue
		}
		var raw row.Payload
		if err := raw.LoadRecord(r, defs); err != nil {
			return nil, err
		}
		r.Payload, r.Base = raw.Compress(), nil
		c.Records[id] = r
	}
	return codec.Pack(ObjectRows, c)
}

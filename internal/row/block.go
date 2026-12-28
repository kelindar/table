package row

import (
	"errors"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/tidwall/gjson"
)

// BlockRows is the target row count for live pages.
const BlockRows = 1024

// MaxBlockBytes bounds uncompressed column blocks and their checkpoint frames.
const MaxBlockBytes = 32 << 20

// ErrInvalidSegment reports invalid checkpoint or segment contents.
var ErrInvalidSegment = errors.New("table: invalid segment")

// Write the scalar object directly into _row. Binary offsets are local
// to the input frame, so only their referenced bytes survive the split.
// Input is validated on admission or load. Check the field count against
// the stamps without parsing the finished document a second time.
func (raw Payload) appendColumns(b *column.Block, defs map[string]schema.Definition, slot uint32, remaining, rows int) error {
	sep := byte('{')
	var err error
	gjson.Parse(codec.Borrow(raw.JSON)).ForEach(func(k, v gjson.Result) bool {
		remaining--
		name := k.String()
		d := defs[name]
		if d.Kind.Binary() {
			data, ok := schema.BinaryField(v, d, raw.Data)
			if !ok {
				err = ErrInvalidSegment
				return false
			}
			b.AppendBinary(name, slot, d.Size, data)
			return true
		}
		value, ok := schema.StoredCell(v, d, nil)
		if !ok {
			err = ErrInvalidSegment
			return false
		}
		if d.Kind == schema.Boolean {
			b.IndexBool(name, slot, value.Integer)
		}
		if b.Row.Data == nil {
			b.Row.Data = make([]byte, 0, min(len(raw.JSON), InlineLimit)*rows)
			b.Row.Ends = make([]uint32, 0, rows)
		}
		b.Row.Data = append(b.Row.Data, sep)
		sep = ','
		b.Row.Data = append(b.Row.Data, k.Raw...)
		b.Row.Data = append(b.Row.Data, ':')
		b.Row.Data = append(b.Row.Data, v.Raw...)
		return true
	})
	if sep == ',' {
		b.Row.Append(slot, 0, []byte{'}'})
	}
	if remaining != 0 {
		return ErrInvalidSegment
	}
	return err
}

// SealBlock validates the column layout and prepares it for reads.
func SealBlock(b *column.Block, n int, defs map[string]schema.Definition) bool {
	if n == 0 || n > 1<<16 {
		return false
	}
	for name, c := range b.Fields {
		d := defs[name]
		if !d.Kind.Binary() || c == nil || !c.Seal(n, d.Size) {
			return false
		}
	}
	return b.SealRows(n)
}

// newBlock reserves space for packed vectors only where a field stamp is present.
func newBlock(count int, at func(int) codec.Record, defs map[string]schema.Definition) *column.Block {
	b := &column.Block{Fields: make(map[string]*column.Values)}
	budget := MaxBlockBytes
	for name, d := range defs {
		if d.Dims == 0 {
			continue
		}
		n := 0
		for i := range count {
			if _, ok := at(i).Get(name); ok {
				n++
			}
		}
		if n > 0 && d.Size <= budget/n {
			b.Fields[name] = &column.Values{Data: make([]byte, 0, n*d.Size)}
			budget -= n * d.Size
		}
	}
	return b
}

// BuildBlock packs records into an immutable block in the given ID order.
func BuildBlock(ids []string, records map[string]codec.Record, defs map[string]schema.Definition) (*column.Block, error) {
	at := func(i int) codec.Record { return records[ids[i]] }
	b := newBlock(len(ids), at, defs)
	return b, fillBlock(b, defs, len(ids), func(i int) blockInput { return inputOf(at(i)) })
}

// blockInput borrows immutable data without retaining the mutable field stamps.
type blockInput struct {
	Base    *column.Ref
	Payload []byte
	Fields  int
}

func inputOf(r codec.Record) blockInput { return blockInput{r.Base, r.Payload, r.Len()} }

// fillBlock packs a checkpoint or frozen batch in slot order.
func fillBlock(b *column.Block, defs map[string]schema.Definition, n int, at func(int) blockInput) error {
	var buf Buffer
	size := 0
	for i := range n {
		r := at(i)
		var raw Payload
		var err error
		switch {
		case r.Base != nil && r.Base.Block.Scalars != nil:
			err = raw.LoadRecord(codec.Record{Base: r.Base}, defs)
		case r.Base != nil:
			size += b.Copy(uint32(i), r.Base)
		case len(r.Payload) == 0:
			continue
		case r.Payload[0] == '{':
			raw.JSON = r.Payload
		default:
			raw, err = buf.Cached(r.Payload)
		}
		if err != nil {
			return err
		}
		size += len(raw.JSON) + len(raw.Data)
		if size > MaxBlockBytes {
			return store.ErrTooLarge
		}
		if r.Base != nil && r.Base.Block.Scalars == nil {
			continue
		}
		if err := raw.appendColumns(b, defs, uint32(i), r.Fields, min(n, BlockRows)); err != nil {
			return err
		}
	}
	if !SealBlock(b, n, defs) {
		return ErrInvalidSegment
	}
	return nil
}

package table

import (
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"strings"

	"github.com/kelindar/bitmap"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
	"github.com/tidwall/gjson"
)

// Zero denotes variable width. JSON documents share the residual _row
// column, so field names (including a user field named _row) stay unambiguous.
func columnWidth(d definition) int {
	switch {
	case d.Kind.Binary(), d.Kind == schema.Text, d.Kind == schema.JSON:
		return d.Size
	case d.Kind == schema.Boolean:
		return 1
	default:
		return 8
	}
}

// Cells retain the stored dictionary index and original packed vector bytes.
func columnCell(ref *column.Ref, name string, d definition) (cell, []byte) {
	if d.Kind == schema.JSON {
		doc, _ := ref.Block.Row.At(ref.Slot)
		if v, ok := storedCell(codec.Lookup(doc, name), d, nil); ok {
			return v, nil
		}
		return cell{}, nil
	}
	data, ok := ref.Block.Fields[name].At(ref.Slot)
	if !ok {
		return cell{}, nil
	}
	c := cell{Type: d.Kind}
	switch d.Kind {
	case schema.Real, schema.Dictionary:
		c.Number = math.Float64frombits(binary.LittleEndian.Uint64(data))
	case schema.Integer, schema.DateTime:
		c.Integer = int64(binary.LittleEndian.Uint64(data))
	case schema.Boolean:
		c.Integer = int64(data[0])
	case schema.Text, schema.JSON, schema.LegacyVector, schema.Vector8, schema.Vector16, schema.Vector32, schema.Blob:
		c.Text = codec.Borrow(data)
	}
	return c, data
}

// Materialize one private row only for mutation, JSON export or legacy encoding.
func (raw *rowPayload) loadRecord(r recordState, defs fields) error {
	ref := r.Base
	switch {
	case raw.json != nil:
		return nil
	case ref == nil:
		return raw.load(r.Payload)
	}
	doc, _ := ref.Block.Row.At(ref.Slot)
	raw.json = slices.Clone(doc)
	if len(doc) == 0 {
		raw.json = []byte("{}")
	}
	for name := range ref.Block.Fields {
		if v, _ := columnCell(ref, name, defs[name]); v.Type != 0 {
			if err := raw.patch(name, v, defs); err != nil {
				return err
			}
		}
	}
	return nil
}

// Pack a row into its block once. Variable-width values are copied from
// borrowed decompression scratch before the next row is visited.
func (defs fields) appendColumns(b *column.Block, slot uint32, raw rowPayload) error {
	var rest []byte
	var err error
	gjson.Parse(codec.Borrow(raw.json)).ForEach(func(k, v gjson.Result) bool {
		name := k.String()
		d := defs[name]
		if d.Kind == schema.JSON {
			if rest == nil {
				rest = []byte("{}")
			}
			rest, err = patchRowJSON(rest, name, cell{Type: schema.JSON, Text: v.Raw})
			return err == nil
		}
		c := b.Fields[name]
		if c == nil {
			c = new(column.Values)
			b.Fields[strings.Clone(name)] = c
		}
		var buf [8]byte
		data, ok := columnBytes(v, d, raw.data, buf[:0])
		if !ok {
			err = ErrInvalidSegment
			return false
		}
		c.Append(slot, columnWidth(d), data)
		return true
	})
	if rest != nil {
		b.Row.Append(slot, 0, rest)
	}
	return err
}

func columnBytes(v gjson.Result, d definition, data, buf []byte) ([]byte, bool) {
	if d.Kind.Binary() {
		return binaryField(v, d, data)
	}
	value, ok := storedCell(v, d, nil)
	if d.Kind == schema.Text {
		return []byte(value.Text), ok
	}
	bits := uint64(value.Integer)
	if d.Kind == schema.Real || d.Kind == schema.Dictionary {
		bits = math.Float64bits(value.Number)
	}
	return binary.LittleEndian.AppendUint64(buf, bits)[:columnWidth(d)], ok
}

func (defs fields) seal(b *column.Block, n int) bool {
	if n == 0 || n > 1<<16 {
		return false
	}
	for name, c := range b.Fields {
		d, ok := defs[name]
		if !ok || d.Kind == schema.JSON || c == nil || !c.Seal(n, columnWidth(d)) {
			return false
		}
	}
	return b.SealRows(n)
}

// Reserve space for packed vectors only where a field stamp is present.
func (defs fields) newBlock(ids []string, records map[string]recordState) *column.Block {
	b := &column.Block{Fields: make(map[string]*column.Values)}
	budget := maxBlockBytes
	for name, d := range defs {
		if d.Dims == 0 {
			continue
		}
		n := 0
		for _, id := range ids {
			if _, ok := records[id].Fields[name]; ok {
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

func (defs fields) buildBlock(ids []string, records map[string]recordState) (*column.Block, error) {
	b := defs.newBlock(ids, records)
	var buf rowBuffer
	size := 0
	for i, id := range ids {
		r := records[id]
		var raw rowPayload
		var err error
		switch {
		case r.Base != nil:
			size += b.Copy(uint32(i), r.Base)
		case len(r.Payload) == 0:
			continue
		case r.Payload[0] == '{':
			raw.json = r.Payload
		default:
			raw, err = buf.cached(r.Payload)
		}
		if err != nil {
			return nil, err
		}
		size += len(raw.json) + len(raw.data)
		if size > maxBlockBytes {
			return nil, ErrTooLarge
		}
		if r.Base != nil {
			continue
		}
		if err := defs.appendColumns(b, uint32(i), raw); err != nil {
			return nil, err
		}
	}
	if !defs.seal(b, len(ids)) {
		return nil, ErrInvalidSegment
	}
	return b, nil
}

// Pages are immutable. The table owns the visibility masks separately,
// so old rows and cursors need no locks to read a superseded slot.
type liveBlock struct {
	slots   []*column.Ref
	visible bitmap.Bitmap
	used    int
}

type columnIndex struct {
	pages map[*column.Block]*liveBlock
	delta map[string]struct{}
	limit int
}

// Upper bound for vector candidates under the Each read lock.
func (x *columnIndex) count(field string) int {
	n := len(x.delta)
	for b, p := range x.pages {
		if values := b.Fields[field]; values != nil {
			n += min(p.used, values.Valid.Count())
		}
	}
	return n
}

const blockRows = 1024

func (t *Table) initColumns() {
	t.columns = columnIndex{pages: make(map[*column.Block]*liveBlock), delta: make(map[string]struct{}), limit: blockRows}
	// Bound large vector pages even when the original frames compress well.
	width := 0
	for _, d := range t.fields {
		width += columnWidth(d)
	}
	if width > 0 {
		t.columns.limit = max(1, min(blockRows, (4<<20)/width))
	}
	for id, r := range t.records {
		t.columns.add(id, r)
	}
	t.sealDelta()
}

// Each ID belongs to one page or to the delta, including deleted rows.
func (x *columnIndex) add(id string, r recordState) {
	ref := r.Base
	if _, pending := x.delta[id]; ref == nil || pending {
		x.delta[id] = struct{}{}
		return
	}
	p := x.pages[ref.Block]
	if p == nil {
		p = &liveBlock{slots: make([]*column.Ref, ref.Block.Len())}
		x.pages[ref.Block] = p
	}
	if p.slots[ref.Slot] == nil {
		p.slots[ref.Slot] = ref
		p.used++
	}
	if r.Exists {
		p.visible.Set(ref.Slot)
	} else {
		p.visible.Remove(ref.Slot)
	}
}

// Update the scan index under mu.
func (t *Table) indexRow(id string, old *column.Ref, r recordState) {
	x := &t.columns
	if x.pages == nil {
		if len(t.records) >= blockRows || r.Base != nil {
			t.initColumns()
		}
		return
	}
	if old != nil && old != r.Base && x.pages[old.Block] != nil {
		x.detach(old, x.pages[old.Block])
	}
	x.add(id, r)
	t.sealDelta()
}

// Evacuate sparse pages to avoid retaining a whole page for a single row.
func (x *columnIndex) detach(old *column.Ref, p *liveBlock) {
	p.visible.Remove(old.Slot)
	p.slots[old.Slot] = nil
	p.used--
	if p.used*2 >= len(p.slots) {
		return
	}
	delete(x.pages, old.Block)
	for _, ref := range p.slots {
		if ref != nil {
			x.delta[ref.ID] = struct{}{}
		}
	}
}

func (t *Table) sealDelta() {
	x := &t.columns
	for len(x.delta) >= x.limit {
		ids := make([]string, 0, x.limit)
		for id := range x.delta {
			ids = append(ids, id)
			if len(ids) == x.limit {
				break
			}
		}
		b, err := t.fields.buildBlock(ids, t.records)
		if err != nil {
			// Large variable-width fields can exceed the estimate. Retry a
			// smaller page, keeping the original rows intact until it fits.
			if errors.Is(err, ErrTooLarge) && x.limit > 1 {
				x.limit /= 2
				continue
			}
			return
		}
		refs := make([]column.Ref, len(ids))
		for i, id := range ids {
			r := t.records[id]
			refs[i] = column.Ref{Block: b, Slot: uint32(i), ID: id}
			r.Base, r.Payload = &refs[i], nil
			t.records[id] = r
			delete(x.delta, id)
			x.add(id, r)
		}
	}
}

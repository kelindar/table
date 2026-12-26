package table

import (
	"errors"
	"slices"

	"github.com/kelindar/bitmap"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
	"github.com/tidwall/gjson"
)

// Cells retain the stored dictionary index and original packed vector bytes.
func columnCell(ref *column.Ref, name string, d definition) (cell, []byte) {
	if !d.Kind.Binary() {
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
	return cell{Type: d.Kind, Text: codec.Borrow(data)}, data
}

// Materialize one private row for mutation, JSON export or row checkpoints.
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

// Write the scalar object directly into _row. Binary offsets are local
// to the input frame, so only their referenced bytes survive the split.
// Input is validated on admission or load. Check the field count against
// the stamps without parsing the finished document a second time.
func (defs fields) appendColumns(b *column.Block, slot uint32, raw rowPayload, remaining int) error {
	sep := byte('{')
	var err error
	gjson.Parse(codec.Borrow(raw.json)).ForEach(func(k, v gjson.Result) bool {
		remaining--
		name := k.String()
		d := defs[name]
		if d.Kind.Binary() {
			data, ok := binaryField(v, d, raw.data)
			if !ok {
				err = ErrInvalidSegment
				return false
			}
			b.AppendBinary(name, slot, d.Size, data)
			return true
		}
		value, ok := storedCell(v, d, nil)
		if !ok {
			err = ErrInvalidSegment
			return false
		}
		if d.Kind == schema.Boolean {
			b.IndexBool(name, slot, value.Integer)
		}
		if b.Row.Data == nil {
			b.Row.Data = make([]byte, 0, min(len(raw.json), inlineLimit)*blockRows)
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

func (defs fields) seal(b *column.Block, n int) bool {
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
		if err := defs.appendColumns(b, uint32(i), raw, len(r.Fields)); err != nil {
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
		width += d.Size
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

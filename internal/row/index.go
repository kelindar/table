package row

import (
	"bytes"

	"github.com/kelindar/bitmap"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/schema"
)

// Pages are immutable. The table owns the visibility masks separately,
// so old rows and cursors need no locks to read a superseded slot.
type liveBlock struct {
	fields   codec.FieldColumn
	attached bitmap.Bitmap
	Visible  bitmap.Bitmap
	number   int
	used     int
}

// Index tracks live row locations. Its zero value only counts visible rows.
type Index struct {
	cold    directory
	Layouts codec.Layouts
	Visible int
	Pages   map[*column.Block]*liveBlock
	Packed  map[string]*column.Ref
	Limit   int
}

// NewIndex moves packed rows into the index, leaving only the delta in records.
func NewIndex(records map[string]codec.Record, defs map[string]schema.Definition) Index {
	x := Index{Pages: make(map[*column.Block]*liveBlock), Packed: make(map[string]*column.Ref, len(records)), Limit: BlockRows}
	// Bound large vector pages even when the original frames compress well.
	width := 0
	for _, d := range defs {
		width += d.Size
	}
	if width > 0 {
		x.Limit = max(1, min(BlockRows, (4<<20)/width))
	}
	for id, r := range records {
		if r.Exists {
			x.Visible++
		}
		if r.Base != nil {
			x.add(id, r)
			delete(records, id)
		}
	}
	return x
}

// PackedLen includes both the original blocks and subsequent batches.
func (x *Index) PackedLen() int { return len(x.Packed) + x.cold.count }

// Location returns an attached slot by value, avoiding allocations on reads.
func (x *Index) Location(id string) column.Ref {
	if ref := x.Packed[id]; ref != nil {
		return *ref
	}
	return x.resident(id)
}

func (x *Index) resident(id string) column.Ref {
	ref := x.cold.find(id)
	if ref.Block != nil && x.Pages[ref.Block].attached.Contains(ref.Slot) {
		return ref
	}
	return column.Ref{}
}

// Lookup reconstructs a packed record from its slot. Only unsealed rows
// and rows awaiting evacuation need a full record in the delta.
func (x *Index) Lookup(delta map[string]codec.Record, id string) (codec.Record, bool) {
	if ref := x.Packed[id]; ref != nil {
		return x.Pages[ref.Block].record(ref), true
	}
	if ref := x.resident(id); ref.Block != nil {
		return x.Pages[ref.Block].record(new(ref)), true
	}
	r, ok := delta[id]
	return r, ok
}

func (p *liveBlock) record(ref *column.Ref) codec.Record {
	return codec.Record{Base: ref, Fields: p.fields.At(ref.Slot), Exists: p.Visible.Contains(ref.Slot)}
}

func (x *Index) add(id string, r codec.Record) {
	ref := r.Base
	if ref.Block.IDs == "" {
		x.Packed[id] = ref
	}
	p := x.Pages[ref.Block]
	if p == nil {
		p = &liveBlock{fields: codec.NewFieldColumn(ref.Block.Len())}
		x.Pages[ref.Block] = p
	}
	p.fields.Set(ref.Slot, r.Fields)
	if !p.attached.Contains(ref.Slot) {
		p.attached.Set(ref.Slot)
		p.used++
	}
	if r.Exists {
		p.Visible.Set(ref.Slot)
	} else {
		p.Visible.Remove(ref.Slot)
	}
}

// Change updates membership after a mutation or checkpoint merge.
func (x *Index) Change(delta map[string]codec.Record, id string, before, r codec.Record) {
	if before.Exists != r.Exists {
		if r.Exists {
			x.Visible++
		} else {
			x.Visible--
		}
	}
	if old := before.Base; old != nil {
		p := x.Pages[old.Block]
		switch {
		case p == nil || !p.attached.Contains(old.Slot):
			// An evacuated row stays in the delta on a visibility change.
			if old == r.Base {
				delta[id] = r
				return
			}
		case old == r.Base:
			x.add(id, r)
			return
		default:
			x.detach(delta, old)
		}
	}
	if x.Pages == nil || r.Base == nil {
		delta[id] = r
		return
	}
	delete(delta, id)
	x.add(id, r)
}

// Evacuate sparse pages to avoid retaining a whole page for a single row.
func (x *Index) detach(delta map[string]codec.Record, old *column.Ref) {
	p := x.Pages[old.Block]
	if p.number != 0 {
		x.cold.count--
	} else {
		delete(x.Packed, old.ID)
	}
	p.fields.Set(old.Slot, codec.Fields{})
	p.Visible.Remove(old.Slot)
	p.attached.Remove(old.Slot)
	p.used--
	if p.used*2 >= old.Block.Len() {
		return
	}
	delete(x.Pages, old.Block)
	if p.number != 0 {
		x.cold.blocks[p.number-1] = nil
		x.cold.count -= p.used
		if x.cold.count == 0 {
			x.cold = directory{}
		}
	}
	p.attached.Range(func(i uint32) {
		ref := old.Block.RefAt(i)
		delete(x.Packed, ref.ID)
		delta[ref.ID] = p.record(&ref)
	})
}

// Batch holds immutable inputs so packing can proceed after writes resume.
type Batch struct {
	Block *column.Block
	rows  []blockInput
}

// Freeze selects a full batch of pending rows. The field stamps are only read here.
func (x *Index) Freeze(records map[string]codec.Record, defs map[string]schema.Definition) Batch {
	n := x.Limit
	refs := make([]column.Ref, 0, n)
	for id := range records {
		refs = append(refs, column.Ref{ID: id, Slot: uint32(len(refs))})
		if len(refs) == n {
			break
		}
	}
	at := func(i int) codec.Record { return records[refs[i].ID] }
	b := newBlock(n, at, defs)
	b.Refs = refs
	rows := make([]blockInput, n)
	for i := range refs {
		refs[i].Block = b
		rows[i] = inputOf(at(i))
	}
	return Batch{b, rows}
}

// Build packs the frozen rows without accessing the directory.
func (b *Batch) Build(defs map[string]schema.Definition) error {
	return fillBlock(b.Block, defs, len(b.rows), func(i int) blockInput { return b.rows[i] })
}

// Install preserves concurrent deletes and restores, skipping replaced payloads.
func (b *Batch) Install(records map[string]codec.Record, x *Index) {
	for i, old := range b.rows {
		ref := &b.Block.Refs[i]
		r, ok := records[ref.ID]
		if !ok || r.Base != old.Base || !bytes.Equal(r.Payload, old.Payload) {
			continue
		}
		r.Base, r.Payload = ref, nil
		delete(records, ref.ID)
		x.add(ref.ID, r)
	}
}

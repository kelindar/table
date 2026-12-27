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
	attached bitmap.Bitmap
	Visible  bitmap.Bitmap
	used     int
}

// Index tracks live row locations. Its zero value only counts visible rows.
type Index struct {
	Layouts codec.Layouts
	Visible int
	Pages   map[*column.Block]*liveBlock
	Delta   map[string]struct{}
	Limit   int
}

// NewIndex reconstructs page membership from a loaded directory.
func NewIndex(records map[string]codec.Record, defs map[string]schema.Definition) Index {
	x := Index{Pages: make(map[*column.Block]*liveBlock), Delta: make(map[string]struct{}), Limit: BlockRows}
	// Bound large vector pages even when the original frames compress well.
	width := 0
	for _, d := range defs {
		width += d.Size
	}
	if width > 0 {
		x.Limit = max(1, min(BlockRows, (4<<20)/width))
	}
	for id, r := range records {
		x.Change(id, codec.Record{}, r)
	}
	return x
}

// Each ID belongs to one page or to the delta, including deleted rows.
func (x *Index) add(id string, r codec.Record) {
	ref := r.Base
	if _, pending := x.Delta[id]; ref == nil || pending {
		x.Delta[id] = struct{}{}
		return
	}
	p := x.Pages[ref.Block]
	if p == nil {
		p = new(liveBlock)
		x.Pages[ref.Block] = p
	}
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
func (x *Index) Change(id string, before, r codec.Record) {
	if before.Exists != r.Exists {
		if r.Exists {
			x.Visible++
		} else {
			x.Visible--
		}
	}
	if x.Pages == nil {
		return
	}
	old := before.Base
	if old != nil && old != r.Base && x.Pages[old.Block] != nil {
		x.detach(old, x.Pages[old.Block])
	}
	x.add(id, r)
}

// Evacuate sparse pages to avoid retaining a whole page for a single row.
func (x *Index) detach(old *column.Ref, p *liveBlock) {
	p.Visible.Remove(old.Slot)
	p.attached.Remove(old.Slot)
	p.used--
	if p.used*2 >= old.Block.Len() {
		return
	}
	delete(x.Pages, old.Block)
	p.attached.Range(func(i uint32) { x.Delta[old.Block.Refs[i].ID] = struct{}{} })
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
	for id := range x.Delta {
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
		r := records[ref.ID]
		if r.Base != old.Base || !bytes.Equal(r.Payload, old.Payload) {
			continue
		}
		r.Base, r.Payload = ref, nil
		records[ref.ID] = r
		delete(x.Delta, ref.ID)
		x.add(ref.ID, r)
	}
}

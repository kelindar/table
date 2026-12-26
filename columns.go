package table

import (
	"errors"

	"github.com/kelindar/bitmap"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
)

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

const blockRows = row.BlockRows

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
		b, err := row.BuildBlock(ids, t.records, t.fields)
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

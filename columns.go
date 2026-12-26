package table

import (
	"bytes"
	"errors"

	"github.com/kelindar/bitmap"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
)

// Pages are immutable. The table owns the visibility masks separately,
// so old rows and cursors need no locks to read a superseded slot.
type liveBlock struct {
	attached bitmap.Bitmap
	visible  bitmap.Bitmap
	used     int
}

type columnIndex struct {
	pages   map[*column.Block]*liveBlock
	delta   map[string]struct{}
	limit   int
	pending *sealJob
}

const blockRows = row.BlockRows

func (t *Table) initColumns() {
	t.view.Store(nil)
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
	if t.storageGate == nil {
		t.sealDelta()
	}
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
		p = new(liveBlock)
		x.pages[ref.Block] = p
	}
	if !p.attached.Contains(ref.Slot) {
		p.attached.Set(ref.Slot)
		p.used++
	}
	if r.Exists {
		p.visible.Set(ref.Slot)
	} else {
		p.visible.Remove(ref.Slot)
	}
}

// Update the scan index under mu.
func (t *Table) indexRow(id string, before, r recordState) {
	t.track(before, r.Exists)
	old := before.Base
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
	if t.storageGate == nil {
		t.sealDelta()
	}
}

// Evacuate sparse pages to avoid retaining a whole page for a single row.
func (x *columnIndex) detach(old *column.Ref, p *liveBlock) {
	p.visible.Remove(old.Slot)
	p.attached.Remove(old.Slot)
	p.used--
	if p.used*2 >= old.Block.Len() {
		return
	}
	delete(x.pages, old.Block)
	p.attached.Range(func(i uint32) { x.delta[old.Block.Refs[i].ID] = struct{}{} })
}

// The directory stays authoritative while a frozen batch is being packed.
// New edits replace payloads in the same delta, so reads need no overlay.
type sealJob struct {
	block *column.Block
	rows  []row.BlockInput
	done  chan struct{}
	err   error
}

// commandMu serializes freezing and publication. Release the reader lock
// before allocating or waiting for a builder. Unpublished tables build inline.
func (t *Table) unlockRows() {
	t.mu.Unlock()
	if t.storageGate != nil {
		t.sealDelta()
	}
}

func (t *Table) sealDelta() {
	x := &t.columns
	for x.limit > 0 && len(x.delta) >= x.limit {
		if j := x.pending; j != nil {
			if len(x.delta) < 2*x.limit {
				return
			}
			// Backpressure at two batches. The builder signals before taking commandMu.
			<-j.done
			if !t.installBlock(j) {
				return
			}
			continue
		}
		ids := make([]string, 0, x.limit)
		for id := range x.delta {
			ids = append(ids, id)
			if len(ids) == x.limit {
				break
			}
		}
		b := row.NewBlock(ids, t.records, t.fields)
		b.Refs = make([]column.Ref, len(ids))
		j := &sealJob{block: b, rows: make([]row.BlockInput, len(ids))}
		for i, id := range ids {
			j.rows[i] = row.InputOf(t.records[id])
			b.Refs[i] = column.Ref{ID: id, Block: b, Slot: uint32(i)}
		}
		if t.storageGate != nil && len(x.delta) < 2*x.limit {
			j.done = make(chan struct{})
			x.pending = j
			go t.buildAsync(j)
			return
		}
		j.build(t.fields)
		if !t.installBlock(j) {
			return
		}
	}
}

func (j *sealJob) build(defs fields) {
	j.err = row.FillBlock(j.block, defs, len(j.rows), func(i int) row.BlockInput { return j.rows[i] })
}

func (t *Table) buildAsync(j *sealJob) {
	j.build(t.fields)
	close(j.done)
	t.commandMu.Lock()
	defer t.commandMu.Unlock()
	// A writer may already have installed this batch, or the table slept.
	if t.columns.pending == j && t.installBlock(j) {
		t.sealDelta()
	}
}

func (t *Table) installBlock(j *sealJob) bool {
	x := &t.columns
	x.pending = nil
	if j.err != nil {
		if errors.Is(j.err, ErrTooLarge) && x.limit > 1 {
			x.limit /= 2
			return true
		}
		return false
	}
	if t.storageGate != nil {
		t.mu.Lock()
		defer t.mu.Unlock()
	}
	for i, old := range j.rows {
		ref := &j.block.Refs[i]
		r := t.records[ref.ID]
		// Deletes and restores can reuse the bytes. A new payload wins unchanged.
		if r.Base != old.Base || !bytes.Equal(r.Payload, old.Payload) {
			continue
		}
		r.Base, r.Payload = ref, nil
		t.records[ref.ID] = r
		delete(x.delta, ref.ID)
		x.add(ref.ID, r)
	}
	t.view.Store(nil)
	return true
}

package table

import (
	"errors"

	"github.com/kelindar/table/internal/row"
)

const blockRows = row.BlockRows

func (t *Table) initColumns() {
	// Small directories without packed rows only need a count.
	var index row.Index
	for _, r := range t.records {
		if len(t.records) >= blockRows || r.Base != nil {
			index = row.NewIndex(t.records, t.fields)
			if len(t.records) == 0 {
				t.records = make(map[string]recordState)
			}
			break
		}
		if r.Exists {
			index.Visible++
		}
	}
	t.replaceRows(t.records, index)
	if t.storageGate == nil {
		t.sealDelta()
	}
}

func (t *Table) record(id string) recordState {
	if t.columns.Packed == nil {
		return t.records[id]
	}
	r, _ := t.columns.Lookup(t.records, id)
	return r
}

func (t *Table) rowCount() int {
	return len(t.records) + t.columns.PackedLen()
}

// Every logical row change, including replay, updates the directory,
// count and scan index under the same lock.
func (t *Table) putRow(id string, before, r recordState) {
	t.changeOrder(id)
	t.columns.Change(t.records, id, before, r)
	if t.columns.Pages == nil && (len(t.records) >= blockRows || r.Base != nil) {
		t.initColumns()
		return
	}
	if t.storageGate == nil && t.columns.Limit > 0 {
		t.sealDelta()
	}
}

// The directory stays authoritative while a frozen batch is being packed.
// New edits replace payloads in the same delta, so reads need no overlay.
type sealJob struct {
	row.Batch
	done chan struct{}
	err  error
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
	for x.Limit > 0 && len(t.records) >= x.Limit {
		async := t.storageGate != nil && len(t.records) < 2*x.Limit
		j := t.sealing
		switch {
		case j == nil:
			j = &sealJob{Batch: x.Freeze(t.records, t.fields)}
			if async {
				j.done = make(chan struct{})
				t.sealing = j
				go t.buildAsync(j)
				return
			}
			j.err = j.Build(t.fields)
		case async:
			return
		default:
			// Backpressure at two batches. The builder signals before taking commandMu.
			<-j.done
		}
		if !t.installBlock(j) {
			return
		}
	}
}

func (t *Table) buildAsync(j *sealJob) {
	j.err = j.Build(t.fields)
	close(j.done)
	t.commandMu.Lock()
	defer t.commandMu.Unlock()
	// A writer may already have installed this batch, or the table slept.
	if t.sealing == j && t.installBlock(j) {
		t.sealDelta()
	}
}

func (t *Table) installBlock(j *sealJob) bool {
	x := &t.columns
	t.sealing = nil
	if j.err != nil {
		if errors.Is(j.err, ErrTooLarge) && x.Limit > 1 {
			x.Limit /= 2
			return true
		}
		return false
	}
	if t.storageGate != nil {
		t.mu.Lock()
		defer t.mu.Unlock()
	}
	j.Install(t.records, x)
	t.view.Store(nil)
	t.ordered = nil
	return true
}

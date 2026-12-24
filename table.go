package table

import (
	"context"
	"iter"
	"maps"
)

// ID returns the stable table ID.
func (t *Table) ID() string { return t.id }

// Schema returns a copy of the immutable table schema.
func (t *Table) Schema() Schema { return maps.Clone(t.schema) }

// The payload and schema are immutable. Each row stages its own edits.
func (t *Table) row(id string, payload []byte) Row {
	return Row{
		id: id, payload: payload, schema: t.fields,
		maxValueBytes: t.store.options.MaxValueBytes,
		maxRowBytes:   t.maxRowBytes,
	}
}

// Read returns an owned copy of a visible row from the local view. It returns
// ErrNotFound and a zero row when the row is missing or deleted. Use IsNotFound
// to distinguish absence from cancellation and other read failures.
// After Store.Close starts, loaded tables remain readable; sleeping tables
// return ErrClosed because they cannot reload.
func (t *Table) Read(ctx context.Context, id string) (Row, error) {
	if err := ctx.Err(); err != nil {
		return Row{}, err
	}
	if err := validateID(id); err != nil {
		return Row{}, err
	}
	for {
		t.mu.RLock()
		if t.records == nil {
			t.mu.RUnlock()
			if err := t.ensureActive(ctx); err != nil {
				return Row{}, err
			}
			continue
		}
		t.touch()
		r, ok := t.records[id]
		if !ok || !r.Exists {
			t.mu.RUnlock()
			return Row{}, ErrNotFound
		}
		result := t.row(id, r.Payload)
		t.mu.RUnlock()
		return result, nil
	}
}

// Stats describes the resident state of one table.
type Stats struct {
	Rows          int   // Cached records, including deleted rows retained for Restore.
	PendingWrites int   // Published mutations awaiting upload.
	PendingBytes  int64 // Encoded size of those mutations.
	WALBytes      int64 // Retained WAL payload, including any staged group.
	Uploads       int   // Prepared batches, including queued and retrying uploads.
	LastError     error // Most recent WAL or upload failure, retained after success.
}

// Stats takes a snapshot under the writer lock without loading a sleeping
// table. It remains available after Close. Do not call it inside Write or Each.
func (t *Table) Stats() Stats {
	t.commandMu.Lock()
	defer t.commandMu.Unlock()
	s := Stats{
		Rows:          len(t.records),
		PendingWrites: t.pending,
		PendingBytes:  t.pendingBytes,
		Uploads:       len(t.batches),
		LastError:     t.lastError,
	}
	if t.wal != nil {
		s.WALBytes = t.wal.Bytes()
	}
	return s
}

// Snapshot returns a single-consumer cursor over the visible rows in this
// local view. A positive limit bounds the number of captured rows. A zero
// or negative limit includes all rows. The cursor holds no locks.
// Each call returns an owned row and false indicates exhaustion. Drop the
// cursor to release unread references. Decoding happens only on field access.
func (t *Table) Snapshot(ctx context.Context, limit int) (func() (Row, bool), error) {
	type ref struct {
		id      string
		payload []byte
	}
	var refs []ref
	for row, err := range t.Each(ctx) {
		if err != nil {
			return nil, err
		}
		if refs == nil {
			size := len(t.records)
			if limit > 0 {
				size = min(limit, size)
			}
			refs = make([]ref, 0, size)
		}
		refs = append(refs, ref{row.id, row.payload})
		if len(refs) == limit {
			break
		}
	}
	return func() (Row, bool) {
		if len(refs) == 0 {
			return Row{}, false
		}
		r := refs[0]
		refs[0] = ref{}
		refs = refs[1:]
		return t.row(r.id, r.payload), true
	}, nil
}

// Count returns the number of visible rows in the local view.
func (t *Table) Count(ctx context.Context) (int, error) {
	for {
		if err := ctx.Err(); err != nil {
			return 0, err
		}
		t.mu.RLock()
		if t.records != nil {
			t.touch()
			n := t.visible
			t.mu.RUnlock()
			return n, nil
		}
		t.mu.RUnlock()
		if err := t.ensureActive(ctx); err != nil {
			return 0, err
		}
	}
}

type rowView struct {
	prior map[string]viewRow
}
type viewRow struct {
	id      string
	payload []byte
}

// Rows are tombstoned, never removed from the live map. Go permits
// synchronized insertions between range steps. Save the original version
// on the first change, including a marker to suppress newly inserted IDs.
func (t *Table) track(id string, before recordState, visible bool) {
	if before.Exists != visible {
		if visible {
			t.visible++
		} else {
			t.visible--
		}
	}
	for c := range t.cursors {
		if _, ok := c.prior[id]; ok {
			continue
		}
		if c.prior == nil {
			c.prior = make(map[string]viewRow)
		}
		var old viewRow
		if before.Exists {
			old = viewRow{id, before.Payload}
		}
		c.prior[id] = old
	}
}

// Cursor starts a single-consumer snapshot. Call close when finished,
// even after exhaustion. Do not call next and close concurrently. Context
// controls opening only. Rows are owned. Readers buffer 64 references and
// retain the first version of each changed row while the cursor is open.
func (t *Table) Cursor(ctx context.Context) (next func() (Row, bool), close func(), err error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		t.mu.Lock()
		if t.records != nil {
			break
		}
		t.mu.Unlock()
		if err := t.ensureActive(ctx); err != nil {
			return nil, nil, err
		}
	}
	t.touch()
	records := t.records
	view := new(rowView)
	if t.cursors == nil {
		t.cursors = make(map[*rowView]struct{})
	}
	t.cursors[view] = struct{}{}
	t.mu.Unlock()
	var buf [64]viewRow
	pull, stop := iter.Pull(func(yield func(int) bool) {
		n := 0
		for id, r := range records {
			v, ok := view.prior[id]
			if !ok && r.Exists {
				v = viewRow{id, r.Payload}
			}
			if v.id == "" {
				continue
			}
			buf[n] = v
			n++
			if n == len(buf) {
				if !yield(n) {
					return
				}
				n = 0
			}
		}
		if n > 0 {
			yield(n)
		}
	})
	i, n := 0, 0
	closed := false
	return func() (Row, bool) {
			if closed {
				return Row{}, false
			}
			if i == n {
				t.mu.RLock()
				n, _ = pull()
				t.mu.RUnlock()
				i = 0
				if n == 0 {
					return Row{}, false
				}
			}
			v := buf[i]
			buf[i] = viewRow{}
			i++
			return t.row(v.id, v.payload), true
		}, func() {
			if closed {
				return
			}
			closed = true
			t.mu.Lock()
			delete(t.cursors, view)
			t.mu.Unlock()
			stop()
			clear(buf[:])
			view.prior = nil
		}, nil
}

package table

import (
	"cmp"
	"context"
	"iter"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/wal"
)

// Table is a local view of an S3-backed table, obtained from [Store.Open].
// Active tables pull changes automatically. Concurrent edits to different
// fields merge. For the same field, the latest timestamp wins, with writer
// ID breaking ties. A Table is safe for concurrent use. A [Row] is not.
type Table struct {
	store       *Store
	historical  bool
	id          string
	hash        uint64
	schema      Schema
	fields      fields
	maxRowBytes int64

	mu            sync.RWMutex // protects the row view and refresh status
	records       map[string]recordState
	columns       columnIndex
	visible       int
	cursors       map[*rowView]struct{}
	known         map[string]segmentState // last listing or local upload generation
	generation    uint64
	clock         stamp
	lastUsed      atomic.Int64 // elapsed nanoseconds since store.started.
	lastRefresh   time.Time
	refreshErr    error
	compactionErr error

	commandMu   wait.Gate     // serializes mutations and queue changes; take before mu
	waiting     atomic.Int32  // WAL writers waiting on commandMu
	handoff     chan struct{} // Pass commandMu directly to a queued WAL writer.
	storageGate wait.Gate     // serializes storage operations without a resident worker.

	// Serialized by storageGate.
	maintenance
	prefix     snapshot // Cached segment prefix of the current version page.
	covered    snapshot // Immutable segment coverage used by repeated pins.
	checkpoint string
	shards     []checkpoint.Shard

	// commandMu protects this mutable state.
	lastError    error
	group        *writeGroup
	staged       []stagedWrite
	queue        []queued
	queueBytes   int64
	batches      []*batch
	pending      int
	pendingBytes int64
	wal          *wal.Log
	timer        *time.Timer
	flushAt      time.Time
}

// ID returns the stable table ID.
func (t *Table) ID() string { return t.id }

// Schema returns a copy of the immutable table schema.
func (t *Table) Schema() Schema { return maps.Clone(t.schema) }

// The payload and schema are immutable. Each row stages its own edits.
func (t *Table) row(id string, payload []byte) Row {
	return Row{
		id: id, payload: payload, schema: t.fields,
		maxValueBytes: t.store.options.MaxValueBytes,
	}
}

func (t *Table) recordRow(id string, payload []byte, base *column.Ref) Row {
	r := t.row(id, payload)
	r.base = base
	return r
}

// Read returns an owned copy of a visible row from the local view. It returns
// ErrNotFound and a zero row when the row is missing or deleted. Use IsNotFound
// to distinguish absence from cancellation and other read failures.
// After Store.Close starts, loaded tables remain readable; sleeping tables
// return ErrClosed because they cannot reload.
func (t *Table) Read(ctx context.Context, id string) (Row, error) {
	if err := validateID(id); err != nil {
		return Row{}, cmp.Or(ctx.Err(), err)
	}
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return Row{}, err
	}
	r := t.records[id]
	t.mu.RUnlock()
	if !r.Exists {
		return Row{}, ErrNotFound
	}
	return t.recordRow(id, r.Payload, r.Base), nil
}

// Stats describes the resident state of one table.
type Stats struct {
	Rows            int       // Cached records, including deleted rows retained for Restore.
	PendingWrites   int       // Published mutations awaiting upload.
	PendingBytes    int64     // Encoded size of those mutations.
	WALBytes        int64     // Retained WAL payload, including any staged group.
	Uploads         int       // Prepared batches, including queued and retrying uploads.
	LastError       error     // Most recent WAL or upload failure, retained after success.
	LastRefresh     time.Time // Most recent successful load or refresh.
	RefreshError    error     // Latest load or refresh error, cleared on success.
	CompactionError error     // Latest checkpoint or cleanup failure, cleared on successful compaction.
}

// Stats takes a snapshot under the writer lock without loading a sleeping
// table. It remains available after Close. Do not call it inside Write or Each.
func (t *Table) Stats() Stats {
	t.commandMu.Lock()
	defer t.commandMu.Unlock()
	t.mu.RLock()
	defer t.mu.RUnlock()
	s := Stats{
		Rows:            len(t.records),
		PendingWrites:   t.pending,
		PendingBytes:    t.pendingBytes,
		Uploads:         len(t.batches),
		LastError:       t.lastError,
		LastRefresh:     t.lastRefresh,
		RefreshError:    t.refreshErr,
		CompactionError: t.compactionErr,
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
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return nil, err
	}
	defer t.mu.RUnlock()
	v, err := t.snapshotLocked(ctx, limit)
	if err != nil {
		return nil, err
	}
	return v.next, nil
}

func (t *Table) snapshotLocked(ctx context.Context, limit int) (*rowBatch, error) {
	if limit <= 0 {
		limit = len(t.records)
	}
	v := &rowBatch{table: t, rows: make([]viewRow, 0, min(limit, t.visible))}
	for id, r := range t.records {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if r.Exists {
			v.rows = append(v.rows, viewRow{r.Base, id, r.Payload})
			if len(v.rows) == limit {
				break
			}
		}
	}
	return v, ctx.Err()
}

type rowBatch struct {
	table *Table
	rows  []viewRow
}

func (b *rowBatch) next() (Row, bool) {
	if len(b.rows) == 0 {
		return Row{}, false
	}
	r := b.rows[0]
	b.rows[0] = viewRow{}
	b.rows = b.rows[1:]
	return b.table.recordRow(r.id, r.payload, r.base), true
}

// Count returns the number of visible rows in the local view.
func (t *Table) Count(ctx context.Context) (int, error) {
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return 0, err
	}
	n := t.visible
	t.mu.RUnlock()
	return n, nil
}

type rowView struct {
	prior map[string]viewRow
}
type viewRow struct {
	base    *column.Ref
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
			old = viewRow{before.Base, id, before.Payload}
		}
		c.prior[id] = old
	}
}

const cursorSize = 64

// Cursor starts a single-consumer snapshot. Call close when finished,
// even after exhaustion. Do not call next and close concurrently. Context
// controls opening only. Rows are owned. Readers buffer 64 references and
// retain the first version of each changed row while the cursor is open.
func (t *Table) Cursor(ctx context.Context) (next func() (Row, bool), close func(), err error) {
	if err := t.lockRows(ctx, &t.mu); err != nil {
		return nil, nil, err
	}
	// A single batch needs neither an iterator nor tracking of later edits.
	if len(t.records) <= cursorSize {
		defer t.mu.Unlock()
		v, err := t.snapshotLocked(ctx, 0)
		if err != nil {
			return nil, nil, err
		}
		return v.next, func() { v.rows = nil }, nil
	}
	records := t.records
	view := new(rowView)
	if t.cursors == nil {
		t.cursors = make(map[*rowView]struct{})
	}
	t.cursors[view] = struct{}{}
	t.mu.Unlock()
	var buf [cursorSize]viewRow
	pull, stop := iter.Pull(func(yield func(int) bool) {
		n := 0
		for id, r := range records {
			if view.prior != nil {
				if old, changed := view.prior[id]; changed {
					r.Payload, r.Base, r.Exists = old.payload, old.base, old.id != ""
				}
			}
			if !r.Exists {
				continue
			}
			buf[n] = viewRow{r.Base, id, r.Payload}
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
			return t.recordRow(v.id, v.payload, v.base), true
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

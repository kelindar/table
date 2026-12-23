package table

import (
	"context"
	"maps"
)

// ID returns the stable table ID.
func (t *Table) ID() string { return t.id }

// Schema returns a copy of the immutable table schema.
func (t *Table) Schema() Schema { return maps.Clone(t.schema) }

// The payload and schema are immutable. Each row stages its own edits.
func (t *Table) row(id string, payload []byte) Row {
	return Row{
		id: id, payload: payload, schema: t.schema,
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

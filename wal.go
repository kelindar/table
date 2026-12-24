package table

import (
	"fmt"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/wal"
)

const maxGroupWrites = 32

type stagedWrite struct {
	queued
	payload []byte
}

type writeGroup struct {
	done chan struct{}
	err  error
}

// commitGroup runs under commandMu. Readers keep the previous view during
// sync. Only a successful sync publishes rows and schedules uploads.
func (t *Table) commitGroup() {
	g := t.group
	if g == nil {
		return
	}
	g.err = t.wal.Commit()
	if g.err == nil {
		t.publish(t.staged)
	} else {
		t.lastError = g.err
		var size int64
		for i := range t.staged {
			size += t.staged[i].size
		}
		t.store.releasePending(len(t.staged), size)
	}
	clear(t.staged)
	t.staged = t.staged[:0]
	t.group = nil
	close(g.done)
}

// replay applies one persisted mutation before the table is registered.
func (t *Table) replay(pos wal.Position, payload []byte) error {
	var m mutation
	if err := codec.Unpack(objectMutation, payload, &m); err != nil {
		return fmt.Errorf("table: decode WAL record: %w", err)
	}
	if err := t.validateMutation(&m); err != nil {
		return fmt.Errorf("table: validate WAL record: %w", err)
	}
	row, changed, err := t.fields.prepareMutation(t.records[m.ID], m)
	if err != nil || !changed {
		return err
	}
	size := int64(len(payload))
	if err := t.store.reservePending(1, size); err != nil {
		return err
	}
	installMutation(t.records, m, row)
	t.observe(m.Stamp)
	t.enqueue(queued{mutation: m, size: size, pos: pos})
	return nil
}

// Each batch and the queue retain append order, but batches finish out of order.
func (t *Table) trimWAL(minBytes int64) error {
	if t.wal == nil || (t.pending > 0 && t.wal.Bytes()-t.pendingBytes < minBytes) {
		return nil
	}
	var keep wal.Position
	if len(t.queue) > 0 {
		keep = t.queue[0].pos
	}
	for _, b := range t.batches {
		if pos := b.items[0].pos; keep.Index == 0 || pos.Index < keep.Index {
			keep = pos
		}
	}
	err := t.wal.Trim(keep, minBytes)
	if err != nil {
		t.lastError = err
	}
	return err
}

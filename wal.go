package table

import (
	"context"
	"fmt"
	"time"

	"github.com/kelindar/table/internal/codec"
)

// recovery exposes mutation replay internally without adding a public Table method.
type recovery struct{ table *Table }

func (t *Table) recoverWAL(ctx context.Context) error {
	if t.wal == nil {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	pending, pendingBytes := t.pending, t.pendingBytes
	if err := t.wal.Replay(ctx, recovery{table: t}); err != nil {
		t.store.releasePending(t.pending-pending, t.pendingBytes-pendingBytes)
		return err
	}
	if t.pending > pending && t.timer == nil {
		t.timer = time.AfterFunc(0, t.flush)
	}
	return nil
}

// Replay applies one persisted mutation while the table lock is held.
func (r recovery) Replay(payload []byte) error {
	t := r.table
	var m mutation
	if err := codec.Unpack(objectMutation, payload, &m); err != nil {
		return fmt.Errorf("table: decode WAL record: %w", err)
	}
	size := int64(len(payload))
	if err := t.store.reserveWrite(); err != nil {
		return err
	}
	if err := t.store.reserveBytes(size); err != nil {
		t.store.releasePending(1, 0)
		return err
	}
	if err := t.apply(m); err != nil {
		t.store.releasePending(1, size)
		return err
	}
	t.observe(m.Stamp)
	t.queue = append(t.queue, queued{mutation: m, receipt: newReceipt(), bytes: size})
	t.queueBytes += size
	t.pending++
	t.pendingBytes += size
	return nil
}

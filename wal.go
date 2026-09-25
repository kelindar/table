package table

import (
	"fmt"

	"github.com/kelindar/table/internal/codec"
)

// recovery exposes mutation replay internally without adding a public Table method.
type recovery struct{ table *Table }

// Replay applies one persisted mutation before the table is registered.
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

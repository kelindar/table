package table

import (
	"fmt"

	"github.com/kelindar/table/internal/codec"
)

// replay applies one persisted mutation before the table is registered.
func (t *Table) replay(payload []byte) error {
	var m mutation
	if err := codec.Unpack(objectMutation, payload, &m); err != nil {
		return fmt.Errorf("table: decode WAL record: %w", err)
	}
	if err := t.validateMutation(m); err != nil {
		return fmt.Errorf("table: validate WAL record: %w", err)
	}
	size := int64(len(payload))
	if err := t.store.reservePending(1, size); err != nil {
		return err
	}
	if err := t.apply(m); err != nil {
		t.store.releasePending(1, size)
		return err
	}
	t.observe(m.Stamp)
	t.queue = append(t.queue, queued{mutation: m, done: newReceipt().done, size: size})
	t.queueBytes += size
	t.pending++
	t.pendingBytes += size
	return nil
}

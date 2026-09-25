package table

import (
	"context"
	"fmt"
	"time"

	kbinary "github.com/kelindar/binary"
)

func (t *Table) appendWAL(m mutation) error {
	if t.wal == nil {
		return nil
	}
	payload, err := kbinary.Marshal(m)
	if err != nil {
		return fmt.Errorf("table: encode WAL record: %w", err)
	}
	if len(payload) > defaultMaxObjectBytes {
		return ErrTooLarge
	}
	return t.wal.Append(payload)
}

func (t *Table) recoverWAL(ctx context.Context) error {
	if t.wal == nil {
		return nil
	}
	records, err := t.wal.Replay()
	if err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	var reservedBytes int64
	var reservedWrites int
	fail := func(err error) error {
		t.store.releasePending(reservedWrites, reservedBytes)
		return err
	}
	for _, payload := range records {
		var m mutation
		if err := kbinary.Unmarshal(payload, &m); err != nil {
			return fail(fmt.Errorf("table: decode WAL record: %w", err))
		}
		if err := ctx.Err(); err != nil {
			return fail(err)
		}
		size, err := mutationSize(m)
		if err != nil {
			return fail(err)
		}
		if err := t.store.reserveWrite(); err != nil {
			return fail(err)
		}
		reservedWrites++
		if err := t.store.reserveBytes(size); err != nil {
			return fail(err)
		}
		reservedBytes += size
		t.observe(m.Stamp)
		t.apply(m)
		t.queue = append(t.queue, queued{mutation: m, receipt: newReceipt(), bytes: size, accounted: true})
		t.queueBytes += size
		t.pending++
		t.pendingBytes += size
	}
	if t.timer == nil {
		t.timer = time.AfterFunc(0, t.flush)
	}
	return nil
}

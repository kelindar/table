package table

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
)

func (t *Table) nextStamp() (stamp, error) {
	switch now := time.Now().UnixNano(); {
	case now > t.clock.Physical:
		t.clock.Physical, t.clock.Logical = now, 0
	case t.clock.Logical < math.MaxUint32:
		t.clock.Logical++
	case t.clock.Physical == math.MaxInt64:
		return stamp{}, errors.New("table: mutation clock exhausted")
	default:
		t.clock.Physical++
		t.clock.Logical = 0
	}
	t.clock.Actor = t.store.actor
	return t.clock, nil
}

func (t *Table) observe(s stamp) {
	switch {
	case s.Physical > t.clock.Physical:
		t.clock.Physical, t.clock.Logical = s.Physical, s.Logical
	case s.Physical == t.clock.Physical && s.Logical > t.clock.Logical:
		t.clock.Logical = s.Logical
	}
}

// Insert creates a row with a generated ID and returns its owned snapshot and
// receipt. Wait reports admission errors and waits for durability using ctx.
// It is equivalent to Write with an empty ID.
func (t *Table) Insert(ctx context.Context, edit func(*Row) error) (Row, Receipt) {
	return t.Write(ctx, "", edit)
}

// Write creates a row when id is empty, or atomically edits a visible row in
// this table's local view when id is set. A callback error aborts the write and
// is reported by Receipt.Wait. An existing-row callback that stages no Set
// returns its row and a receipt that succeeds immediately.
// Explicit Set calls are mutations even when the value is unchanged. The
// returned row owns a snapshot of the committed values. The callback runs
// under the table lock: keep it short and do not call table or store operations.
// The callback's Row is borrowed until it returns. Do not retain its pointer or
// shallow copies; keep the returned snapshot or use Clone for independent values.
// Cancellation cannot interrupt the callback; it prevents commit when observed
// before admission. After admission, canceling ctx does not undo the write.
// An admitted write is locally visible; Receipt.Wait waits for S3 durability
// using ctx. On admission failure, the returned row is zero and Wait returns
// the error immediately. The receipt retains ctx for later waits.
func (t *Table) Write(ctx context.Context, id string, edit func(*Row) error) (Row, Receipt) {
	switch err := ctx.Err(); {
	case err != nil:
		return Row{}, Receipt{err: err}
	case edit == nil:
		return Row{}, Receipt{err: ErrInvalidValue}
	}
	creating := id == ""
	var err error
	switch {
	case creating:
		id, err = identity.New()
	default:
		err = validateID(id)
	}
	if err != nil {
		return Row{}, Receipt{err: err}
	}
	var result Row
	receipt, err := t.edit(ctx, func() (Receipt, error) {
		var receipt Receipt
		var err error
		result, receipt, err = t.write(ctx, id, creating, edit)
		return receipt, err
	})
	receipt.ctx, receipt.err = ctx, err
	return result, receipt
}

// edit serializes mutations and preserves callback atomicity with reads.
func (t *Table) edit(ctx context.Context, action func() (Receipt, error)) (Receipt, error) {
	for {
		if err := t.ensureActive(ctx); err != nil {
			return Receipt{}, err
		}
		var sleeping bool
		var receipt Receipt
		err := t.call(ctx, func() error {
			t.mu.Lock()
			defer t.mu.Unlock()
			if t.records == nil {
				sleeping = true
				return nil
			}
			t.lastUsed = time.Now()
			switch {
			case t.pending >= t.store.options.MaxPendingWrites:
				return ErrBackpressure
			case t.store.state.Load() != storeOpen:
				return ErrClosed
			}
			if err := t.store.reservePending(1, 0); err != nil {
				return err
			}
			defer func() {
				if receipt.done == nil {
					t.store.releasePending(1, 0)
				}
			}()
			var err error
			receipt, err = action()
			return err
		})
		if !sleeping {
			return receipt, err
		}
	}
}

func (t *Table) write(ctx context.Context, id string, creating bool, edit func(*Row) error) (Row, Receipt, error) {
	state, exists := t.records[id]
	if !creating && (!exists || !state.Exists) {
		return Row{}, Receipt{}, ErrNotFound
	}
	// Stored payloads are immutable; edits stage only the changed fields.
	row := Row{id: id, payload: state.Payload, schema: t.schema, maxValueBytes: t.store.options.MaxValueBytes, maxRowBytes: t.maxRowBytes}
	if err := edit(&row); err != nil {
		return Row{}, Receipt{}, err
	}
	switch err := ctx.Err(); {
	case err != nil:
		return Row{}, Receipt{}, err
	case !creating && len(row.edits) == 0 && row.editField == "":
		row.edits = nil
		return row, Receipt{}, nil
	}
	stamp, err := t.nextStamp()
	if err != nil {
		return Row{}, Receipt{}, err
	}
	field, value, values := rowChanges(row)
	m := mutation{ID: id, Stamp: stamp, Field: field, Value: value, Values: values}
	if creating {
		m.Existence = existenceVisible
	}
	result := row
	row.edits = nil
	row.editField = ""
	row.editValue = cell{}
	receipt, err := t.commit(ctx, m)
	if err != nil {
		return Row{}, Receipt{}, err
	}
	return result, receipt, nil
}

// Delete hides a row and returns a durability receipt. A later ordinary update
// cannot make it visible again. Receipt.Wait reports ErrNotFound when the row
// is missing or already deleted, or waits for durability using ctx.
func (t *Table) Delete(ctx context.Context, id string) Receipt {
	receipt, err := t.exist(ctx, id, false)
	receipt.ctx, receipt.err = ctx, err
	return receipt
}

// Restore explicitly makes a deleted row visible again and returns a receipt.
// Receipt.Wait reports ErrNotFound when the row is missing and ErrExists when
// it is visible, or waits for durability using ctx.
func (t *Table) Restore(ctx context.Context, id string) Receipt {
	receipt, err := t.exist(ctx, id, true)
	receipt.ctx, receipt.err = ctx, err
	return receipt
}

func (t *Table) exist(ctx context.Context, id string, exists bool) (Receipt, error) {
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	if err := validateID(id); err != nil {
		return Receipt{}, err
	}
	return t.edit(ctx, func() (Receipt, error) {
		r, ok := t.records[id]
		switch {
		case !ok, !exists && !r.Exists:
			return Receipt{}, ErrNotFound
		case exists && r.Exists:
			return Receipt{}, ErrExists
		}
		stamp, err := t.nextStamp()
		if err != nil {
			return Receipt{}, err
		}
		m := mutation{ID: id, Stamp: stamp, Existence: existenceDeleted}
		if exists {
			m.Existence = existenceVisible
		}
		return t.commit(ctx, m)
	})
}

func (t *Table) commit(ctx context.Context, m mutation) (Receipt, error) {
	if err := ctx.Err(); err != nil {
		return Receipt{}, err
	}
	var payload []byte
	var size int64
	var err error
	switch {
	case t.wal == nil:
		size, err = codec.Size(m)
	default:
		payload, err = codec.Pack(objectMutation, m)
		size = int64(len(payload))
	}
	if err != nil {
		return Receipt{}, err
	}
	// The conservative batch allowance avoids re-encoding ordinary writes.
	// Near the limit, check the exact segment size so small batches still fit.
	switch {
	case size+batchOverhead > t.batchLimit() && !t.mutationFits(m):
		return Receipt{}, ErrTooLarge
	case size > t.store.options.MaxPendingBytes-t.pendingBytes:
		return Receipt{}, ErrBackpressure
	}
	rowPayload, err := prepareMutation(t.records[m.ID], m)
	if err != nil {
		return Receipt{}, err
	}
	if err := t.store.reservePending(0, size); err != nil {
		return Receipt{}, err
	}
	switch {
	case t.wal != nil && len(payload) > defaultMaxObjectBytes:
		err = ErrTooLarge
	default:
		err = t.wal.Append(payload)
	}
	if err != nil {
		t.store.releasePending(0, size)
		return Receipt{}, err
	}
	installMutation(t.records, m, rowPayload)
	receipt := newReceipt()
	t.queue = append(t.queue, queued{mutation: m, done: receipt.done, size: size})
	t.queueBytes += size
	t.pending++
	t.pendingBytes += size
	if len(t.queue) == 1 {
		t.schedule(t.store.options.FlushInterval)
	}
	if t.queueBytes+batchOverhead >= t.batchLimit() {
		t.schedule(0)
	}
	return receipt, nil
}

func (t *Table) apply(m mutation) error { return applyMutation(t.records, m) }

func applyMutation(records map[string]recordState, m mutation) error {
	payload, err := prepareMutation(records[m.ID], m)
	if err != nil {
		return err
	}
	installMutation(records, m, payload)
	return nil
}

func prepareMutation(current recordState, m mutation) ([]byte, error) {
	var raw []byte
	patch := func(field string, value cell) error {
		if old, ok := current.Fields[field]; ok && !newer(m.Stamp, old) {
			return nil
		}
		var err error
		switch {
		case raw == nil && len(current.Payload) == 0:
			raw = []byte("{}")
		case raw == nil:
			if raw, err = decompressRowPayload(current.Payload, 0); err != nil {
				return fmt.Errorf("table: decode row payload: %w", err)
			}
		}
		raw, err = patchRowJSON(raw, field, value)
		if err != nil {
			return fmt.Errorf("table: patch row field %q: %w", field, err)
		}
		return nil
	}
	if m.Field != "" {
		if err := patch(m.Field, m.Value); err != nil {
			return nil, err
		}
	}
	for field, value := range m.Values {
		if err := patch(field, value); err != nil {
			return nil, err
		}
	}
	if raw == nil {
		return current.Payload, nil
	}
	return codec.Compress(raw), nil
}

func installMutation(records map[string]recordState, m mutation, payload []byte) {
	r := records[m.ID]
	if m.Existence != existenceUnchanged && newer(m.Stamp, r.Existence) {
		r.Exists = m.Existence == existenceVisible
		r.Existence = m.Stamp
	}
	if r.Fields == nil && (m.Field != "" || len(m.Values) > 0) {
		r.Fields = make(map[string]stamp)
	}
	if m.Field != "" {
		if old, ok := r.Fields[m.Field]; !ok || newer(m.Stamp, old) {
			r.Fields[m.Field] = m.Stamp
		}
	}
	for field := range m.Values {
		if old, ok := r.Fields[field]; !ok || newer(m.Stamp, old) {
			r.Fields[field] = m.Stamp
		}
	}
	r.Payload = payload
	records[m.ID] = r
}

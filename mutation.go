package table

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"math"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/wal"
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
// under the writer lock. Concurrent readers see the last committed view.
// Keep it short and do not call table or store operations.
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
	receipt := t.edit(ctx, id, func() Receipt {
		state := t.records[id]
		if !creating && !state.Exists {
			return Receipt{err: ErrNotFound}
		}
		row := t.recordRow(id, state.Payload, state.Base)
		if model := t.store.options.Embedder; model != nil {
			row.embed = func(text string) ([]float32, error) { return embedText(ctx, model, text) }
		}
		err := edit(&row)
		row.embed = nil
		if err != nil {
			return Receipt{err: err}
		}
		if err := ctx.Err(); err != nil {
			return Receipt{err: err}
		}

		// Transfer staged edits to the snapshot and detach the borrowed row.
		result = row
		row.edits = nil
		row.editField = ""
		row.editValue = cell{}
		if !creating && len(result.edits) == 0 && result.editField == "" {
			result.edits = nil
			return Receipt{}
		}
		m := mutation{ID: id}
		if creating {
			m.Existence = existenceVisible
		}
		m.Field, m.Value, m.Values = rowChanges(result)
		return t.commit(ctx, m)
	})
	if receipt.err != nil {
		return Row{}, receipt
	}
	return result, receipt
}

// Wait for shared durability only after releasing the command lock.
func (t *Table) edit(ctx context.Context, id string, action func() Receipt) Receipt {
	if t.historical {
		return Receipt{err: ErrReadOnly}
	}
	receipt, group := t.admit(ctx, id, action)
	if group != nil {
		<-group.done
		if group.err != nil {
			return Receipt{err: group.err}
		}
	}
	return receipt
}

func (t *Table) admit(ctx context.Context, id string, action func() Receipt) (receipt Receipt, group *writeGroup) {
	for {
		if err := t.lockWriter(ctx); err != nil {
			return Receipt{err: err}, nil
		}
		if t.records != nil {
			break
		}
		t.commandMu.Unlock()
		if err := t.runActive(ctx, nil); err != nil {
			return Receipt{err: err}, nil
		}
	}
	defer func() {
		// Transfer ownership only if a writer is actually receiving it.
		// Otherwise, including cancellation or panic, finish the group.
		if group != nil && len(t.staged) < maxGroupWrites {
			select {
			case t.handoff <- struct{}{}:
				return
			default:
			}
		}
		t.commitGroup()
		t.commandMu.Unlock()
	}()

	// A callback must see the previous edit to its row.
	for i := range t.staged {
		if t.staged[i].Mutation.ID == id {
			t.commitGroup()
			break
		}
	}
	switch err := ctx.Err(); {
	case err != nil:
		return Receipt{err: err}, nil
	case t.store.state.Load() != storeOpen:
		return Receipt{err: ErrClosed}, nil
	case t.pending+len(t.staged) >= t.store.options.MaxPendingWrites:
		return Receipt{err: ErrBackpressure}, nil
	}
	t.touch()
	if err := t.store.reservePending(1, 0); err != nil {
		return Receipt{err: err}, nil
	}
	defer func() {
		if receipt.done == nil {
			t.store.releasePending(1, 0)
		}
	}()
	receipt = action()
	if receipt.done != nil {
		receipt.ctx = ctx
		group = t.group
	}
	return receipt, group
}

// Delete hides a row and returns a durability receipt. A later ordinary update
// cannot make it visible again. Receipt.Wait reports ErrNotFound when the row
// is missing or already deleted, or waits for durability using ctx.
func (t *Table) Delete(ctx context.Context, id string) Receipt {
	return t.exist(ctx, id, existenceDeleted, nil)
}

// Restore explicitly makes a deleted row visible again and returns a receipt.
// Receipt.Wait reports ErrNotFound when the row is missing and ErrExists when
// it is visible, or waits for durability using ctx.
func (t *Table) Restore(ctx context.Context, id string) Receipt {
	return t.exist(ctx, id, existenceVisible, nil)
}

// DeleteIf checks the current visible row under the writer lock before
// deleting it. An error from check aborts deletion and is returned by Wait.
// As with Write, the callback must not call table or store operations.
// The supplied row is an owned snapshot of the pre-delete values.
func (t *Table) DeleteIf(ctx context.Context, id string, check func(Row) error) Receipt {
	if check == nil {
		return Receipt{err: ErrInvalidValue}
	}
	return t.exist(ctx, id, existenceDeleted, check)
}

func (t *Table) exist(ctx context.Context, id string, change existence, check func(Row) error) Receipt {
	if err := ctx.Err(); err != nil {
		return Receipt{err: err}
	}
	if err := validateID(id); err != nil {
		return Receipt{err: err}
	}
	return t.edit(ctx, id, func() Receipt {
		r, ok := t.records[id]
		switch {
		case !ok, change == existenceDeleted && !r.Exists:
			return Receipt{err: ErrNotFound}
		case change == existenceVisible && r.Exists:
			return Receipt{err: ErrExists}
		}
		if check != nil {
			if err := check(t.recordRow(id, r.Payload, r.Base)); err != nil {
				return Receipt{err: err}
			}
		}
		return t.commit(ctx, mutation{ID: id, Existence: change})
	})
}

func (t *Table) commit(ctx context.Context, m mutation) Receipt {
	stamp, err := t.nextStamp()
	if err != nil {
		return Receipt{err: err}
	}
	m.Stamp = stamp
	if err := ctx.Err(); err != nil {
		return Receipt{err: err}
	}
	var payload []byte
	var size int64
	switch {
	case t.wal == nil:
		size, err = codec.Size(m)
	default:
		payload, err = codec.Pack(objectMutation, m)
		size = int64(len(payload))
	}
	if err != nil {
		return Receipt{err: err}
	}
	// The conservative batch allowance avoids re-encoding ordinary writes.
	// Near the limit, check the exact segment size so small batches still fit.
	switch {
	case size+batchOverhead > t.batchLimit() && !t.mutationFits(m):
		return Receipt{err: ErrTooLarge}
	case size > t.store.options.MaxPendingBytes-t.pendingBytes:
		return Receipt{err: ErrBackpressure}
	case len(payload) > defaultMaxObjectBytes:
		return Receipt{err: ErrTooLarge}
	}
	// Reclaim even a small durable prefix before rejecting a write.
	if t.wal != nil && size > t.store.options.MaxPendingBytes-t.wal.Bytes() {
		if err := t.trimWAL(0); err != nil {
			return Receipt{err: err}
		}
		if size > t.store.options.MaxPendingBytes-t.wal.Bytes() {
			t.schedule(0)
			return Receipt{err: ErrBackpressure}
		}
	}
	rowPayload, _, err := t.fields.prepareMutation(t.records[m.ID], m, cacheRows)
	if err != nil {
		return Receipt{err: err}
	}
	if err := t.store.reservePending(0, size); err != nil {
		return Receipt{err: err}
	}
	grouped := t.wal != nil && (t.group != nil || t.waiting.Load() > 0)
	var pos wal.Position
	if grouped {
		pos, err = t.wal.Stage(payload)
	} else {
		pos, err = t.wal.Append(payload)
	}
	if err != nil {
		t.lastError = err
		t.store.releasePending(0, size)
		return Receipt{err: err}
	}
	receipt := newReceipt()
	item := stagedWrite{queued{Mutation: m, done: receipt.done, size: size, pos: pos}, rowPayload}
	if grouped {
		if t.group == nil {
			t.group = &writeGroup{done: make(chan struct{})}
		}
		t.staged = append(t.staged, item)
	} else {
		t.publish([]stagedWrite{item})
	}
	return receipt
}

// commandMu serializes all record changes. Readers need to wait only while
// installing the new view, never during a callback or disk sync.
func (t *Table) publish(writes []stagedWrite) {
	t.mu.Lock()
	for i := range writes {
		item := &writes[i]
		t.installRow(item.Mutation, item.payload)
		t.enqueue(item.queued)
	}
	t.mu.Unlock()
	if len(t.queue) == len(writes) {
		t.schedule(t.store.options.FlushInterval)
	}
	if t.queueBytes+batchOverhead >= t.batchLimit() {
		t.schedule(0)
	}
}

func (t *Table) enqueue(item queued) {
	t.queue = append(t.queue, item)
	t.queueBytes += item.size
	t.pending++
	t.pendingBytes += item.size
}

func (t *Table) apply(m mutation) error {
	payload, changed, err := t.fields.prepareMutation(t.records[m.ID], m, cacheRows)
	if err == nil && changed {
		t.installRow(m, payload)
	}
	return err
}

func (t *Table) installRow(m mutation, payload []byte) {
	if t.columns.pages == nil && m.Existence == existenceUnchanged && len(t.cursors) == 0 {
		installMutation(t.records, m, payload)
		return
	}
	before := t.records[m.ID]
	installMutation(t.records, m, payload)
	r := t.records[m.ID]
	t.track(m.ID, before, r.Exists)
	t.indexRow(m.ID, before.Base, r)
}

func (defs fields) applyMutation(records map[string]recordState, m mutation) error {
	payload, changed, err := defs.prepareMutation(records[m.ID], m, keepFrames)
	if err != nil || !changed {
		return err
	}
	installMutation(records, m, payload)
	return nil
}

// Rows and mutations keep the first edit inline until a second field is set.
func edits(field string, value cell, values map[string]cell) iter.Seq2[string, cell] {
	return func(yield func(string, cell) bool) {
		if field != "" {
			yield(field, value)
			return
		}
		for name, v := range values {
			if !yield(name, v) {
				return
			}
		}
	}
}

// prepareMutation reports whether any field or the existence stamp advances.
func (defs fields) prepareMutation(current recordState, m mutation, mode checkpointMode) ([]byte, bool, error) {
	var raw rowPayload
	var vector string
	for field, value := range edits(m.Field, m.Value, m.Values) {
		if old, ok := current.Fields[field]; ok && !newer(m.Stamp, old) {
			continue
		}
		if err := raw.loadRecord(current, defs); err != nil {
			return nil, false, fmt.Errorf("table: decode row payload: %w", err)
		}
		// A lone vector starts at offset zero. Borrow it until framing,
		// allocating a mutable section only if another binary field follows.
		if value.Type.Binary() && len(raw.data) == 0 {
			switch {
			case vector != "":
				raw.data = []byte(vector)
				vector = ""
			case value.Type != schema.Blob:
				vector = value.Text
				value = cell{Type: schema.Integer}
			}
		}
		if err := raw.patch(field, value, defs); err != nil {
			return nil, false, fmt.Errorf("table: patch row field %q: %w", field, err)
		}
	}
	if raw.json == nil {
		return current.Payload, m.Existence != existenceUnchanged && newer(m.Stamp, current.Existence), nil
	}
	if vector != "" {
		return freezeBinary(raw.json, []byte(vector), mode), true, nil
	}
	return raw.freeze(mode), true, nil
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
	for field := range edits(m.Field, m.Value, m.Values) {
		if old, ok := r.Fields[field]; !ok || newer(m.Stamp, old) {
			r.Fields[field] = m.Stamp
		}
	}
	if payload != nil {
		r.Base = nil
	}
	r.Payload = payload
	records[m.ID] = r
}

package table

import (
	"context"
	"fmt"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
)

func (t *Table) nextStamp() stamp {
	switch now := time.Now().UnixNano(); {
	case now > t.clock.Physical:
		t.clock.Physical, t.clock.Logical = now, 0
	default:
		t.clock.Logical++
	}
	t.clock.Actor = t.store.actor
	return t.clock
}

func (t *Table) observe(s stamp) {
	switch {
	case s.Physical > t.clock.Physical:
		t.clock.Physical, t.clock.Logical = s.Physical, s.Logical
	case s.Physical == t.clock.Physical && s.Logical > t.clock.Logical:
		t.clock.Logical = s.Logical
	}
}

// Write creates a row when id is empty, or atomically edits a visible row in
// this table's local view when id is set. Returning an error aborts the write.
// An existing-row callback that stages no Set returns its row and a nil receipt.
// Explicit Set calls are mutations even when the value is unchanged. The
// returned row owns a snapshot of the committed values. The callback runs
// under the table lock: keep it short and do not call other Table methods from it.
func (t *Table) Write(ctx context.Context, id string, edit func(*Row) error) (Row, *Receipt, error) {
	switch err := ctx.Err(); {
	case err != nil:
		return Row{}, nil, err
	case edit == nil:
		return Row{}, nil, ErrInvalidValue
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
		return Row{}, nil, err
	}
	if err := t.beginAdmission(); err != nil {
		return Row{}, nil, err
	}
	admitted := true
	defer func() {
		if admitted {
			t.abortAdmission()
		}
	}()

	state, exists := t.records[id]
	if !creating && (!exists || !state.Exists) {
		return Row{}, nil, ErrNotFound
	}
	// Stored payloads are immutable; edits stage only the changed fields.
	row := Row{id: id, payload: state.Payload, schema: t.fields, maxValueBytes: t.store.options.MaxValueBytes, maxObjectBytes: t.store.options.MaxObjectBytes}
	if err := edit(&row); err != nil {
		return Row{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		return Row{}, nil, err
	}
	if !creating {
		changed := false
		for _, field := range row.fields {
			if field.changed {
				changed = true
				break
			}
		}
		if !changed {
			result := copyRow(id, state, t.fields)
			result.maxValueBytes = t.store.options.MaxValueBytes
			result.maxObjectBytes = t.store.options.MaxObjectBytes
			t.abortAdmission()
			admitted = false
			return result, nil, nil
		}
	}
	stamp := t.nextStamp()
	field, value, values := rowChanges(row)
	m := mutation{ID: id, Stamp: stamp, Field: field, Value: value, Values: values}
	if creating {
		m.Existence = existenceVisible
	}
	result := Row{id: id, fields: row.fields, payload: row.payload, schema: t.fields, maxValueBytes: t.store.options.MaxValueBytes, maxObjectBytes: t.store.options.MaxObjectBytes}
	if result.fields == nil {
		result = copyRow(id, state, t.fields)
		result.maxValueBytes = t.store.options.MaxValueBytes
		result.maxObjectBytes = t.store.options.MaxObjectBytes
	}
	row.fields = nil
	receipt, err := t.commitAdmission(ctx, m)
	if err != nil {
		return Row{}, nil, err
	}
	admitted = false
	return result, receipt, nil
}

// Delete hides a row and returns a durability receipt. A later ordinary update
// cannot make it visible again.
func (t *Table) Delete(ctx context.Context, id string) (*Receipt, error) {
	return t.exist(ctx, id, false)
}

// Restore explicitly makes a deleted row visible again and returns a receipt.
func (t *Table) Restore(ctx context.Context, id string) (*Receipt, error) {
	return t.exist(ctx, id, true)
}

func (t *Table) exist(ctx context.Context, id string, exists bool) (*Receipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateID(id); err != nil {
		return nil, err
	}
	if err := t.beginAdmission(); err != nil {
		return nil, err
	}
	r, ok := t.records[id]
	switch {
	case !ok, !exists && !r.Exists:
		t.abortAdmission()
		return nil, ErrNotFound
	case exists && r.Exists:
		t.abortAdmission()
		return nil, ErrExists
	}
	m := mutation{ID: id, Stamp: t.nextStamp(), Existence: existenceDeleted}
	if exists {
		m.Existence = existenceVisible
	}
	receipt, err := t.commitAdmission(ctx, m)
	if err != nil {
		t.abortAdmission()
		return nil, err
	}
	return receipt, nil
}

// beginAdmission locks row and queue state together so Close cannot miss a write.
func (t *Table) beginAdmission() error {
	t.mu.Lock()
	var err error
	switch {
	case t.pending >= t.store.options.MaxPendingWrites:
		err = ErrBackpressure
	case t.store.state.Load() != storeOpen:
		err = ErrClosed
	default:
		err = t.store.reserveWrite()
	}
	if err != nil {
		t.mu.Unlock()
	}
	return err
}

func (t *Table) abortAdmission() {
	t.store.releasePending(1, 0)
	t.mu.Unlock()
}

func (t *Table) commitAdmission(ctx context.Context, m mutation) (*Receipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	payload, err := codec.Pack(objectMutation, m)
	if err != nil {
		return nil, err
	}
	size := int64(len(payload))
	// The conservative batch allowance avoids re-encoding ordinary writes.
	// Near the limit, check the exact segment size so small batches still fit.
	switch {
	case size+batchOverhead > t.batchLimit() && !t.mutationFits(m):
		return nil, ErrTooLarge
	case size > t.store.options.MaxPendingBytes-t.pendingBytes:
		return nil, ErrBackpressure
	}
	rowPayload, err := prepareMutation(t.records[m.ID], m)
	if err != nil {
		return nil, err
	}
	if err := t.store.reserveBytes(size); err != nil {
		return nil, err
	}
	switch {
	case t.wal != nil && len(payload) > defaultMaxObjectBytes:
		err = ErrTooLarge
	default:
		err = t.wal.Append(payload)
	}
	if err != nil {
		t.store.releasePending(0, size)
		return nil, err
	}
	installMutation(t.records, m, rowPayload)
	receipt := newReceipt()
	t.queue = append(t.queue, queued{mutation: m, receipt: receipt, bytes: size})
	t.queueBytes += size
	t.pending++
	t.pendingBytes += size
	threshold := t.queueBytes+batchOverhead >= t.batchLimit()
	if t.timer == nil || threshold {
		if t.timer != nil {
			t.timer.Stop()
		}
		delay := t.store.options.FlushInterval
		if threshold {
			delay = 0
		}
		t.timer = time.AfterFunc(delay, t.flush)
	}
	t.mu.Unlock()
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
	if m.Field != "" {
		if old, ok := r.Fields[m.Field]; !ok || newer(m.Stamp, old) {
			if r.Fields == nil {
				r.Fields = make(map[string]stamp)
			}
			r.Fields[m.Field] = m.Stamp
		}
	}
	for field := range m.Values {
		if old, ok := r.Fields[field]; !ok || newer(m.Stamp, old) {
			if r.Fields == nil {
				r.Fields = make(map[string]stamp)
			}
			r.Fields[field] = m.Stamp
		}
	}
	r.Payload = payload
	records[m.ID] = r
}

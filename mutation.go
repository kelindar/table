package table

import (
	"context"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/tidwall/sjson"
)

func (t *Table) nextStamp() stamp {
	now := time.Now().UnixNano()
	if now > t.clock.Physical {
		t.clock.Physical, t.clock.Logical = now, 0
	} else {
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
	if err := ctx.Err(); err != nil {
		return Row{}, nil, err
	}
	if edit == nil {
		return Row{}, nil, ErrInvalidValue
	}
	creating := id == ""
	if creating {
		var err error
		id, err = identity.New()
		if err != nil {
			return Row{}, nil, err
		}
	} else if err := validateID(id); err != nil {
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
	row := Row{id: id, state: state, payload: t.payloads[id], schema: t.fields, maxValueBytes: t.options.MaxValueBytes, maxObjectBytes: t.options.MaxObjectBytes}
	// ponytail: The table-wide lock keeps edits serializable; add per-row locks only if callback latency makes this a measured bottleneck.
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
			result := copyRow(id, state, t.payloads[id], t.fields)
			result.maxValueBytes = t.options.MaxValueBytes
			result.maxObjectBytes = t.options.MaxObjectBytes
			t.abortAdmission()
			admitted = false
			return result, nil, nil
		}
	}
	stamp := t.nextStamp()
	field, value, values := stampRow(row, stamp)
	m := mutation{ID: id, Stamp: stamp, SetExist: creating, Exists: true, Field: field, Value: value, Values: values}
	result := Row{id: id, fields: row.fields, payload: row.payload, schema: t.fields, maxValueBytes: t.options.MaxValueBytes, maxObjectBytes: t.options.MaxObjectBytes}
	if result.fields == nil {
		result = copyRow(id, state, t.payloads[id], t.fields)
		result.maxValueBytes = t.options.MaxValueBytes
		result.maxObjectBytes = t.options.MaxObjectBytes
	}
	row.fields = nil
	row.state = recordState{}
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
	m := mutation{ID: id, Stamp: t.nextStamp(), SetExist: true, Exists: exists}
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
	if t.pending >= t.options.MaxPendingWrites {
		t.mu.Unlock()
		return ErrBackpressure
	}
	if t.store.state.Load() != storeOpen {
		t.mu.Unlock()
		return ErrClosed
	}
	if err := t.store.reserveWrite(); err != nil {
		t.mu.Unlock()
		return err
	}
	return nil
}

func (t *Table) abortAdmission() {
	t.store.releasePending(1, 0)
	t.mu.Unlock()
}

func (t *Table) commitAdmission(ctx context.Context, m mutation) (*Receipt, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	size, err := mutationSize(m)
	if err != nil {
		return nil, err
	}
	if !t.mutationFits(m) {
		return nil, ErrTooLarge
	}
	if size > t.options.MaxPendingBytes-t.pendingBytes {
		return nil, ErrBackpressure
	}
	if err := t.store.reserveBytes(size); err != nil {
		return nil, err
	}
	if err := t.appendWAL(m); err != nil {
		t.store.releasePending(0, size)
		return nil, err
	}
	t.apply(m)
	receipt := newReceipt()
	t.queue = append(t.queue, queued{mutation: m, receipt: receipt, bytes: size, accounted: true})
	t.queueBytes += size
	t.pending++
	t.pendingBytes += size
	threshold := t.queueBytes+batchOverhead >= t.batchLimit()
	if t.timer == nil || threshold {
		if t.timer != nil {
			t.timer.Stop()
		}
		delay := t.options.FlushInterval
		if threshold {
			delay = 0
		}
		t.timer = time.AfterFunc(delay, t.flush)
	}
	t.mu.Unlock()
	return receipt, nil
}

func (t *Table) apply(m mutation) {
	changed := applyMutation(t.records, m)
	if t.fields == nil {
		return
	}
	record := t.records[m.ID]
	previous := t.payloads[m.ID]
	if len(previous) > 0 && !changed {
		return
	}
	var payload []byte
	var err error
	if len(previous) > 0 {
		var raw []byte
		raw, err = decompressRowPayload(previous, 0)
		patch := func(field string, value stampedValue) {
			if err == nil && record.Fields[field] == value {
				raw, err = sjson.SetBytesOptions(raw, jsonPath(field), dynamicValue(value.Value), &sjson.Options{Optimistic: true, ReplaceInPlace: true})
			}
		}
		if m.Field != "" {
			patch(m.Field, m.Value)
		}
		for field, value := range m.Values {
			patch(field, value)
		}
		if err == nil {
			payload = codec.Compress(raw)
		}
	} else {
		payload, err = encodeRowPayload(record.Fields)
	}
	if err == nil {
		if t.payloads == nil {
			t.payloads = make(map[string][]byte)
		}
		t.payloads[m.ID] = payload
	}
}

func applyMutation(records map[string]recordState, m mutation) (changed bool) {
	r := records[m.ID]
	if r.Fields == nil {
		r.Fields = make(map[string]stampedValue)
	}
	if m.SetExist && newer(m.Stamp, r.Existence) {
		r.Exists = m.Exists
		r.Existence = m.Stamp
	}
	if m.Field != "" {
		if old, ok := r.Fields[m.Field]; !ok || newer(m.Value.Stamp, old.Stamp) {
			r.Fields[m.Field] = m.Value
			changed = true
		}
	}
	for field, value := range m.Values {
		if old, ok := r.Fields[field]; !ok || newer(value.Stamp, old.Stamp) {
			r.Fields[field] = value
			changed = true
		}
	}
	records[m.ID] = r
	return changed
}

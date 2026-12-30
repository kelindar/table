package table

import (
	"context"
	"errors"
	"math"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/row"
	segments "github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/wal"
)

const objectMutation = codec.MutationKind

type recordState = codec.Record

type mutation = row.Mutation
type existence = row.Existence

const (
	existenceUnchanged = row.Unchanged
	existenceVisible   = row.Visible
	existenceDeleted   = row.Deleted
	keepFrames         = row.KeepFrames
	cacheRows          = row.CacheRows
)

type stamp = codec.Stamp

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

// Write atomically edits a visible row or creates one if id is absent from
// the local view. An empty id generates a new ID. For a deleted row, Wait
// reports ErrNotFound without calling edit. Use Restore to make it visible.
// A callback error aborts the write and is reported by Receipt.Wait.
// If edit stages no Set on an existing row, Write returns its snapshot
// and a receipt that succeeds immediately.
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
	var err error
	switch id {
	case "":
		id, err = identity.New()
	default:
		err = validateID(id)
	}
	if err != nil {
		return Row{}, Receipt{err: err}
	}
	var result Row
	receipt := t.edit(ctx, id, func() Receipt {
		state, found := t.columns.Lookup(t.records, id)
		if found && !state.Exists {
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
		if found && len(result.edits) == 0 && result.editField == "" {
			result.edits = nil
			return Receipt{}
		}
		m := mutation{ID: id}
		if !found {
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
		r, ok := t.columns.Lookup(t.records, id)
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
	case size+batchOverhead > t.batchLimit() && !segments.Fits(m, t.hash, t.batchLimit()):
		return Receipt{err: ErrTooLarge}
	case size > t.store.options.MaxPendingBytes-t.pendingBytes:
		return Receipt{err: ErrBackpressure}
	case len(payload) > defaultMaxObjectBytes:
		return Receipt{err: ErrTooLarge}
	}
	// Reclaim even a small durable prefix before rejecting a write.
	if t.wal != nil && size > t.store.options.MaxPendingBytes-t.wal.Bytes() {
		if err := t.trimWAL(0); err != nil {
			t.lastError = err
			return Receipt{err: err}
		}
		if size > t.store.options.MaxPendingBytes-t.wal.Bytes() {
			t.schedule(0)
			return Receipt{err: ErrBackpressure}
		}
	}
	rowPayload, _, err := m.Prepare(t.record(m.ID), t.fields, cacheRows)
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
	t.unlockRows()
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
	payload, changed, err := m.Prepare(t.record(m.ID), t.fields, cacheRows)
	if err == nil && changed {
		t.installRow(m, payload)
	}
	return err
}

func (t *Table) installRow(m mutation, payload []byte) {
	before := t.record(m.ID)
	t.putRow(m.ID, before, m.Install(before, payload, &t.columns.Layouts))
}

// Receipt reports a mutation's admission error or waits for its S3 durability.
// An admitted mutation is already visible locally. A Receipt can be copied and
// waited on concurrently. The zero value succeeds immediately.
type Receipt struct {
	done chan struct{}
	ctx  context.Context // the caller's context bounds Wait, not background uploads
	err  error
}

func newReceipt() Receipt {
	return Receipt{done: make(chan struct{}), ctx: context.Background()}
}

// Wait reports an admission error or waits for S3 to save this write.
// Uploads start automatically. A write with no changes succeeds immediately.
// Wait uses the context passed to the mutation. Canceling it leaves an accepted
// write queued or in flight. Use [Store.Flush] with a fresh context to wait
// for all pending writes.
// Wait may be called concurrently or repeatedly. Completion takes precedence
// over cancellation when the mutation is already known to be durable.
func (r Receipt) Wait() error {
	if r.err != nil {
		return r.err
	}
	return wait.For(r.ctx, r.done)
}

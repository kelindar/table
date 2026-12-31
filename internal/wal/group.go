package wal

import (
	"context"
	"sync/atomic"

	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/wait"
)

// MaxGroupWrites bounds the number of callers waiting for one sync.
const MaxGroupWrites = 32

// Write holds the prepared row and the upload metadata until sync succeeds.
type Write struct {
	Mutation row.Mutation
	Pos      Position
	Done     chan struct{}
	Size     int64
	Payload  []byte
}

// Group shares the result of one sync with all participating writers.
type Group struct {
	done chan struct{}
	err  error
}

// Wait returns once the owner has published or rolled back all writes.
// A nil group represents a synchronous write.
func (g *Group) Wait() error {
	if g == nil {
		return nil
	}
	<-g.done
	return g.err
}

// Writer batches contended writes. Access it only under the command lock.
type Writer struct {
	Group  *Group
	staged []Write
}

// Acquire takes the command lock or inherits it from a staged group.
// The unbuffered handoff cannot strand a group when a receiver cancels.
func Acquire(ctx context.Context, gate wait.Gate, handoff chan struct{}, waiting *atomic.Int32) error {
	if handoff == nil {
		return gate.Acquire(ctx)
	}
	if gate.TryLock() {
		return nil
	}
	waiting.Add(1)
	defer waiting.Add(-1)
	select {
	case gate <- struct{}{}:
	case <-handoff:
	case <-ctx.Done():
		return ctx.Err()
	}
	return nil
}

// Handoff transfers the lock only when this caller joined the group and
// another writer is ready. An aborted caller must finish the inherited group.
func (g *Group) Handoff(handoff chan struct{}, staged int) bool {
	if g == nil || staged >= MaxGroupWrites {
		return false
	}
	select {
	case handoff <- struct{}{}:
		return true
	default:
		return false
	}
}

// Len returns the count of writes still awaiting local sync.
func (w *Writer) Len() int { return len(w.staged) }

// Contains reports whether a previous edit must be published before editing id.
func (w *Writer) Contains(id string) bool {
	for i := range w.staged {
		if w.staged[i].Mutation.ID == id {
			return true
		}
	}
	return false
}

// Append fills the upload position and completion signal after admission.
// A nil Group means the caller can publish the write immediately.
func (w *Writer) Append(log *Log, payload []byte, item *Write, waiting *atomic.Int32) error {
	grouped := log != nil && (w.Group != nil || waiting.Load() > 0)
	var err error
	if grouped {
		item.Pos, err = log.Stage(payload)
	} else {
		item.Pos, err = log.Append(payload)
	}
	if err != nil {
		return err
	}
	item.Done = make(chan struct{})
	if grouped {
		if w.Group == nil {
			w.Group = &Group{done: make(chan struct{})}
		}
		w.staged = append(w.staged, *item)
	}
	return nil
}

// Commit publishes only after a successful sync. On failure it returns
// reserved capacity before notifying the group. Publish borrows the slice.
func (w *Writer) Commit(log *Log, publish func([]Write), release func(int, int64), lastError *error) {
	g := w.Group
	if g == nil {
		return
	}
	g.err = log.Commit()
	if g.err == nil {
		publish(w.staged)
	} else {
		*lastError = g.err
		var size int64
		for i := range w.staged {
			size += w.staged[i].Size
		}
		release(len(w.staged), size)
	}
	clear(w.staged)
	w.staged = w.staged[:0]
	w.Group = nil
	close(g.done)
}

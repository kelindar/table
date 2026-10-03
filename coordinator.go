package table

import (
	"context"
	"path"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/table/internal/upload"
)

func (t *Table) start() {
	t.storageTasks = make(chan async.Task[struct{}], 1)
	t.storageLoop = async.Consume(t.store.ctx, 1, t.storageTasks)
	t.timer = time.AfterFunc(time.Hour, func() {
		t.post(func() { _ = t.flushQueued() })
	})
	t.timer.Stop()
	t.post(func() {
		if t.pending > 0 {
			t.schedule(0)
		}
	})
}

// call runs synchronously so short commands need no task or completion allocation.
func (t *Table) call(ctx context.Context, action func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	t.commandMu.Lock()
	defer t.commandMu.Unlock()
	switch err := ctx.Err(); {
	case err != nil:
		return err
	case t.store.ctx.Err() != nil:
		return ErrClosed
	}
	return action()
}

// post isolates background callback panics, including those from timer goroutines.
func (t *Table) post(action func()) {
	defer func() { _ = recover() }()
	_ = t.call(context.Background(), func() error { action(); return nil })
}

// run uses a separate serial consumer so storage never blocks table commands.
func (t *Table) run(ctx context.Context, action func(context.Context) error) error {
	request, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(t.store.ctx, cancel)
	defer stop()
	defer cancel()
	task := async.NewTask(func(context.Context) (struct{}, error) {
		return struct{}{}, action(request)
	})
	select {
	case <-request.Done():
		return request.Err()
	case t.storageTasks <- task:
	}
	select {
	case <-request.Done():
		task.Cancel()
		return request.Err()
	case <-async.Done(task):
		return task.Wait()
	}
}

func (t *Table) schedule(delay time.Duration) {
	at := time.Now().Add(delay)
	if !t.flushAt.IsZero() && !at.Before(t.flushAt) {
		return
	}
	t.flushAt = at
	t.timer.Reset(delay)
}

func (t *Table) sync(ctx context.Context) error {
	var receipts []chan struct{}
	if err := t.call(ctx, func() error {
		if err := t.flushQueued(); err != nil {
			return err
		}
		receipts = make([]chan struct{}, len(t.batches))
		for i, b := range t.batches {
			// The last receipt completes after every earlier receipt in the batch.
			receipts[i] = b.items[len(b.items)-1].done
		}
		return nil
	}); err != nil {
		return err
	}
	for _, done := range receipts {
		receipt := Receipt{done: done}
		if err := receipt.wait(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (t *Table) flushQueued() error {
	t.timer.Stop()
	t.flushAt = time.Time{}
	batches, err := t.prepareMany(t.queue)
	switch err {
	case nil:
		t.queue = nil
		t.queueBytes = 0
		for i := range batches {
			b := &batches[i]
			b.index = len(t.batches)
			t.batches = append(t.batches, b)
		}
	default:
		t.schedule(upload.Delay(0))
	}
	for _, b := range t.batches {
		if !b.running {
			t.submit(b)
		}
	}
	return err
}

func (t *Table) submit(b *batch) {
	task := async.NewTask(func(ctx context.Context) (struct{}, error) {
		err := upload.Write(ctx, t.store.storage, b.key, b.data)
		t.post(func() { t.finish(b, err) })
		return struct{}{}, nil
	})
	if err := t.store.uploads.Enqueue(t.store.ctx, task); err != nil {
		t.schedule(upload.Delay(0))
		return
	}
	b.running = true
}

func (t *Table) finish(b *batch, err error) {
	b.running = false
	if err != nil {
		t.schedule(upload.Delay(0))
		return
	}
	t.mu.Lock()
	t.known[path.Base(b.key)] = struct{}{}
	t.mu.Unlock()
	t.pending -= len(b.items)
	var bytes int64
	for _, item := range b.items {
		bytes += item.size
	}
	t.pendingBytes -= bytes
	if t.pending == 0 {
		_ = t.wal.Reset()
	}
	t.store.releasePending(len(b.items), bytes)
	last := t.batches[len(t.batches)-1]
	t.batches[b.index] = last
	last.index = b.index
	t.batches[len(t.batches)-1] = nil
	t.batches = t.batches[:len(t.batches)-1]
	for _, item := range b.items {
		close(item.done)
	}
	clear(b.items)
}

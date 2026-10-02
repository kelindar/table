package table

import (
	"context"
	"path"
	"sync"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/wal"
)

// coordinator owns write buffering and serializes table commands separately from storage I/O.
type coordinator struct {
	table        *Table
	commandMu    sync.Mutex
	storageTasks chan async.Task[struct{}]
	storageLoop  async.Awaiter

	// commandMu serializes access to this mutable state.
	queue        []queued
	queueBytes   int64
	batches      []*batch
	pending      int
	pendingBytes int64
	wal          *wal.Log
	timer        *time.Timer
	flushAt      time.Time
}

func (c *coordinator) start(table *Table) {
	c.table = table
	c.storageTasks = make(chan async.Task[struct{}], 1)
	c.storageLoop = async.Consume(c.table.store.ctx, 1, c.storageTasks)
	c.timer = time.AfterFunc(time.Hour, func() {
		c.post(func() { _ = c.flushQueued() })
	})
	c.timer.Stop()
	c.post(func() {
		if c.pending > 0 {
			c.schedule(0)
		}
	})
}

// call runs synchronously so short commands need no task or completion allocation.
func (c *coordinator) call(ctx context.Context, action func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.commandMu.Lock()
	defer c.commandMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.table.store.ctx.Err() != nil {
		return ErrClosed
	}
	return action()
}

// post isolates background callback panics, including those from timer goroutines.
func (c *coordinator) post(action func()) {
	defer func() { _ = recover() }()
	_ = c.call(context.Background(), func() error { action(); return nil })
}

// run uses a separate serial consumer so storage never blocks table commands.
func (c *coordinator) run(ctx context.Context, action func(context.Context) error) error {
	request, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.table.store.ctx, cancel)
	defer stop()
	defer cancel()
	task := async.NewTask(func(context.Context) (struct{}, error) {
		return struct{}{}, action(request)
	})
	select {
	case <-request.Done():
		return request.Err()
	case c.storageTasks <- task:
	}
	select {
	case <-request.Done():
		task.Cancel()
		return request.Err()
	case <-async.Done(task):
		return task.Wait()
	}
}

func (c *coordinator) schedule(delay time.Duration) {
	at := time.Now().Add(delay)
	if !c.flushAt.IsZero() && !at.Before(c.flushAt) {
		return
	}
	c.flushAt = at
	c.timer.Reset(delay)
}

func (c *coordinator) sync(ctx context.Context) error {
	var receipts []*Receipt
	if err := c.call(ctx, func() error {
		if err := c.flushQueued(); err != nil {
			return err
		}
		receipts = make([]*Receipt, len(c.batches))
		for i, b := range c.batches {
			// The last receipt completes after every earlier receipt in the batch.
			receipts[i] = b.items[len(b.items)-1].receipt
		}
		return nil
	}); err != nil {
		return err
	}
	for _, receipt := range receipts {
		if err := receipt.Wait(ctx); err != nil {
			return err
		}
	}
	return ctx.Err()
}

func (c *coordinator) flushQueued() error {
	c.timer.Stop()
	c.flushAt = time.Time{}
	batches, err := c.table.prepareMany(c.queue)
	if err == nil {
		c.queue = nil
		c.queueBytes = 0
		for i := range batches {
			b := &batches[i]
			b.index = len(c.batches)
			c.batches = append(c.batches, b)
		}
	} else {
		c.schedule(upload.Delay(0))
	}
	for _, b := range c.batches {
		if !b.running {
			c.submit(b)
		}
	}
	return err
}

func (c *coordinator) submit(b *batch) {
	task := async.NewTask(func(ctx context.Context) (struct{}, error) {
		err := upload.Write(ctx, c.table.store.storage, b.key, b.data)
		c.post(func() { c.finish(b, err) })
		return struct{}{}, nil
	})
	if err := c.table.store.uploads.Enqueue(c.table.store.ctx, task); err != nil {
		c.schedule(upload.Delay(0))
		return
	}
	b.running = true
}

func (c *coordinator) finish(b *batch, err error) {
	b.running = false
	if err != nil {
		c.schedule(upload.Delay(0))
		return
	}
	c.table.mu.Lock()
	c.table.known[path.Base(b.key)] = struct{}{}
	c.table.mu.Unlock()
	c.pending -= len(b.items)
	var bytes int64
	for _, item := range b.items {
		bytes += item.size
	}
	c.pendingBytes -= bytes
	if c.pending == 0 {
		_ = c.wal.Reset()
	}
	c.table.store.releasePending(len(b.items), bytes)
	last := c.batches[len(c.batches)-1]
	c.batches[b.index] = last
	last.index = b.index
	c.batches[len(c.batches)-1] = nil
	c.batches = c.batches[:len(c.batches)-1]
	for _, item := range b.items {
		item.receipt.finish()
	}
	clear(b.items)
}

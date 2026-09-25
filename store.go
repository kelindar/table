package table

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"strings"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/s3"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/wal"
)

// New creates a local store over an S3 bucket. Memory is a rebuildable cache;
// only successfully uploaded segments are durable unless Options.WALDir is set,
// in which case accepted mutations also survive a process restart on that disk.
// The prefix may be empty.
func New(bucket *s3.Bucket, prefix string, options ...Options) (*Store, error) {
	if bucket == nil {
		return nil, errors.New("table: nil S3 bucket")
	}
	var opts Options
	switch len(options) {
	case 0:
	case 1:
		opts = options[0]
	default:
		return nil, errors.New("table: at most one Options value is allowed")
	}
	var err error
	opts, err = opts.withDefaults()
	if err != nil {
		return nil, err
	}
	actor, err := identity.New()
	if err != nil {
		return nil, fmt.Errorf("table: create actor: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	refreshCtx, cancelRefresh := context.WithCancel(context.Background())
	return &Store{
		bucket:        bucket,
		storage:       s3Objects{bucket: bucket, maxObjectBytes: opts.MaxObjectBytes},
		prefix:        strings.Trim(prefix, "/"),
		actor:         actor,
		tables:        make(map[string]*Table),
		options:       opts,
		tasks:         make(chan async.Task[struct{}], maxUploads),
		ctx:           ctx,
		cancel:        cancel,
		refreshCtx:    refreshCtx,
		cancelRefresh: cancelRefresh,
	}, nil
}

// Create creates a table with an immutable schema. It returns ErrExists when
// the table already exists; use Open to access an existing table.
func (s *Store) Create(ctx context.Context, id string, schema Schema) (*Table, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateID(id); err != nil {
		return nil, err
	}
	if err := schema.validate(); err != nil {
		return nil, err
	}
	if s.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	switch _, _, err := s.readSchema(ctx, id); {
	case err == nil:
		return nil, ErrExists
	case !errors.Is(err, ErrNotFound):
		return nil, err
	}
	data, err := codec.Pack(objectSchema, schema)
	switch {
	case err != nil:
		return nil, fmt.Errorf("table: encode schema: %w", err)
	case int64(len(data)) > s.options.MaxObjectBytes:
		return nil, ErrTooLarge
	}
	_, created, err := s.storage.create(ctx, s.key(id, "schema.bin"), data)
	switch {
	case err != nil:
		return nil, fmt.Errorf("table: create schema: %w", err)
	case !created:
		return nil, ErrExists
	}
	return s.openTable(ctx, id, schema, schemaHash(schema))
}

// Open loads an existing table and its immutable schema. It returns ErrNotFound
// when the table has not been created.
func (s *Store) Open(ctx context.Context, id string) (*Table, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateID(id); err != nil {
		return nil, err
	}
	if s.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	schema, hash, err := s.readSchema(ctx, id)
	if err != nil {
		return nil, err
	}
	return s.openTable(ctx, id, schema, hash)
}

func (s *Store) openTable(ctx context.Context, id string, schema Schema, hash uint64) (*Table, error) {
	if s.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	s.mu.RLock()
	if t := s.tables[id]; t != nil {
		s.mu.RUnlock()
		if !maps.Equal(t.fields, schema) {
			return nil, ErrInvalidSchema
		}
		return t, nil
	}
	s.mu.RUnlock()

	t := &Table{
		store:   s,
		id:      id,
		hash:    hash,
		fields:  maps.Clone(schema),
		records: make(map[string]recordState),
		known:   make(map[string]struct{}),
		options: s.options,
	}
	var err error
	t.wal, err = wal.Open(s.options.WALDir, s.prefix, id)
	if err != nil {
		return nil, err
	}

	if err := t.loadSchema(ctx); err != nil {
		_ = t.wal.Close()
		return nil, err
	}
	if err := t.recoverWAL(ctx); err != nil {
		_ = t.wal.Close()
		return nil, err
	}
	if err := t.Refresh(ctx); err != nil {
		_ = t.wal.Close()
		return nil, err
	}
	s.mu.Lock()
	if s.state.Load() != storeOpen {
		s.mu.Unlock()
		return nil, ErrClosed
	}
	if existing := s.tables[id]; existing != nil {
		s.mu.Unlock()
		_ = t.wal.Close()
		if !maps.Equal(existing.fields, schema) {
			return nil, ErrInvalidSchema
		}
		return existing, nil
	}
	s.tables[id] = t
	s.startRefreshLocked(t)
	s.mu.Unlock()
	return t, nil
}

// Sync flushes and waits for writes admitted before each table takes its queue
// snapshot. A write admitted after that snapshot may require the next Sync.
func (s *Store) Sync(ctx context.Context) error {
	if s.state.Load() == storeClosed {
		return ErrClosed
	}
	s.mu.RLock()
	tables := make([]*Table, 0, len(s.tables))
	for _, t := range s.tables {
		tables = append(tables, t)
	}
	s.mu.RUnlock()
	if len(tables) == 0 {
		return nil
	}
	tasks := make([]async.Task[struct{}], len(tables))
	for i, table := range tables {
		table := table
		tasks[i] = async.NewTask(func(ctx context.Context) (struct{}, error) {
			return struct{}{}, table.sync(ctx)
		})
	}
	return async.InvokeAll(ctx, 0, tasks).Wait()
}

// Close flushes pending mutations. It is safe to retry after a timeout. Once
// Close starts, Create, Open, and writes return ErrClosed; after it succeeds,
// Sync returns ErrClosed and repeated Close calls return nil.
func (s *Store) Close(ctx context.Context) error {
	if s.state.Load() == storeClosed {
		return nil
	}
	s.state.CompareAndSwap(storeOpen, storeClosing)
	s.mu.Lock()
	if s.cancelRefresh != nil {
		s.cancelRefresh()
	}
	s.mu.Unlock()
	if err := s.Sync(ctx); err != nil {
		if s.state.Load() == storeClosed {
			return nil
		}
		return err
	}
	if err := s.waitRefresh(ctx); err != nil {
		return err
	}
	if !s.state.CompareAndSwap(storeClosing, storeClosed) {
		return nil
	}
	return s.stopUploads()
}

func (s *Store) startRefreshLocked(t *Table) {
	if s.options.RefreshInterval <= 0 || s.state.Load() != storeOpen {
		return
	}
	s.refreshWG.Add(1)
	go func() {
		defer s.refreshWG.Done()
		interval := s.options.RefreshInterval
		for {
			jitter := interval / 10
			delay := interval - jitter
			if jitter > 0 {
				delay += time.Duration(rand.Int63n(int64(2*jitter) + 1))
			}
			timer := time.NewTimer(delay)
			select {
			case <-s.refreshCtx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			if s.state.Load() != storeOpen {
				return
			}
			ctx, cancel := context.WithTimeout(s.refreshCtx, storageAttemptTimeout)
			_ = t.Refresh(ctx)
			cancel()
		}
	}()
}

func (s *Store) waitRefresh(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		s.refreshWG.Wait()
		close(done)
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-done:
		return nil
	}
}

// enqueue starts the shared upload consumer on first use and queues one task.
func (s *Store) enqueue(ctx context.Context, task async.Task[struct{}]) error {
	s.consumeOnce.Do(func() {
		s.consume = async.Consume(s.ctx, maxUploads, s.tasks)
	})
	select {
	case <-ctx.Done():
		return ctx.Err()
	case s.tasks <- task:
		return nil
	default:
		return ErrBackpressure
	}
}

// stopUploads closes the shared queue after all table work has drained.
func (s *Store) stopUploads() error {
	close(s.tasks)
	s.consumeOnce.Do(func() {})
	if s.consume == nil {
		if s.cancel != nil {
			s.cancel()
		}
		return nil
	}
	err := s.consume.Wait()
	if s.cancel != nil {
		s.cancel()
	}
	s.mu.RLock()
	tables := make([]*Table, 0, len(s.tables))
	for _, table := range s.tables {
		tables = append(tables, table)
	}
	s.mu.RUnlock()
	for _, table := range tables {
		if closeErr := table.wal.Close(); err == nil {
			err = closeErr
		}
	}
	return err
}

func (o Options) withDefaults() (Options, error) {
	if o.FlushInterval < 0 || o.MaxBatchBytes < 0 || o.MaxPendingWrites < 0 || o.MaxPendingBytes < 0 || o.MaxStorePendingWrites < 0 || o.MaxStorePendingBytes < 0 || o.MaxValueBytes < 0 || o.MaxObjectBytes < 0 || o.RefreshInterval < 0 {
		return Options{}, errors.New("table: options must not be negative")
	}
	o.FlushInterval = cmp.Or(o.FlushInterval, batchWindow)
	o.MaxBatchBytes = cmp.Or(o.MaxBatchBytes, 1<<20)
	o.MaxPendingWrites = cmp.Or(o.MaxPendingWrites, maxPending)
	o.MaxPendingBytes = cmp.Or(o.MaxPendingBytes, defaultMaxObjectBytes)
	o.MaxStorePendingWrites = cmp.Or(o.MaxStorePendingWrites, maxPending*maxUploads)
	o.MaxStorePendingBytes = cmp.Or(o.MaxStorePendingBytes, 256<<20)
	o.MaxValueBytes = cmp.Or(o.MaxValueBytes, 1<<20)
	o.MaxObjectBytes = cmp.Or(o.MaxObjectBytes, defaultMaxObjectBytes)
	return o, nil
}

func (s *Store) reserveWrite() error {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if s.pendingWrites >= s.options.MaxStorePendingWrites {
		return ErrBackpressure
	}
	s.pendingWrites++
	return nil
}

func (s *Store) reserveBytes(n int64) error {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if n > s.options.MaxStorePendingBytes-s.pendingBytes {
		return ErrBackpressure
	}
	s.pendingBytes += n
	return nil
}

func (s *Store) releasePending(writes int, bytes int64) {
	s.budgetMu.Lock()
	s.pendingWrites -= writes
	s.pendingBytes -= bytes
	s.budgetMu.Unlock()
}

package table

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"

	"github.com/kelindar/async"
	"github.com/kelindar/s3"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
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
		storage:       store.New(bucket, opts.MaxObjectBytes),
		prefix:        strings.Trim(prefix, "/"),
		actor:         actor,
		tables:        make(map[string]*Table),
		lifecycle:     make(chan struct{}, 1),
		options:       opts,
		uploads:       upload.New(ctx, maxUploads),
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
	if err := s.lockLifecycle(ctx); err != nil {
		return nil, err
	}
	defer s.unlockLifecycle()
	if s.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	switch _, err := s.readSchema(ctx, id); {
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
	_, created, err := s.storage.Create(ctx, s.key(id, "schema.bin"), data)
	switch {
	case err != nil:
		return nil, fmt.Errorf("table: create schema: %w", err)
	case !created:
		return nil, ErrExists
	}
	return s.openTableLocked(ctx, id, schema)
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
	if err := s.lockLifecycle(ctx); err != nil {
		return nil, err
	}
	defer s.unlockLifecycle()
	if s.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	schema, err := s.readSchema(ctx, id)
	if err != nil {
		return nil, err
	}
	return s.openTableLocked(ctx, id, schema)
}

func (s *Store) lockLifecycle(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case s.lifecycle <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Store) unlockLifecycle() { <-s.lifecycle }

func (s *Store) openTableLocked(ctx context.Context, id string, schema Schema) (_ *Table, err error) {
	t := s.tables[id]
	switch {
	case t != nil && !maps.Equal(t.schema, schema):
		return nil, ErrInvalidSchema
	case t != nil:
		return t, nil
	}

	t = &Table{store: s, id: id, hash: schemaHash(schema), schema: maps.Clone(schema), maxRowBytes: rowSizeLimit(schema, s.options.MaxValueBytes)}
	candidate, err := t.load(ctx)
	if err != nil {
		return nil, err
	}
	t.install(candidate)
	t.start()

	s.tables[id] = t
	if s.maintenance == nil {
		s.maintenance = async.Repeat(s.refreshCtx, s.options.RefreshInterval, s.maintain)
	}
	return t, nil
}

// Sync flushes and waits for writes admitted before each table takes its queue
// snapshot. A write admitted after that snapshot may require the next Sync.
func (s *Store) Sync(ctx context.Context) error {
	if err := s.lockLifecycle(ctx); err != nil {
		return err
	}
	defer s.unlockLifecycle()
	if s.state.Load() != storeOpen {
		return ErrClosed
	}
	return s.sync(ctx)
}

func (s *Store) sync(ctx context.Context) error {
	if len(s.tables) == 0 {
		return nil
	}
	tasks := make([]async.Task[struct{}], 0, len(s.tables))
	for _, table := range s.tables {
		tasks = append(tasks, async.NewTask(func(ctx context.Context) (struct{}, error) {
			return struct{}{}, table.sync(ctx)
		}))
	}
	return async.InvokeAll(ctx, 0, tasks).Wait()
}

// Close flushes pending mutations. It is safe to retry after a timeout. Once
// Close starts, Create, Open, Sync, and writes return ErrClosed. Repeated Close
// calls return nil after shutdown completes.
func (s *Store) Close(ctx context.Context) error {
	if s.state.Load() == storeClosed {
		return nil
	}
	s.state.CompareAndSwap(storeOpen, storeClosing)
	s.cancelRefresh()

	if err := s.lockLifecycle(ctx); err != nil {
		return err
	}
	defer s.unlockLifecycle()
	if s.state.Load() == storeClosed {
		return nil
	}
	if err := s.waitRefresh(ctx); err != nil {
		return err
	}
	if err := s.sync(ctx); err != nil {
		return err
	}
	// Immutable segments remain durable when a final checkpoint cannot be
	// published. The next open can retry checkpointing them.
	if err := s.finalize(ctx); err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)) {
		return err
	}
	err := s.stopUploads()
	s.state.Store(storeClosed)
	return err
}

func (s *Store) maintain(ctx context.Context) {
	if s.state.Load() != storeOpen {
		return
	}
	if err := s.lockLifecycle(ctx); err != nil {
		return
	}
	tables := make([]*Table, 0, len(s.tables))
	for _, table := range s.tables {
		tables = append(tables, table)
	}
	s.unlockLifecycle()
	for _, table := range tables {
		if s.state.Load() != storeOpen {
			return
		}
		attempt, cancel := context.WithTimeout(ctx, storageAttemptTimeout)
		table.maintain(attempt)
		cancel()
	}
}

func (s *Store) waitRefresh(ctx context.Context) error {
	if s.maintenance == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-async.Done(s.maintenance):
		err := s.maintenance.Wait()
		if errors.Is(err, context.Canceled) {
			return nil
		}
		return err
	}
}

// stopUploads closes the shared queue after all table work has drained.
func (s *Store) stopUploads() error {
	err := s.uploads.Stop()
	for _, table := range s.tables {
		err = cmp.Or(err, table.call(context.Background(), func() error {
			table.timer.Stop()
			return table.wal.Close()
		}))
	}
	s.cancel()
	for _, table := range s.tables {
		if stopped := table.storageLoop.Wait(); stopped != nil && !errors.Is(stopped, context.Canceled) {
			err = cmp.Or(err, stopped)
		}
	}
	return err
}

func (s *Store) finalize(ctx context.Context) error {
	var first error
	for _, table := range s.tables {
		first = cmp.Or(first, table.finalize(ctx))
	}
	return first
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
	o.RefreshInterval = cmp.Or(o.RefreshInterval, defaultRefreshInterval)
	return o, nil
}

func (s *Store) reservePending(writes int, bytes int64) error {
	s.budgetMu.Lock()
	defer s.budgetMu.Unlock()
	if writes > s.options.MaxStorePendingWrites-s.pending || bytes > s.options.MaxStorePendingBytes-s.pendingBytes {
		return ErrBackpressure
	}
	s.pending += writes
	s.pendingBytes += bytes
	return nil
}

func (s *Store) releasePending(writes int, bytes int64) {
	s.budgetMu.Lock()
	s.pending -= writes
	s.pendingBytes -= bytes
	s.budgetMu.Unlock()
}

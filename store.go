package table

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"time"

	"github.com/kelindar/async"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
)

// New creates a store at s3://bucket or s3://bucket/prefix. It resolves AWS
// credentials and S3_ENDPOINT unless WithBucket supplies an existing bucket.
// The bucket must already exist. Memory is a rebuildable cache; Receipt.Wait
// waits for S3 durability. WithWAL also enables local recovery.
// Credential discovery is synchronous and may contact AWS services. WithBucket
// supplies an already configured connection instead.
//
// Options are applied in order and validated before connecting. Nil options
// and negative numeric settings return an error.
func New(location string, opts ...Option) (*Store, error) {
	var config options
	for _, apply := range opts {
		if apply == nil {
			return nil, errors.New("table: nil option")
		}
		apply(&config)
	}
	config, err := config.defaults()
	if err != nil {
		return nil, err
	}
	bucket, prefix, err := connect(location, config.Bucket)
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
		storage:       store.New(bucket, config.MaxObjectBytes),
		prefix:        prefix,
		actor:         actor,
		started:       time.Now(),
		tables:        make(map[string]*Table),
		lifecycle:     make(chan struct{}, 1),
		options:       config,
		uploads:       upload.New(ctx, maxUploads),
		ctx:           ctx,
		cancel:        cancel,
		refreshCtx:    refreshCtx,
		cancelRefresh: cancelRefresh,
	}, nil
}

// Open opens a table with an immutable schema. A nil schema only opens an
// existing table and returns ErrNotFound if absent. A non-nil schema creates
// the table if absent, or returns ErrInvalidSchema if its field IDs or types
// differ from the existing schema. An empty non-nil schema is invalid.
// Concurrent creation uses the persisted schema without replacing it.
// A later load failure can leave the table created; retry Open to load it.
// Open borrows schema for this call and keeps a copy when creating. Do not
// mutate schema until the call returns; later changes do not affect the table.
func (s *Store) Open(ctx context.Context, id string, schema Schema) (*Table, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateID(id); err != nil {
		return nil, err
	}
	var requested fields
	if schema != nil {
		var err error
		schema, requested, err = schema.compile()
		if err != nil {
			return nil, err
		}
	}
	if err := s.lockLifecycle(ctx); err != nil {
		return nil, err
	}
	defer s.unlockLifecycle()
	if s.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	stored, defs, err := s.readSchema(ctx, id)
	switch {
	case errors.Is(err, ErrNotFound) && schema != nil:
		stored, defs = schema, requested
		data, err := codec.Pack(objectSchema, stored)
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
			stored, defs, err = s.readSchema(ctx, id)
			if err != nil {
				return nil, err
			}
		}
	case err != nil:
		return nil, err
	}
	if schema != nil && !maps.Equal(stored, schema) {
		return nil, ErrInvalidSchema
	}
	return s.openTableLocked(ctx, id, stored, defs)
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

func (s *Store) openTableLocked(ctx context.Context, id string, schema Schema, defs fields) (_ *Table, err error) {
	t := s.tables[id]
	switch {
	case t != nil && (!maps.Equal(schema, t.schema) || defs.hash(schema) != t.hash):
		return nil, ErrInvalidSchema
	case t != nil:
		return t, nil
	}

	t = &Table{fields: defs, store: s, id: id, hash: defs.hash(schema), schema: schema, maxRowBytes: rowSizeLimit(schema, s.options.MaxValueBytes)}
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
// Cancellation stops waiting, not admitted uploads; retry with a fresh context.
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

// Close drains accepted mutations and releases local resources. It is safe to
// retry after a timeout. Once closing starts, writes, maintenance, Open,
// and Sync return ErrClosed. Read and Each can still use loaded tables, but
// sleeping tables cannot reload. ID, Schema, RefreshStatus, and owned Row values
// remain usable.
// Closing starts even if ctx is already canceled; its deadline bounds waiting.
// Repeated Close calls return nil after shutdown completes.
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
		table.storageGate <- struct{}{}
		<-table.storageGate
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

// Tables returns an owned, sorted list of table IDs under this store's prefix,
// including tables created by other stores. Discovery does not load rows.
func (s *Store) Tables(ctx context.Context) ([]string, error) {
	return s.discover(ctx, nil)
}

// Schemas lists owned table definitions without loading table rows.
func (s *Store) Schemas(ctx context.Context) (map[string]Schema, error) {
	schemas := make(map[string]Schema)
	if _, err := s.discover(ctx, schemas); err != nil {
		return nil, err
	}
	return schemas, nil
}

func (s *Store) discover(ctx context.Context, schemas map[string]Schema) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if s.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	entries, err := s.storage.List(ctx, s.key("", ""))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, fmt.Errorf("table: list tables: %w", err)
	}
	var ids []string
	for _, entry := range entries {
		id := entry.Name()
		if !entry.IsDir() || !identity.Valid(id) {
			continue
		}
		schema, _, err := s.readSchema(ctx, id)
		if IsNotFound(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if schemas != nil {
			schemas[id] = schema
		} else {
			ids = append(ids, id)
		}
	}
	slices.Sort(ids)
	return ids, nil
}

// EmbedText runs the configured embedder once and returns an owned vector.
// It returns ErrInvalidValue if the store has no embedder.
func (s *Store) EmbedText(ctx context.Context, text string) ([]float32, error) {
	v, err := embedText(ctx, s.options.Embedder, text)
	return slices.Clone(v), err
}

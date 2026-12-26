// Package table provides local tables backed by S3 with automatic uploads
// and refreshes across writers.
package table

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/identity"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/wait"
)

// New opens a store at s3://bucket or s3://bucket/prefix. The bucket must
// already exist. Unless [WithBucket] supplies a client, New resolves AWS
// credentials and S3_ENDPOINT and may contact AWS during setup.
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
	objects, prefix, err := store.Open(location, config.Bucket, config.MaxObjectBytes)
	if err != nil {
		return nil, err
	}
	var destination string
	if config.WALDir != "" {
		destination, err = objects.Destination()
		if err != nil {
			return nil, err
		}
	}
	actor, err := identity.New()
	if err != nil {
		return nil, fmt.Errorf("table: create actor: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	refreshCtx, cancelRefresh := context.WithCancel(context.Background())
	return &Store{
		storage:       objects,
		destination:   destination,
		prefix:        prefix,
		actor:         actor,
		started:       time.Now(),
		tables:        make(map[string]*Table),
		opening:       make(map[string]*openWait),
		closeGate:     wait.NewGate(),
		options:       config,
		uploads:       upload.New(maxUploads, min(config.MaxStorePendingWrites, uploadBacklog)),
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
func (s *Store) Open(ctx context.Context, id string, schema Schema) (opened *Table, err error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := validateID(id); err != nil {
		return nil, err
	}
	var requested fields
	if schema != nil {
		schema, requested, err = schema.compile()
		if err != nil {
			return nil, err
		}
	}
	existing, shared, err := s.beginOpen(ctx, id)
	switch {
	case err != nil:
		return nil, err
	case shared && schema != nil && !maps.Equal(schema, existing.schema):
		return nil, ErrInvalidSchema
	case shared:
		return existing, nil
	}
	defer func() { s.finishOpen(id, opened) }()
	return s.loadTable(ctx, id, existing, schema, requested)
}

// Revalidate the persisted schema even for a cached handle. Only a new
// table needs a full load, including the local WAL and remote segments.
func (s *Store) loadTable(ctx context.Context, id string, existing *Table, schema Schema, requested fields) (*Table, error) {
	stored, defs, err := s.openSchema(ctx, id, schema, requested)
	switch {
	case err != nil:
		return nil, err
	case schema != nil && !maps.Equal(stored, schema):
		return nil, ErrInvalidSchema
	case existing != nil && (!maps.Equal(stored, existing.schema) || defs.hash(stored) != existing.hash):
		return nil, ErrInvalidSchema
	case existing != nil:
		return existing, nil
	}

	config := Table{fields: defs, store: s, id: id, hash: defs.hash(stored), schema: stored, maxRowBytes: column.RowSizeLimit(stored, s.options.MaxValueBytes)}
	t, err := config.load(ctx)
	if err != nil {
		return nil, err
	}
	t.start()
	return t, nil
}

// A waiter shares a successful load, never the initiating caller's failure
// or cancellation. Only contended opens need a notification channel.
type openWait struct {
	done  chan struct{}
	table *Table
}

func (s *Store) beginOpen(ctx context.Context, id string) (existing *Table, shared bool, err error) {
	for {
		if err := ctx.Err(); err != nil {
			return nil, false, err
		}
		s.mu.Lock()
		if s.state.Load() != storeOpen {
			s.mu.Unlock()
			return nil, false, ErrClosed
		}
		if _, busy := s.opening[id]; !busy {
			s.opening[id] = nil
			existing = s.tables[id]
			s.mu.Unlock()
			return existing, false, nil
		}
		opening := s.openWait(id)
		s.mu.Unlock()
		if err := wait.For(ctx, opening.done); err != nil {
			return nil, false, err
		}
		if opening.table != nil {
			return opening.table, true, nil
		}
	}
}

// Called with mu held for an ID that is currently loading.
func (s *Store) openWait(id string) *openWait {
	if s.opening[id] == nil {
		s.opening[id] = &openWait{done: make(chan struct{})}
	}
	return s.opening[id]
}

func (s *Store) finishOpen(id string, t *Table) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t != nil && s.tables[id] == nil {
		s.tables[id] = t
		s.opened = append(s.opened, t)
		if s.maintenance == nil {
			s.maintenance = make(chan struct{})
			go s.maintain()
		}
	}
	if opening := s.opening[id]; opening != nil {
		opening.table = t
		close(opening.done)
	}
	delete(s.opening, id)
}

// If another creator wins, use the persisted schema for validation.
func (s *Store) openSchema(ctx context.Context, id string, schema Schema, defs fields) (Schema, fields, error) {
	stored, compiled, err := s.readSchema(ctx, id)
	if schema == nil || !errors.Is(err, ErrNotFound) {
		return stored, compiled, err
	}
	data, err := codec.Pack(objectSchema, schema)
	switch {
	case err != nil:
		return nil, nil, fmt.Errorf("table: encode schema: %w", err)
	case int64(len(data)) > s.options.MaxObjectBytes:
		return nil, nil, ErrTooLarge
	}
	_, created, err := s.storage.Create(ctx, s.key(id, "schema.bin"), data)
	switch {
	case err != nil:
		return nil, nil, fmt.Errorf("table: create schema: %w", err)
	case created:
		return schema, defs, nil
	default:
		return s.readSchema(ctx, id)
	}
}

// Flush submits pending writes across all open tables and waits for S3.
// Uploads normally start automatically after a 10 ms batching delay.
// Each table takes its own queue snapshot. Later writes may need another Flush.
// Canceling the wait leaves uploads running. Retry with a fresh context.
// Use [Receipt.Wait] for a single write or [Table.Refresh] to read remote changes.
func (s *Store) Flush(ctx context.Context) error {
	tables, err := s.snapshot(ctx)
	if err != nil {
		return err
	}
	return flushTables(ctx, tables)
}

// Handles retain their identity through hibernation. Open can append to
// this list without changing the prefix captured by Flush or maintenance.
func (s *Store) snapshot(ctx context.Context) ([]*Table, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch err := ctx.Err(); {
	case err != nil:
		return nil, err
	case s.state.Load() != storeOpen:
		return nil, ErrClosed
	}
	return s.opened, nil
}

func flushTables(ctx context.Context, tables []*Table) error {
	// Submit every table before waiting. Upload workers run concurrently and
	// no table lock is held while another table is being flushed.
	receipts := make([]<-chan struct{}, 0, len(tables))
	var errs []error
	for _, table := range tables {
		var err error
		receipts, err = table.flush(ctx, receipts)
		if err != nil {
			// Close can overtake a captured snapshot. It cancels the store
			// only after draining every table and shutting down the workers.
			if errors.Is(err, ErrClosed) && table.store.ctx.Err() != nil {
				break
			}
			errs = append(errs, err)
			if ctx.Err() != nil {
				return errors.Join(errs...)
			}
		}
	}
	if err := cmp.Or(wait.For(ctx, receipts...), ctx.Err()); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// flush submits pending writes and captures their completion signals under
// one command lock. It never waits for storage.
func (t *Table) flush(ctx context.Context, receipts []<-chan struct{}) ([]<-chan struct{}, error) {
	err := t.call(ctx, func() error {
		if err := t.flushQueued(); err != nil {
			return err
		}
		// The last receipt closes after all earlier ones in the batch.
		// Capture it before releasing the lock to exclude later writes.
		receipts = slices.Grow(receipts, len(t.batches))
		for _, b := range t.batches {
			last := &b.items[len(b.items)-1]
			if last.done == nil { // Replayed writes have no waiting caller.
				last.done = make(chan struct{})
			}
			receipts = append(receipts, last.done)
		}
		return nil
	})
	return receipts, err
}

// Close drains accepted writes, attempts a final checkpoint and cleanup,
// and releases local resources. Durable segments survive a failed checkpoint.
// You can retry Close after a timeout. Once closing starts, writes, Open,
// Refresh and Flush return ErrClosed. Read and Each can still use loaded tables, but
// sleeping tables cannot reload. ID, Schema, Stats, and owned Row values
// remain usable.
// Closing starts even if ctx is already canceled; its deadline bounds waiting.
// Repeated Close calls return nil after shutdown completes.
func (s *Store) Close(ctx context.Context) error {
	if s.state.Load() == storeClosed {
		return nil
	}
	s.state.CompareAndSwap(storeOpen, storeClosing)
	s.cancelRefresh()

	if err := s.closeGate.Acquire(ctx); err != nil {
		return err
	}
	defer s.closeGate.Unlock()
	if s.state.Load() == storeClosed {
		return nil
	}
	// Admission has stopped. Wait for any loaders that can still publish
	// a handle or start maintenance before accessing the final list.
	s.mu.Lock()
	opening := make([]<-chan struct{}, 0, len(s.opening))
	for id := range s.opening {
		opening = append(opening, s.openWait(id).done)
	}
	s.mu.Unlock()
	if err := wait.For(ctx, opening...); err != nil {
		return err
	}
	if err := wait.For(ctx, s.maintenance); err != nil {
		return err
	}
	if err := flushTables(ctx, s.opened); err != nil {
		return err
	}
	// Immutable segments remain durable when a final checkpoint cannot be
	// published. The next open can retry checkpointing them.
	for _, table := range s.opened {
		err := table.run(ctx, table.compact)
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	err := s.stopUploads()
	s.state.Store(storeClosed)
	return err
}

const maintenanceWorkers = 4

// One ticker per store. Close cancels the poll before draining writes.
func (s *Store) maintain() {
	defer close(s.maintenance)
	ticker := time.NewTicker(s.options.RefreshInterval)
	defer ticker.Stop()
	// One long checkpoint must not stall refreshes on unrelated tables.
	// The storage gate already excludes overlapping polls of the same table.
	var workers sync.WaitGroup
	defer workers.Wait()
	slots := make(chan struct{}, maintenanceWorkers)
	ctx := s.refreshCtx
	// Rotate priority so the same retries cannot claim every long attempt.
	for start := 0; ; start++ {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		tables, err := s.snapshot(ctx)
		if err != nil {
			return
		}
		for i := range tables {
			table := tables[(start+i)%len(tables)]
			select {
			case <-ctx.Done():
				return
			case slots <- struct{}{}:
			}
			workers.Go(func() {
				defer func() { <-slots }()
				table.maintain(ctx)
			})
		}
	}
}

// stopUploads closes the shared queue after all table work has drained.
func (s *Store) stopUploads() error {
	s.uploads.Stop()
	var err error
	for _, table := range s.opened {
		err = cmp.Or(err, table.call(context.Background(), func() error {
			table.stopFlush()
			return table.wal.Close()
		}))
	}
	s.cancel()
	return err
}

func (s *Store) reservePending(writes int, bytes int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if writes > s.options.MaxStorePendingWrites-s.pending || bytes > s.options.MaxStorePendingBytes-s.pendingBytes {
		return ErrBackpressure
	}
	s.pending += writes
	s.pendingBytes += bytes
	return nil
}

func (s *Store) releasePending(writes int, bytes int64) {
	s.mu.Lock()
	s.pending -= writes
	s.pendingBytes -= bytes
	s.mu.Unlock()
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

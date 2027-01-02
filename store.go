// Package table provides tables backed by memory, local files or S3 with automatic uploads
// and refreshes across writers.
package table

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/identity"
	"github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/upload"
	"github.com/kelindar/table/internal/version"
	"github.com/kelindar/table/internal/wait"
)

const (
	storeOpen uint32 = iota
	storeClosing
	storeClosed
)

// Store manages local tables and uploads accepted writes automatically.
// Writes are visible locally as soon as they are accepted. With [WithWAL],
// the store also saves them to the local log before returning.
// A Store is safe for concurrent use. Create it with [New].
type Store struct {
	storage       objectStore
	cache         *pageCache
	requests      *store.Requests
	prefix        string
	destination   string
	actor         string
	started       time.Time // immutable monotonic origin for table activity.
	closeGate     wait.Gate // serializes Close attempts
	versions      version.Cache[Table, Version]
	opening       map[string]*openWait
	tables        map[string]*Table
	options       options
	mu            sync.Mutex // protects the table registry and pending totals. Never held across I/O.
	opened        []*Table
	pending       int
	pendingBytes  int64
	uploads       *upload.Pool[func()]
	longUploads   atomic.Int32
	state         atomic.Uint32
	newSegmentID  func() (string, error)
	encodeSegment func(segmentOf[queued]) ([]byte, error)
	ctx           context.Context
	cancel        context.CancelFunc
	refreshCtx    context.Context
	cancelRefresh context.CancelFunc
	maintenance   chan struct{}
	longRunning   atomic.Int32
}

// StoreStats counts S3 client operations across all tables since New.
// Counts include failed calls and table retries. Pagination, fallback requests
// and retries inside the S3 client are not counted separately.
type StoreStats struct {
	Gets, Lists, Puts, Deletes uint64
}

// Stats reads the cumulative counters without contacting S3.
func (s *Store) Stats() StoreStats {
	r := s.requests
	return StoreStats{Gets: r.Gets.Load(), Lists: r.Lists.Load(), Puts: r.Puts.Load(), Deletes: r.Deletes.Load()}
}

// New opens an isolated :memory: store, a persistent file:///absolute/path
// directory, or an S3 location (s3://bucket or s3://bucket/prefix).
// Memory stores reject [WithWAL]. Only S3 accepts [WithBucket].
//
// The S3 bucket must already exist. Unless [WithBucket] supplies a client, New resolves AWS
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
	if config.MaxMemory > 0 && location == ":memory:" {
		return nil, errors.New("table: memory budget requires persistent storage")
	}
	conn, err := store.Connect(location, config.Bucket, config.MaxObjectBytes, config.WALDir != "")
	if err != nil {
		return nil, err
	}
	var cache *pageCache
	if config.MaxMemory > 0 {
		cache = &pageCache{budget: config.MaxMemory, load: wait.NewGate()}
		if store.IsFile(conn.Objects) {
			cache.readers = checkpoint.NewReaders(config.MaxMemory)
		}
	}
	actor, err := identity.New()
	if err != nil {
		return nil, fmt.Errorf("table: create actor: %w", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	refreshCtx, cancelRefresh := context.WithCancel(context.Background())
	return &Store{
		storage:       conn.Objects,
		cache:         cache,
		requests:      conn.Requests,
		destination:   conn.Destination,
		prefix:        conn.Prefix,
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

// Flush submits pending writes across all open tables and waits for storage.
// Uploads normally start automatically after a 100 ms batching delay.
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
			t.lastError = fmt.Errorf("table: prepare upload: %w", err)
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
	// Use a separate queue so slow checkpoints cannot block uploads.
	ctx := s.refreshCtx
	pool := upload.Start(maintenanceWorkers, 0, func(t *Table) { t.maintain(ctx) })
	defer pool.Stop()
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
		now := int64(time.Since(s.started))
		for i := range tables {
			t := tables[(start+i)%len(tables)]
			if !t.pollReady(now) {
				continue
			}
			select {
			case <-ctx.Done():
				return
			case pool.Jobs <- t:
			}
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
	if s.cache != nil {
		err = cmp.Or(err, s.cache.readers.Close())
		s.cache.resize(0)
	}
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
	if s.cache != nil && bytes != 0 {
		s.cache.resize(s.options.MaxMemory - s.pendingBytes)
	}
	return nil
}

func (s *Store) releasePending(writes int, bytes int64) {
	s.mu.Lock()
	s.pending -= writes
	s.pendingBytes -= bytes
	if s.cache != nil && bytes != 0 {
		s.cache.resize(s.options.MaxMemory - s.pendingBytes)
	}
	s.mu.Unlock()
}

// EmbedText runs the configured embedder once and returns an owned vector.
// It returns ErrInvalidValue if the store has no embedder.
func (s *Store) EmbedText(ctx context.Context, text string) ([]float32, error) {
	v, err := embedText(ctx, s.options.Embedder, text)
	return slices.Clone(v), err
}

const (
	batchWindow            = 100 * time.Millisecond
	maxPending             = 4096
	maxUploads             = 4
	uploadBacklog          = 256 // Absorb multi-table Flush bursts without scheduling a retry per table.
	defaultMaxObjectBytes  = 64 << 20
	storageAttemptTimeout  = 5 * time.Second
	defaultRefreshInterval = 5 * time.Second
	idleIntervals          = 12
)

// Option configures a store. New applies options in order, so the last value
// wins. Numeric zero values use the documented defaults.
// Options can be reused across stores; New does not retain the option slice.
type Option func(*options)

type options struct {
	MaxMemory             int64
	memoryErr             error
	Bucket                *s3.Bucket
	Embedder              Embedder
	FlushInterval         time.Duration
	WALDir                string
	MaxBatchBytes         int64
	MaxPendingWrites      int
	MaxPendingBytes       int64
	MaxStorePendingWrites int
	MaxStorePendingBytes  int64
	MaxValueBytes         int
	MaxObjectBytes        int64
	RefreshInterval       time.Duration
	fixedRefresh          bool
}

// Embedder converts text into a vector using the model that produced the
// stored vectors. Implementations must support concurrent calls and return
// an owned slice. The store does not close the embedder.
type Embedder interface {
	EmbedText(context.Context, string) ([]float32, error)
}

// WithEmbedder enables text queries on vector fields and string Set calls
// inside Insert and Write. Nil disables embedding. Raw vectors always work.
func WithEmbedder(model Embedder) Option {
	return func(o *options) { o.Embedder = model }
}

func embedText(ctx context.Context, model Embedder, text string) ([]float32, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if model == nil {
		return nil, fmt.Errorf("%w: text query on a vector field requires WithEmbedder", ErrInvalidValue)
	}
	v, err := model.EmbedText(ctx, text)
	if err != nil {
		return nil, fmt.Errorf("table: embed text: %w", err)
	}
	return v, ctx.Err()
}

// WithBucket supplies an existing client and bucket, borrowed by the Store.
// A nil bucket uses New's location and AWS credentials instead.
func WithBucket(bucket *s3.Bucket) Option {
	return func(o *options) { o.Bucket = bucket }
}

// WithFlushInterval sets how long the store batches writes before uploading
// automatically. The default is 100 ms. Full batches and [Store.Flush] can
// trigger earlier uploads. Backlogs and retries can delay completion.
func WithFlushInterval(interval time.Duration) Option {
	return func(o *options) { o.FlushInterval = interval }
}

// WithWAL enables a local write-ahead log in dir. Reuse the directory across
// restarts with the same endpoint, bucket, prefix and table name. Drain logs
// from older releases before upgrading. An empty path disables the log.
func WithWAL(dir string) Option {
	return func(o *options) { o.WALDir = dir }
}

// WithoutWAL disables the local write-ahead log, including a prior WithWAL option.
func WithoutWAL() Option {
	return WithWAL("")
}

// WithMaxBatchBytes caps each encoded segment. Default 1 MiB.
func WithMaxBatchBytes(bytes int64) Option {
	return func(o *options) { o.MaxBatchBytes = bytes }
}

// WithPending caps one table's unresolved writes and bytes.
// With WAL enabled, the byte limit also caps retained WAL payloads.
// If a pending record exceeds a reduced limit, Open returns ErrTooLarge.
// Raise the limit and reopen to recover the unchanged log.
// Defaults 4096 writes and 64 MiB. Each zero selects its default.
// A later WithPending replaces both limits.
func WithPending(writes int, bytes int64) Option {
	return func(o *options) {
		o.MaxPendingWrites, o.MaxPendingBytes = writes, bytes
	}
}

// WithStorePending caps unresolved writes and bytes across the store.
// Defaults 16384 writes and 256 MiB. Each zero selects its default.
// A later WithStorePending replaces both limits.
func WithStorePending(writes int, bytes int64) Option {
	return func(o *options) {
		o.MaxStorePendingWrites, o.MaxStorePendingBytes = writes, bytes
	}
}

// WithMaxValueBytes caps each text, compact JSON, BLOB or packed vector value. Default 1 MiB.
func WithMaxValueBytes(bytes int) Option {
	return func(o *options) { o.MaxValueBytes = bytes }
}

// WithMaxObjectBytes caps encoded objects and reads. Default 64 MiB.
// Decoded rows are bounded by the schema and WithMaxValueBytes instead.
func WithMaxObjectBytes(bytes int64) Option {
	return func(o *options) { o.MaxObjectBytes = bytes }
}

// WithMaxMemory enables paged reads and writes on persistent stores. Pass
// bytes or a whole percentage such as "20%" of the memory available to
// the process. New resolves percentages once, separately for each store.
// The byte budget is shared by decoded pages and pending writes across all
// tables. Allow extra memory for active scans, decoding and SQL workspaces.
// Zero keeps the default resident engine.
func WithMaxMemory[T int | int64 | string](limit T) Option {
	return func(o *options) {
		o.memoryErr = nil
		switch v := any(limit).(type) {
		case int:
			o.MaxMemory = int64(v)
		case int64:
			o.MaxMemory = v
		case string:
			o.MaxMemory, o.memoryErr = store.MemoryPercent(v)
		}
	}
}

// WithRefreshInterval sets a fixed polling interval for open tables.
// Zero restores adaptive polling (5 seconds to 5 minutes). Busy tables may
// skip polls. Idle resident tables hibernate after twelve base intervals.
func WithRefreshInterval(interval time.Duration) Option {
	return func(o *options) { o.RefreshInterval = interval }
}

func (o options) defaults() (options, error) {
	if o.memoryErr != nil {
		return options{}, o.memoryErr
	}
	if o.MaxMemory < 0 || o.FlushInterval < 0 || o.MaxBatchBytes < 0 || o.MaxPendingWrites < 0 || o.MaxPendingBytes < 0 || o.MaxStorePendingWrites < 0 || o.MaxStorePendingBytes < 0 || o.MaxValueBytes < 0 || o.MaxObjectBytes < 0 || o.RefreshInterval < 0 {
		return options{}, errors.New("table: options must not be negative")
	}

	o.FlushInterval = cmp.Or(o.FlushInterval, batchWindow)
	o.MaxBatchBytes = cmp.Or(o.MaxBatchBytes, 1<<20)
	o.MaxPendingWrites = cmp.Or(o.MaxPendingWrites, maxPending)
	o.MaxPendingBytes = cmp.Or(o.MaxPendingBytes, defaultMaxObjectBytes)
	o.MaxStorePendingWrites = cmp.Or(o.MaxStorePendingWrites, maxPending*maxUploads)
	o.MaxStorePendingBytes = cmp.Or(o.MaxStorePendingBytes, 256<<20)
	if o.MaxMemory > 0 {
		o.MaxStorePendingBytes = min(o.MaxStorePendingBytes, o.MaxMemory)
	}
	o.MaxValueBytes = cmp.Or(o.MaxValueBytes, 1<<20)
	o.MaxObjectBytes = cmp.Or(o.MaxObjectBytes, defaultMaxObjectBytes)
	o.fixedRefresh = o.RefreshInterval > 0
	o.RefreshInterval = cmp.Or(o.RefreshInterval, defaultRefreshInterval)
	return o, nil
}

var (
	// ErrInvalidSchema reports a missing, malformed, or conflicting schema.
	ErrInvalidSchema = column.ErrInvalid
	// ErrInvalidID reports an empty or path-like table or row ID.
	ErrInvalidID = errors.New("table: invalid ID")
	// ErrInvalidValue reports a value whose type is not accepted by its field.
	ErrInvalidValue = row.ErrInvalidValue
	// ErrReadOnly reports an attempt to modify a historical table.
	ErrReadOnly = errors.New("table: read-only version")
	// ErrNotFound reports a missing table, version or row.
	ErrNotFound = version.ErrNotFound
	// ErrExists reports an attempt to restore a visible row.
	ErrExists = errors.New("table: record already exists")
	// ErrClosed reports an operation requiring an open store after closing starts.
	ErrClosed = errors.New("table: store is closed")
	// ErrBackpressure reports a full pending-write queue.
	ErrBackpressure = errors.New("table: pending writes full")
	// ErrTooLarge reports a value, mutation, or stored object above its configured limit.
	ErrTooLarge = store.ErrTooLarge
	// ErrInvalidSegment reports a stored segment or checkpoint that violates
	// the table schema or timestamp format.
	ErrInvalidSegment = checkpoint.ErrInvalidSegment
)

// IsNotFound reports whether err is ErrNotFound or wraps it. It returns false
// for nil and errors unrelated to a missing table or row.
func IsNotFound(err error) bool { return errors.Is(err, ErrNotFound) }

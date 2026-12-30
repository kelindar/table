package table

import (
	"cmp"
	"context"
	"errors"
	"maps"
	"math"
	"math/bits"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kelindar/bitmap"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/version"
	"github.com/kelindar/table/internal/wait"
	"github.com/kelindar/table/internal/wal"
)

// Table is a local view of an S3-backed table, obtained from [Store.Open].
// Active tables pull changes automatically. Concurrent edits to different
// fields merge. For the same field, the latest timestamp wins, with writer
// ID breaking ties. A Table is safe for concurrent use. A [Row] is not.
type Table struct {
	store                 *Store
	historical            bool
	id                    string
	hash                  uint64
	schema                Schema
	fields                fields
	maxRowBytes           int64
	validation, validated *versionCheck // protected by store.mu
	lastReleased          atomic.Uint64 // known absent, version numbers are never reused

	mu            sync.RWMutex           // protects the row view and refresh status
	records       map[string]recordState // Unsealed and evacuated rows. Nil while asleep.
	columns       row.Index
	sealing       *sealJob
	view          atomic.Pointer[readView]
	ordered       *orderDelta
	orderHint     string
	known         map[string]segmentState // last listing or local upload generation
	generation    uint64
	clock         stamp
	sleepUntil    atomic.Int64 // Sleeping sweep relative to store.started, zero while active.
	lastUsed      atomic.Int64 // elapsed nanoseconds since store.started.
	lastRefresh   time.Time
	refreshErr    error
	compactionErr error

	commandMu   wait.Gate     // serializes mutations and queue changes; take before mu
	waiting     atomic.Int32  // WAL writers waiting on commandMu
	handoff     chan struct{} // Pass commandMu directly to a queued WAL writer.
	storageGate wait.Gate     // serializes storage operations without a resident worker.

	// Serialized by storageGate.
	maintenance
	prefix     version.Snapshot // Cached segment prefix of the current version page.
	covered    version.Snapshot // Immutable segment coverage used by repeated pins.
	checkpoint string
	shards     []checkpoint.Shard

	// commandMu protects this mutable state.
	lastError    error
	group        *writeGroup
	staged       []stagedWrite
	queue        []queued
	queueBytes   int64
	batches      []*batch
	pending      int
	pendingBytes int64
	wal          *wal.Log
	timer        *time.Timer
	flushAt      time.Time
}

// ID returns the stable table ID.
func (t *Table) ID() string { return t.id }

// Schema returns a copy of the immutable table schema.
func (t *Table) Schema() Schema { return maps.Clone(t.schema) }

// EmbedText uses the owning store's configured embedder, including for historical views.
func (t *Table) EmbedText(ctx context.Context, text string) ([]float32, error) {
	return t.store.EmbedText(ctx, text)
}

// The payload and schema are immutable. Each row stages its own edits.
func (t *Table) row(id string, payload []byte) Row {
	return Row{
		base: column.Ref{ID: id}, payload: payload, schema: t.fields,
		maxValueBytes: t.store.options.MaxValueBytes,
	}
}

func (t *Table) recordRow(id string, payload []byte, base *column.Ref) Row {
	r := t.row(id, payload)
	if base != nil {
		r.base = *base
	}
	return r
}

// Read returns an owned copy of a visible row from the local view. It returns
// ErrNotFound and a zero row when the row is missing or deleted. Use IsNotFound
// to distinguish absence from cancellation and other read failures.
// After Store.Close starts, loaded tables remain readable; sleeping tables
// return ErrClosed because they cannot reload.
func (t *Table) Read(ctx context.Context, id string) (Row, error) {
	if err := validateID(id); err != nil {
		return Row{}, cmp.Or(ctx.Err(), err)
	}
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return Row{}, err
	}
	if ref := t.columns.Location(id); ref.Block != nil {
		visible := t.columns.Pages[ref.Block].Visible.Contains(ref.Slot)
		t.mu.RUnlock()
		if !visible {
			return Row{}, ErrNotFound
		}
		return t.recordRow(id, nil, &ref), nil
	}
	r := t.records[id]
	t.mu.RUnlock()
	if !r.Exists {
		return Row{}, ErrNotFound
	}
	return t.recordRow(id, r.Payload, r.Base), nil
}

// Stats describes the resident state of one table.
type Stats struct {
	Rows            int       // Cached records, including deleted rows retained for Restore.
	PendingWrites   int       // Published mutations awaiting upload.
	PendingBytes    int64     // Encoded size of those mutations.
	WALBytes        int64     // Retained WAL payload, including any staged group.
	Uploads         int       // Prepared batches, including queued and retrying uploads.
	LastError       error     // Most recent WAL or upload failure, retained after success.
	LastRefresh     time.Time // Most recent successful load or refresh.
	RefreshError    error     // Latest load or refresh error, cleared on success.
	CompactionError error     // Latest checkpoint or cleanup failure, cleared on successful compaction.
}

// Stats takes a snapshot under the writer lock without loading a sleeping
// table. It remains available after Close. Do not call it inside Write.
func (t *Table) Stats() Stats {
	t.commandMu.Lock()
	defer t.commandMu.Unlock()
	t.mu.RLock()
	defer t.mu.RUnlock()
	s := Stats{
		Rows:            t.rowCount(),
		PendingWrites:   t.pending,
		PendingBytes:    t.pendingBytes,
		Uploads:         len(t.batches),
		LastError:       t.lastError,
		LastRefresh:     t.lastRefresh,
		RefreshError:    t.refreshErr,
		CompactionError: t.compactionErr,
	}
	if t.wal != nil {
		s.WALBytes = t.wal.Bytes()
	}
	return s
}

// Count returns the number of visible rows in the local view.
func (t *Table) Count(ctx context.Context) (int, error) {
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return 0, err
	}
	n := t.columns.Visible
	t.mu.RUnlock()
	return n, nil
}

// Replace the directory and its visibility index together. Open scans own
// their captured views and stay valid across sleep, reload and checkpoint adoption.
func (t *Table) replaceRows(records map[string]recordState, index row.Index) {
	t.records, t.columns, t.sealing = records, index, nil
	t.view.Store(nil)
	t.ordered = nil
	t.orderHint = ""
}

// Blocks own immutable slot identities. Only visibility and the unsealed
// tail need copying. Readers share this view until the next mutation.
type readView struct {
	scanCache column.ScanCache
	snapshotRows
	base      orderPair
	changed   map[string]struct{}
	orderMu   sync.Mutex
	requested string
	orderPair
}

type snapshotRows struct {
	pages []pageView
	delta []viewRow
}

type pageView struct {
	block   *column.Block
	visible bitmap.Bitmap
}

type viewRow struct {
	base    *column.Ref
	id      string
	payload []byte
}

func (r *viewRow) read() (column.Ref, []byte) {
	if r.base != nil {
		return *r.base, r.payload
	}
	return column.Ref{ID: r.id}, r.payload
}

// A short snapshot can stop after the first blocks containing enough
// visible rows. Only complete views may be shared by later scans.
func (t *Table) capture(ctx context.Context, limit int) *readView {
	if v := t.view.Load(); v != nil {
		return v
	}
	v := &readView{requested: t.orderHint}
	v.scanCache.Rows = t.columns.Visible
	if len(t.columns.Pages) > 0 && v.capturePages(&t.columns, limit) {
		return v
	}
	v.delta = make([]viewRow, 0, min(limit, len(t.records)))
	for id, r := range t.records {
		if r.Exists {
			v.delta = append(v.delta, viewRow{r.Base, id, r.Payload})
		}
		if len(v.delta) == limit || ctx.Err() != nil {
			return v
		}
	}
	if !t.view.CompareAndSwap(nil, v) {
		return t.view.Load()
	}
	return v
}

func (v *readView) capturePages(x *row.Index, limit int) bool {
	v.pages = make([]pageView, 0, min(limit, len(x.Pages)))
	words := make(bitmap.Bitmap, 0, (min(limit, x.PackedLen())+63)/64+cap(v.pages))
	short := limit <= 64
	for b, p := range x.Pages {
		start := len(words)
		if short {
			for _, mask := range p.Visible {
				words = append(words, mask)
				limit -= bits.OnesCount64(mask)
				if limit <= 0 {
					break
				}
			}
		} else {
			words = append(words, p.Visible...)
		}
		v.pages = append(v.pages, pageView{b, words[start:]})
		if limit <= 0 {
			return true
		}
	}
	return false
}

// Snapshot captures a local view. A positive limit bounds the number of
// rows returned. The single-consumer iterator owns no locks.
func (t *Table) Snapshot(ctx context.Context, limit int) (func() (Row, bool), error) {
	s, err := t.scan(ctx, limit)
	if err != nil {
		return nil, err
	}
	return s.next, nil
}

// Cursor returns a single-consumer snapshot. Call close to release it.
// Context controls opening only. Do not call next and close concurrently.
func (t *Table) Cursor(ctx context.Context) (next func() (Row, bool), close func(), err error) {
	if q, ok := ctx.(*column.Seek); ok {
		q.NextDirect = nil
		if reader, ok := q.Reader.(*RowReader); ok && q.Field == "" {
			release, err := t.directCursor(q, reader)
			return nil, release, err
		}
		release, err := t.orderedCursor(q)
		return nil, release, err
	}
	s, err := t.scan(ctx, 0)
	if err != nil {
		return nil, nil, err
	}
	return s.next, func() { s = scan{} }, nil
}

type scan struct {
	snapshotRows
	scanCache            *column.ScanCache
	table                *Table
	page, pos, remaining int // pos indexes visibility words, then delta rows.
	mask                 uint64
	filters              []column.Filter
	vector               string
	packed               *column.Values
}

func (t *Table) scan(ctx context.Context, limit int) (scan, error) {
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return scan{}, err
	}
	if limit <= 0 {
		limit = math.MaxInt
	}
	v := t.capture(ctx, limit)
	t.mu.RUnlock()
	s := scan{table: t, snapshotRows: v.snapshotRows, scanCache: &v.scanCache, remaining: limit}
	if filters, ok := ctx.Value(column.Filters{}).([]column.Filter); ok {
		s.filters = filters
	}
	return s, ctx.Err()
}

func (s *scan) next() (Row, bool) {
	var row Row
	if s.remaining == 0 || !s.advance(&row) {
		*s = scan{}
		return Row{}, false
	}
	s.remaining--
	row.schema = s.table.fields
	row.maxValueBytes = s.table.store.options.MaxValueBytes
	return row, true
}

func (s *scan) candidates(p pageView) uint64 {
	mask := p.visible[s.pos]
	if s.vector != "" {
		if s.pos == 0 {
			s.packed = p.block.Fields[s.vector]
		}
		if s.packed == nil || s.pos >= len(s.packed.Valid) {
			return 0
		}
		mask &= s.packed.Valid[s.pos]
	}
	for _, f := range s.filters {
		masks := p.block.Bools[f.Name]
		if masks == nil || s.pos >= len(masks[f.Bit]) {
			return 0
		}
		mask &= masks[f.Bit][s.pos]
	}
	return mask
}

// Only identity and immutable storage change between rows of a scan.
func (s *scan) advance(row *Row) bool {
	for s.page < len(s.pages) {
		p := s.pages[s.page]
		if s.mask != 0 {
			ref := p.block.RefAt(uint32((s.pos-1)*64 + bits.TrailingZeros64(s.mask)))
			s.mask &= s.mask - 1
			row.payload, row.base = nil, ref
			return true
		}
		if s.pos == len(p.visible) {
			s.page++
			s.pos, s.packed = 0, nil
			continue
		}
		s.mask = s.candidates(p)
		s.pos++
	}
	if s.pos == len(s.delta) {
		return false
	}
	row.base, row.payload = s.delta[s.pos].read()
	s.pos++
	return true
}

func (t *Table) isActive() bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.records != nil
}

func (t *Table) touch() {
	t.lastUsed.Store(int64(time.Since(t.store.started)))
}

// lockRows leaves mu locked on success. A sleeping table must
// reload outside mu, then recheck residency in case maintenance won the race.
func (t *Table) lockRows(ctx context.Context, lock sync.Locker) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		lock.Lock()
		if t.records != nil {
			t.touch()
			return nil
		}
		lock.Unlock()
		if err := t.runActive(ctx, nil); err != nil {
			return err
		}
	}
}

// runActive holds the storage gate through wake-up and the optional action.
// A reader or writer passes nil and reacquires its own lock after wake-up.
func (t *Table) runActive(ctx context.Context, action func(context.Context) error) error {
	switch err := ctx.Err(); {
	case err != nil:
		return err
	case t.store.state.Load() != storeOpen:
		return ErrClosed
	}
	return t.run(ctx, func(ctx context.Context) error {
		if t.store.state.Load() != storeOpen {
			return ErrClosed
		}
		if err := t.activate(ctx); err != nil {
			return err
		}
		t.touch()
		if action == nil {
			return nil
		}
		return action(ctx)
	})
}

func (t *Table) emptyView() *Table {
	return &Table{commandMu: wait.NewGate(),
		store: t.store, id: t.id, hash: t.hash, schema: t.schema, fields: t.fields,
		maxRowBytes: t.maxRowBytes,
		records:     make(map[string]recordState), known: make(map[string]segmentState),
	}
}

func (t *Table) load(ctx context.Context) (loaded *Table, err error) {
	candidate := t.emptyView()
	candidate.wal, err = wal.OpenFor(t.store.options.WALDir, t.store.destination, t.store.prefix, t.id)
	if err != nil {
		return nil, err
	}
	defer func() {
		// A storage panic also leaves the candidate unpublished.
		if loaded == nil {
			err = candidate.discard(err)
		}
	}()
	// Load durable stamps first so replay only queues changes missing from storage.
	if err = candidate.refresh(ctx); err != nil {
		return nil, err
	}
	if err = candidate.replayWAL(ctx); err != nil {
		return nil, err
	}
	if err = ctx.Err(); err != nil {
		return nil, err
	}
	candidate.columns.Compact(candidate.fields)
	if err := candidate.trimWAL(0); err != nil {
		candidate.lastError = err
	}
	candidate.recordRefresh(nil)
	candidate.pollDelay = 1
	candidate.touch()
	return candidate, nil
}

// Unpublished tables have no workers to drain and own all replay reservations.
func (t *Table) discard(cause error) error {
	t.store.releasePending(t.pending, t.pendingBytes)
	if err := t.wal.Close(); err != nil {
		return errors.Join(cause, err)
	}
	return cause
}

func (t *Table) activate(ctx context.Context) error {
	if t.isActive() {
		return nil
	}
	candidate, err := t.load(ctx)
	if err != nil {
		t.recordRefresh(err)
		return err
	}
	if err := t.call(ctx, func() error {
		if t.store.state.Load() != storeOpen {
			return ErrClosed
		}
		t.install(candidate)
		if t.pending > 0 {
			t.schedule(0)
		}
		return nil
	}); err != nil {
		return candidate.discard(err)
	}
	return nil
}

// install transfers ownership of an unpublished candidate to the table.
func (t *Table) install(candidate *Table) {
	t.mu.Lock()
	t.replaceRows(candidate.records, candidate.columns)
	t.sleepUntil.Store(0)
	t.known, t.generation = candidate.known, candidate.generation
	t.held = candidate.held
	t.observeHistory(candidate.versioned, candidate.released)
	t.clock, t.checkpoint, t.shards = candidate.clock, candidate.checkpoint, candidate.shards
	t.pollDelay, t.skipPolls = 1, 0
	t.lastRefresh, t.refreshErr = candidate.lastRefresh, candidate.refreshErr
	t.mu.Unlock()
	if candidate.lastError != nil {
		t.lastError = candidate.lastError
	}
	t.wal = candidate.wal
	t.queue, t.queueBytes = candidate.queue, candidate.queueBytes
	t.pending, t.pendingBytes = candidate.pending, candidate.pendingBytes
}

package table

import (
	"context"
	"slices"
	"weak"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/version"
	"github.com/kelindar/table/internal/wait"
)

// Version identifies an immutable snapshot within one table. Zero is invalid.
type Version uint64

type snapshot struct {
	Head     checkpoint.Pointer
	Segments []string
}

// Pin flushes this table's pending writes and retains the durable snapshot
// until Unpin. Concurrent uploads may be included. IDs start at one.
func (t *Table) Pin(ctx context.Context) (Version, error) {
	switch {
	case t.historical:
		return 0, ErrReadOnly
	case t.store.state.Load() != storeOpen:
		return 0, ErrClosed
	}
	if err := flushTables(ctx, []*Table{t}); err != nil {
		return 0, err
	}
	var v Version
	err := t.run(ctx, func(ctx context.Context) error {
		var err error
		v, err = t.changeVersion(ctx, 0)
		return err
	})
	return v, err
}

// Unpin releases v for garbage collection. Already opened views stay usable.
func (t *Table) Unpin(ctx context.Context, v Version) error {
	switch {
	case t.historical:
		return ErrReadOnly
	case t.store.state.Load() != storeOpen:
		return ErrClosed
	case v == 0:
		return ErrNotFound
	}
	return t.run(ctx, func(ctx context.Context) error {
		_, err := t.changeVersion(ctx, v)
		return err
	})
}

// Each attempt lists segments after reading the root. If a checkpoint
// advances and prunes any of them, our conditional write must fail.
func (t *Table) changeVersion(ctx context.Context, remove Version) (Version, error) {
	for attempt := 0; ; attempt++ {
		if err := publicationAttempt(ctx, attempt); err != nil {
			return 0, err
		}
		if t.store.state.Load() != storeOpen {
			return 0, ErrClosed
		}
		root, etag, err := t.readRoot(ctx)
		if err != nil {
			return 0, err
		}
		t.observeHistory(root.Last != 0, root.PendingRelease())
		previous := root.Index
		var change pageChange
		err = t.updateIndex(ctx, &root, remove, &change)
		if err != nil {
			t.discardProposal(ctx, change)
		}
		retry, err := t.retryCheckpoint(ctx, etag, err)
		switch {
		case retry:
			continue
		case err != nil:
			return 0, err
		}
		ok, err := t.publishRoot(ctx, etag, root)
		switch {
		case err != nil:
			t.requestSweep() // Publication may have left an unreachable proposal.
			return 0, err
		case ok:
			if remove != 0 {
				t.noteRelease(remove, root.Released)
			}
			t.observeHistory(true, root.PendingRelease())
			t.parts().Discard(ctx, previous)
			t.parts().Discard(ctx, change.before)
			return root.Last, nil
		}
		t.parts().Discard(ctx, root.Index)
		t.discardProposal(ctx, change)
	}
}

// Only the coverage prefix of an inline checkpoint is needed. Never
// decode its rows or read a shard to pin a version.
func (t *Table) uncovered(ctx context.Context, root tableRoot) ([]string, error) {
	names, err := t.segmentNames(ctx)
	if err != nil || root.Head.ID == "" || len(names) == 0 {
		return names, err
	}
	// Only reuse standalone coverage. An inline checkpoint or manifest
	// is part of the snapshot, so its read must still detect damage.
	covered := t.covered.Segments
	if root.Coverage.ID == "" || t.covered.Head != root.Coverage {
		covered, err = t.coverage(ctx, root)
		if err != nil {
			return nil, err
		}
		if root.Coverage.ID != "" && t.isActive() {
			t.covered = snapshot{root.Coverage, covered}
		}
	}
	return version.ExcludeNames(names, covered), nil
}

func (t *Table) coverage(ctx context.Context, root tableRoot) ([]string, error) {
	if root.Coverage.ID != "" {
		data, err := t.parts().Read(ctx, root.Coverage)
		if err != nil {
			return nil, err
		}
		var names []string
		if err := codec.Unpack(version.CoverageTag, data, &names); err != nil {
			return nil, err
		}
		return names, checkpoint.ValidateCoverage(names)
	}
	head := root.Head
	if head.Parts != 0 {
		m, err := t.checkpoints().ReadManifest(ctx, head, keepFrames)
		return m.Meta.Coverage, err
	}
	data, err := t.store.storage.Read(ctx, t.key("checkpoints/"+head.ID+".bin"))
	if err != nil {
		return nil, err
	}
	return checkpoint.InlineCoverage(data)
}

// Keep a bounded directory without keeping an unused snapshot (or its
// ordered index) alive. Released advances on every successful Unpin,
// including those from another store. Pins and checkpoints alone are safe.
type versionEntry struct {
	id                string
	version, released Version
	view              weak.Pointer[Table]
	loading           chan struct{}
}

// A successful conditional write proves exactly which pin disappeared.
// Advance only entries validated at the immediately preceding generation.
// A gap could hide a release from another store.
func (t *Table) noteRelease(v, generation Version) {
	t.lastReleased.Store(uint64(v))
	s := t.store
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.versions {
		e := &s.versions[i]
		if e.id == t.id && e.version != v && e.released == generation-1 {
			e.released = generation
		}
	}
}

// Move a hit to the front, or reserve the front slot for one loader.
// Contenders wait without holding the registry lock.
func (s *Store) versionSlot(id string, v, released Version) (*Table, chan struct{}, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cached *Table
	i := slices.IndexFunc(s.versions[:], func(e versionEntry) bool { return e.id == id && e.version == v })
	if i < 0 {
		i = len(s.versions) - 1
	} else {
		e := s.versions[i]
		copy(s.versions[1:], s.versions[:i])
		s.versions[0] = e
		cached = e.view.Value()
		if e.loading != nil || cached != nil && e.released == released {
			return cached, e.loading, false
		}
		i = 0
	}
	copy(s.versions[1:], s.versions[:i])
	done := make(chan struct{})
	s.versions[0] = versionEntry{id: id, version: v, released: released, loading: done}
	return cached, done, true
}

func (s *Store) finishVersion(done chan struct{}, view *Table) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.versions {
		if e := &s.versions[i]; e.loading == done {
			e.loading = nil
			e.view = weak.Make(view)
			break
		}
	}
	close(done)
}

// Callers can share only a check started after they arrived. An Unpin
// may have completed while the preceding request was in flight.
type versionCheck struct {
	done    chan struct{}
	started bool
	root    tableRoot
	etag    string
	err     error
}

func (t *Table) versionRoot(ctx context.Context) (tableRoot, string, error) {
	s := t.store
	s.mu.Lock()
	prev := t.validation
	if prev != nil && !prev.started {
		s.mu.Unlock()
		if err := wait.For(ctx, prev.done); err != nil {
			return tableRoot{}, "", err
		}
		if prev.err != nil {
			// A canceled leader must not cancel other callers.
			return t.readRoot(ctx)
		}
		return prev.root, prev.etag, ctx.Err()
	}
	// An uncontended validation needs no notification channel.
	check := &versionCheck{started: prev == nil}
	if prev != nil {
		if prev.done == nil {
			prev.done = make(chan struct{})
		}
		check.done = make(chan struct{})
	}
	cached := t.validated
	t.validation = check
	s.mu.Unlock()

	if prev != nil {
		check.err = wait.For(ctx, prev.done)
		s.mu.Lock()
		check.started = true
		cached = t.validated
		s.mu.Unlock()
	}
	if check.err == nil {
		check.root, check.etag, check.err = t.validateRoot(ctx, cached)
	}
	s.mu.Lock()
	if check.err == nil && check.etag != "" {
		t.validated = check
	}
	if t.validation == check {
		t.validation = nil
	}
	if check.done != nil {
		close(check.done)
	}
	s.mu.Unlock()
	return check.root, check.etag, check.err
}

// A remote Unpin can invalidate membership at any time. A matching
// checkpoint ETag proves that the cached release generation still applies.
func (t *Table) validateRoot(ctx context.Context, cached *versionCheck) (tableRoot, string, error) {
	if cached != nil {
		if s, ok := t.store.storage.(interface {
			Matches(context.Context, string, string) bool
		}); ok && s.Matches(ctx, t.key("checkpoint.bin"), cached.etag) {
			return cached.root, cached.etag, ctx.Err()
		}
	}
	return t.readRoot(ctx)
}

// Version loads v as a read-only table. A missing or released version
// returns ErrNotFound. No WAL, polling or upload workers attach to the view.
func (t *Table) Version(ctx context.Context, v Version) (*Table, error) {
	// Historical handles share the live table's validation queue.
	if t.historical {
		s := t.store
		s.mu.Lock()
		if live := s.tables[t.id]; live != nil {
			t = live
		}
		s.mu.Unlock()
	}
	for {
		if t.store.state.Load() != storeOpen {
			return nil, ErrClosed
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if uint64(v) == t.lastReleased.Load() || v == 0 {
			return nil, ErrNotFound
		}
		root, etag, err := t.versionRoot(ctx)
		if err != nil {
			return nil, err
		}
		if v > root.Last {
			return nil, ErrNotFound
		}
		view, err := t.loadVersion(ctx, root, v)
		retry, err := t.retryCheckpoint(ctx, etag, err)
		if !retry {
			return view, err
		}
	}
}

// Recheck the cache after a concurrent load using the root we validated
// during this call. A failed load leaves the slot available for retry.
func (t *Table) loadVersion(ctx context.Context, root tableRoot, v Version) (*Table, error) {
	for {
		view, done, load := t.store.versionSlot(t.id, v, root.Released)
		switch {
		case load:
			view, err := t.openVersion(ctx, root, v, view)
			t.store.finishVersion(done, view)
			return view, err
		case view != nil:
			return view, nil
		}
		if err := wait.For(ctx, done); err != nil {
			return nil, err
		}
		if t.store.state.Load() != storeOpen {
			return nil, ErrClosed
		}
	}
}

// One validated page also proves membership for other cached views on
// that page. A later release still requires a fresh membership check.
func (t *Table) confirmPins(pins version.Groups, released Version) {
	s := t.store
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.versions {
		e := &s.versions[i]
		if e.id != t.id || e.loading != nil || e.released >= released {
			continue
		}
		if group, _ := pins.Find(uint64(e.version)); group >= 0 {
			e.released = released
		}
	}
}

func (t *Table) openVersion(ctx context.Context, root tableRoot, v Version, cached *Table) (*Table, error) {
	c, err := root.ReadCatalog(ctx, t.parts())
	if err != nil {
		return nil, err
	}
	pins, err := c.ReadPage(ctx, t.parts(), c.Locate(uint64(v)))
	if err != nil {
		return nil, err
	}
	if root.Released != 0 {
		t.confirmPins(pins, root.Released)
	}
	i, j := pins.Find(uint64(v))
	if i < 0 {
		// Only a validated catalog can prove permanent absence.
		if v <= root.Last {
			t.lastReleased.Store(uint64(v))
		}
		return nil, ErrNotFound
	}
	// An unrelated Unpin invalidates membership, not immutable data.
	// Once membership is confirmed, keep the decoded rows and indexes.
	if cached != nil {
		return cached, nil
	}
	p := pins[i]
	names, err := version.ReadPrefix(ctx, t.parts(), p.Prefix, nil)
	if err != nil {
		return nil, err
	}
	names = append(names, p.Segments[:p.Pins[j].End]...)
	slices.Sort(names)
	view := t.emptyView()
	view.historical = true
	if err := view.refreshCheckpoint(ctx, tableRoot{Head: p.Head}); err != nil {
		return nil, err
	}
	for _, name := range names {
		seg, err := view.readSegment(ctx, name)
		if err != nil {
			return nil, err
		}
		if err := view.mergeSegment(name, seg); err != nil {
			return nil, err
		}
	}
	view.columns.Compact(view.fields)
	return view, nil
}

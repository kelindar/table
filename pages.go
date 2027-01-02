package table

import (
	"container/list"
	"context"
	"errors"
	"io/fs"
	"iter"
	"maps"
	"path"
	"slices"
	"sync"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/version"
	"github.com/kelindar/table/internal/wait"
	"github.com/zeebo/xxh3"
)

type pages struct {
	current *pageSet
	// Before the first checkpoint, sorted ID hashes can rule out a key
	// without replaying every earlier batch during a bulk load.
	initial [][]uint32
	pending map[string][]mutation // append only, protected together with current by Table.mu
}

// A scan retains one immutable generation, even across Refresh.
type pageSet struct {
	head     checkpoint.Pointer
	manifest checkpoint.Manifest
	segments []string
	slots    []*pageSlot
	routes   [][]string // built on the first scan miss under pageCache.load
}

func (t *Table) setPages(ctx context.Context, root tableRoot, names []string) error {
	// Only refresh changes the checkpoint. Reuse immutable manifests on quiet polls.
	t.mu.RLock()
	current := t.pages.current
	hasSegments := len(names)+len(t.known) > 0
	t.mu.RUnlock()
	var m checkpoint.Manifest
	var err error
	switch {
	case current != nil && root.Head == current.head && root.Head.Parts != 0:
		m = current.manifest
	case root.Head.Parts != 0:
		m, err = t.disk().ReadCurrent(ctx, root, row.KeepFrames)
	case root.Head.ID != "" && hasSegments:
		m.Meta.Coverage, err = t.disk().Coverage(ctx, root)
	}
	if err != nil {
		return err
	}
	return t.call(ctx, func() error {
		if t.store.state.Load() != storeOpen {
			return ErrClosed
		}
		t.mu.Lock()
		defer t.mu.Unlock()
		// A paged table only needs local uploads that raced this listing.
		t.known.Sweep(t.generation, false)
		names = slices.AppendSeq(names, maps.Keys(t.known))
		clear(t.known)
		slices.Sort(names)
		names = slices.Compact(names)
		p := &pageSet{head: root.Head, manifest: m, segments: checkpoint.ExcludeNames(names, m.Meta.Coverage)}
		old := t.pages.current
		if old != nil && old.head == p.head && slices.Equal(old.segments, p.segments) {
			return nil
		}
		t.pages.initial = nil
		t.held = 0
		t.pollDelay = 0
		t.observe(p.manifest.Meta.MaxClock)
		p.slots = make([]*pageSlot, max(1, len(p.manifest.Shards)))
		t.pages.current = p
		t.checkpoint = p.head.ID
		return nil
	})
}

func (t *Table) readPage(ctx context.Context, id string) (Row, error) {
	r, ok, err := t.pageRecord(ctx, id)
	if !t.historical && errors.Is(err, fs.ErrNotExist) {
		if err := t.Refresh(ctx); err != nil {
			return Row{}, err
		}
		r, ok, err = t.pageRecord(ctx, id)
	}
	if err != nil {
		return Row{}, err
	}
	if !ok || !r.Exists {
		return Row{}, ErrNotFound
	}
	return t.recordRow(id, r.Payload, r.Base).Clone(), nil
}

func (t *Table) pageRecord(ctx context.Context, id string) (recordState, bool, error) {
	t.mu.RLock()
	p, edits := t.pages.current, t.pages.pending[id]
	t.mu.RUnlock()
	i := checkpoint.Index(p.manifest.Shards, id)
	records, split, err := p.load(ctx, t, p.manifest.Span(i), false)
	if split {
		h := xxh3.HashString(id)
		records, _, err = p.load(ctx, t, checkpoint.Range{Index: i, Low: h, High: h}, false)
	}
	if err != nil {
		return recordState{}, false, err
	}
	r, ok := records[id]
	if len(edits) == 0 {
		return r, ok, nil
	}
	r, err = t.overlay(r, edits)
	return r, true, err
}

// Apply pending mutations to a private copy of the field clocks. Published
// pages and the payloads they reference stay immutable through eviction.
func (t *Table) overlay(r recordState, edits []mutation) (recordState, error) {
	r.Detach()
	var layouts codec.Layouts
	for _, m := range edits {
		payload, changed, err := m.Prepare(r, t.fields, cacheRows)
		if err != nil {
			return recordState{}, err
		}
		if changed {
			r = m.Install(r, payload, &layouts)
		}
	}
	return r, nil
}

type pageScan struct {
	*pageSet
	table   *Table
	pending map[string][]mutation
	held    []map[string]recordState
	page    row.Page
	delta   []row.ViewRow
	query   *scalarQuery
}

func (t *Table) eachPage(ctx context.Context, query *scalarQuery, yield func(Row, error) bool) {
	rows, err := scanPages(ctx, t, func(p *pageScan, ctx context.Context) (iter.Seq2[Row, error], error) {
		p.query = query
		return p.prepare(ctx)
	})
	if err != nil {
		yield(Row{}, err)
		return
	}
	rows(yield)
}

// A peer may replace and prune a checkpoint while we read it. Only retry
// private work, before the caller has observed any rows.
func scanPages[T any](ctx context.Context, t *Table, run func(*pageScan, context.Context) (T, error)) (T, error) {
	for attempt := 0; ; attempt++ {
		t.mu.RLock()
		p := pageScan{pageSet: t.pages.current, table: t, pending: maps.Clone(t.pages.pending)}
		t.mu.RUnlock()
		result, err := run(&p, ctx)
		if err == nil || attempt != 0 || t.historical {
			return result, err
		}
		if errors.Is(err, fs.ErrNotExist) {
			err = p.checkHead(ctx, err)
		}
		if !errors.Is(err, checkpoint.ErrConflict) {
			return result, err
		}
		if err := t.Refresh(ctx); err != nil {
			return result, err
		}
	}
}

// A missing file is only retryable when a peer replaced the checkpoint.
func (p *pageScan) checkHead(ctx context.Context, original error) error {
	root, _, err := p.table.disk().ReadRoot(ctx)
	if err != nil {
		return err
	}
	if root.Head != p.head {
		return checkpoint.ErrConflict
	}
	return original
}

// Load at most one missing shard before yielding. Once all maps are held,
// the scan cannot lose data to a concurrent eviction or checkpoint cleanup.
func (p *pageScan) prepare(ctx context.Context) (iter.Seq2[Row, error], error) {
	t := p.table
	if t.store.state.Load() != storeOpen {
		return nil, ErrClosed
	}
	held, missing := t.store.cache.hold(p.slots)
	if held == nil {
		return p.stream(ctx)
	}
	if missing >= 0 {
		records, split, err := p.load(ctx, t, p.manifest.Span(missing), false)
		if err != nil {
			return nil, err
		}
		if split {
			return p.stream(ctx)
		}
		held[missing] = records
	}
	p.held = held
	return p.rows(ctx), nil
}

// Register before checking the root so a concurrent collector cannot miss
// the pin and remove our shards.
func (p *pageScan) stream(ctx context.Context) (iter.Seq2[Row, error], error) {
	t := p.table
	view := version.Snapshot{Head: p.head, Segments: p.segments}
	scan, release, err := version.PinScan(ctx, t.store.storage, t.key("scans"), view)
	if err != nil {
		// Read-only credentials cannot publish a pin.
		c, err := p.capture(ctx, 0, nil)
		if err != nil {
			return nil, err
		}
		return func(yield func(Row, error) bool) {
			c.each(ctx, func(m Match, err error) bool { return yield(m.Row, err) })
		}, nil
	}
	if !t.historical {
		if err := p.checkHead(scan, nil); err != nil {
			release()
			return nil, err
		}
	}
	return func(yield func(Row, error) bool) {
		defer release()
		p.rows(scan)(yield)
	}, nil
}

// Take references under one lock so eviction cannot change the set mid-scan.
func (c *pageCache) hold(slots []*pageSlot) ([]map[string]recordState, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(slots) > c.lru.Len()+1 {
		return nil, -1
	}
	held := make([]map[string]recordState, len(slots))
	missing := -1
	for i, slot := range slots {
		switch {
		case slot != nil && slot.link != nil:
			c.lru.MoveToFront(slot.link)
			held[i] = slot.records
		case missing >= 0:
			return nil, -1
		default:
			missing = i
		}
	}
	return held, missing
}

func (p *pageScan) rows(ctx context.Context) iter.Seq2[Row, error] {
	return func(yield func(Row, error) bool) {
		for i := range p.slots {
			if !p.visit(ctx, p.manifest.Span(i), yield) {
				return
			}
		}
		for id := range p.pending {
			if err := p.add(id, recordState{}); err != nil {
				yield(Row{}, err)
				return
			}
		}
		if len(p.delta) > 0 {
			p.emit(ctx, yield)
		}
	}
}

// A checkpoint shard has one immutable block. Replayed rows and pending
// changes form the delta consumed by the same cursor as a resident table.
func (p *pageScan) add(id string, r recordState) error {
	if edits := p.pending[id]; len(edits) != 0 {
		var err error
		r, err = p.table.overlay(r, edits)
		if err != nil {
			return err
		}
		delete(p.pending, id)
	}
	if !r.Exists {
		return nil
	}
	if r.Base == nil {
		p.delta = append(p.delta, row.ViewRow{ID: id, Payload: r.Payload})
	} else {
		p.page.Block = r.Base.Block
		p.page.Visible.Set(r.Base.Slot)
	}
	return nil
}

func (p *pageScan) emit(ctx context.Context, yield func(Row, error) bool) bool {
	s := scan{table: p.table}
	s.Delta = p.delta
	if p.page.Block != nil {
		s.Pages = []row.Page{p.page}
	}
	more := s.each(ctx, p.query, yield)
	clear(p.delta)
	p.delta = p.delta[:0]
	clear(p.page.Visible)
	p.page.Block = nil
	return more
}

func (p *pageScan) visit(ctx context.Context, span checkpoint.Range, yield func(Row, error) bool) bool {
	var records map[string]recordState
	if p.held != nil {
		records = p.held[span.Index]
	} else {
		var split bool
		var err error
		records, split, err = p.load(ctx, p.table, span, true)
		switch {
		case err != nil:
			yield(Row{}, err)
			return false
		case split:
			left, right := span.Split()
			return p.visit(ctx, left, yield) && p.visit(ctx, right, yield)
		}
	}
	for id, r := range records {
		if err := p.add(id, r); err != nil {
			yield(Row{}, err)
			return false
		}
	}
	return p.emit(ctx, yield)
}

func (p *pageSet) load(ctx context.Context, t *Table, span checkpoint.Range, scanning bool) (map[string]recordState, bool, error) {
	switch err := ctx.Err(); {
	case err != nil:
		return nil, false, err
	case t.store.state.Load() != storeOpen:
		return nil, false, ErrClosed
	}
	cache := t.store.cache
	if records := cache.get(p, span); records != nil {
		return records, false, nil
	}
	// Only one miss at a time allocates decode scratch for this store.
	// Hits and callbacks never wait for I/O under the cache mutex.
	if err := cache.load.Acquire(ctx); err != nil {
		return nil, false, err
	}
	defer cache.load.Unlock()
	if records := cache.get(p, span); records != nil {
		return records, false, nil
	}
	return p.decode(ctx, t, span, scanning)
}

func (p *pageSet) decode(ctx context.Context, t *Table, span checkpoint.Range, scanning bool) (map[string]recordState, bool, error) {
	disk := t.disk()
	names := p.segments
	if scanning && p.routes == nil && len(names) > 0 && len(p.slots) > 1 {
		routes, err := p.manifest.Route(ctx, disk.Reader, names)
		if err != nil {
			return nil, false, err
		}
		p.routes = routes
	}
	if p.routes != nil {
		names = p.routes[span.Index]
	}
	records, err := disk.Checkpoints().ReadRange(ctx, p.head, p.manifest, span)
	if err != nil {
		return nil, false, err
	}
	_, split, err := span.Replay(ctx, disk.Reader, names, records)
	if err != nil || split {
		return nil, split, err
	}
	t.store.cache.put(p, span, records)
	return records, false, nil
}

// Ordered seeks fall back to SQL's ordinary filter and ranking plan.
func (t *Table) pageCursor(q *column.Seek) (func(), error) {
	if err := q.Err(); err != nil {
		return nil, err
	}
	reader, ok := q.Reader.(*RowReader)
	if !ok || q.Field != "" {
		return nil, nil
	}
	next, stop := iter.Pull2(t.Each(q.Context))
	q.NextDirect = func() bool {
		r, err, ok := next()
		q.ScanError = err
		if ok && err == nil {
			reader.Reset(r)
			return true
		}
		return false
	}
	return stop, nil
}

// Unchanged shards can share a slot across generations. Eviction clears
// the slot, while active scans keep their immutable record maps.
type pageSlot struct {
	link    *list.Element
	records map[string]recordState
	bytes   int64
}

type pageCache struct {
	load         wait.Gate
	mu           sync.Mutex
	budget, used int64
	lru          list.List
}

func (c *pageCache) get(p *pageSet, span checkpoint.Range) map[string]recordState {
	if span != p.manifest.Span(span.Index) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	slot := p.slots[span.Index]
	if slot == nil || slot.link == nil {
		return nil
	}
	c.lru.MoveToFront(slot.link)
	return slot.records
}

func (c *pageCache) put(p *pageSet, span checkpoint.Range, records map[string]recordState) {
	if span != p.manifest.Span(span.Index) {
		return
	}
	size := pageBytes(records)
	c.mu.Lock()
	defer c.mu.Unlock()
	if size > c.budget {
		return
	}
	c.trim(c.budget - size)
	// Never link the generation's backing array into the shared LRU.
	slot := &pageSlot{records: records, bytes: size}
	slot.link = c.lru.PushFront(slot)
	p.slots[span.Index] = slot
	c.used += size
}

func (c *pageCache) resize(bytes int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.budget = bytes
	c.trim(bytes)
}

func (c *pageCache) trim(limit int64) {
	for c.used > limit {
		old, ok := c.lru.Remove(c.lru.Back()).(*pageSlot)
		if !ok {
			panic("table: invalid page cache entry")
		}
		c.used -= old.bytes
		*old = pageSlot{}
	}
}

// Retain merge clocks for updates. Each shard has at most one column
// block, plus individually encoded rows from subsequent segments.
func pageBytes(records map[string]recordState) int64 {
	size := int64(128)
	var block *column.Block
	for id, r := range records {
		size += int64(128 + len(id) + cap(r.Payload) + 48*r.Len())
		if r.Base != nil {
			block = r.Base.Block
		}
	}
	if block != nil {
		size += int64(cap(block.Refs)*64) + columnBytes(&block.Row)
		for _, masks := range block.Bools {
			size += int64(64 + 8*(cap(masks[0])+cap(masks[1])))
		}
		for _, v := range block.Fields {
			size += columnBytes(v)
		}
	}
	return size
}

func columnBytes(v *column.Values) int64 {
	return int64(128 + cap(v.Data) + 4*cap(v.Ends) + 12*cap(v.Valid))
}

// stagePage exposes one row to the normal admission path under commandMu.
// The callback sees earlier pending edits and the durable clocks for this ID.
func (t *Table) stagePage(ctx context.Context, id string) error {
	if t.pages.absent(id) {
		return nil
	}
	r, ok, err := t.pageRecord(ctx, id)
	if err != nil || !ok {
		return err
	}
	t.observe(r.Existence)
	for _, s := range r.All {
		t.observe(s)
	}
	t.records[id] = r
	return nil
}

// The caller holds commandMu. A hash collision takes the full lookup path.
func (p *pages) absent(id string) bool {
	if p.current.head.ID != "" || len(p.initial) != len(p.current.segments) || len(p.pending[id]) != 0 {
		return false
	}
	h := uint32(xxh3.HashString(id))
	for _, batch := range p.initial {
		if _, ok := slices.BinarySearch(batch, h); ok {
			return false
		}
	}
	return true
}

// A completed upload replaces exactly its pending edits. Older scans may
// still own the previous listing and slices, including out-of-order batches.
func (t *Table) uploaded(b *batch) {
	name := path.Base(b.key)
	t.known[name] = segmentState{Generation: t.generation}
	p := t.pages
	if p == nil {
		return
	}
	ids := p.retire(b)
	current := p.current
	if _, ok := slices.BinarySearch(current.manifest.Meta.Coverage, name); ok {
		return
	}
	index, ok := slices.BinarySearch(current.segments, name)
	if ok {
		return
	}
	if current.head.ID == "" && len(current.segments) == len(p.initial) {
		hashes := make([]uint32, 0, len(ids))
		for id := range ids {
			hashes = append(hashes, uint32(xxh3.HashString(id)))
		}
		slices.Sort(hashes)
		p.initial = append(p.initial, hashes)
	}
	// Copy the directory, leaving old scans and the LRU entries intact.
	slots := make([]*pageSlot, len(current.slots))
	if len(slots) > 1 {
		t.store.cache.mu.Lock()
		copy(slots, current.slots)
		t.store.cache.mu.Unlock()
		for id := range ids {
			slots[checkpoint.Index(current.manifest.Shards, id)] = nil
		}
	}
	p.current = &pageSet{
		head: current.head, manifest: current.manifest,
		segments: slices.Insert(slices.Clone(current.segments), index, name),
		slots:    slots,
	}
}

func (p *pages) retire(b *batch) map[string]bool {
	done := make(map[stamp]bool, len(b.items))
	ids := make(map[string]bool, len(b.items))
	for _, item := range b.items {
		done[item.Mutation.Stamp] = true
		ids[item.Mutation.ID] = true
	}
	for id := range ids {
		var keep []mutation
		for _, m := range p.pending[id] {
			if !done[m.Stamp] {
				keep = append(keep, m)
			}
		}
		if len(keep) == 0 {
			delete(p.pending, id)
		} else {
			p.pending[id] = keep
		}
	}
	return ids
}

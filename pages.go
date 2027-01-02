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
	"strings"
	"sync"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/store"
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
	local    *checkpoint.Store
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
		if len(m.Shards) > 0 && len(p.segments) == 0 && store.IsFile(t.store.storage) {
			local := t.disk().Checkpoints()
			p.local = &local
		}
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
	r, _, err := t.pageRecord(ctx, id)
	if !t.historical && errors.Is(err, fs.ErrNotExist) {
		if err := t.Refresh(ctx); err != nil {
			return Row{}, err
		}
		r, _, err = t.pageRecord(ctx, id)
	}
	if err != nil {
		return Row{}, err
	}
	if !r.Exists {
		return Row{}, ErrNotFound
	}
	return t.recordRow(id, r.Payload, r.Base).Clone(), nil
}

func (t *Table) pageRecord(ctx context.Context, id string) (recordState, bool, error) {
	t.mu.RLock()
	p, edits := t.pages.current, t.pages.pending[id]
	t.mu.RUnlock()
	i := checkpoint.Index(p.manifest.Shards, id)
	r, ok, err := p.lookup(ctx, t, id, i)
	if err != nil {
		return recordState{}, false, err
	}
	if len(edits) > 0 {
		r, err = t.overlay(r, edits)
	}
	return r, ok || len(edits) > 0, err
}

// Read a single block only for a sealed local shard. Uncovered segments
// must still use the ordinary replay path, including field-level merges.
func (p *pageSet) lookup(ctx context.Context, t *Table, id string, i int) (recordState, bool, error) {
	if p.local == nil {
		return p.loadRecord(ctx, t, id, i)
	}
	switch err := ctx.Err(); {
	case err != nil:
		return recordState{}, false, err
	case t.store.state.Load() != storeOpen:
		return recordState{}, false, ErrClosed
	}
	cache := t.store.cache
	key := pointKey{t.id, p.manifest.Shards[i].ID, id}
	if r, ok, hit := cache.point(p, i, key); hit {
		return r, ok, nil
	}
	r, handled, err := cache.readers.ReadBlock(ctx, *p.local, p.manifest, i, id)
	if err != nil {
		return recordState{}, false, err
	}
	if !handled {
		return p.loadRecord(ctx, t, id, i)
	}
	ok := r.Base != nil || r.Payload != nil
	if ok {
		if r.Base == nil {
			key.id = strings.Clone(id)
		} else {
			ref := t.recordRow(id, nil, r.Base).Clone().base
			ref.FrameSize = r.Base.FrameSize
			r.Base = &ref
			key.id = ref.ID
		}
		cache.keep(key, r)
	}
	return r, ok, nil
}

func (p *pageSet) loadRecord(ctx context.Context, t *Table, id string, i int) (recordState, bool, error) {
	d, split, err := p.load(ctx, t, p.manifest.Span(i), false)
	if split {
		h := xxh3.HashString(id)
		d, _, err = p.load(ctx, t, checkpoint.Range{Index: i, Low: h, High: h}, false)
	}
	if err != nil {
		return recordState{}, false, err
	}
	r, ok := d.records[id]
	return r, ok, nil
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
	table    *Table
	pending  map[string][]mutation
	held     []*pageData
	query    *scalarQuery
	ctx      context.Context
	release  func()
	captured *pageIterator
}

// Call the prepared scan directly so resident SQL callbacks stay on the stack.
func (t *Table) eachPage(ctx context.Context, query *scalarQuery, yield func(Row, error) bool) {
	p, err := scanPages(ctx, t, query, (*pageScan).prepare)
	if err != nil {
		yield(Row{}, err)
		return
	}
	if p.captured != nil {
		p.captured.each(ctx, func(m Match, err error) bool { return yield(m.Row, err) })
		return
	}
	if p.release != nil {
		defer p.release()
	}
	p.rows(yield)
}

// A peer may replace and prune a checkpoint while we read it. Only retry
// private work, before the caller has observed any rows.
func scanPages[T any](ctx context.Context, t *Table, query *scalarQuery, run func(*pageScan) (T, error)) (result T, err error) {
	for attempt := 0; ; attempt++ {
		t.mu.RLock()
		p := pageScan{pageSet: t.pages.current, table: t, query: query, ctx: ctx}
		if len(t.pages.pending) > 0 {
			p.pending = maps.Clone(t.pages.pending)
		}
		t.mu.RUnlock()
		if t.store.state.Load() != storeOpen {
			return result, ErrClosed
		}
		p.held = t.store.cache.hold(p.slots)
		result, err = run(&p)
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
func (p *pageScan) prepare() (*pageScan, error) {
	if i := slices.Index(p.held, nil); i >= 0 {
		d, split, err := p.load(p.ctx, p.table, p.manifest.Span(i), false)
		if err != nil {
			return nil, err
		}
		if split {
			p.held = nil
		} else {
			p.held[i] = d
		}
	}
	if p.held != nil {
		return p, nil
	}

	// Register before checking the root so cleanup cannot miss our pin.
	t := p.table
	view := version.Snapshot{Head: p.head, Segments: p.segments}
	scan, release, err := version.PinScan(p.ctx, t.store.storage, t.key("scans"), view)
	if err != nil {
		// Read-only credentials cannot publish a pin.
		p.captured, err = p.capture(0, nil)
		return p, err
	}
	if !t.historical {
		if err := p.checkHead(scan, nil); err != nil {
			release()
			return nil, err
		}
	}
	p.ctx, p.release = scan, release
	return p, nil
}

// Take references under one lock so eviction cannot change the set mid-scan.
func (c *pageCache) hold(slots []*pageSlot) []*pageData {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(slots) > c.lru.Len()+1 {
		return nil
	}
	held := make([]*pageData, len(slots))
	misses := 0
	for i, slot := range slots {
		held[i] = c.touch(slot)
		if held[i] == nil {
			misses++
			if misses > 1 {
				return nil
			}
		}
	}
	return held
}

// Each shard has immutable column blocks and a tail of individually encoded rows.
type pageData struct {
	records map[string]recordState
	blocks  []row.Page
	delta   []row.ViewRow
}

func (d *pageData) add(id string, r recordState) {
	if r.Base != nil {
		i := int(r.Base.Block.Part)
		if i >= len(d.blocks) {
			d.blocks = append(d.blocks, make([]row.Page, i+1-len(d.blocks))...)
		}
		d.blocks[i].Block = r.Base.Block
		if r.Exists {
			d.blocks[i].Visible.Set(r.Base.Slot)
		}
	} else if r.Exists {
		d.delta = append(d.delta, row.ViewRow{ID: id, Payload: r.Payload})
	}
}

func (p *pageScan) rows(yield func(Row, error) bool) {
	p.walk(func(d *pageData, err error) bool {
		if err != nil {
			yield(Row{}, err)
			return false
		}
		s := scan{table: p.table}
		s.Pages, s.Delta = d.blocks, d.delta
		return s.each(p.ctx, p.query, yield)
	})
}

func (p *pageScan) walk(yield func(*pageData, error) bool) {
	byShard := make(map[int][]string)
	for id := range p.pending {
		i := checkpoint.Index(p.manifest.Shards, id)
		byShard[i] = append(byShard[i], id)
	}
	for i := range p.slots {
		if !p.visit(p.manifest.Span(i), byShard[i], yield) {
			return
		}
	}
}

func (p *pageScan) visit(span checkpoint.Range, ids []string, yield func(*pageData, error) bool) bool {
	var d *pageData
	if p.held != nil && p.held[span.Index] != nil {
		d = p.held[span.Index]
	} else {
		var split bool
		var err error
		d, split, err = p.load(p.ctx, p.table, span, p.held == nil)
		switch {
		case err != nil:
			yield(nil, err)
			return false
		case split:
			left, right := span.Split()
			return p.visit(left, ids, yield) && p.visit(right, ids, yield)
		}
	}
	if len(ids) == 0 {
		return yield(d, p.ctx.Err())
	}
	return p.merge(d, span, ids, yield)
}

// Only changed shards need a private mask and a replacement tail.
func (p *pageScan) merge(d *pageData, span checkpoint.Range, ids []string, yield func(*pageData, error) bool) bool {
	view := pageData{blocks: slices.Clone(d.blocks)}
	for i := range view.blocks {
		view.blocks[i].Visible = slices.Clone(d.blocks[i].Visible)
	}
	view.delta = slices.DeleteFunc(slices.Clone(d.delta), func(r row.ViewRow) bool { return p.pending[r.ID] != nil })
	for _, id := range ids {
		if !span.Contains(id) {
			continue
		}
		r := d.records[id]
		if r.Base != nil {
			view.blocks[r.Base.Block.Part].Visible.Remove(r.Base.Slot)
		}
		r, err := p.table.overlay(r, p.pending[id])
		if err != nil {
			yield(nil, err)
			return false
		}
		view.add(id, r)
	}
	return yield(&view, p.ctx.Err())
}

func (p *pageSet) load(ctx context.Context, t *Table, span checkpoint.Range, scanning bool) (*pageData, bool, error) {
	switch err := ctx.Err(); {
	case err != nil:
		return nil, false, err
	case t.store.state.Load() != storeOpen:
		return nil, false, ErrClosed
	}
	cache := t.store.cache
	if d := cache.get(p, span); d != nil {
		return d, false, nil
	}
	// Only one miss at a time allocates decode scratch for this store.
	// Hits and callbacks never wait for I/O under the cache mutex.
	if err := cache.load.Acquire(ctx); err != nil {
		return nil, false, err
	}
	defer cache.load.Unlock()
	if d := cache.get(p, span); d != nil {
		return d, false, nil
	}
	return p.decode(ctx, t, span, scanning)
}

func (p *pageSet) decode(ctx context.Context, t *Table, span checkpoint.Range, scanning bool) (*pageData, bool, error) {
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
	d := &pageData{records: records}
	t.store.cache.put(p, span, d, d.index())
	return d, false, nil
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
	point *pointEntry
	link  *list.Element
	data  *pageData
	bytes int64
}

type pointKey struct{ table, shard, id string }
type pointEntry struct {
	key    pointKey
	record recordState
}

// Point hits and scans share the same eviction budget. Never retain a
// decoded frame for a single random key.
func (c *pageCache) point(p *pageSet, i int, key pointKey) (r recordState, ok, hit bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if slot := c.points[key]; slot != nil {
		c.lru.MoveToFront(slot.link)
		return slot.point.record, true, true
	}
	if d := c.touch(p.slots[i]); d != nil {
		r, ok = d.records[key.id]
		return r, ok, true
	}
	return r, false, false
}

func (c *pageCache) keep(key pointKey, r recordState) {
	size := int64(768 + len(key.id) + 48*r.Len() + cap(r.Payload))
	if r.Base != nil {
		size += blockBytes(r.Base.Block)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if size > c.budget || c.points[key] != nil {
		return
	}
	if c.points == nil {
		c.points = make(map[pointKey]*pageSlot)
	}
	slot := c.insert(nil, size)
	slot.point = &pointEntry{key, r}
	c.points[key] = slot
}

type pageCache struct {
	readers      checkpoint.Readers
	points       map[pointKey]*pageSlot
	load         wait.Gate
	mu           sync.Mutex
	budget, used int64
	lru          list.List
}

func (c *pageCache) get(p *pageSet, span checkpoint.Range) *pageData {
	if span != p.manifest.Span(span.Index) {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.touch(p.slots[span.Index])
}

func (c *pageCache) touch(slot *pageSlot) *pageData {
	if slot == nil || slot.link == nil {
		return nil
	}
	c.lru.MoveToFront(slot.link)
	return slot.data
}

func (c *pageCache) put(p *pageSet, span checkpoint.Range, data *pageData, size int64) {
	if span != p.manifest.Span(span.Index) {
		return
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if size > c.budget {
		return
	}
	p.slots[span.Index] = c.insert(data, size)
}

func (c *pageCache) insert(data *pageData, size int64) *pageSlot {
	c.trim(c.budget - size)
	// Never link the generation's backing array into the shared LRU.
	slot := &pageSlot{data: data, bytes: size}
	slot.link = c.lru.PushFront(slot)
	c.used += size
	return slot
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
		if old.point != nil {
			delete(c.points, old.point.key)
		}
		c.used -= old.bytes
		*old = pageSlot{}
	}
}

// Retain merge clocks, column blocks and subsequent segment rows.
func (d *pageData) index() int64 {
	size := int64(128)
	for id, r := range d.records {
		d.add(id, r)
		size += int64(128 + len(id) + cap(r.Payload) + 48*r.Len())
	}
	for _, p := range d.blocks {
		// Range splitting or replay may remove every base row from a block.
		if p.Block == nil {
			continue
		}
		size += int64(8*cap(p.Visible)) + blockBytes(p.Block)
	}
	return size + int64(48*cap(d.delta)+32*cap(d.blocks))
}

func blockBytes(block *column.Block) int64 {
	size := int64(cap(block.Refs)*64) + columnBytes(&block.Row)
	for _, masks := range block.Bools {
		size += int64(64 + 8*(cap(masks[0])+cap(masks[1])))
	}
	for _, v := range block.Fields {
		size += columnBytes(v)
	}
	return size
}

func columnBytes(v *column.Values) int64 {
	return int64(128 + cap(v.Data) + 4*cap(v.Ends) + 12*cap(v.Valid))
}

// Advance the local clock before the callback edits a durable record.
func (t *Table) editPage(ctx context.Context, id string, action func(recordState, bool) Receipt) (Receipt, bool) {
	if t.pages.absent(id) {
		return action(recordState{}, false), false
	}
	r, ok, err := t.pageRecord(ctx, id)
	if err != nil {
		return Receipt{err: err}, errors.Is(err, fs.ErrNotExist)
	}
	if ok {
		t.observe(r.Existence)
		for _, s := range r.All {
			t.observe(s)
		}
	}
	return action(r, ok), false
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
	index, listed := slices.BinarySearch(current.segments, name)
	if _, covered := slices.BinarySearch(current.manifest.Meta.Coverage, name); listed || covered {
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

package table

import (
	"cmp"
	"context"
	"maps"
	"math"
	"reflect"
	"slices"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
)

// Store a location in the captured view, not a Row or a second ID string.
// Page zero denotes the delta. A write detaches the entire view.
type location struct{ page, slot uint32 }
type entry[T cmp.Ordered] struct {
	key T
	location
}

// The high page bit marks a missing key without growing every entry.
const missingPage uint32 = 1 << 31

type partition struct {
	start, end, missing int
}

type orderedIndex struct {
	snapshotRows
	base      *orderedIndex
	changed   map[string]struct{}
	nullsHigh bool
	dense     bool // Consecutive integer keys without duplicates or NULLs.
	missing   int
	field     string
	prefix    string
	group     func(any) partition
	reverseID bool
	numbers   []entry[int64]
	labels    []entry[string]
}

func (v *snapshotRows) at(loc location) (column.Ref, []byte) {
	if page := loc.page &^ missingPage; page != 0 {
		return v.pages[page-1].block.RefAt(loc.slot), nil
	}
	return v.delta[loc.slot].read()
}

func (v *snapshotRows) id(loc location) string {
	if page := loc.page &^ missingPage; page != 0 {
		return v.pages[page-1].block.RefAt(loc.slot).ID
	}
	return v.delta[loc.slot].id
}

// Track only distinct IDs since the last full sort. A cursor owns an
// immutable copy of the edits and never follows a chain of older indexes.
type orderDelta struct {
	base orderPair
	ids  map[string]struct{}
	view atomic.Pointer[readView]
}

// Retain both immutable orderings while writes accumulate in one shared delta.
type orderPair struct{ order, previous *orderedIndex }

func (p orderPair) find(q *column.Seek) *orderedIndex {
	if p.order.matches(q) {
		return p.order
	}
	if p.previous.matches(q) {
		return p.previous
	}
	return nil
}

const minOrderEdits = 128

// Called under the row write lock. A concurrent build can finish for its
// own reader, but writers never wait for it.
func (t *Table) changeOrder(id string) {
	if v := t.view.Swap(nil); v != nil && v.orderMu.TryLock() {
		// Remember demand across mutations. The new snapshot still builds
		// from its own rows, even if every request follows a write.
		t.orderHint = v.requested
		if v.order != nil {
			t.ordered = &orderDelta{base: v.orderPair, ids: make(map[string]struct{})}
		}
		v.orderMu.Unlock()
	}
	if d := t.ordered; d != nil {
		d.view.Store(nil)
		d.ids[id] = struct{}{}
		// Bound re-sorting work on every read while amortizing large rebuilds.
		if len(d.ids) > min(2048, max(minOrderEdits, t.columns.Visible/256)) {
			t.ordered = nil
		}
	}
}

func (idx *orderedIndex) matches(q *column.Seek) bool {
	return idx != nil && idx.field == q.Field && idx.prefix == q.Prefix && idx.reverseID == q.ReverseID && idx.nullsHigh == q.NullsHigh
}

// The caller holds the row read lock. Share just the changed rows between
// readers without copying the full directory or the visibility bitmaps.
func (d *orderDelta) capture(t *Table) *readView {
	if v := d.view.Load(); v != nil {
		return v
	}
	v := &readView{base: d.base, changed: maps.Clone(d.ids)}
	v.delta = make([]viewRow, 0, len(d.ids))
	for id := range d.ids {
		if r := t.record(id); r.Exists {
			v.delta = append(v.delta, viewRow{r.Base, id, r.Payload})
		}
	}
	if d.view.CompareAndSwap(nil, v) {
		return v
	}
	return d.view.Load()
}

// Keep two orderings per snapshot. A cursor retains its own slice
// across eviction. No table lock is held during decoding or sorting.
func (t *Table) orderedCursor(q *column.Seek) (func(), error) {
	ctx := q.Context
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return nil, err
	}
	var v *readView
	count := t.columns.Visible
	if d := t.ordered; d != nil && d.base.find(q) != nil {
		v = d.capture(t)
		count = len(v.delta)
	} else {
		v = t.capture(ctx, math.MaxInt)
	}
	t.mu.RUnlock()
	idx, err := v.indexFor(ctx, t, q, count)
	if err != nil || idx == nil {
		return nil, err
	}
	if q.Text {
		return orderedRange(t, idx, q, func(i *orderedIndex) []entry[string] { return i.labels }), nil
	}
	return orderedRange(t, idx, q, func(i *orderedIndex) []entry[int64] { return i.numbers }), nil
}

func (v *readView) indexFor(ctx context.Context, t *Table, q *column.Seek, count int) (*orderedIndex, error) {
	v.orderMu.Lock()
	defer v.orderMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if idx := v.find(q); idx != nil {
		if idx != v.order {
			v.order, v.previous = idx, v.order
		}
		return idx, nil
	}
	// A nil cursor tells the requesting planner to keep its scan plan.
	if v.base.order == nil && q.Probe && !t.historical && v.requested != q.Field {
		v.requested = q.Field
		return nil, nil
	}
	idx := &orderedIndex{snapshotRows: v.snapshotRows, base: v.base.find(q), changed: v.changed}
	idx.prefix = q.Prefix
	idx.field, idx.reverseID, idx.nullsHigh = q.Field, q.ReverseID, q.NullsHigh
	if q.Text {
		idx.labels = buildOrder[string](ctx, t, idx, q, count)
	} else {
		idx.numbers = buildOrder[int64](ctx, t, idx, q, count)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v.previous, v.order = v.order, idx
	return idx, nil
}

func buildOrder[T cmp.Ordered](ctx context.Context, t *Table, v *orderedIndex, q *column.Seek, count int) []entry[T] {
	if _, text := q.Equal.(string); text {
		return collectOrder[T, string](ctx, t, v, q, count)
	}
	return collectOrder[T, int64](ctx, t, v, q, count)
}

func collectOrder[T cmp.Ordered, K string | int64](ctx context.Context, t *Table, v *orderedIndex, q *column.Seek, count int) []entry[T] {
	entries := make([]entry[T], 0, count)
	var groups map[K]partition
	var next []int
	if q.Prefix != "" {
		groups = make(map[K]partition)
	}
	var buf row.Buffer
	r := t.row("", nil)
	add := func(loc location) {
		r.base, r.payload = v.at(loc)
		r.data = nil
		// Only decompression fills buf. Other text belongs to the retained snapshot.
		buf = buf[:0]
		key, ok := r.read[T](q.Field, &buf, true)
		if !ok {
			loc.page |= missingPage
			v.missing++
		}
		if groups != nil {
			prefix, valid := r.read[K](q.Prefix, &buf, true)
			if !valid {
				return
			}
			part := groups[prefix]
			if part.end == 0 {
				part.start = len(entries)
			} else if part.end != len(entries) {
				// Link disjoint runs only when a prefix reappears.
				if next == nil {
					next = make([]int, len(entries), cap(entries))
				}
				next[part.end-1] = len(entries)
			}
			if next != nil {
				next = append(next, 0)
			}
			if !ok {
				part.missing++
			}
			part.end = len(entries) + 1
			groups[prefix] = part
		}
		entries = append(entries, entry[T]{key, loc})
	}
	for i, p := range v.pages {
		if ctx.Err() != nil {
			return nil
		}
		p.visible.Range(func(slot uint32) { add(location{uint32(i + 1), slot}) })
	}
	for i := range v.delta {
		if ctx.Err() != nil {
			return nil
		}
		add(location{0, uint32(i)})
	}
	return packOrder(v, entries, groups, next)
}

func packOrder[T cmp.Ordered, K comparable](v *orderedIndex, entries []entry[T], groups map[K]partition, next []int) []entry[T] {
	if groups == nil {
		v.dense = sortEntries(v, entries, v.missing)
		return entries
	}
	// Already clustered prefixes, including unique keys, need no scatter.
	out := entries
	if next != nil {
		out = make([]entry[T], 0, len(entries))
	}
	for k, p := range groups {
		if next != nil {
			start := len(out)
			for i := p.start; i < p.end; i = max(i+1, next[i]) {
				out = append(out, entries[i])
			}
			p.start, p.end = start, len(out)
			groups[k] = p
		}
		sortEntries(v, out[p.start:p.end], p.missing)
	}
	v.group = func(key any) partition {
		k, ok := key.(K)
		if !ok {
			return partition{}
		}
		return groups[k]
	}
	return out
}

func sortEntries[T cmp.Ordered](v *orderedIndex, entries []entry[T], missing int) bool {
	if len(entries) < 2 {
		return false
	}
	if numbers, ok := any(entries).([]entry[int64]); ok && missing == 0 && orderIntegers(numbers) {
		return numbers[len(numbers)-1].key-numbers[0].key == int64(len(numbers)-1)
	}
	slices.SortFunc(entries, func(a, b entry[T]) int { return compareEntry(a, v, b, v) })
	return false
}

// Strictly increasing keys need no tie-breaking. For a dense permutation,
// swap each entry into its final slot. A duplicate or gap falls back to
// comparison sorting with every key and location still paired.
func orderIntegers(entries []entry[int64]) bool {
	low, high := entries[0].key, entries[0].key
	sorted := true
	for _, e := range entries[1:] {
		if e.key <= high {
			sorted = false
		}
		low, high = min(low, e.key), max(high, e.key)
	}
	if sorted {
		return true
	}
	if uint64(high)-uint64(low) != uint64(len(entries)-1) {
		return false
	}
	for i := range entries {
		for {
			j := int(entries[i].key - low)
			if i == j {
				break
			}
			if entries[j].key == entries[i].key {
				return false
			}
			entries[i], entries[j] = entries[j], entries[i]
		}
	}
	return true
}

func compareEntry[T cmp.Ordered](a entry[T], left *orderedIndex, b entry[T], right *orderedIndex) int {
	if (a.page^b.page)&missingPage != 0 {
		if (a.page&missingPage != 0) == left.nullsHigh {
			return 1
		}
		return -1
	}
	if c := cmp.Compare(a.key, b.key); c != 0 {
		return c
	}
	c := strings.Compare(left.id(a.location), right.id(b.location))
	if left.reverseID {
		return -c
	}
	return c
}

func restrict[T cmp.Ordered](v *orderedIndex, q *column.Seek, entries []entry[T]) []entry[T] {
	missing := v.missing
	if v.group != nil {
		part := v.group(q.Equal)
		entries = entries[part.start:part.end]
		missing = part.missing
	}
	if q.Low.Value == nil && q.High.Value == nil {
		return entries
	}
	if v.nullsHigh {
		entries = entries[:len(entries)-missing]
	} else {
		entries = entries[missing:]
	}
	if q.Low.Value != nil {
		entries = entries[searchBound(v, entries, &q.Low, false):]
	}
	if q.High.Value != nil {
		entries = entries[:searchBound(v, entries, &q.High, true)]
	}
	return entries
}

func searchBound[T cmp.Ordered](v *orderedIndex, entries []entry[T], bound *column.Bound, upper bool) int {
	key, ok := bound.Value.(T)
	if !ok {
		panic("table: invalid index bound")
	}
	// Consecutive integers have one possible match. Clamp before
	// subtracting so the distance fits even at the signed limits.
	start := 0
	if n, integer := bound.Value.(int64); integer && v.dense {
		if nums, ok := any(entries).([]entry[int64]); ok && len(nums) > 0 {
			first := nums[0].key
			start = int(min(max(n, first), nums[len(nums)-1].key) - first)
			entries = entries[start : start+1]
		}
	}
	return start + sort.Search(len(entries), func(i int) bool {
		switch k := entries[i].key; {
		case k < key:
			return false
		case k > key:
			return true
		case bound.Tuple:
			if c := strings.Compare(v.id(entries[i].location), bound.ID); c != 0 {
				return c > 0
			}
		}
		return bound.Inclusive != upper
	})
}

type orderRun[T cmp.Ordered] struct {
	index     *orderedIndex
	entries   []entry[T]
	keys, ids projection
}

type projection struct {
	values       reflect.Value
	start, width int
}

func (r *orderRun[T]) head(desc bool) entry[T] {
	if desc {
		return r.entries[len(r.entries)-1]
	}
	return r.entries[0]
}

func (r *orderRun[T]) skip(n int, desc bool) {
	n = min(n, len(r.entries))
	if desc {
		r.entries = r.entries[:len(r.entries)-n]
	} else {
		r.entries = r.entries[n:]
	}
}

// Non-addressable array elements can escape as driver values without
// allocating a box per row. A typed destination never needs this batch.
func (c *orderCursor[T]) boxed[V any](p *projection, read func(entry[T]) V) any {
	entries := c.current.entries
	n := len(entries)
	if c.seek.Limit == 1 {
		return read(c.current.head(c.seek.Desc))
	}
	if p.start == 0 || p.start-n >= p.width {
		var values [32]V
		p.start, p.width = n, min(n, len(values))
		if c.seek.Limit > 0 {
			p.width = min(p.width, c.seek.Limit)
		}
		for i := range p.width {
			j := i
			if c.seek.Desc {
				j = n - 1 - i
			}
			values[i] = read(entries[j])
		}
		p.values = projectionBatch(&values, p.width)
	}
	return p.values.Index(p.start - n).Interface()
}

func (c *orderCursor[T]) ID() string {
	if c.dst != nil {
		return c.dst.ID()
	}
	return c.current.index.id(c.current.head(c.seek.Desc).location)
}

func (c *orderCursor[T]) BoxedID() any {
	return c.boxed(&c.current.ids, func(e entry[T]) string { return c.current.index.id(e.location) })
}

func (c *orderCursor[T]) BoxedKey() any {
	if !c.seek.KeyValid {
		return nil
	}
	return c.boxed(&c.current.keys, func(e entry[T]) T { return e.key })
}

// Avoid retaining a full 32-element array for a short page.
func projectionBatch[T any](values *[32]T, n int) reflect.Value {
	switch {
	case n == 1:
		return reflect.ValueOf([1]T(values[:1]))
	case n <= 8:
		return reflect.ValueOf([8]T(values[:8]))
	default:
		return reflect.ValueOf(*values)
	}
}

// The statement owns this cursor through Close. Keep its callbacks across
// executions, and drop both snapshots and the bound arguments on release.
type orderCursor[T cmp.Ordered] struct {
	edits, base orderRun[T]
	current     *orderRun[T]
	seek        *column.Seek
	next        func() bool
	dst         *RowReader
	release     func()
}

func orderedRange[T cmp.Ordered](t *Table, idx *orderedIndex, q *column.Seek, keys func(*orderedIndex) []entry[T]) func() {
	c, ok := q.Scratch.(*orderCursor[T])
	if !ok {
		c = new(orderCursor[T])
		c.next, c.release = c.advance, c.close
		q.Scratch = c
	}
	c.seek = q
	c.edits = orderRun[T]{index: idx, entries: restrict(idx, q, keys(idx))}
	if b := idx.base; b != nil {
		c.base = orderRun[T]{index: b, entries: restrict(b, q, keys(b))}
	} else if q.Offset != nil {
		c.edits.skip(*q.Offset, q.Desc)
		*q.Offset = 0
	}
	if reader, ok := q.Reader.(*RowReader); ok {
		reader.Reset(t.row("", nil))
		c.dst = reader
	}
	q.NextDirect, q.Projection = c.next, c
	return c.release
}

func (c *orderCursor[T]) close() {
	c.edits, c.base = orderRun[T]{}, orderRun[T]{}
	c.seek, c.dst, c.current = nil, nil, nil
}

// Merge the edits and the immutable base before projecting.
func (c *orderCursor[T]) advance() bool {
	r, base, q := &c.edits, &c.base, c.seek
	desc := q.Desc
	// Keep the current entry available for repeated Scan calls until Next.
	if c.current != nil {
		c.current.skip(1, desc)
	}
	for len(base.entries) > 0 {
		old := base.head(desc)
		if _, changed := r.index.changed[base.index.id(old.location)]; changed {
			base.skip(1, desc)
			continue
		}
		if len(r.entries) == 0 || (compareEntry(old, base.index, r.head(desc), r.index) < 0) != desc {
			r = base
		}
		break
	}
	if len(r.entries) == 0 {
		c.current = nil
		return false
	}
	e := r.head(desc)
	if row := c.dst.nextRow(); row != nil {
		row.base, row.payload = r.index.at(e.location)
	}
	c.current = r
	q.KeyValid = e.page&missingPage == 0
	switch key := any(e.key).(type) {
	case int64:
		q.IntValue = key
	case string:
		q.TextValue = key
	}
	return true
}

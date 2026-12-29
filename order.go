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
	d := v.delta[loc.slot]
	if d.base != nil {
		return *d.base, d.payload
	}
	return column.Ref{ID: d.id}, d.payload
}

func (v *snapshotRows) id(loc location) string {
	ref, _ := v.at(loc)
	return ref.ID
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
func (t *Table) orderedCursor(ctx context.Context, q *column.Seek) (func() (Row, bool), func(), error) {
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return nil, nil, err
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
		return nil, nil, err
	}
	if q.Text {
		return orderedRange(t, idx, q, func(i *orderedIndex) []entry[string] { return i.labels })
	}
	return orderedRange(t, idx, q, func(i *orderedIndex) []entry[int64] { return i.numbers })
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
	var prefixes []K
	if q.Prefix != "" {
		groups = make(map[K]partition)
		prefixes = make([]K, 0, count)
	}
	var buf row.Buffer
	r := t.row("", nil)
	add := func(loc location) {
		r.base, r.payload = v.at(loc)
		r.data = nil
		key, ok := r.read[T](q.Field, &buf, false)
		if !ok {
			loc.page |= missingPage
			v.missing++
		}
		if groups != nil {
			prefix, valid := r.read[K](q.Prefix, &buf, false)
			if !valid {
				return
			}
			part := groups[prefix]
			part.end++
			groups[prefix] = part
			prefixes = append(prefixes, prefix)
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
	return packOrder(v, entries, groups, prefixes)
}

func packOrder[T cmp.Ordered, K comparable](v *orderedIndex, entries []entry[T], groups map[K]partition, prefixes []K) []entry[T] {
	if groups == nil {
		sortEntries(v, entries, v.missing)
		return entries
	}
	// Reserve contiguous ranges, then scatter once without allocating a
	// slice per distinct prefix. Each end advances as its range fills.
	offset := 0
	for k, p := range groups {
		groups[k] = partition{start: offset, end: offset}
		offset += p.end
	}
	out := make([]entry[T], len(entries))
	for i, k := range prefixes {
		p := groups[k]
		if entries[i].page&missingPage != 0 {
			p.missing++
		}
		out[p.end] = entries[i]
		p.end++
		groups[k] = p
	}
	for _, p := range groups {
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

func sortEntries[T cmp.Ordered](v *orderedIndex, entries []entry[T], missing int) {
	if len(entries) < 2 {
		return
	}
	if numbers, ok := any(entries).([]entry[int64]); ok && missing == 0 && orderIntegers(numbers) {
		return
	}
	slices.SortFunc(entries, func(a, b entry[T]) int { return compareEntry(a, v, b, v) })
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
	if q.Low == nil && q.High == nil {
		return entries
	}
	if v.nullsHigh {
		entries = entries[:len(entries)-missing]
	} else {
		entries = entries[missing:]
	}
	search := func(bound *column.Bound, upper bool) int {
		key, ok := bound.Value.(T)
		if !ok {
			panic("table: invalid index bound")
		}
		return sort.Search(len(entries), func(i int) bool {
			c := cmp.Compare(entries[i].key, key)
			if c == 0 && bound.Tuple {
				c = strings.Compare(v.id(entries[i].location), bound.ID)
			}
			return c > 0 || c == 0 && bound.Inclusive != upper
		})
	}
	if q.Low != nil {
		entries = entries[search(q.Low, false):]
	}
	if q.High != nil {
		entries = entries[:search(q.High, true)]
	}
	return entries
}

type orderRun[T cmp.Ordered] struct {
	index   *orderedIndex
	entries []entry[T]
	boxed   reflect.Value
	ids     reflect.Value
	start   int
	width   int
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

// Box a small immutable array once. Its non-addressable elements can be
// returned as driver values without a second decode or a box per row.
// Scan into any may retain a scalar after the cursor advances.
func (r *orderRun[T]) project(q *column.Seek) {
	if q.DirectInt {
		e := r.head(q.Desc)
		if q.ProjectID != nil {
			q.IDValue = r.index.id(e.location)
		}
		q.IntValue, q.IntValid = any(e.key).(int64)
		q.IntValid = q.IntValid && e.page&missingPage == 0
		return
	}
	if q.Projection == nil && q.ProjectID == nil {
		return
	}
	if q.Limit == 1 {
		e := r.head(q.Desc)
		if q.ProjectID != nil {
			*q.ProjectID = r.index.id(e.location)
		}
		if q.Projection == nil {
			return
		}
		*q.Projection = nil
		if e.page&missingPage == 0 {
			*q.Projection = e.key
		}
		return
	}
	n := len(r.entries)
	if r.start == 0 || r.start-n >= r.width {
		r.box(q)
	}
	i := r.start - n
	if q.ProjectID != nil {
		*q.ProjectID = r.ids.Index(i).Interface()
	}
	if q.Projection != nil {
		*q.Projection = nil
		if r.head(q.Desc).page&missingPage == 0 {
			*q.Projection = r.boxed.Index(i).Interface()
		}
	}
}

func (r *orderRun[T]) box(q *column.Seek) {
	var keys [32]T
	var ids [32]string
	r.start = len(r.entries)
	r.width = min(r.start, len(keys))
	if q.Limit > 0 {
		r.width = min(r.width, q.Limit)
	}
	for i := range r.width {
		j := i
		if q.Desc {
			j = r.start - 1 - i
		}
		e := r.entries[j]
		keys[i] = e.key
		if q.ProjectID != nil {
			ids[i] = r.index.id(e.location)
		}
	}
	if q.Projection != nil {
		r.boxed = projectionBatch(&keys, r.width)
	}
	if q.ProjectID != nil {
		r.ids = projectionBatch(&ids, r.width)
	}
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
	table       *Table
	seek        *column.Seek
	next        func() (Row, bool)
	direct      func() bool
	reader      *RowReader
	release     func()
}

func orderedRange[T cmp.Ordered](t *Table, idx *orderedIndex, q *column.Seek, keys func(*orderedIndex) []entry[T]) (func() (Row, bool), func(), error) {
	var c *orderCursor[T]
	if q.Scratch != nil {
		if cached, ok := (*q.Scratch).(*orderCursor[T]); ok {
			c = cached
		}
	}
	if c == nil {
		c = new(orderCursor[T])
		c.next, c.direct, c.release = c.nextRow, c.nextDirect, c.close
		if q.Scratch != nil {
			*q.Scratch = c
		}
	}
	c.table, c.seek = t, q
	c.edits = orderRun[T]{index: idx, entries: restrict(idx, q, keys(idx))}
	if b := idx.base; b != nil {
		c.base = orderRun[T]{index: b, entries: restrict(b, q, keys(b))}
	} else if q.Offset != nil {
		c.edits.skip(*q.Offset, q.Desc)
		*q.Offset = 0
		if reader, ok := q.Reader.(*RowReader); ok {
			c.reader = reader
			reader.Reset(t.row("", nil))
		}
		if q.KeysOnly || c.reader != nil {
			q.NextDirect = c.direct
			return nil, c.release, nil
		}
	}
	return c.next, c.release, nil
}

func (c *orderCursor[T]) close() {
	c.edits, c.base = orderRun[T]{}, orderRun[T]{}
	c.table, c.seek, c.reader = nil, nil, nil
}

func (c *orderCursor[T]) nextDirect() bool {
	if len(c.edits.entries) == 0 {
		return false
	}
	if r := c.reader; r != nil {
		r.row.base, r.row.payload = c.edits.index.at(c.edits.head(c.seek.Desc).location)
		r.row.data = nil
	}
	c.edits.project(c.seek)
	c.edits.skip(1, c.seek.Desc)
	return true
}

func (c *orderCursor[T]) nextRow() (Row, bool) {
	edits, base, q := &c.edits, &c.base, c.seek
	desc := q.Desc
	for len(base.entries) > 0 {
		old := base.head(desc)
		if _, changed := edits.index.changed[base.index.id(old.location)]; !changed {
			break
		}
		base.skip(1, desc)
	}
	r := edits
	switch {
	case len(base.entries) == 0:
		if len(edits.entries) == 0 {
			return Row{}, false
		}
	case len(edits.entries) == 0 || (compareEntry(base.head(desc), base.index, edits.head(desc), edits.index) < 0) != desc:
		r = base
	}
	r.project(q)
	row := c.table.row("", nil)
	row.base, row.payload = r.index.at(r.head(desc).location)
	r.skip(1, desc)
	return row, true
}

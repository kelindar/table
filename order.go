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
	groups    map[any]partition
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
	base *orderedIndex
	ids  map[string]struct{}
	view atomic.Pointer[readView]
}

const maxOrderEdits = 128

// Called under the row write lock. A concurrent build can finish for its
// own reader, but writers never wait for it.
func (t *Table) changeOrder(id string) {
	if v := t.view.Swap(nil); v != nil && v.orderMu.TryLock() {
		// Remember demand across mutations. The new snapshot still builds
		// from its own rows, even if every request follows a write.
		t.orderHint = v.requested
		if idx := v.order; idx != nil && idx.base == nil {
			t.ordered = &orderDelta{base: idx, ids: make(map[string]struct{})}
		}
		v.orderMu.Unlock()
	}
	if d := t.ordered; d != nil {
		d.view.Store(nil)
		d.ids[id] = struct{}{}
		if len(d.ids) > maxOrderEdits {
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
	if d := t.ordered; d != nil && d.base.matches(q) {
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
	idx := v.order
	if idx.matches(q) {
		return idx, nil
	}
	if v.previous.matches(q) {
		v.order, v.previous = v.previous, v.order
		return v.order, nil
	}
	// A nil cursor tells the requesting planner to keep its scan plan.
	if v.base == nil && q.Probe && !t.historical && v.requested != q.Field {
		v.requested = q.Field
		return nil, nil
	}
	idx = &orderedIndex{snapshotRows: v.snapshotRows, base: v.base, changed: v.changed}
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
	entries := make([]entry[T], 0, count)
	var groups map[any][]entry[T]
	if q.Prefix != "" {
		groups = make(map[any][]entry[T])
	}
	var reader RowReader
	row := t.row("", nil)
	add := func(loc location) {
		row.base, row.payload = v.at(loc)
		reader.Reset(row)
		key, ok := reader.Get[T](q.Field)
		if !ok {
			loc.page |= missingPage
			v.missing++
		}
		e := entry[T]{key, loc}
		if groups == nil {
			entries = append(entries, e)
		} else if prefix, valid := prefixValue(&reader, q); valid {
			groups[prefix] = append(groups[prefix], e)
		}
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
	return sortGroups(v, entries, groups)
}

func prefixValue(reader *RowReader, q *column.Seek) (any, bool) {
	if _, ok := q.Equal.(string); ok {
		return reader.Get[string](q.Prefix)
	}
	return reader.Get[int64](q.Prefix)
}

// Pack all equality values into one index so changing the bound parameter
// needs only a map lookup and a binary search within that partition.
func sortGroups[T cmp.Ordered](v *orderedIndex, entries []entry[T], groups map[any][]entry[T]) []entry[T] {
	compare := func(a, b entry[T]) int { return compareEntry(a, v, b, v) }
	if groups == nil {
		if numbers, ok := any(entries).([]entry[int64]); ok && v.missing == 0 && orderIntegers(numbers) {
			return entries
		}
		slices.SortFunc(entries, compare)
		return entries
	}
	v.groups = make(map[any]partition, len(groups))
	for k, group := range groups {
		slices.SortFunc(group, compare)
		part := partition{start: len(entries)}
		for _, e := range group {
			if e.page&missingPage != 0 {
				part.missing++
			}
		}
		entries = append(entries, group...)
		part.end = len(entries)
		v.groups[k] = part
	}
	return entries
}

// Strictly increasing keys need no tie-breaking. For a dense permutation,
// swap each entry into its final slot. A duplicate or gap falls back to
// comparison sorting with every key and location still paired.
func orderIntegers(entries []entry[int64]) bool {
	if len(entries) < 2 {
		return true
	}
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
	if v.groups != nil {
		part := v.groups[q.Equal]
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

// The contiguous range needs no row payload or delta merge.
func (r *orderRun[T]) keyCursor(q *column.Seek) func() bool {
	return func() bool {
		if len(r.entries) == 0 {
			return false
		}
		if q.DirectInt {
			e := r.head(q.Desc)
			q.IntValue, q.IntValid = any(e.key).(int64)
			q.IntValid = q.IntValid && e.page&missingPage == 0
		} else {
			r.project(q)
		}
		r.skip(1, q.Desc)
		return true
	}
}

func orderedRange[T cmp.Ordered](t *Table, idx *orderedIndex, q *column.Seek, keys func(*orderedIndex) []entry[T]) (func() (Row, bool), func(), error) {
	entries := restrict(idx, q, keys(idx))
	// Only a contiguous range can skip directly to OFFSET.
	if idx.base == nil && q.Offset != nil && q.KeysOnly {
		run := orderRun[T]{index: idx, entries: entries}
		run.skip(*q.Offset, q.Desc)
		*q.Offset = 0
		q.NextKey = run.keyCursor(q)
		return nil, nil, nil
	}
	var runs [2]orderRun[T]
	edits, base := &runs[0], &runs[1]
	*edits = orderRun[T]{index: idx, entries: entries}
	if b := idx.base; b != nil {
		*base = orderRun[T]{index: b, entries: restrict(b, q, keys(b))}
	} else if q.Offset != nil {
		edits.skip(*q.Offset, q.Desc)
		*q.Offset = 0
	}
	desc := q.Desc
	next := func() (Row, bool) {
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
		if q.Projection != nil || q.ProjectID != nil {
			r.project(q)
		}
		row := t.row("", nil)
		row.base, row.payload = r.index.at(r.head(desc).location)
		r.skip(1, desc)
		return row, true
	}
	return next, func() { runs = [2]orderRun[T]{} }, nil
}

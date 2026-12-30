package table

import (
	"cmp"
	"context"
	"maps"
	"math"
	"reflect"
	"strings"
	"sync/atomic"

	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/order"
	"github.com/kelindar/table/internal/row"
)

type location = order.Location

type orderedIndex struct {
	order.Index
	snapshotRows
	base      *orderedIndex
	changed   map[string]struct{}
	field     string
	prefix    string
	reverseID bool
	numbers   []order.Entry[int64]
	labels    []order.Entry[string]
}

func (v *snapshotRows) at(loc location) (column.Ref, []byte) {
	if page := loc.Page &^ order.MissingPage; page != 0 {
		return v.pages[page-1].block.RefAt(loc.Slot), nil
	}
	return v.delta[loc.Slot].read()
}

func (v *snapshotRows) id(loc location) string {
	if page := loc.Page &^ order.MissingPage; page != 0 {
		return v.pages[page-1].block.RefAt(loc.Slot).ID
	}
	return v.delta[loc.Slot].id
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
	return idx != nil && idx.field == q.Field && idx.prefix == q.Prefix && idx.reverseID == q.ReverseID && idx.NullsHigh == q.NullsHigh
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
		return orderedRange(t, idx, q, func(i *orderedIndex) []order.Entry[string] { return i.labels }), nil
	}
	return orderedRange(t, idx, q, func(i *orderedIndex) []order.Entry[int64] { return i.numbers }), nil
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
	idx.field, idx.reverseID, idx.NullsHigh = q.Field, q.ReverseID, q.NullsHigh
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

func buildOrder[T cmp.Ordered](ctx context.Context, t *Table, v *orderedIndex, q *column.Seek, count int) []order.Entry[T] {
	if _, text := q.Equal.(string); text {
		return collectOrder[T, string](ctx, t, v, q, count)
	}
	return collectOrder[T, int64](ctx, t, v, q, count)
}

func collectOrder[T cmp.Ordered, K string | int64](ctx context.Context, t *Table, v *orderedIndex, q *column.Seek, count int) []order.Entry[T] {
	entries := make([]order.Entry[T], 0, count)
	var groups order.Groups[K]
	if q.Prefix != "" {
		groups = order.NewGroups[K]()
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
			loc.Page |= order.MissingPage
			v.Missing++
		}
		if q.Prefix != "" {
			prefix, valid := r.read[K](q.Prefix, &buf, true)
			if !valid {
				return
			}
			groups.Link(prefix, entries, !ok)
		}
		entries = append(entries, order.Entry[T]{Key: key, Location: loc})
	}
	for i, p := range v.pages {
		if ctx.Err() != nil {
			return nil
		}
		p.visible.Range(func(slot uint32) { add(location{Page: uint32(i + 1), Slot: slot}) })
	}
	for i := range v.delta {
		if ctx.Err() != nil {
			return nil
		}
		add(location{Slot: uint32(i)})
	}
	return v.Sort(entries, groups, func(a, b order.Entry[T]) int { return compareEntry(a, v, b, v) })
}

func compareEntry[T cmp.Ordered](a order.Entry[T], left *orderedIndex, b order.Entry[T], right *orderedIndex) int {
	if (a.Page^b.Page)&order.MissingPage != 0 {
		if (a.Page&order.MissingPage != 0) == left.NullsHigh {
			return 1
		}
		return -1
	}
	if c := cmp.Compare(a.Key, b.Key); c != 0 {
		return c
	}
	c := strings.Compare(left.id(a.Location), right.id(b.Location))
	if left.reverseID {
		return -c
	}
	return c
}

type orderRun[T cmp.Ordered] struct {
	index     *orderedIndex
	entries   []order.Entry[T]
	pos       int // Rows consumed in scan order.
	keys, ids projection
}

type projection struct {
	values       reflect.Value
	start, width int
}

func (r *orderRun[T]) at(offset int, desc bool) order.Entry[T] {
	i := r.pos + offset
	if desc {
		i = len(r.entries) - 1 - i
	}
	return r.entries[i]
}

// Non-addressable array elements can escape as driver values without
// allocating a box per row. A typed destination never needs this batch.
func (c *orderCursor[T]) boxed[V any](p *projection, read func(order.Entry[T]) V) any {
	n := len(c.current.entries) - c.current.pos
	if c.seek.Limit == 1 {
		return read(c.current.at(0, c.seek.Desc))
	}
	if p.start == 0 || p.start-n >= p.width {
		var values [32]V
		p.start, p.width = n, min(n, len(values))
		if c.seek.Limit > 0 {
			p.width = min(p.width, c.seek.Limit)
		}
		for i := range p.width {
			values[i] = read(c.current.at(i, c.seek.Desc))
		}
		p.values = projectionBatch(&values, p.width)
	}
	return p.values.Index(p.start - n).Interface()
}

func (c *orderCursor[T]) ID() string {
	if c.dst != nil {
		return c.dst.ID()
	}
	return c.current.index.id(c.current.at(0, c.seek.Desc).Location)
}

func (c *orderCursor[T]) BoxedID() any {
	return c.boxed(&c.current.ids, func(e order.Entry[T]) string { return c.current.index.id(e.Location) })
}

func (c *orderCursor[T]) BoxedKey() any {
	if !c.seek.KeyValid {
		return nil
	}
	return c.boxed(&c.current.keys, func(e order.Entry[T]) T { return e.Key })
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

func orderedRange[T cmp.Ordered](t *Table, idx *orderedIndex, q *column.Seek, keys func(*orderedIndex) []order.Entry[T]) func() {
	c, ok := q.Scratch.(*orderCursor[T])
	if !ok {
		c = new(orderCursor[T])
		c.next, c.release = c.advance, c.close
		q.Scratch = c
	}
	c.seek = q
	c.edits = orderRun[T]{index: idx, entries: idx.Restrict(q, keys(idx), idx.id)}
	if b := idx.base; b != nil {
		c.base = orderRun[T]{index: b, entries: b.Restrict(q, keys(b), b.id)}
	} else if q.Offset != nil {
		c.edits.pos = min(*q.Offset, len(c.edits.entries))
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
		c.current.pos++
	}
	for base.pos < len(base.entries) {
		old := base.at(0, desc)
		if _, changed := r.index.changed[base.index.id(old.Location)]; changed {
			base.pos++
			continue
		}
		if r.pos == len(r.entries) || (compareEntry(old, base.index, r.at(0, desc), r.index) < 0) != desc {
			r = base
		}
		break
	}
	if r.pos == len(r.entries) {
		c.current = nil
		return false
	}
	e := r.at(0, desc)
	if row := c.dst.nextRow(); row != nil {
		row.base, row.payload = r.index.at(e.Location)
	}
	c.current = r
	q.KeyValid = e.Page&order.MissingPage == 0
	switch key := any(e.Key).(type) {
	case int64:
		q.IntValue = key
	case string:
		q.TextValue = key
	}
	return true
}

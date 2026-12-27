package table

import (
	"cmp"
	"context"
	"math"
	"slices"
	"sort"
	"strings"

	"github.com/kelindar/table/internal/column"
)

// Store a location in the captured view, not a Row or a second ID string.
// Page zero denotes the delta. A write detaches the entire view.
type location struct{ page, slot uint32 }
type entry[T cmp.Ordered] struct {
	key T
	location
}

type orderedIndex struct {
	field     string
	reverseID bool
	numbers   []entry[int64]
	labels    []entry[string]
}

func (v *readView) at(loc location) (column.Ref, []byte) {
	if loc.page != 0 {
		return v.pages[loc.page-1].block.RefAt(loc.slot), nil
	}
	d := v.delta[loc.slot]
	if d.base != nil {
		return *d.base, d.payload
	}
	return column.Ref{ID: d.id}, d.payload
}

func (v *readView) id(loc location) string {
	ref, _ := v.at(loc)
	return ref.ID
}

// Keep only the last requested ordering. A cursor retains its own slice
// across eviction. No table lock is held during decoding or sorting.
func (t *Table) orderedCursor(ctx context.Context, q *column.Seek) (func() (Row, bool), func(), error) {
	if err := t.lockRows(ctx, t.mu.RLocker()); err != nil {
		return nil, nil, err
	}
	v := t.capture(ctx, math.MaxInt)
	count := t.columns.Visible
	t.mu.RUnlock()
	idx, err := v.indexFor(ctx, t, q, count)
	if err != nil || idx == nil {
		return nil, nil, err
	}
	if q.Text {
		return orderedRange(t, v, q, idx.labels)
	}
	return orderedRange(t, v, q, idx.numbers)
}

func (v *readView) indexFor(ctx context.Context, t *Table, q *column.Seek, count int) (*orderedIndex, error) {
	v.orderMu.Lock()
	defer v.orderMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx := v.order
	if idx != nil && idx.field == q.Field && idx.reverseID == q.ReverseID {
		return idx, nil
	}
	// A nil cursor tells the requesting planner to keep its scan plan.
	if q.Probe && !t.historical && v.requested != q.Field {
		v.requested = q.Field
		return nil, nil
	}
	idx = &orderedIndex{field: q.Field, reverseID: q.ReverseID}
	if q.Text {
		idx.labels = buildOrder[string](ctx, t, v, q, count)
	} else {
		idx.numbers = buildOrder[int64](ctx, t, v, q, count)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	v.order = idx
	return idx, nil
}

func buildOrder[T cmp.Ordered](ctx context.Context, t *Table, v *readView, q *column.Seek, count int) []entry[T] {
	entries := make([]entry[T], 0, count)
	var reader RowReader
	row := t.row("", nil)
	add := func(loc location) {
		row.base, row.payload = v.at(loc)
		reader.Reset(row)
		if key, ok := reader.Get[T](q.Field); ok {
			entries = append(entries, entry[T]{key, loc})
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
	slices.SortFunc(entries, func(a, b entry[T]) int {
		if c := cmp.Compare(a.key, b.key); c != 0 {
			return c
		}
		c := strings.Compare(v.id(a.location), v.id(b.location))
		if q.ReverseID {
			return -c
		}
		return c
	})
	return entries
}

func orderedRange[T cmp.Ordered](t *Table, v *readView, q *column.Seek, entries []entry[T]) (func() (Row, bool), func(), error) {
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
	next := func() (Row, bool) {
		if len(entries) == 0 {
			return Row{}, false
		}
		e := entries[0]
		if q.Desc {
			e = entries[len(entries)-1]
			entries = entries[:len(entries)-1]
		} else {
			entries = entries[1:]
		}
		r := t.row("", nil)
		r.base, r.payload = v.at(e.location)
		return r, true
	}
	return next, func() { entries = nil; v = nil }, nil
}

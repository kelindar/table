package sql

import (
	"container/heap"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
)

func TestRanking(t *testing.T) {
	for _, desc := range []bool{true, false} {
		r := &ranking{first: record.Direction{Desc: desc, NullsLast: desc}}
		for _, v := range []any{1.0, 3.0, nil, 2.0} {
			heap.Push(r, hit{key: v})
		}
		var got []any
		for r.Len() > 0 {
			got = append(got, heap.Pop(r).(hit).key)
		}
		if desc {
			assert.Equal(t, []any{nil, 1.0, 2.0, 3.0}, got)
		} else {
			assert.Equal(t, []any{3.0, 2.0, 1.0, nil}, got)
		}
	}
}

func TestNullPlacement(t *testing.T) {
	for _, desc := range []bool{false, true} {
		for _, last := range []bool{false, true} {
			d := record.Direction{Desc: desc, NullsLast: last}
			r := ranking{first: d}
			want := -1
			if last {
				want = 1
			}
			missing := hit{}
			for _, v := range []hit{{numeric: true, number: 0}, {key: ""}, {key: int64(0)}} {
				assert.Equal(t, want, r.compare(&missing, &v))
				assert.Equal(t, -want, r.compare(&v, &missing))
			}
			assert.Zero(t, r.compare(&missing, &missing))
			assert.Equal(t, want, d.Compare(record.Value{}, record.Value{Valid: true}))
			assert.Zero(t, d.Compare(record.Value{}, record.Value{}))
		}
	}
}

func TestOrderAllocations(t *testing.T) {
	m := tupleOrder{fields: []record.SortField{
		{Expression: record.Expression{Number: func(*table.RowReader) (float64, bool) { return 900.5, true }}},
		{Expression: record.Expression{Integer: func(*table.RowReader) (int64, bool) { return 1 << 60, true }}},
	}}
	root := m.read(nil)
	allocs := testing.AllocsPerRun(100, func() {
		for i := range 1000 {
			slot := m.read(nil)
			m.finish(slot, root, i%2 == 0)
		}
	})
	assert.Zero(t, allocs)
	assert.Len(t, m.keys, 2)
}

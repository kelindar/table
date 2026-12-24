package sql

import (
	"container/heap"
	"testing"

	"github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
)

func TestRanking(t *testing.T) {
	for _, desc := range []bool{true, false} {
		r := &ranking{first: direction{desc: desc, nullsLast: desc}}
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
			d := direction{desc: desc, nullsLast: last}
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
			assert.Equal(t, want, d.compare(value{}, value{valid: true}))
			assert.Zero(t, d.compare(value{}, value{}))
		}
	}
}

func TestOrderAllocations(t *testing.T) {
	m := tupleOrder{fields: []sortField{
		{expression: expression{number: func(*table.RowReader) (float64, bool) { return 900.5, true }}},
		{expression: expression{integer: func(*table.RowReader) (int64, bool) { return 1 << 60, true }}},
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

func TestJSONOrdering(t *testing.T) {
	for _, tc := range []struct {
		i    int64
		f    float64
		want int
	}{
		{2, 1.5, 1}, {1, 1.5, -1}, {-2, -1.5, -1}, {-1, -1.5, 1}, {1, 1, 0}, {9007199254740993, 9007199254740992, 1},
	} {
		i, f := scalarValue(tc.i), scalarValue(tc.f)
		assert.Equal(t, tc.want, direction{}.compare(i, f))
		assert.Equal(t, -tc.want, direction{}.compare(f, i))
	}
}

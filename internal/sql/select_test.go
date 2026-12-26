package sql

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/heap"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRanking(t *testing.T) {
	for _, desc := range []bool{true, false} {
		r := &ranking{}
		r.terms = record.Order{{Direction: record.Direction{Desc: desc, NullsLast: desc}}}
		for _, v := range []any{1.0, 3.0, nil, 2.0} {
			r.ranks = append(r.ranks, len(r.hits))
			r.hits = append(r.hits, hit{})
			r.keys = append(r.keys, record.ScalarValue(v))
		}
		var got []any
		for h := range heap.Ordered(r.ranks, r.worse) {
			got = append(got, r.keys[h].Result("scalar"))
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
			var r ranking
			r.terms = record.Order{{Direction: d}}
			r.hits = make([]hit, 2)
			r.keys = make([]record.Value, 2)
			want := -1
			if last {
				want = 1
			}

			for _, x := range []any{0.0, "", int64(0)} {
				r.keys[1] = record.ScalarValue(x)
				assert.Equal(t, want, r.compare(0, 1))
				assert.Equal(t, -want, r.compare(1, 0))
			}
			assert.Zero(t, r.compare(0, 0))
			assert.Equal(t, want, d.Compare(&record.Value{}, &record.Value{Valid: true}))
			assert.Zero(t, d.Compare(&record.Value{}, &record.Value{}))
		}
	}
}

func TestOrderAllocations(t *testing.T) {
	var m ranking
	m.terms = record.Order{
		{Expression: record.Expression{Number: func(*table.RowReader) (float64, bool) { return 900.5, true }}},
		{Expression: record.Expression{Integer: func(*table.RowReader) (int64, bool) { return 1 << 60, true }}},
	}
	m.keep = 1
	var b binder
	var row table.Row
	require.NoError(t, m.add(&b, &row, nil))
	allocs := testing.AllocsPerRun(100, func() {
		for i := range 1000 {
			if i%2 == 0 {
				m.keys[2*m.ranks[0]].Real++
			}
			if err := m.add(&b, &row, nil); err != nil {
				t.Fatal(err)
			}
		}
	})
	assert.Zero(t, allocs)
	assert.Len(t, m.keys, 4)
	assert.Len(t, m.ranks, 1)

	// Reuse small buffers after clearing values. Drop either oversized array.
	var e execution
	m.release(&e)
	assert.Zero(t, m.keys[0])
	assert.Equal(t, cap(m.keys), cap(e.order.keys))
	for _, large := range []orderBuffer{{hits: make([]hit, 66)}, {keys: make([]record.Value, 1025)}} {
		e.order = large
		large.release(&e)
		assert.Zero(t, e.order)
	}
}

// Long labels force buffer reuse when rows contain compressed payloads.
func TestRankReuse(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE ranks (tag TEXT, n INTEGER)")
	var labels []any
	for _, name := range []string{"a", "b", "c", "d"} {
		labels = append(labels, strings.Repeat(name, 150))
	}
	ins := mustParse(t, "INSERT INTO ranks(tag,n) VALUES (?,1),(?,1),(?,1),(?,1)")
	_, err := ins.Run(t.Context(), e, []driver.NamedValue{{Value: labels[2]}, {Value: labels[1]}, {Value: labels[3]}, {Value: labels[0]}}, false)
	require.NoError(t, err)
	orders := []Statement{
		mustPrepare(t, "SELECT tag FROM ranks ORDER BY n, tag LIMIT ? OFFSET ?"),
		mustPrepare(t, "SELECT tag FROM ranks ORDER BY tag, n LIMIT ? OFFSET ?"),
	}
	for _, name := range []string{"one", "two", "three", "four"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for i := range orders {
				for range 4 {
					for _, size := range []int{1, 4, 0, 128, 3, 2} {
						offset := size % 3
						args := []driver.NamedValue{{Value: int64(size)}, {Value: int64(offset)}}
						out, err := orders[i].Run(t.Context(), e, args, true)
						require.NoError(t, err)
						assert.True(t, slices.Equal(labels[offset:min(offset+size, len(labels))], out.Values), "size %d: %v", size, out.Values)
					}
				}
			}
		})
	}
}

// Replacing a winner charges the difference in retained key lengths. Losing
// candidates may be larger than the entire budget without consuming it.
func TestRankBudget(t *testing.T) {
	var r ranking
	var row table.Row
	var key string
	r.keep = 1
	r.terms = record.Order{
		{Expression: record.Expression{Integer: func(*table.RowReader) (int64, bool) { return 1, true }}},
		{Expression: record.Expression{Read: func(*table.RowReader) any { return key }}},
	}
	b := binder{meter: &limit.Meter{Options: Options{MaxBufferedBytes: 244}}}
	for _, tc := range []struct {
		text     string
		retained int64
	}{
		{"dddd", 244}, {"zzz-ignored", 244}, {"c", 241}, {"bbb", 243},
	} {
		key = tc.text
		require.NoError(t, r.add(&b, &row, nil))
		require.Equal(t, tc.retained, b.meter.Memory)
	}
	key = "aaaaa"
	require.ErrorContains(t, r.add(&b, &row, nil), "buffer exceeds")
	require.Equal(t, "bbb", r.keys[2*r.ranks[0]+1].Text)
}

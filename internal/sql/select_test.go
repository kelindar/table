package sql

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/heap"
	"github.com/kelindar/table/internal/sql/record"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRanking(t *testing.T) {
	for _, desc := range []bool{true, false} {
		r := &ranking{}
		r.first.Direction = record.Direction{Desc: desc, NullsLast: desc}
		for _, v := range []any{1.0, 3.0, nil, 2.0} {
			r.hits = append(r.hits, hit{key: record.ScalarValue(v)})
		}
		var got []any
		for h := range heap.Ordered(r.hits, r.worse) {
			got = append(got, h.key.Result("scalar"))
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
			r.first.Direction = d
			want := -1
			if last {
				want = 1
			}
			missing := hit{}
			for _, x := range []any{0.0, "", int64(0)} {
				v := hit{key: record.ScalarValue(x)}
				assert.Equal(t, want, r.compare(&missing, &v))
				assert.Equal(t, -want, r.compare(&v, &missing))
			}
			assert.Zero(t, r.compare(&missing, &missing))
			assert.Equal(t, want, d.Compare(&record.Value{}, &record.Value{Valid: true}))
			assert.Zero(t, d.Compare(&record.Value{}, &record.Value{}))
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

// Long labels force buffer reuse when rows contain compressed payloads.
func TestRankReuse(t *testing.T) {
	e, _ := testEngine(t)
	_, err := runSQL(t, e, "CREATE TABLE ranks (tag TEXT, n INTEGER)")
	require.NoError(t, err)
	var labels []any
	for _, name := range []string{"a", "b", "c", "d"} {
		labels = append(labels, strings.Repeat(name, 150))
	}
	ins, err := Parse("INSERT INTO ranks(tag,n) VALUES (?,1),(?,1),(?,1),(?,1)")
	require.NoError(t, err)
	_, err = ins.Run(t.Context(), e, []driver.NamedValue{{Value: labels[2]}, {Value: labels[1]}, {Value: labels[3]}, {Value: labels[0]}}, false)
	require.NoError(t, err)
	stmt, err := Parse("SELECT tag FROM ranks ORDER BY n, tag LIMIT ? OFFSET ?")
	require.NoError(t, err)
	stmt.Prepare()
	for _, name := range []string{"one", "two", "three", "four"} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			for range 4 {
				for _, size := range []int{1, 4, 0, 128, 3, 2} {
					offset := size % 3
					args := []driver.NamedValue{{Value: int64(size)}, {Value: int64(offset)}}
					out, err := stmt.Run(t.Context(), e, args, true)
					require.NoError(t, err)
					assert.True(t, slices.Equal(labels[offset:min(offset+size, len(labels))], out.Values), "size %d: %v", size, out.Values)
				}
			}
		})
	}
}

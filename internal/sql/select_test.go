package sql

import (
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	"github.com/kelindar/table"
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
			r.Ranks = append(r.Ranks, len(r.hits))
			r.hits = append(r.hits, hit{})
			r.keys = append(r.keys, record.ScalarValue(v))
		}
		var got []any
		for _, h := range r.Page(nil, 0, 4, r.compare) {
			got = append(got, r.keys[h].Result("scalar"))
		}
		if desc {
			assert.Equal(t, []any{3.0, 2.0, 1.0, nil}, got)
		} else {
			assert.Equal(t, []any{nil, 1.0, 2.0, 3.0}, got)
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
	m.Limit = 1
	var b binder
	var row table.Row
	require.NoError(t, m.add(&b, &row, nil))
	allocs := testing.AllocsPerRun(100, func() {
		for i := range 1000 {
			if i%2 == 0 {
				m.keys[2*m.Ranks[0]].Real++
			}
			if err := m.add(&b, &row, nil); err != nil {
				t.Fatal(err)
			}
		}
	})
	assert.Zero(t, allocs)
	assert.Len(t, m.keys, 4)
	assert.Len(t, m.Ranks, 1)

	// Pooled arrays must not retain sort keys, bound readers or rows.
	keys, terms, hits := m.keys, m.terms, m.hits
	m.hits[0].catalogRow = 5
	require.True(t, m.reset())
	assert.Zero(t, keys[0])
	assert.Zero(t, terms[0])
	assert.Zero(t, hits[0])
	assert.Equal(t, cap(keys), cap(m.keys))
	assert.Empty(t, m.Ranks)
	for _, large := range []ranking{{hits: make([]hit, 1281)}, {keys: make([]record.Value, 4097)}, {terms: make(record.Order, 65)}} {
		assert.False(t, large.reset())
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
	r.Limit = 1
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
	require.Equal(t, "bbb", r.keys[2*r.Ranks[0]+1].Text)
}

// A bounded heap must choose the same IDs as a full sort, even when
// the cutoff falls inside a run of NULLs or equal scores.
func TestRankCutoff(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE scores (score REAL, tag TEXT)")
	mustRun(t, e, "INSERT INTO scores(score) VALUES (3),(-2),(3),(3),(1)")
	mustRun(t, e, "INSERT INTO scores(tag) VALUES ('a'),('b'),('c')")
	for _, order := range []string{"ASC NULLS LAST", "ASC NULLS FIRST", "DESC NULLS FIRST", "DESC NULLS LAST"} {
		t.Run(order, func(t *testing.T) {
			query := "SELECT _id, score FROM scores ORDER BY score " + order
			all := mustRun(t, e, query).Values
			require.Len(t, all, 16)
			assert.Equal(t, all[:2], mustRun(t, e, query+" LIMIT 1").Values)
			assert.Equal(t, all[2:6], mustRun(t, e, query+" LIMIT 2 OFFSET 1").Values)
			assert.Equal(t, all[4:12], mustRun(t, e, query+" LIMIT 4 OFFSET 2").Values)
		})
	}
}

func TestOrderedPages(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE page (n INTEGER, tag TEXT)")
	mustRun(t, e, "INSERT INTO page(n,tag) VALUES(2,'d'),(1,'b'),(1,'A'),(1,'c')")
	mustRun(t, e, "INSERT INTO page(n) VALUES(2)")
	for _, tc := range []struct {
		query string
		want  []any
	}{
		{"SELECT tag AS label,n FROM page ORDER BY 2,label COLLATE NOCASE NULLS LAST", []any{"A", int64(1), "b", int64(1), "c", int64(1), "d", int64(2), nil, int64(2)}},
		{"SELECT n,tag FROM page ORDER BY tag COLLATE NOCASE NULLS LAST,-n", []any{int64(1), "A", int64(1), "b", int64(1), "c", int64(2), "d", int64(2), nil}},
		{"SELECT n,count(*) AS size FROM page GROUP BY n ORDER BY size DESC,1", []any{int64(1), int64(3), int64(2), int64(2)}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustPrepare(t, tc.query+" LIMIT ? OFFSET ?")
			for _, page := range [][2]int{{1, 1}, {10, 0}, {2, 5}, {1, 0}, {2, 3}} {
				limit, offset := page[0], page[1]
				got, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: int64(limit)}, {Value: int64(offset)}}, true)
				require.NoError(t, err)
				start, end := min(len(tc.want), offset*2), min(len(tc.want), (offset+limit)*2)
				require.Len(t, got.Values, end-start)
				if start < end {
					require.Equal(t, tc.want[start:end], got.Values)
				}
			}
		})
	}
}

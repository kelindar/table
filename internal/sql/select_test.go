package sql

import (
	"context"
	"database/sql/driver"
	"errors"
	"io"
	"math"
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
	require.NoError(t, m.add(&b, &row))
	allocs := testing.AllocsPerRun(100, func() {
		for i := range 1000 {
			if i%2 == 0 {
				m.keys[2*m.Ranks[0]].Real++
			}
			if err := m.add(&b, &row); err != nil {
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
		require.NoError(t, r.add(&b, &row))
		require.Equal(t, tc.retained, b.meter.Memory)
	}
	key = "aaaaa"
	require.ErrorContains(t, r.add(&b, &row), "buffer exceeds")
	require.Equal(t, "bbb", r.keys[2*r.Ranks[0]+1].Text)
}

// A bounded heap must choose the same IDs as a full sort, even when
// the cutoff falls inside a run of NULLs or equal scores.
func TestRankCutoff(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE scores (score REAL, tag TEXT)")
	mustRun(t, e, "INSERT INTO scores(score) VALUES (3),(-2),(3),(3),(1)")
	mustRun(t, e, "INSERT INTO scores(tag) VALUES ('a'),('b'),('c')")
	query := "SELECT score,count(*) FROM scores WHERE tag='b' OR score+1>2 GROUP BY score ORDER BY score"
	require.Equal(t, []any{nil, int64(1), 3.0, int64(3)}, mustRun(t, e, query).Values)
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
		{"SELECT n,tag FROM page WHERE tag IS NULL OR tag>'b' ORDER BY tag", []any{int64(2), nil, int64(1), "c", int64(2), "d"}},
		{"SELECT tag AS label,n FROM page ORDER BY 2,label COLLATE NOCASE NULLS LAST", []any{"A", int64(1), "b", int64(1), "c", int64(1), "d", int64(2), nil, int64(2)}},
		{"SELECT n,tag FROM page ORDER BY tag COLLATE NOCASE NULLS LAST,-n", []any{int64(1), "A", int64(1), "b", int64(1), "c", int64(2), "d", int64(2), nil}},
		{"SELECT n,count(*) AS size FROM page GROUP BY n ORDER BY size DESC,1", []any{int64(1), int64(3), int64(2), int64(2)}},
		{"SELECT n,count(*) FROM page WHERE tag IS NULL OR n=1 GROUP BY n ORDER BY n", []any{int64(1), int64(3), int64(2), int64(1)}},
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

func TestKeysetPages(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE feed(n INTEGER, x REAL, label TEXT)")
	mustRun(t, e, "INSERT INTO feed(n,x,label) VALUES (1,1.5,'a'),(1,1.5,'a'),(1,1.5,'B'),(2,2.5,'a'),(2,2.5,'z'),(3,3.5,'b')")
	mustRun(t, e, "INSERT INTO feed(label) VALUES ('p')")
	mustRun(t, e, "INSERT INTO feed(n,x) VALUES (9007199254740993,8.5)")
	for _, tc := range []struct{ field, op, dir string }{
		{"n", ">", "ASC"}, {"label", "<", "DESC"}, {"x", ">", "ASC"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			field := tc.field
			prefix := "SELECT " + field + ", _id FROM feed WHERE "
			order := " ORDER BY " + field + " " + tc.dir + ", _id " + tc.dir
			all := mustRun(t, e, prefix+field+" IS NOT NULL"+order).Values
			tuple := mustPrepare(t, prefix+"("+field+",_id) "+tc.op+" (?,?)"+order+" LIMIT 2")
			expanded := mustPrepare(t, prefix+field+tc.op+"? OR ("+field+"=? AND _id"+tc.op+"?)"+order+" LIMIT 2")
			nested := mustPrepare(t, prefix+"("+field+tc.op+"?) OR (("+field+"=?) AND (_id"+tc.op+"?))"+order+" LIMIT 2")
			for i := 0; i < len(all); i += 2 {
				key, id := driver.NamedValue{Value: all[i]}, driver.NamedValue{Value: all[i+1]}
				want := all[i+2 : min(i+6, len(all))]
				for _, q := range []struct {
					s    Statement
					args []driver.NamedValue
				}{
					{tuple, []driver.NamedValue{key, id}},
					{expanded, []driver.NamedValue{key, key, id}},
					{nested, []driver.NamedValue{key, key, id}},
				} {
					result, err := q.s.Run(t.Context(), e, q.args, true)
					require.NoError(t, err)
					require.Equal(t, want, pageValues(t, result))
				}
			}
		})
	}
	// A projection alias can shadow the filtered column.
	assert.Equal(t, []any{int64(3)}, mustRun(t, e, "SELECT n AS label FROM feed WHERE label > 'a' ORDER BY label DESC NULLS LAST LIMIT 1").Values)
	// A matching branch may skip the cursor comparison altogether.
	assert.Equal(t, []any{int64(1), int64(2)}, mustRun(t, e, "SELECT n FROM feed WHERE label='B' OR n>1 ORDER BY n,_id LIMIT 2").Values)
}

func TestOrderedAllocations(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE feed(n INTEGER)")
	mustRun(t, e, "INSERT INTO feed(n) VALUES "+strings.Repeat("(1),", 511)+"(2)")
	for _, q := range []string{
		"SELECT _id FROM feed ORDER BY n, _id DESC LIMIT 5",
		"SELECT _id FROM feed WHERE (n,_id) > (1,'') ORDER BY n,_id LIMIT 5",
		"SELECT _id FROM feed WHERE n>1 OR (n=1 AND _id>'') ORDER BY n,_id LIMIT 5",
	} {
		s := mustPrepare(t, q)
		ctx := t.Context()
		allocs := testing.AllocsPerRun(5, func() {
			result, err := s.Run(ctx, e, nil, true)
			if err != nil || len(pageValues(t, result)) != 5 {
				t.Fatal(result, err)
			}
		})
		assert.Less(t, allocs, 100.0, q)
	}
}

func TestRankText(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE labels(n INTEGER, label TEXT)")
	mustRun(t, e, "INSERT INTO labels(n,label) VALUES (1,'b'),(2,'a'),(3,'c'),(4,'a')")
	long := strings.Repeat("z", 1500)
	mustRun(t, e, "INSERT INTO labels(n,label) VALUES (5,'"+long+"')")
	got := mustRun(t, e, "SELECT label,n FROM labels ORDER BY label DESC,n LIMIT 3")
	require.Equal(t, []any{long, int64(5), "c", int64(3), "b", int64(1)}, got.Values)
	_, err := runSQL(t, e, "SELECT n FROM labels ORDER BY n,abs(-9223372036854775808+(5-n)) LIMIT 1")
	require.ErrorContains(t, err, "overflow")
}

func pageValues(t *testing.T, r Result) []any {
	if r.Next == nil {
		return r.Values
	}
	defer r.Release()
	dst := make([]driver.Value, len(r.Columns))
	values := []any{}
	for {
		err := r.Next(dst)
		if errors.Is(err, io.EOF) {
			return values
		}
		if err != nil {
			t.Fatal(err)
		}
		for _, v := range dst {
			values = append(values, v)
		}
	}
}

// The left side of OR can accept a row without loading its text key.
// A subsequent group lookup must then read that row, including a NULL.
func TestSharedTextGroups(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE visits (n INTEGER, phrase TEXT)")
	mustRun(t, e, "INSERT INTO visits(n,phrase) VALUES (0,'a'),(1,'b'),(0,'a'),(0,'')")
	mustRun(t, e, "INSERT INTO visits(n) VALUES (1),(0)")
	for query, want := range map[string][]any{
		"phrase,count(*) FROM visits WHERE n=? OR phrase<>'' GROUP BY phrase ORDER BY phrase":       {nil, int64(1), "a", int64(2), "b", int64(1)},
		"n,phrase,count(*) FROM visits WHERE n=? OR phrase<>'' GROUP BY n,phrase ORDER BY n,phrase": {int64(0), "a", int64(2), int64(1), nil, int64(1), int64(1), "b", int64(1)},
	} {
		stmt := mustPrepare(t, "SELECT "+query)
		for _, n := range []int64{1, 2, 1} {
			out, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: n}}, true)
			require.NoError(t, err)
			if n == 1 {
				require.Equal(t, want, out.Values)
			} else {
				require.NotContains(t, out.Values, nil)
			}
		}
	}
}

// An OR can skip the numeric predicate. The ranker must still load the
// current row, and the projection must not reuse the last ranked value.
func TestSharedRank(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE visits (n INTEGER, label TEXT)")
	mustRun(t, e, "INSERT INTO visits(n,label) VALUES (4,'x'),(1,'skip'),(3,'y'),(2,'skip')")
	stmt := mustPrepare(t, "SELECT n+10 FROM visits WHERE label='skip' OR n>=? ORDER BY n DESC,label LIMIT 3")
	for _, tc := range []struct {
		bound int64
		want  []any
	}{
		{4, []any{int64(14), int64(12), int64(11)}},
		{5, []any{int64(12), int64(11)}},
		{3, []any{int64(14), int64(13), int64(12)}},
	} {
		out, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: tc.bound}}, true)
		require.NoError(t, err)
		require.Equal(t, tc.want, pageValues(t, out))
	}
}

func TestFilterPrecision(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples(i INTEGER, f REAL)")
	mustRun(t, e, "INSERT INTO samples(i,f) VALUES(9007199254740993,9007199254740992.0),(7,9223372036854775808.0)")
	out := mustRun(t, e, `SELECT
		count(i) FILTER (WHERE i>9007199254740992.0),
		count(i) FILTER (WHERE i<7.25),
		count(f) FILTER (WHERE f<9007199254740993),
		count(f) FILTER (WHERE f>9223372036854775807)
		FROM samples`)
	require.Equal(t, []any{int64(1), int64(1), int64(1), int64(1)}, out.Values)
}

func TestReduceCancel(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples (n INTEGER)")
	mustRun(t, e, "INSERT INTO samples(n) VALUES "+strings.Repeat("(1),", 128)+"(1)")
	items, err := e.Store.Open(t.Context(), "samples", nil)
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	b := binder{reader: new(table.RowReader), match: func(*table.RowReader) bool {
		cancel()
		return true
	}}
	s := selection{projection: projection{counting: true}}
	require.ErrorIs(t, s.reduce(ctx, &b, items), context.Canceled)
	require.Positive(t, s.count)
	require.Less(t, s.count, int64(129))
}

func TestReduceOverflow(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples (n INTEGER)")
	mustRun(t, e, "INSERT INTO samples(n) VALUES(1),(9223372036854775807)")
	stmt := mustPrepare(t, "SELECT sum(n) FROM samples WHERE n<=?")
	for range 2 {
		_, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: int64(math.MaxInt64)}}, true)
		require.ErrorContains(t, err, "overflow")
		r, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: int64(1)}}, true)
		require.NoError(t, err)
		require.Equal(t, []any{int64(1)}, r.Values)
		if r.Release != nil {
			r.Release()
		}
	}
}

func TestIntegerScans(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples(a INTEGER,b INTEGER,c INTEGER,d INTEGER,e INTEGER)")
	mustRun(t, e, "INSERT INTO samples(a,b,c,d,e) VALUES "+strings.TrimSuffix(strings.Repeat("(1,2,3,4,5),(3,4,3,4,5),", 256), ","))
	mustRun(t, e, "INSERT INTO samples(a) VALUES(0)")
	check := func(query string, want ...any) {
		t.Helper()
		for range 3 {
			require.Equal(t, want, mustRun(t, e, "SELECT "+query+" FROM samples").Values)
		}
	}
	check("SUM(a),COUNT(*),AVG(b),COUNT(b)", int64(1024), int64(513), 3.0, int64(512))
	check("COUNT(DISTINCT a),SUM(c)", int64(3), int64(1536))
	check("SUM(d)", int64(2048))
	check("SUM(e)", int64(2560))
	check("SUM(a) FILTER(WHERE b=2)", int64(256))
	require.Equal(t, []any{int64(768)}, mustRun(t, e, "SELECT SUM(a) FROM samples WHERE b=4").Values)
	mustRun(t, e, "UPDATE samples SET a=5 WHERE a=0")
	check("SUM(a)", int64(1029))
	mustRun(t, e, "INSERT INTO samples(a) VALUES(9223372036854775807)")
	for range 3 {
		_, err := runSQL(t, e, "SELECT SUM(a) FROM samples")
		require.ErrorContains(t, err, "integer overflow")
	}
}

func TestGroupedColumns(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples(k INTEGER, n INTEGER)")
	mustRun(t, e, "INSERT INTO samples(k,n) VALUES "+strings.TrimSuffix(strings.Repeat("(0,7),(1,9),(1,3),(0,7),", 128), ","))
	mustRun(t, e, "INSERT INTO samples(n) VALUES (10),(10),(12)")
	mustRun(t, e, "INSERT INTO samples(k) VALUES (0),(1),(2)")
	const query = "SELECT k,COUNT(*),COUNT(DISTINCT n),SUM(n),AVG(n) FROM samples GROUP BY k ORDER BY k NULLS LAST"
	want := []any{int64(0), int64(257), int64(1), int64(1792), 7.0, int64(1), int64(257), int64(2), int64(1536), 6.0, int64(2), int64(1), int64(0), nil, nil, nil, int64(3), int64(2), int64(32), float64(32) / 3}
	for range 3 {
		require.Equal(t, want, mustRun(t, e, query).Values)
		require.Equal(t, []any{int64(3360)}, mustRun(t, e, "SELECT SUM(n) FROM samples").Values)
	}
}

func TestFilteredCount(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE samples(k INTEGER, n INTEGER)")
	mustRun(t, e, "INSERT INTO samples(k,n) VALUES "+strings.TrimSuffix(strings.Repeat("(1,0),(2,3),(2,-1),(1,3),", 128), ","))
	mustRun(t, e, "INSERT INTO samples(k) VALUES(0)")
	stmt := mustPrepare(t, "SELECT COUNT(*) FROM samples WHERE n > ?")
	for _, tc := range []struct {
		v    any
		want int64
	}{
		{int64(0), 256}, {int64(-1), 384}, {2.5, 256}, {nil, 0}, {3.0, 0}, {int64(math.MinInt64), 512},
	} {
		out, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: tc.v}}, true)
		require.NoError(t, err)
		require.Equal(t, []any{tc.want}, out.Values)
	}
	for _, tc := range []struct {
		query string
		want  []any
	}{
		{"n,COUNT(*) FROM samples WHERE n<>0 GROUP BY n ORDER BY n", []any{int64(-1), int64(128), int64(3), int64(256)}},
		{"k,COUNT(*) FROM samples WHERE n=3 GROUP BY k ORDER BY k", []any{int64(1), int64(128), int64(2), int64(128)}},
		{"COUNT(*) FROM samples WHERE n>0 AND k=2", []any{int64(128)}},
		{"COUNT(*) FROM samples WHERE n IS NULL", []any{int64(1)}},
		{"COUNT(*) FROM samples WHERE n=0 OR n IS NULL", []any{int64(129)}},
		{"SUM(k) FROM samples WHERE n=3", []any{int64(384)}},
		{"SUM(n) FROM samples WHERE (n,k) IN ((3,2),(-1,2),(3,2))", []any{int64(256)}},
		{"COUNT(*) FROM samples WHERE (n,k) NOT IN ((3,1),(0,1),(-1,2))", []any{int64(129)}},
	} {
		require.Equal(t, tc.want, mustRun(t, e, "SELECT "+tc.query).Values, tc.query)
	}
	mustRun(t, e, "UPDATE samples SET n=7 WHERE n=0")
	for range 3 {
		require.Equal(t, []any{int64(384)}, mustRun(t, e, "SELECT COUNT(*) FROM samples WHERE n>0").Values)
	}
}

func TestCachedGroups(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE words(n INTEGER,tag TEXT)")
	mustRun(t, e, "INSERT INTO words(n,tag) VALUES "+strings.TrimSuffix(strings.Repeat("(1,'a'),(2,'a'),(1,'A'),(2,''),", 128), ","))
	for _, tc := range []struct {
		query string
		want  []any
	}{
		{"SELECT min(tag),max(tag),count(*) FROM words", []any{"", "a", int64(512)}},
		{"SELECT count(distinct tag) FROM words", []any{int64(3)}},
		{"SELECT count(distinct tag) FROM words WHERE tag<>''", []any{int64(2)}},
		{"SELECT tag,count(distinct n) FROM words WHERE tag<>'' GROUP BY tag ORDER BY tag", []any{"A", int64(1), "a", int64(2)}},
		{"SELECT n,tag,count(*) FROM words GROUP BY n,tag ORDER BY n,tag", []any{int64(1), "A", int64(128), int64(1), "a", int64(128), int64(2), "", int64(128), int64(2), "a", int64(128)}},
		{"SELECT n,tag,count(*) FROM words WHERE tag='a' GROUP BY n,tag ORDER BY n", []any{int64(1), "a", int64(128), int64(2), "a", int64(128)}},
		{"SELECT sum(n+1),sum(n-1),sum(n+2) FROM words", []any{int64(1280), int64(256), int64(1792)}},
	} {
		for range 4 {
			require.Equal(t, tc.want, pageValues(t, mustRun(t, e, tc.query)), tc.query)
		}
	}
}

func TestTextBounds(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE bounds (name TEXT)")
	mustRun(t, e, "INSERT INTO bounds(name) VALUES "+strings.TrimSuffix(strings.Repeat("('Zoo'),('apple'),", 256), ","))
	stmt := mustPrepare(t, "SELECT min(name),max(name),count(name) FROM bounds")
	check := func(t *testing.T, low, high string, n int64) {
		t.Helper()
		out, err := stmt.Run(t.Context(), e, nil, true)
		require.NoError(t, err)
		require.Equal(t, []any{low, high, n}, out.Values)
	}
	for range 2 {
		check(t, "Zoo", "apple", 512)
	}
	t.Run("readers", func(t *testing.T) {
		for range 8 {
			t.Run("scan", func(t *testing.T) {
				t.Parallel()
				check(t, "Zoo", "apple", 512)
			})
		}
	})
	out := mustRun(t, e, "SELECT min(name COLLATE NOCASE),max(name COLLATE NOCASE) FROM bounds")
	require.Equal(t, []any{"apple", "Zoo"}, out.Values)
	mustRun(t, e, "INSERT INTO bounds(name) VALUES (''),('z')")
	for range 4 {
		check(t, "", "z", 514)
	}
	mustRun(t, e, "DELETE FROM bounds WHERE name='' OR name='z'")
	check(t, "Zoo", "apple", 512)
}

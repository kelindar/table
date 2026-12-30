package sql

import (
	"database/sql/driver"
	"math"
	"testing"

	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSeek(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE positions(n INTEGER, label TEXT)")
	mustRun(t, e, "INSERT INTO positions(n,label) VALUES (-9223372036854775808,'a'),(-1,'B'),(1700000000000000000,'b'),(1700000000000000001,'b'),(9223372036854775807,'c')")
	mustRun(t, e, "INSERT INTO positions(label) VALUES ('z')")
	for _, tc := range []struct {
		query string
		want  []any
	}{
		{"n>=-9223372036854775808 AND n<0 ORDER BY n", []any{int64(math.MinInt64), int64(-1)}},
		{"(n>1700000000000000000 AND n<=9223372036854775807) ORDER BY n DESC", []any{int64(math.MaxInt64), int64(1700000000000000001)}},
		{"n>=10 AND n<0 ORDER BY n", []any{}},
		{"n>1700000000000000001 OR (n=1700000000000000001 AND _id>'') ORDER BY n,_id LIMIT 1", []any{int64(1700000000000000001)}},
		{"n<0 OR (n=0 AND _id<'z') ORDER BY n DESC,_id DESC LIMIT 1", []any{int64(-1)}},
		{"((n<0)) OR (((n=0) AND ((_id<'z')))) ORDER BY n DESC,_id DESC LIMIT 1", []any{int64(-1)}},
		{"label>='a' AND label<'c' ORDER BY label DESC LIMIT 1 OFFSET 2", []any{int64(math.MinInt64)}},
		{"(n,_id)>=(1700000000000000001,'') ORDER BY n,_id", []any{int64(1700000000000000001), int64(math.MaxInt64)}},
		{"(n,_id)<=(1700000000000000000,'') ORDER BY n DESC,_id DESC", []any{int64(-1), int64(math.MinInt64)}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			query := "SELECT n FROM positions WHERE " + tc.query
			first := mustRun(t, e, query)
			assert.Equal(t, tc.want, pageValues(t, first))
			r := mustRun(t, e, query)
			require.NotNil(t, r.Next)
			assert.Equal(t, tc.want, pageValues(t, r))
		})
	}
}

func TestSeekFallback(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE positions(n INTEGER,label TEXT)")
	mustRun(t, e, "INSERT INTO positions(n,label) VALUES (1,'a')")
	for _, q := range []string{
		"((n>0)) OR ((n=1) AND (_id>'')) ORDER BY n",
		"n>0 OR n<0 ORDER BY n", "n>0 OR (n=0 AND _id<'a') ORDER BY n", "n>0 OR (n=0 AND label>'a') ORDER BY n", "n>0.5 ORDER BY n", "n>0 AND n>0 ORDER BY n", "n>0 ORDER BY n,label", "n>0 ORDER BY n,label,_id DESC", "n>0 ORDER BY n,_id COLLATE NOCASE",
		"label<>'b' ORDER BY label", "n<>0 ORDER BY n", "label<>'' ORDER BY label COLLATE NOCASE",
		"label>='a' ORDER BY label COLLATE NOCASE", "n>0 ORDER BY n+1", "(n,label)>(0,'a') ORDER BY n", "(n,_id)>(0,'') ORDER BY n DESC", "n=1 ORDER BY n", "n>0 ORDER BY _id",
	} {
		r := mustRun(t, e, "SELECT n FROM positions WHERE "+q)
		assert.Nil(t, r.Next, q)
		assert.Equal(t, []any{int64(1)}, r.Values, q)
	}
}

func TestFirstPage(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE feed(n INTEGER, tag TEXT)")
	mustRun(t, e, "INSERT INTO feed(n,tag) VALUES(-1,'b'),(0,''),(0,'a'),(3,'a'),(9223372036854775807,'c')")
	mustRun(t, e, "INSERT INTO feed(n) VALUES (2),(0)")
	mustRun(t, e, "INSERT INTO feed(tag) VALUES ('b'),('')")
	for _, order := range []string{"n", "n DESC", "n DESC NULLS FIRST,_id DESC", "n NULLS LAST,_id DESC", "tag DESC NULLS LAST", "tag,_id DESC", "tag DESC NULLS FIRST,_id", "tag NULLS LAST"} {
		t.Run(order, func(t *testing.T) {
			query := "SELECT _id,n,tag FROM feed ORDER BY " + order
			full := pageValues(t, mustRun(t, e, query))
			require.Len(t, full, 27)
			all := mustRun(t, e, query)
			require.NotNil(t, all.Next)
			assert.Equal(t, full, pageValues(t, all))
			for i := range 2 {
				first := mustRun(t, e, query+" LIMIT 4")
				if i == 1 {
					require.NotNil(t, first.Next)
				}
				assert.Equal(t, full[:12], pageValues(t, first))
			}
			assert.Equal(t, full[12:], pageValues(t, mustRun(t, e, query+" LIMIT 5 OFFSET 4")))
		})
	}
}

func TestSeekPartition(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE events(team TEXT, n INTEGER)")
	mustRun(t, e, "INSERT INTO events(team,n) VALUES ('a',1),('b',2),('a',4),('b',3)")
	mustRun(t, e, "INSERT INTO events(team) VALUES ('a')")
	const query = "SELECT n FROM events WHERE team='a' AND n>=1 ORDER BY n DESC LIMIT 2"
	pageValues(t, mustRun(t, e, query))
	report := mustRun(t, e, "EXPLAIN ANALYZE "+query)
	require.Contains(t, report.Values[0], "ORDERED INDEX (team, n)")
	require.Equal(t, int64(2), report.Values[1])
	require.Equal(t, []any{int64(4), int64(1)}, pageValues(t, mustRun(t, e, query)))
	require.Equal(t, []any{int64(3), int64(2)}, pageValues(t, mustRun(t, e, "SELECT n FROM events WHERE team='b' ORDER BY n DESC")))
	require.Equal(t, []any{"a"}, pageValues(t, mustRun(t, e, "SELECT team FROM events WHERE n=1 ORDER BY team")))
}

func TestSeekReuse(t *testing.T) {
	stmt := mustPrepare(t, "SELECT n FROM feed WHERE n>=? AND n<? ORDER BY n LIMIT 1")
	node, ok := stmt.Node.(*ast.SelectStatement)
	require.True(t, ok)
	r := ranking{terms: record.Order{{Expression: record.Expression{Name: "n", Kind: kindInteger}}}}
	e := new(execution)
	b := binder{execution: e}
	args := []driver.NamedValue{{Value: int64(300)}, {Value: int64(400)}}
	require.Zero(t, testing.AllocsPerRun(50, func() {
		q := r.seek(node.WhereExpr, args, &b)
		if q == nil || q.Low.Value != args[0].Value || q.High.Value != args[1].Value {
			t.Fatal("incorrect seek bounds")
		}
		e.reset()
	}))
	require.Zero(t, e.stream.request)
}

func TestKeysetRebind(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE events(n INTEGER)")
	mustRun(t, e, "INSERT INTO events(n) VALUES(1),(2),(3),(4)")
	stmt := mustPrepare(t, "SELECT n FROM events WHERE n>? OR (n=? AND _id>?) ORDER BY n,_id LIMIT ? OFFSET ?")
	for _, tc := range []struct {
		left, right, offset int64
		want                []any
	}{
		{1, 1, 0, []any{int64(1), int64(2)}},
		{2, 2, 1, []any{int64(3), int64(4)}},
		{3, 1, 0, []any{int64(1), int64(4)}},
		{4, 4, 0, []any{int64(4)}},
	} {
		result, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: tc.left}, {Value: tc.right}, {Value: ""}, {Value: int64(2)}, {Value: tc.offset}}, true)
		require.NoError(t, err)
		require.Equal(t, tc.want, pageValues(t, result))
	}
}

// A reusable range plan may see a new mutable table with no index yet.
func TestColdRange(t *testing.T) {
	stmt := mustPrepare(t, "SELECT n FROM feed WHERE n>=? ORDER BY n LIMIT ?")
	for _, n := range []int64{1, 7, 13} {
		e, _ := testEngine(t)
		mustRun(t, e, "CREATE TABLE feed(n INTEGER)")
		insert := mustPrepare(t, "INSERT INTO feed(n) VALUES(0),(?)")
		_, err := insert.Run(t.Context(), e, []driver.NamedValue{{Value: n}}, false)
		require.NoError(t, err)
		for range 2 {
			result, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: n}, {Value: int64(1)}}, true)
			require.NoError(t, err)
			require.Equal(t, []any{n}, pageValues(t, result))
		}
	}
}

// A failed second bound must rewind both parameters before the regular
// predicate and LIMIT consume them again.
func TestRangeRebind(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE feed(n INTEGER)")
	mustRun(t, e, "INSERT INTO feed(n) VALUES(1),(2),(3),(4)")
	pageValues(t, mustRun(t, e, "SELECT n FROM feed ORDER BY n"))
	stmt := mustPrepare(t, "SELECT n FROM feed WHERE n>=? AND n<? ORDER BY n LIMIT ?")
	for _, tc := range []struct {
		high any
		want []any
	}{
		{int64(4), []any{int64(2), int64(3)}},
		{int64(5), []any{int64(2), int64(3)}},
		{2.5, []any{int64(2)}},
		{nil, []any{}},
		{int64(3), []any{int64(2)}},
	} {
		r, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: int64(2)}, {Value: tc.high}, {Value: int64(2)}}, true)
		require.NoError(t, err)
		if _, indexed := tc.high.(int64); indexed {
			stream, ok := r.Cursor.(*rowStream)
			require.True(t, ok)
			require.Nil(t, stream.order.Reader)
			require.Equal(t, scanKeyValue, stream.scan.columns[0])
		} else {
			require.Nil(t, r.Cursor)
		}
		require.Equal(t, tc.want, pageValues(t, r))
	}
}

func TestBoundTypes(t *testing.T) {
	field := &ast.Ident{Name: "n"}
	arg := &ast.BindExpr{Name: "?"}
	for _, tc := range []struct {
		value any
		text  bool
		want  any
	}{
		{int64(1<<53 + 1), false, int64(1<<53 + 1)},
		{float64(1 << 53), false, nil},
		{nil, true, nil},
		{"", true, ""},
		{"0", false, nil},
		{int64(0), true, nil},
	} {
		b := binder{args: []driver.NamedValue{{Value: tc.value}}}
		require.Equal(t, tc.want, b.seekValue(field, arg, "n", tc.text))
	}
}

func TestPartitionRebind(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE scores(team TEXT,n INTEGER)")
	mustRun(t, e, "INSERT INTO scores(team,n) VALUES ('',1),('',3),('b',2),('b',4)")
	stmt := mustPrepare(t, "SELECT n FROM scores WHERE team=? AND n>=? AND n<? ORDER BY n DESC LIMIT 2")
	for _, tc := range []struct {
		team, low, high any
		want            []any
	}{
		{"", int64(0), int64(4), []any{int64(3), int64(1)}},
		{"b", int64(1), int64(4), []any{int64(2)}},
		{"", 1.5, int64(5), []any{int64(3)}},
		{nil, int64(1), int64(4), []any{}},
		{"b", int64(2), int64(5), []any{int64(4), int64(2)}},
		{"", int64(0), int64(2), []any{int64(1)}},
	} {
		args := []driver.NamedValue{{Value: tc.team}, {Value: tc.low}, {Value: tc.high}}
		out, err := stmt.Run(t.Context(), e, args, true)
		require.NoError(t, err)
		require.Equal(t, tc.want, pageValues(t, out))
	}
}

func TestPageRebind(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE feed(n INTEGER)")
	mustRun(t, e, "INSERT INTO feed(n) VALUES(1),(2),(3),(4)")
	for _, tc := range []struct {
		clause        string
		first, second []any
	}{
		{"LIMIT ? OFFSET 1", []any{int64(2)}, []any{int64(2), int64(3)}},
		{"LIMIT 1 OFFSET ?", []any{int64(2)}, []any{int64(3)}},
		{"LIMIT ?,1", []any{int64(2)}, []any{int64(3)}},
		{"LIMIT 1,?", []any{int64(2)}, []any{int64(2), int64(3)}},
	} {
		t.Run(tc.clause, func(t *testing.T) {
			stmt := mustPrepare(t, "SELECT n FROM feed ORDER BY n "+tc.clause)
			for i, want := range [][]any{tc.first, tc.second, nil, tc.first} {
				arg := []int64{1, 2, -1, 1}[i]
				result, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: arg}}, true)
				if arg < 0 {
					require.Error(t, err)
					continue
				}
				require.NoError(t, err)
				require.Equal(t, want, pageValues(t, result))
			}
		})
	}
}

func TestEqualitySeek(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE hits(n INTEGER, tag TEXT)")
	mustRun(t, e, "INSERT INTO hits(n,tag) VALUES(1,'a'),(2,'b'),(2,'c'),(3,'b')")
	mustRun(t, e, "INSERT INTO hits(tag) VALUES('')")
	for _, tc := range []struct {
		field string
		value any
	}{
		{"n", int64(2)}, {"tag", "b"},
	} {
		t.Run(tc.field, func(t *testing.T) {
			stmt := mustPrepare(t, "EXPLAIN ANALYZE SELECT n,tag FROM hits WHERE "+tc.field+"=?")
			run := func(value any) []any {
				r, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: value}}, true)
				require.NoError(t, err)
				return r.Values
			}
			first := run(tc.value)
			assert.Equal(t, int64(5), first[1])
			cached := run(tc.value)
			assert.Contains(t, cached[0], "ORDERED INDEX ("+tc.field+")")
			assert.Equal(t, []any{int64(2), int64(2), int64(2)}, cached[1:4])
			assert.Equal(t, int64(0), run(nil)[2])
		})
	}
	stmt := mustPrepare(t, "SELECT tag FROM hits WHERE n=?")
	check := func(value any, want ...any) {
		t.Helper()
		r, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: value}}, true)
		require.NoError(t, err)
		require.ElementsMatch(t, want, pageValues(t, r))
	}
	check(int64(2), "b", "c")
	check(int64(1), "a")
	check(2.0, "b", "c")
	check(int64(5))
	mustRun(t, e, "UPDATE hits SET n=1 WHERE tag='c'")
	check(int64(1), "a", "c")
	check(int64(2), "b")
}

// Exercise the same execution across rebinds, independent of sync.Pool eviction.
func TestEqualityDemand(t *testing.T) {
	stmt := mustPrepare(t, "SELECT n FROM hits WHERE n=?")
	node, ok := stmt.Node.(*ast.SelectStatement)
	require.True(t, ok)
	state, ok := newExecution().(*execution)
	require.True(t, ok)
	for _, tc := range []struct {
		rows int
		seek bool
	}{
		{10000, false}, {1, false}, {0, true}, {10000, true}, {1, false},
	} {
		state.binding = binder{execution: state, schema: map[string]string{"n": plainInteger}, args: []driver.NamedValue{{Value: int64(2)}}}
		var s selection
		_, err := s.bind(t.Context(), &state.binding, node, &stmt, new([1]string))
		require.NoError(t, err)
		assert.Equal(t, tc.seek, s.order != nil)
		state.binding.streamFor(&s).limit -= tc.rows
		state.reset()
	}
}

func TestNonemptySeek(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE words(n INTEGER,tag TEXT)")
	mustRun(t, e, "INSERT INTO words(n,tag) VALUES (1,''),(2,'A'),(3,'a'),(4,'a'),(5,'z')")
	mustRun(t, e, "INSERT INTO words(n) VALUES(6)")
	stmt := mustPrepare(t, "SELECT tag FROM words WHERE tag<>? ORDER BY tag LIMIT 2")
	for i, tc := range []struct {
		arg  any
		want []any
	}{
		{"", []any{"A", "a"}}, {"", []any{"A", "a"}}, {"a", []any{"", "A"}}, {nil, []any{}}, {"", []any{"A", "a"}},
	} {
		r, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: tc.arg}}, true)
		require.NoError(t, err)
		if i == 1 {
			require.NotNil(t, r.Next)
		}
		require.Equal(t, tc.want, pageValues(t, r))
	}
}

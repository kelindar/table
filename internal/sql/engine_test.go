package sql

import (
	"context"
	"database/sql/driver"
	"math"
	"strings"
	"testing"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testEngine(t *testing.T) (*Engine, *mock.Server) {
	t.Helper()
	server := mock.New("example", "us-east-1")
	t.Cleanup(server.Close)
	key := aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3")
	store, err := table.New("s3://example/inventory", table.WithBucket(s3.NewBucket(key, "example")))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	return &Engine{Store: store}, server
}

func mustParse(t *testing.T, query string) Statement {
	t.Helper()
	stmt, err := Parse(query)
	require.NoError(t, err, "parsing %s", query)
	return stmt
}

func mustPrepare(t *testing.T, query string) Statement {
	t.Helper()
	stmt := mustParse(t, query)
	stmt.Prepare()
	return stmt
}

func TestCompoundCache(t *testing.T) {
	engine, server := testEngine(t)
	items, err := engine.Store.Open(t.Context(), "items", table.Schema{"name": "TEXT"})
	require.NoError(t, err)

	server.SetRequestLogging(true)
	start := server.RequestCount()
	stmt := mustParse(t, "SELECT name FROM items UNION SELECT name FROM items ORDER BY name")
	names := []any{"apple", "pear"}
	for i, name := range names {
		_, receipt := items.Insert(t.Context(), func(row *table.Row) error { return row.Set("name", name) })
		require.NoError(t, receipt.Wait())
		out, err := stmt.Run(t.Context(), engine, nil, true)
		require.NoError(t, err)
		assert.Equal(t, names[:i+1], out.Values)
	}

	// Both arms and subsequent executions share the schema, but read live rows.
	reads := 0
	for _, req := range server.GetRequestLog()[start:] {
		if req.Method == "GET" && strings.HasSuffix(req.Path, "/schema.bin") {
			reads++
		}
	}
	assert.Equal(t, 1, reads)
}

func TestExecutionMode(t *testing.T) {
	for _, q := range []string{"SELECT * FROM t", "SHOW TABLES", "DESC t", "INSERT INTO t(x) VALUES (1) RETURNING _id"} {
		s := mustParse(t, q)
		_, err := s.Run(t.Context(), &Engine{}, nil, false)
		assert.ErrorContains(t, err, "Query")
	}
	s := mustParse(t, "CREATE TABLE t(x TEXT)")
	_, err := s.Run(t.Context(), &Engine{}, nil, true)
	assert.ErrorContains(t, err, "Exec")
	_, err = s.Run(t.Context(), &Engine{}, []driver.NamedValue{{Value: 1}}, false)
	assert.ErrorContains(t, err, "too many")
	assert.Equal(t, `"a""b"`, quote(`a"b`))
}

func TestNestedQueries(t *testing.T) {
	const missingTable = "requires a table"
	const nestedWindow = "nested window"
	for query, message := range map[string]string{
		"SELECT (SELECT 1,2)":                                                   "single column",
		"SELECT 1 IN (SELECT 1,2)":                                              "single column",
		"SELECT ? UNION SELECT 2":                                               "expected 1 parameters",
		"WITH x(a,b) AS (SELECT 1) SELECT * FROM x":                             "column count mismatch",
		"WITH x AS (SELECT * FROM x) SELECT * FROM x":                           "recursive or forward",
		"WITH x AS (SELECT * FROM y), y AS (SELECT 1) SELECT * FROM x":          "recursive or forward",
		"WITH x AS (SELECT 1), x AS (SELECT 2) SELECT * FROM x":                 "duplicate CTE",
		"SELECT 1 UNION SELECT 2,3":                                             "different column counts",
		"VALUES (1),(2,3)":                                                      "different column counts",
		"SELECT * FROM (SELECT *)":                                              missingTable,
		"SELECT EXISTS (SELECT *)":                                              missingTable,
		"SELECT (SELECT *)":                                                     missingTable,
		"SELECT 1 IN (SELECT *)":                                                missingTable,
		"SELECT row_number() OVER absent":                                       "unknown window",
		"SELECT sum(row_number() OVER ()) OVER ()":                              nestedWindow,
		"SELECT rank() OVER (ORDER BY row_number() OVER ())":                    nestedWindow,
		"SELECT row_number() OVER w WINDOW w AS (ORDER BY row_number() OVER w)": nestedWindow,
	} {
		t.Run(query, func(t *testing.T) {
			stmt := mustParse(t, query)
			_, err := stmt.Run(t.Context(), &Engine{}, nil, true)
			assert.ErrorContains(t, err, message)
		})
	}
}

func TestQueryBudgets(t *testing.T) {
	const union = "SELECT 1 UNION SELECT 2"
	const pair = "WITH t(x) AS (VALUES(1),(2)) SELECT "
	const bufferLimit = "buffer exceeds"
	const groupLimit = "groups"
	for _, tc := range []struct {
		query   string
		options Options
		message string
	}{
		{"VALUES (1),(2)", Options{MaxBufferedRows: 1}, bufferLimit},
		{union, Options{MaxGroups: 1}, groupLimit},
		{pair + "count(DISTINCT x) FROM t", Options{MaxGroups: 1}, groupLimit},
		{pair + "mode(x) FROM t", Options{MaxGroups: 1}, groupLimit},
		{pair + "mode(x) OVER () FROM t", Options{MaxGroups: 1}, groupLimit},
		{pair + "mode(x) OVER (ORDER BY x ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) FROM t", Options{MaxGroups: 1}, groupLimit},
		{pair + "rank() OVER (ORDER BY replace('1111111111111111','1','abcdefghijklmnopqrstuvwxyz')) FROM t", Options{MaxBufferedBytes: 512}, bufferLimit},
		{pair + "group_concat(DISTINCT x ORDER BY x) FROM t", Options{MaxGroups: 1}, groupLimit},
		{union, Options{MaxBufferedRows: 1}, bufferLimit},
		{union, Options{MaxBufferedBytes: 16}, bufferLimit},
		{"SELECT 1 UNION ALL SELECT 2", Options{MaxResultRows: 1}, "result exceeds"},
		{"SELECT 'abc'", Options{MaxResultBytes: 2}, "result exceeds"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustParse(t, tc.query)
			_, err := stmt.Run(t.Context(), &Engine{Options: tc.options}, nil, true)
			var failure *Error
			require.ErrorAs(t, err, &failure)
			assert.Equal(t, "limit", failure.Code)
			assert.ErrorContains(t, err, tc.message)
		})
	}
}

// The meter must release the previous frame when the left edge moves.
func TestWindowBudget(t *testing.T) {
	stmt := mustParse(t, "WITH t(x) AS (VALUES(1),(2),(3),(4)) SELECT mode(x) OVER (ORDER BY x ROWS BETWEEN CURRENT ROW AND CURRENT ROW) AS v FROM t ORDER BY v")
	out, err := stmt.Run(t.Context(), &Engine{Options: Options{MaxGroups: 1, MaxBufferedBytes: 1400}}, nil, true)
	require.NoError(t, err)
	assert.Equal(t, []any{int64(1), int64(2), int64(3), int64(4)}, out.Values)
}

func TestDerivedCollation(t *testing.T) {
	const source = "WITH t(i,x) AS (SELECT 1,'a' COLLATE NOCASE UNION ALL SELECT 2,'A') "
	for query, want := range map[string][]any{
		"SELECT count(*) FROM t WHERE x='A'":                   {int64(2)},
		"SELECT count(*) FROM t WHERE x='A' COLLATE BINARY":    {int64(1)},
		"SELECT count(*) FROM t WHERE x IN ('A','b')":          {int64(2)},
		"SELECT count(*) FROM t WHERE x BETWEEN 'a' AND 'a'":   {int64(2)},
		"SELECT x='A',count(*) FROM t GROUP BY x HAVING x='A'": {true, int64(2)},
		"SELECT group_concat(i,NULL ORDER BY i) FROM t":        {"12"},
		"SELECT count(*) FROM t GROUP BY (x)":                  {int64(2)},
		"SELECT count(DISTINCT x) FROM t":                      {int64(1)},
		"SELECT i FROM t ORDER BY (x),i":                       {int64(1), int64(2)},
		"SELECT rank() OVER (ORDER BY x) FROM t ORDER BY i":    {int64(1), int64(1)},
	} {
		t.Run(query, func(t *testing.T) {
			out := mustRun(t, &Engine{}, source+query)
			assert.Equal(t, want, out.Values)
		})
	}
}

func TestQueryStages(t *testing.T) {
	for query, want := range map[string][]any{
		"WITH x(n) AS (VALUES (2),(1),(3)) SELECT n FROM x ORDER BY n LIMIT 1,2":                                                                  {int64(2), int64(3)},
		"WITH t(i,x) AS (SELECT 1,'a' COLLATE NOCASE UNION ALL SELECT 2,'B') SELECT arg_min(i,x),arg_max(i,x),arg_min(i,x COLLATE BINARY) FROM t": {int64(1), int64(2), int64(2)},
		"SELECT (SELECT 3), (SELECT 1 WHERE FALSE), EXISTS (SELECT 2)":                                                                            {int64(3), nil, true},
		"SELECT 7 IN (SELECT 7 UNION SELECT 8), 1 IN (2), 3 IN (2,3)":                                                                             {true, false, true},
		"SELECT 1 UNION SELECT 2 INTERSECT SELECT 2":                                                                                              {int64(2)},
		"WITH t(n) AS (VALUES ('2'),('1')) SELECT try_cast(n AS INTEGER),row_number() OVER (ORDER BY n) AS rn FROM t QUALIFY rn=1":                {int64(1), int64(1)},
		"SELECT group_concat(n ORDER BY n) FROM (SELECT 2 AS n UNION ALL SELECT 1 ORDER BY n DESC LIMIT 1)":                                       {"2"},
		"SELECT try_cast('3' AS INTEGER) AS qualify":                                                                                              {int64(3)},
		"SELECT 1 EXCEPT SELECT 1": nil,
		"WITH t(n) AS (VALUES (1),(2)) SELECT sum(n) AS n,row_number() OVER () AS rn FROM t QUALIFY n=3 ORDER BY n":   {int64(3), int64(1)},
		"WITH t(n) AS (VALUES (1),(2)) SELECT sum(n) AS total,row_number() OVER () AS n FROM t QUALIFY n=1":           {int64(3), int64(1)},
		"WITH t(n) AS (VALUES (2),(1)) SELECT row_number() OVER (ORDER BY n) AS n FROM t QUALIFY n=1 ORDER BY n":      {int64(1)},
		"WITH t(n) AS (VALUES (2),(1)) SELECT sum(n) AS n,row_number() OVER () AS rn FROM t ORDER BY n":               {int64(3), int64(1)},
		"WITH t(n) AS (VALUES (2),(1)) SELECT 0 AS n,row_number() OVER (ORDER BY n) FROM t":                           {int64(0), int64(2), int64(0), int64(1)},
		"SELECT 1+1 AS length, row_number() OVER () AS rn QUALIFY length('ab')=length":                                {int64(2), int64(1)},
		"SELECT 1+1 AS integer, row_number() OVER () AS rn QUALIFY CAST('2' AS integer)=integer":                      {int64(2), int64(1)},
		"SELECT 1+1 AS nocase, row_number() OVER () AS rn QUALIFY 'ab' COLLATE nocase='AB'":                           {int64(2), int64(1)},
		"WITH x(g,n) AS (VALUES (1,1),(1,1),(1,2),(2,2)) SELECT rank() OVER(PARTITION BY g ORDER BY n) FROM x":        {int64(1), int64(1), int64(3), int64(1)},
		"WITH x AS (VALUES (1),(2)) SELECT *, row_number() OVER (ORDER BY column1) AS rn FROM x QUALIFY rn=2":         {int64(2), int64(2)},
		"WITH x AS (VALUES (1),(2)) SELECT sum(column1) OVER w AS a FROM x WINDOW w AS (ORDER BY column1) ORDER BY a": {int64(1), int64(3)},
		"SELECT name FROM information_schema.functions WHERE name='lower' UNION ALL SELECT 'end'":                     {"lower", "end"},
		"WITH t(n) AS (VALUES (2),(4)) SELECT sum(n), row_number() OVER () FROM t UNION ALL SELECT 7,8":               {int64(6), int64(1), int64(7), int64(8)},
	} {
		t.Run(query, func(t *testing.T) {
			stmt := mustParse(t, query)
			out, err := stmt.Run(t.Context(), &Engine{}, nil, true)
			require.NoError(t, err)
			assert.Equal(t, want, out.Values)
		})
	}
}

func mustRun(t *testing.T, engine *Engine, query string) Result {
	t.Helper()
	result, err := runSQL(t, engine, query)
	require.NoError(t, err, "executing %s", query)
	return result
}

func runSQL(t *testing.T, engine *Engine, query string) (Result, error) {
	t.Helper()
	s := mustPrepare(t, query)
	return s.Run(t.Context(), engine, nil, s.Query)
}

func TestSourceErrors(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE dst (n INTEGER, data JSON)")
	for _, query := range []string{
		"SELECT 1+1 AS x, row_number() OVER () AS rn QUALIFY x.y=2",
		"SELECT row_number() OVER () AS rn ORDER BY rn COLLATE unknown",
		"SELECT row_number() OVER w FROM dst WINDOW w AS (ORDER BY n), W AS ()",
		"SELECT *,row_number() OVER () FROM dst GROUP BY n",
		"SELECT n FROM dst WINDOW w AS (ORDER BY n)",
		"INSERT INTO dst(n) SELECT n FROM absent",
		"INSERT INTO dst(n) SELECT bad FROM dst",
		"INSERT INTO dst(n) SELECT 1,2",
		"INSERT INTO dst(n,n) SELECT 1,2",
		"INSERT INTO dst(n) SELECT NULL",
		"INSERT INTO dst(n) SELECT 'oops'",
		"INSERT INTO dst(n) VALUES(1,2)",
		"INSERT INTO dst(n) VALUES(1) RETURNING bad",
		"UPDATE dst SET n=1 WHERE bad=2",
		"DELETE FROM dst WHERE TRUE RETURNING bad",
		"SELECT * FROM dst WHERE _id=1",
		"SELECT * FROM dst WHERE _id=?",
		"SELECT * FROM dst WHERE _id='a' AND _id=?",
		"SELECT * FROM dst WHERE _id='a' AND missing=3",
		"SELECT * FROM dst WHERE data='invalid'",
		"SELECT * FROM dst ORDER BY n COLLATE NOCASE",
		"SELECT * FROM dst ORDER BY missing",
		"SELECT * FROM dst LIMIT 1 OFFSET -1",
		"SELECT * FROM dst UNION SELECT * FROM absent",
		"SELECT * FROM dst UNION SELECT * FROM information_schema.bad",
		"SELECT 1 UNION SELECT wrong.n FROM dst",
	} {
		t.Run(query, func(t *testing.T) {
			_, err := runSQL(t, e, query)
			assert.Error(t, err)
		})
	}
	out := mustRun(t, e, "SELECT count(*) FROM dst")
	assert.Equal(t, []any{int64(0)}, out.Values)
	mustRun(t, e, `INSERT INTO dst(data) SELECT '{"n":1}'`)
	out = mustRun(t, e, `SELECT count(*) FROM dst WHERE data='{"n":1}'`)
	assert.Equal(t, []any{int64(1)}, out.Values)
}

func TestOrderedRows(t *testing.T) {
	e, _ := testEngine(t)
	for _, q := range []string{"CREATE TABLE tags (label TEXT, n INTEGER)", "INSERT INTO tags(label,n) VALUES ('Blue',1),('red',2),('amber',3),('pink',4)"} {
		mustRun(t, e, q)
	}
	for q, want := range map[string][]any{
		"SELECT label FROM tags ORDER BY label LIMIT 1":                  {"Blue"},
		"SELECT label FROM tags ORDER BY label DESC LIMIT 1":             {"red"},
		"SELECT label FROM tags ORDER BY label COLLATE NOCASE LIMIT 2":   {"amber", "Blue"},
		"SELECT label FROM tags ORDER BY label DESC LIMIT 1,2":           {"pink", "amber"},
		"SELECT * FROM (SELECT n FROM tags ORDER BY n) LIMIT 1 OFFSET 2": {int64(3)},
		"SELECT count(*) FROM tags WHERE _id IN ('a','b') AND _id='b'":   {int64(0)},
		"SELECT count(*) FROM tags WHERE _id IN ('a','b') AND _id='c'":   {int64(0)},
	} {
		t.Run(q, func(t *testing.T) {
			out := mustRun(t, e, q)
			assert.Equal(t, want, pageValues(t, out))
		})
	}
	e.Options.MaxBufferedBytes = 1
	for _, q := range []string{"SELECT label FROM tags ORDER BY n,label", "SELECT * FROM (SELECT n FROM tags)", "SELECT label FROM tags ORDER BY label"} {
		_, err := runSQL(t, e, q)
		assert.ErrorContains(t, err, "buffer exceeds")
	}
}

func TestReservedID(t *testing.T) {
	engine, _ := testEngine(t)
	_, err := engine.Store.Open(t.Context(), "legacy", table.Schema{"_id": "INTEGER"})
	require.NoError(t, err)
	for _, q := range []string{
		"SELECT _id FROM legacy",
		"SELECT _id FROM legacy UNION SELECT _id FROM legacy",
		"WITH c AS (SELECT _id FROM legacy) SELECT * FROM c",
		"DESCRIBE legacy",
	} {
		_, err = runSQL(t, engine, q)
		assert.ErrorContains(t, err, "reserved column _id", q)
	}
}

func TestStreamLease(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE input (n INTEGER)")
	mustRun(t, e, "INSERT INTO input(n) VALUES(2),(2)")
	stmt := mustPrepare(t, "SELECT n+? FROM input")
	open := func(v int64) Result {
		t.Helper()
		result, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: v}}, true)
		require.NoError(t, err)
		require.NotNil(t, result.Release)
		return result
	}
	a := open(3)
	defer a.Release()
	b := open(7)
	row := make([]driver.Value, 1)
	require.NoError(t, b.Next(row))
	assert.Equal(t, int64(9), row[0])
	b.Release()
	c := open(8)
	defer c.Release()
	for range 2 {
		require.NoError(t, a.Next(row))
		assert.Equal(t, int64(5), row[0])
		require.NoError(t, c.Next(row))
		assert.Equal(t, int64(10), row[0])
	}
}

func TestNumericGroups(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE mixed (doc JSON)")
	mustRun(t, e, `INSERT INTO mixed(doc) VALUES ('1'),('1.0'),('9007199254740992.0'),('9007199254740993')`)
	for q, want := range map[string][]any{
		"SELECT count(*) FROM mixed GROUP BY json_extract(doc,'$') ORDER BY 1":        {int64(1), int64(1), int64(2)},
		"SELECT count(*) FROM mixed GROUP BY json_extract(doc,'$'), 'key' ORDER BY 1": {int64(1), int64(1), int64(2)},
		"SELECT count(DISTINCT json_extract(doc,'$')) FROM mixed":                     {int64(3)},
	} {
		result, err := runSQL(t, e, q)
		require.NoError(t, err, q)
		assert.Equal(t, want, result.Values, q)
	}
}

func TestFilterFailure(t *testing.T) {
	e, _ := testEngine(t)
	mustRun(t, e, "CREATE TABLE input (n INTEGER)")
	mustRun(t, e, "INSERT INTO input(n) VALUES(2),(2)")

	// A failed filter must stop before OFFSET and must not poison the
	// next execution of the same prepared statement.
	for _, suffix := range []string{"", " ORDER BY n"} {
		stmt := mustPrepare(t, "SELECT n FROM input WHERE n+? > 0"+suffix+" LIMIT 1 OFFSET 1")
		run := func(add int64) (Result, error) {
			return stmt.Run(t.Context(), e, []driver.NamedValue{{Value: add}}, true)
		}
		for range 3 {
			result, err := run(math.MaxInt64)
			dest := make([]driver.Value, 1)
			if suffix == "" {
				require.NoError(t, err)
				err = result.Next(dest)
				result.Release()
			}
			require.ErrorContains(t, err, "overflow")
			result, err = run(1)
			require.NoError(t, err)
			if suffix == "" {
				require.NoError(t, result.Next(dest))
				assert.Equal(t, int64(2), dest[0])
				result.Release()
			} else {
				assert.Equal(t, []any{int64(2)}, result.Values)
			}
		}
	}
}

// Invalid arguments must fail before opening a table, even for a write
// that matches no rows or a statement with RETURNING.
func TestBindingCount(t *testing.T) {
	for _, tc := range []struct {
		query string
		n     int
	}{
		{"SELECT n FROM t WHERE n > ? LIMIT ?", 1},
		{"UPDATE t SET n = ? WHERE FALSE RETURNING n + ?", 1},
		{"INSERT INTO t (n) VALUES (?)", 2},
		{"DELETE FROM t WHERE TRUE", 1},
		{"SELECT ? UNION SELECT ?", 3},
	} {
		t.Run(tc.query, func(t *testing.T) {
			s := mustParse(t, tc.query)
			_, err := s.Run(t.Context(), &Engine{}, make([]driver.NamedValue, tc.n), s.Query)
			var failure *Error
			require.ErrorAs(t, err, &failure)
			assert.Equal(t, "parameter", failure.Code)
		})
	}
}

// A single-table pool can also borrow a live table. Other names must
// stay inaccessible even when they exist in the same store.
func TestBoundCatalog(t *testing.T) {
	live, _ := testEngine(t)
	mustRun(t, live, "CREATE TABLE docs(n INTEGER, vec VECTOR16(2))")
	mustRun(t, live, "CREATE TABLE hidden(n INTEGER)")
	docs, err := live.Store.Open(t.Context(), "docs", nil)
	require.NoError(t, err)
	e := &Engine{Bound: docs, Options: Options{ReadOnly: true}}
	mustRun(t, live, "INSERT INTO docs(n) VALUES(1),(2)")
	status := mustRun(t, e, "SHOW TABLE STATUS")
	require.Len(t, status.Values, 5)
	assert.Equal(t, []any{"docs", int64(2)}, status.Values[:2])
	columns := mustRun(t, e, "SELECT column_name FROM information_schema.columns ORDER BY column_name")
	assert.Equal(t, []any{"_id", "n", "vec"}, columns.Values)
	_, err = runSQL(t, e, "SELECT n FROM docs UNION ALL SELECT n FROM hidden")
	require.ErrorIs(t, err, table.ErrNotFound)
	_, err = runSQL(t, e, "SELECT cosine_distance(vec,'search') FROM docs")
	require.ErrorIs(t, err, table.ErrInvalidValue)
	_, err = runSQL(t, e, "UPDATE docs SET n=0 WHERE TRUE")
	require.ErrorIs(t, err, table.ErrReadOnly)
	assert.Equal(t, []any{int64(3)}, mustRun(t, live, "SELECT sum(n) FROM docs").Values)
}

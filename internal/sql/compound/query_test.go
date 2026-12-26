package compound_test

import (
	"context"
	"database/sql/driver"
	"strconv"
	"testing"

	"github.com/kelindar/table/internal/sql"
	"github.com/kelindar/table/internal/sql/compound"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustPrepare(t *testing.T, query string) sql.Statement {
	t.Helper()
	stmt, err := sql.Parse(query)
	require.NoError(t, err, "parsing %s", query)
	stmt.Prepare()
	return stmt
}

func TestPredicateBindings(t *testing.T) {
	stmt := mustPrepare(t, "DELETE FROM jobs WHERE n=(SELECT ?)")
	q := compound.Query{Select: func(_ context.Context, _ *ast.SelectStatement, _ *compound.Result, args []driver.NamedValue) (compound.Result, error) {
		return compound.Result{Columns: []string{"n"}, Values: []any{args[0].Value}}, nil
	}}
	for _, v := range []int64{3, 9} {
		args := []driver.NamedValue{{Value: v}, {Value: "unrelated"}}
		where, params, err := q.Predicate(t.Context(), stmt.Predicate, args[:1])
		require.NoError(t, err)
		require.Len(t, params, 2)
		require.Equal(t, v, params[1].Value)
		require.Equal(t, "unrelated", args[1].Value)
		require.NotSame(t, stmt.Predicate, where)
	}
}

func TestStageBindings(t *testing.T) {
	stmt := mustPrepare(t, "WITH src AS (SELECT ? AS n) SELECT ?, (SELECT ?), n, ? IN (SELECT ? UNION ALL SELECT ?), ? FROM src")
	engine := &sql.Engine{}
	// Share one immutable plan while the inner SELECTs append different
	// temporary parameters to each execution's argument list.
	for base := range int64(8) {
		t.Run(strconv.Itoa(int(base)), func(t *testing.T) {
			t.Parallel()
			args := make([]driver.NamedValue, 8)
			for i, n := range []int64{1, 2, 3, 4, 5, 4, 7, 8} {
				args[i].Value = n + base
			}
			out, err := stmt.Run(t.Context(), engine, args[:7], true)
			require.NoError(t, err)
			assert.Equal(t, []any{base + 2, base + 3, base + 1, true, base + 7}, out.Values)
			assert.Equal(t, base+8, args[7].Value)
		})
	}
}

// A later tuple must not retain a column expression from an earlier stage.
func TestValues(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  []any
		err   string
	}{
		{"VALUES (:n,?), ((SELECT ?),@n), (NULL, upper('x'))", []any{int64(3), int64(1), int64(2), int64(3), nil, "X"}, ""},
		{"WITH x(a,b) AS (VALUES (:n,?), (?,:n)) SELECT a,b FROM x ORDER BY a", []any{int64(2), int64(3), int64(3), int64(1)}, ""},
		{"VALUES (:n,?), (?)", nil, "different column counts"},
		{"VALUES (:n,?), (?,absent)", nil, "unknown column"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustPrepare(t, tc.query)
			args := []driver.NamedValue{{Value: int64(1)}, {Name: "n", Value: int64(3)}, {Value: int64(2)}}
			out, err := stmt.Run(t.Context(), &sql.Engine{}, args, true)
			if tc.err != "" {
				require.ErrorContains(t, err, tc.err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.want, out.Values)
		})
	}
}

// Expanding a star reads each source position, even when names repeat.
func TestDerivedColumns(t *testing.T) {
	for _, query := range []string{
		"SELECT * FROM (SELECT 1 AS x, 'two' AS x)",
		"WITH t AS (SELECT 1 AS x, 'two' AS x) SELECT * FROM t",
		"WITH t AS (VALUES (1,'two')) SELECT * FROM (SELECT column1 AS x, column2 AS x FROM t)",
		"SELECT DISTINCT * FROM (SELECT 1 AS x, 'two' AS x)",
	} {
		t.Run(query, func(t *testing.T) {
			stmt := mustPrepare(t, query)
			out, err := stmt.Run(t.Context(), &sql.Engine{}, nil, true)
			require.NoError(t, err)
			assert.Equal(t, []any{int64(1), "two"}, out.Values)
			assert.Equal(t, []string{"integer", "text"}, out.Kinds)
		})
	}
}

func TestBinaryCollation(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  []any
	}{
		{"SELECT count(*) FROM (SELECT x FROM t UNION ALL SELECT 'a') WHERE x COLLATE NOCASE IN (SELECT x FROM t)", []any{int64(5)}},
		{"SELECT count(DISTINCT x COLLATE NOCASE), min(x COLLATE NOCASE) FROM t", []any{int64(4), []byte("A")}},
		{"SELECT count(*) FROM t GROUP BY x COLLATE NOCASE ORDER BY 1", []any{int64(1), int64(1), int64(1), int64(2)}},
		{"SELECT count(*) FROM (SELECT DISTINCT x COLLATE NOCASE FROM t)", []any{int64(4)}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustPrepare(t, "WITH t(x) AS (VALUES (X'61'), (X'41'), (X'ff'), (X'fe'), (X'41')) "+tc.query)
			out, err := stmt.Run(t.Context(), &sql.Engine{}, nil, true)
			require.NoError(t, err)
			assert.Equal(t, tc.want, out.Values)
		})
	}
}

func TestDistinctRows(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  int64
	}{
		{"SELECT 'A' COLLATE NOCASE UNION SELECT 'a'", 1},
		{"SELECT 'a' INTERSECT SELECT 'A' INTERSECT SELECT 'A' COLLATE NOCASE", 1},
		{"SELECT 'a' EXCEPT SELECT 'A' UNION SELECT 'x' COLLATE NOCASE", 1},
		{"SELECT 'a' EXCEPT SELECT 'A' UNION ALL SELECT 'x' COLLATE NOCASE", 2},
		{"SELECT 'A' UNION SELECT 'a' COLLATE NOCASE", 1},
		{"SELECT 'A' COLLATE BINARY UNION SELECT 'a' COLLATE NOCASE", 2},
		{"SELECT 'A' COLLATE NOCASE INTERSECT SELECT 'a' COLLATE BINARY", 1},
		{"SELECT 'A' COLLATE NOCASE EXCEPT SELECT 'a'", 0},
		{"SELECT 'A' COLLATE NOCASE UNION ALL SELECT 'b' UNION SELECT 'a'", 2},
		{"SELECT 'A', 'A' COLLATE NOCASE UNION SELECT 'A', 'a'", 1},
		{"SELECT 'A', 'A' COLLATE NOCASE UNION SELECT 'a', 'a'", 2},
		{"SELECT X'41' COLLATE NOCASE UNION SELECT X'61'", 2},
		{"SELECT DISTINCT (x COLLATE NOCASE) FROM t", 2},
		{"SELECT DISTINCT x COLLATE NOCASE FROM t GROUP BY x", 2},
		{"SELECT DISTINCT x COLLATE BINARY FROM t GROUP BY x", 3},
		{"SELECT DISTINCT min(x) COLLATE NOCASE FROM t GROUP BY x ORDER BY 1", 2},
		{"SELECT DISTINCT x COLLATE NOCASE, count(*) FROM t GROUP BY x", 3},
		{"SELECT DISTINCT x COLLATE NOCASE FROM t GROUP BY x ORDER BY 1 LIMIT 1 OFFSET 2", 0},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustPrepare(t, "WITH t(x) AS (VALUES ('A'), ('a'), ('A'), ('b')) SELECT count(*) FROM ("+tc.query+")")
			engine := &sql.Engine{}
			for range 2 {
				out, err := stmt.Run(t.Context(), engine, nil, true)
				require.NoError(t, err)
				assert.Equal(t, []any{tc.want}, out.Values)
			}
		})
	}
}

// A mixed compound column can widen to scalar without changing future counts.
func TestCountKind(t *testing.T) {
	for _, tc := range []struct {
		query, want string
	}{
		{"SELECT count(*) UNION ALL SELECT 'text'", "scalar"},
		{"SELECT count(*)", "integer"},
	} {
		stmt := mustPrepare(t, tc.query)
		out, err := stmt.Run(t.Context(), &sql.Engine{}, nil, true)
		require.NoError(t, err)
		assert.Equal(t, []string{tc.want}, out.Kinds)
	}
}

func TestResultOrder(t *testing.T) {
	for _, tc := range []struct{ query, first string }{
		{"SELECT x COLLATE NOCASE AS y FROM t ORDER BY 1", "a"},
		{"SELECT x COLLATE NOCASE AS y FROM t ORDER BY y", "a"},
		{"SELECT x COLLATE NOCASE AS y FROM t ORDER BY y COLLATE BINARY", "Z"},
		{"SELECT DISTINCT x COLLATE NOCASE AS y FROM t ORDER BY y", "a"},
		{"SELECT x COLLATE NOCASE AS y FROM t GROUP BY x ORDER BY 1", "a"},
		{"SELECT min(x) COLLATE NOCASE AS y FROM t GROUP BY x ORDER BY y", "a"},
		{"SELECT 'Z' COLLATE NOCASE AS y UNION ALL SELECT 'a' ORDER BY y", "a"},
		{"SELECT y FROM (SELECT x COLLATE NOCASE AS y FROM t) ORDER BY 1", "a"},
		{"SELECT * FROM (SELECT x COLLATE NOCASE AS y FROM t) ORDER BY y", "a"},
	} {
		t.Run(tc.query, func(t *testing.T) {
			stmt := mustPrepare(t, "WITH t(x) AS (VALUES ('Z'),('a')) "+tc.query)
			out, err := stmt.Run(t.Context(), &sql.Engine{}, nil, true)
			require.NoError(t, err)
			require.Len(t, out.Values, 2)
			assert.Equal(t, tc.first, out.Values[0])
		})
	}
}

func TestNestedScopes(t *testing.T) {
	for q, want := range map[string][]any{
		"WITH a(n) AS (SELECT 1), c AS (WITH b AS (SELECT n FROM a) SELECT n FROM b) SELECT (SELECT n FROM c),n FROM a": {int64(1), int64(1)},
		"WITH a(n) AS (SELECT 1), c AS (WITH a(n) AS (SELECT 2) SELECT n FROM a) SELECT (SELECT n FROM c),n FROM a":     {int64(2), int64(1)},
		"SELECT (SELECT 1 WHERE FALSE), EXISTS(SELECT 1 WHERE FALSE), NOT EXISTS(SELECT 1)":                             {nil, false, false},
		"SELECT 1 IN (1,2), EXISTS(SELECT 2)": {true, true},
	} {
		stmt := mustPrepare(t, q)
		for range 2 {
			out, err := stmt.Run(t.Context(), &sql.Engine{}, nil, true)
			require.NoError(t, err, q)
			assert.Equal(t, want, out.Values, q)
		}
	}
}

func TestNestedFailures(t *testing.T) {
	const missing = "requires a table"
	for q, msg := range map[string]string{
		"WITH RECURSIVE a AS (SELECT 1) SELECT * FROM a":               "recursive",
		"WITH a AS (SELECT 1), A AS (SELECT 2) SELECT * FROM a":        "duplicate CTE",
		"WITH a AS (SELECT * FROM b), b AS (SELECT 1) SELECT * FROM a": "forward",
		"WITH a(n,m) AS (SELECT 1) SELECT * FROM a":                    "column count",
		"SELECT (SELECT 1,2)":                                          "single column",
		"SELECT 1 IN (SELECT 1,2)":                                     "single column",
		"SELECT EXISTS(SELECT *)":                                      missing,
		"SELECT 1 IN (SELECT *)":                                       missing,
		"SELECT (SELECT *)":                                            missing,
		"SELECT * FROM (SELECT *)":                                     missing,
		"SELECT 1 UNION ALL SELECT *":                                  missing,
	} {
		stmt := mustPrepare(t, q)
		_, err := stmt.Run(t.Context(), &sql.Engine{}, nil, true)
		assert.ErrorContains(t, err, msg, q)
	}
}

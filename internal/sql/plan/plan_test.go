package plan

import (
	"slices"
	"testing"

	ast "github.com/rqlite/sql"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustParse(t *testing.T, query string) Statement {
	t.Helper()
	stmt, err := Parse(query)
	require.NoError(t, err, "parsing %s", query)
	return stmt
}

func TestGroupPlan(t *testing.T) {
	for q, want := range map[string]bool{
		"SELECT COUNT(*) FROM items":                   false,
		"SELECT DISTINCT price FROM items":             false,
		"SELECT SUM(price) FROM items":                 true,
		"SELECT coalesce(MAX(price),0) FROM items":     true,
		"SELECT price FROM items GROUP BY price":       true,
		"SELECT COUNT(*) FROM items HAVING COUNT(*)>0": true,
	} {
		s := mustParse(t, q)
		assert.Equal(t, want, s.Grouped, q)
	}
}

func TestDescription(t *testing.T) {
	for query, want := range map[string]string{
		"SELECT 1":                                       "CONSTANT ROW",
		"SELECT n FROM t GROUP BY n ORDER BY n":          "SCAN t -> HASH GROUP BY -> SORT",
		"DELETE FROM t WHERE TRUE":                       "SCAN t -> FILTER -> DELETE",
		"SELECT count(*) FROM t":                         "VISIBLE COUNT t -> AGGREGATE",
		"SELECT * FROM information_schema.tables":        "CATALOG tables",
		"SELECT DISTINCT n FROM t ORDER BY n LIMIT 1":    "SCAN t -> DISTINCT -> TOP N -> LIMIT",
		"SELECT sum(n) FROM t HAVING sum(n)>1":           "SCAN t -> AGGREGATE -> HAVING",
		"SELECT * FROM t WHERE _id=? AND _id IN (?,?)":   "SEARCH t USING _id (1 keys) -> INTERSECT _id",
		"SELECT * FROM t WHERE _id IN (n)":               "SCAN t -> FILTER -> STREAM",
		"SELECT * FROM t WHERE (n>0 AND _id=?) AND n<5":  "SEARCH t USING _id (1 keys) -> FILTER",
		"UPDATE t SET n=1 WHERE TRUE ORDER BY n LIMIT 3": "SCAN t -> FILTER -> TOP N -> LIMIT -> UPDATE",
		"INSERT INTO t(n) SELECT a.n FROM a":             "SCAN a -> STREAM -> INSERT t",
		"WITH x AS (SELECT 1) SELECT * FROM x":           "CTE -> SCAN x -> MATERIALIZE",
		"SELECT * FROM (SELECT 1) UNION SELECT 2":        "DERIVED -> COMPOUND -> MATERIALIZE",
		"VALUES (1),(2)":                                 "VALUES -> MATERIALIZE",
	} {
		t.Run(query, func(t *testing.T) {
			s := mustParse(t, query)
			assert.Equal(t, want, s.Description())
		})
	}
}

func TestNullable(t *testing.T) {
	s := mustParse(t, "SELECT *, 1, NULL, count(*), n+1, * FROM t")
	const width = 8
	for i, want := range []struct{ nullable, known bool }{
		{false, true}, {true, true}, {false, true}, {true, true},
		{false, true}, {false, false}, {false, true}, {true, true}, {false, false},
	} {
		nullable, known := s.Nullable(i, width)
		assert.Equal(t, want.nullable, nullable, "column %d", i)
		assert.Equal(t, want.known, known, "column %d", i)
	}
}

func TestIDUnion(t *testing.T) {
	for _, tc := range []struct {
		where string
		keys  []string
	}{
		{"_id = 'a' OR ('b' = _id OR _id IN ('c','d'))", []string{"'a'", "'b'", "'c'", "'d'"}},
		{"_id IN ('a','b') OR _id = 'c' OR _id IN ('d','e')", []string{"'a'", "'b'", "'c'", "'d'", "'e'"}},
		{"_id = 'a' OR (_id = 'b' AND n>1)", nil},
		{"(n>1 AND _id = 'b') OR _id = 'c'", nil},
		{"(_id = 'b' AND _id IN ('b','c')) OR _id='d'", nil},
		{"_id = 'a' OR _id IN ('b',n)", nil},
	} {
		t.Run(tc.where, func(t *testing.T) {
			s := mustParse(t, "SELECT n FROM t WHERE "+tc.where)
			var keys []string
			for _, x := range s.Access.IDs {
				keys = append(keys, x.String())
			}
			assert.Equal(t, tc.keys, keys)
			assert.Equal(t, tc.keys == nil, s.Access.Before != nil)
		})
	}
	// Even unused capacity in an IN list belongs to the original AST.
	id := &ast.Ident{Name: "_id"}
	values := []ast.Expr{&ast.StringLit{Value: "a"}, &ast.StringLit{Value: "keep"}}
	left := &ast.BinaryExpr{Op: ast.IN, X: id, Y: &ast.ExprList{Exprs: values[:1]}}
	right := &ast.BinaryExpr{Op: ast.EQ, X: id, Y: &ast.StringLit{Value: "b"}}
	p := planAccess(&ast.BinaryExpr{Op: ast.OR, X: left, Y: right})
	require.Len(t, p.IDs, 2)
	assert.Equal(t, "'keep'", values[1].String())
}

func TestStagedOffsets(t *testing.T) {
	for _, tc := range []struct {
		query string
		count int
	}{
		{"WITH t AS (SELECT 1 AS n) SELECT n FROM t", 0},
		{"SELECT 'π', ?, (SELECT ?), ?", 3},
		{"WITH t AS (SELECT :x AS n) SELECT ?, n, @x FROM t LIMIT ?", 4},
		{"VALUES (?), (?), (?), ('?')", 3},
	} {
		t.Run(tc.query, func(t *testing.T) {
			s := mustParse(t, tc.query)
			require.True(t, s.Complex)
			require.Equal(t, tc.count, max(s.inputs, len(s.names)))
			columns := make([]int, tc.count)
			_, err := ast.Walk(ast.VisitFunc(func(n ast.Node) (ast.Node, error) {
				if b, ok := n.(*ast.BindExpr); ok {
					i := -b.NamePos.Offset - 1
					require.GreaterOrEqual(t, i, 0)
					require.Less(t, i, len(columns))
					columns[i] = b.NamePos.Column
				}
				return n, nil
			}), s.Node)
			require.NoError(t, err)
			for _, column := range columns {
				assert.Positive(t, column)
			}
			assert.True(t, slices.IsSorted(columns))
		})
	}
	_, err := Parse("SELECT ?1 UNION SELECT 2")
	require.Error(t, err)
}

func TestNullability(t *testing.T) {
	for _, q := range []string{"EXPLAIN SELECT 1", "UPDATE t SET n=1 WHERE TRUE", "SELECT _id,n FROM t UNION SELECT _id,n FROM t"} {
		s := mustParse(t, q)
		_, known := s.Nullable(0, 2)
		assert.False(t, known)
	}
	s := mustParse(t, "SELECT t._id,t.n,t.* FROM t")
	for i, want := range []bool{false, true, false, true} {
		nullable, known := s.Nullable(i, 4)
		assert.True(t, known)
		assert.Equal(t, want, nullable)
	}
}

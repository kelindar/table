package plan

import (
	"testing"

	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDepth(t *testing.T) {
	for _, q := range []string{"SELECT abs(abs(n)) FROM t", "UPDATE t SET n=1 WHERE TRUE ORDER BY abs(abs(n)) LIMIT 2"} {
		s := mustParse(t, q)
		assert.NoError(t, s.CheckDepth(0))
		assert.NoError(t, s.CheckDepth(3))
		assert.ErrorContains(t, s.CheckDepth(2), "depth exceeded", q)
	}
}

func TestQualifyClause(t *testing.T) {
	const stmt = "SELECT '雪',row_number() OVER (ORDER BY n) AS rn FROM t QUALIFY rn <= ?"
	for _, suffix := range []string{"", " ORDER BY rn DESC", " LIMIT 2", ";"} {
		s := mustParse(t, stmt+suffix)
		require.True(t, s.Complex)
		assert.Equal(t, 1, s.NumInput())
		n, ok := s.Node.(*ast.SelectStatement)
		require.True(t, ok)
		require.NotEmpty(t, n.OrderingTerms)
		assert.Contains(t, n.OrderingTerms[0].String(), "__qualify")
		if suffix == " ORDER BY rn DESC" {
			require.Len(t, n.OrderingTerms, 2)
			assert.Equal(t, `"rn" DESC`, n.OrderingTerms[1].String())
		}
	}
	for _, q := range []string{stmt + " ORDER rn", "SELECT (qualify) FROM t"} {
		assert.Equal(t, q, qualifyClause(q))
	}
}

func TestDerivedFilter(t *testing.T) {
	s := mustParse(t, "SELECT n FROM t WHERE _id=?")
	n, ok := s.Node.(*ast.SelectStatement)
	require.True(t, ok)
	derived, err := Select(n, true)
	require.NoError(t, err)
	assert.Nil(t, derived.Access.IDs)
	assert.Same(t, n.WhereExpr, derived.Access.Before)
	_, err = Select(&ast.SelectStatement{}, false)
	assert.ErrorContains(t, err, "unsupported SELECT")
}

func TestPredicateSlots(t *testing.T) {
	for _, q := range []string{
		"DELETE FROM jobs WHERE n=(SELECT max(j.n) FROM jobs AS j WHERE n<?)",
		"UPDATE jobs SET n=? WHERE n IN (SELECT n FROM jobs WHERE n>?) ORDER BY n LIMIT ?",
		"UPDATE jobs SET n=? WHERE EXISTS (SELECT 1 FROM jobs WHERE n=?) LIMIT ? RETURNING n+?",
	} {
		t.Run(q, func(t *testing.T) {
			s := mustParse(t, q)
			require.NotNil(t, s.Predicate)
			slots := make(map[int]bool)
			visit := ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
				if b, ok := node.(*ast.BindExpr); ok {
					slots[-b.NamePos.Offset] = true
				}
				return node, nil
			})
			_, err := ast.Walk(visit, s.Node)
			require.NoError(t, err)
			if s.Window != nil {
				limit, ok := s.Window.LimitExpr.(*ast.BindExpr)
				require.True(t, ok)
				require.Equal(t, -3, limit.NamePos.Offset)
				slots[3] = true
			}
			for i := range s.NumInput() {
				require.True(t, slots[i+1])
			}
		})
	}
}

func TestParameterSlots(t *testing.T) {
	// Reject an inconsistent placeholder count before executing a write.
	write := mustParse(t, "DELETE FROM jobs WHERE n=(SELECT ?)")
	write.inputs++
	require.ErrorContains(t, write.plan(false), "expected 2 parameters")

	n, ok := mustParse(t, "SELECT ?, ?").Node.(*ast.SelectStatement)
	require.True(t, ok)
	require.ErrorContains(t, indexParams(3, n), "expected 3 parameters")
	require.NoError(t, indexParams(2, n))
	for i, col := range n.Columns {
		bind, ok := col.Expr.(*ast.BindExpr)
		require.True(t, ok)
		assert.Equal(t, -i-1, bind.NamePos.Offset)
		assert.Positive(t, bind.NamePos.Column)
	}
}

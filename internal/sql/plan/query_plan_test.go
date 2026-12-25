package plan

import (
	"testing"

	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDepth(t *testing.T) {
	for _, q := range []string{"SELECT abs(abs(n)) FROM t", "UPDATE t SET n=1 WHERE TRUE ORDER BY abs(abs(n)) LIMIT 2"} {
		s, err := Parse(q)
		require.NoError(t, err)
		assert.NoError(t, s.CheckDepth(0))
		assert.NoError(t, s.CheckDepth(3))
		assert.ErrorContains(t, s.CheckDepth(2), "depth exceeded", q)
	}
}

func TestQualifyClause(t *testing.T) {
	const stmt = "SELECT '雪',row_number() OVER (ORDER BY n) AS rn FROM t QUALIFY rn <= ?"
	for _, suffix := range []string{"", " ORDER BY rn DESC", " LIMIT 2", ";"} {
		s, err := Parse(stmt + suffix)
		require.NoError(t, err)
		require.True(t, s.Complex)
		assert.Len(t, s.Offsets, 1)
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
	s, err := Parse("SELECT n FROM t WHERE _id=?")
	require.NoError(t, err)
	n, ok := s.Node.(*ast.SelectStatement)
	require.True(t, ok)
	derived, err := Select(n, true)
	require.NoError(t, err)
	assert.Nil(t, derived.Access.IDs)
	assert.Same(t, n.WhereExpr, derived.Access.Before)
	_, err = Select(&ast.SelectStatement{}, false)
	assert.ErrorContains(t, err, "unsupported SELECT")
}

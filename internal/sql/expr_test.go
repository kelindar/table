package sql

import (
	"testing"

	"github.com/kelindar/table"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExpressions(t *testing.T) {
	b := binder{schema: table.Schema{"name": "TEXT", "price": "REAL", "vec": "VECTOR8(2)"}}
	for _, q := range []string{"name IS NULL", "price IS NULL OR name='x'", "price IS NULL AND (name IS NULL OR price=1)"} {
		match, err := b.where(t.Context(), ast.MustParseExprString(q))
		require.NoError(t, err)
		assert.True(t, match(&table.RowReader{}), q)
	}
	for _, q := range []string{"name IS NOT NULL", "price=-1", "name != 'x'"} {
		match, err := b.where(t.Context(), ast.MustParseExprString(q))
		require.NoError(t, err)
		assert.False(t, match(&table.RowReader{}), q)
	}
	for _, q := range []string{"missing = 1", "price='x'", "price=?", "vec = 1", "cosine_distance(vec, ?) > 1"} {
		_, err := b.where(t.Context(), ast.MustParseExprString(q))
		assert.Error(t, err, q)
	}
}

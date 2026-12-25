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
		match, err := b.Where(t.Context(), ast.MustParseExprString(q))
		require.NoError(t, err)
		assert.True(t, match(&table.RowReader{}), q)
	}
	for _, q := range []string{"name IS NOT NULL", "price=-1", "name != 'x'"} {
		match, err := b.Where(t.Context(), ast.MustParseExprString(q))
		require.NoError(t, err)
		assert.False(t, match(&table.RowReader{}), q)
	}
	for _, q := range []string{"missing = 1", "price='x'", "price=?", "vec = 1", "cosine_distance(vec, ?) > 1"} {
		_, err := b.Where(t.Context(), ast.MustParseExprString(q))
		assert.Error(t, err, q)
	}
}

func TestColumnFilters(t *testing.T) {
	e, _ := testEngine(t)
	_, err := runSQL(t, e, "CREATE TABLE filters(flag BOOLEAN,n INTEGER,x REAL,tag TEXT CHECK(tag IN ('a','b')),doc JSON)")
	require.NoError(t, err)
	_, err = runSQL(t, e, `INSERT INTO filters(flag,n,x,tag,doc) VALUES (true,9007199254740993,1.5,'a','{"a":1,"b":2}'),(false,2,3.5,'b','{}')`)
	require.NoError(t, err)
	_, err = runSQL(t, e, "INSERT INTO filters(n) VALUES (4)")
	require.NoError(t, err)
	for _, tc := range []struct {
		predicate string
		count     int64
	}{
		{"flag", 1}, {"flag AND TRUE", 1}, {"FALSE OR flag", 1}, {"TRUE OR flag", 3},
		{"tag IS NULL", 1}, {"tag IS NOT NULL", 2}, {"_id IS NULL", 0}, {"_id IS NOT NULL", 3},
		{"_id > ''", 3}, {"_id != ''", 3}, {"tag='a'", 1}, {"tag!='a'", 1}, {"x>=1.5", 2}, {"n>9007199254740992.0", 1},
		{"n!=4 AND (x<3 OR flag)", 1}, {"flag ISNULL", 1}, {"flag NOTNULL", 2},
		{`doc='{"b":2,"a":1}'`, 1}, {"doc=X'7B7D'", 1},
	} {
		q := "SELECT count(*) FROM filters WHERE " + tc.predicate
		got, err := runSQL(t, e, q)
		require.NoError(t, err, q)
		assert.Equal(t, []any{tc.count}, got.Values, q)
	}
	for _, predicate := range []string{"missing AND TRUE", "TRUE OR missing", "missing ISNULL", "doc=1", "doc='{'"} {
		_, err := runSQL(t, e, "SELECT count(*) FROM filters WHERE "+predicate)
		assert.Error(t, err, predicate)
	}
}

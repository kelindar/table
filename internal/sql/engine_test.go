package sql

import (
	"database/sql/driver"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExecutionMode(t *testing.T) {
	for _, q := range []string{"SELECT * FROM t", "SHOW TABLES", "DESC t", "INSERT INTO t(x) VALUES (1) RETURNING _id"} {
		s, err := Parse(q)
		require.NoError(t, err)
		_, err = s.Run(t.Context(), &Engine{}, nil, false)
		assert.ErrorContains(t, err, "Query")
	}
	s, err := Parse("CREATE TABLE t(x TEXT)")
	require.NoError(t, err)
	_, err = s.Run(t.Context(), &Engine{}, nil, true)
	assert.ErrorContains(t, err, "Exec")
	_, err = s.Run(t.Context(), &Engine{}, []driver.NamedValue{{Value: 1}}, false)
	assert.ErrorContains(t, err, "too many")
	assert.Equal(t, `"a""b"`, quote(`a"b`))
}

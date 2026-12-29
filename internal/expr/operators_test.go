package expr

import (
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOperators(t *testing.T) {
	_, err := Compile(sql.MustParseExprString("lower('a') + lower('a')"), nil)
	require.ErrorContains(t, err, "requires numeric values")

	for _, source := range []string{"9223372036854775807 + 1", "-9223372036854775808 - 1", "9223372036854775807 * 2"} {
		p, err := Compile(sql.MustParseExprString(source), nil)
		require.NoError(t, err)
		_, err = p.Runner()(nil)
		assert.ErrorContains(t, err, "overflow")
	}
}

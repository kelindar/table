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

func TestDynamicArithmetic(t *testing.T) {
	var x any
	var reads int
	compile := func(source string) func(any) (any, error) {
		t.Helper()
		p, err := Compile(sql.MustParseExprString(source), func(sql.Expr) (Input, error) {
			return Input{Kind: kindScalar, Read: func() any { reads++; return x }}, nil
		})
		require.NoError(t, err)
		assert.Zero(t, p.slots)
		return p.Runner()
	}
	square := compile("x*x")
	for _, tc := range []struct{ value, want any }{
		{nil, nil}, {int64(3), int64(9)}, {1.5, 2.25},
	} {
		x, reads = tc.value, 0
		got, err := square(nil)
		require.NoError(t, err)
		assert.Equal(t, tc.want, got)
		assert.Equal(t, 1, reads)
	}
	x = int64(1 << 62)
	_, err := square(nil)
	require.ErrorContains(t, err, "integer overflow")

	// A NULL dynamic operand must not mask an error on the right.
	x = nil
	_, err = compile("x + (9223372036854775807 + 1)")(nil)
	require.ErrorContains(t, err, "integer overflow")
}

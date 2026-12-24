package expr

import (
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCompile(t *testing.T) {
	for _, tc := range []struct {
		source string
		want   any
	}{
		{"coalesce(0, 2.5)", 0.0}, {"CASE WHEN FALSE THEN 1.5 ELSE 0 END", 0.0},
		{"x * 2 + 3", int64(11)}, {"x / 2", 2.0}, {"x / 0", nil}, {"x % 3", int64(1)},
		{"x IN (1,4,NULL)", true}, {"x NOT IN (1,3,NULL)", nil}, {"x BETWEEN 3 AND 5", true}, {"x NOT BETWEEN 3 AND 5", false},
		{"NOT (x = NULL)", nil}, {"NULL AND FALSE", false}, {"NULL OR TRUE", true}, {"TRUE AND NULL", nil}, {"FALSE OR NULL", nil},
		{"lower('ABC') LIKE 'a_c'", true}, {"upper('a') || 'z'", "Az"}, {"length('é界')", int64(2)},
		{"'abc' NOT LIKE '%b%'", false}, {"length('abc') + 1", int64(4)},
		{"CASE WHEN x > 0 THEN 1 ELSE 9223372036854775807+1 END", int64(1)},
		{"coalesce(NULL, x, 0)", int64(4)}, {"x > 0 AND x < 10", true}, {"x+NULL", nil},
	} {
		t.Run(tc.source, func(t *testing.T) {
			p, err := Compile(sql.MustParseExprString(tc.source), func(sql.Expr) (Input, error) { return Input{Kind: "integer", Env: true}, nil })
			require.NoError(t, err)
			v, err := p.Runner()(int64(4))
			require.NoError(t, err)
			assert.Equal(t, tc.want, v)
		})
	}
}

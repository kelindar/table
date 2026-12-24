package expr

import (
	"strconv"
	"strings"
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

func TestCaseCalls(t *testing.T) {
	for _, fn := range []string{"lower", "upper"} {
		p, err := Compile(sql.MustParseExprString(fn+"(x)"), func(sql.Expr) (Input, error) { return Input{Kind: "text", Env: true}, nil })
		require.NoError(t, err)
		run := p.Runner()
		convert := strings.ToLower
		if fn == "upper" {
			convert = strings.ToUpper
		}
		for _, s := range []string{"", strings.Repeat("MiXeD", 128), "Straße 界 É"} {
			got, err := run(s)
			require.NoError(t, err)
			assert.Equal(t, convert(s), got)
		}
		got, err := run(nil)
		require.NoError(t, err)
		assert.Nil(t, got)
		// With a preboxed argument the VM only boxes the result and allocates
		// the changed string, exactly as for the original built-in.
		var mixed any = strings.Repeat("Ab", 128)
		var same any = convert(mixed.(string))
		assert.LessOrEqual(t, testing.AllocsPerRun(100, func() { run(mixed) }), 2.0)
		assert.LessOrEqual(t, testing.AllocsPerRun(100, func() { run(same) }), 1.0)
	}
}

func BenchmarkCase(b *testing.B) {
	for _, name := range []string{"lower", "upper"} {
		p, err := Compile(sql.MustParseExprString(name+"(x)"), func(sql.Expr) (Input, error) { return Input{Kind: "text", Env: true}, nil })
		require.NoError(b, err)
		run := p.Runner()
		for _, n := range []int{16, 256, 4096} {
			var input any = strings.Repeat("Hello World 123 ", n/16)
			b.Run(name+"/"+strconv.Itoa(n), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if _, err := run(input); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

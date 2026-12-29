package expr

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUnparen(t *testing.T) {
	x := sql.MustParseExprString("(((a + (b * c))))")
	original := x.String()
	require.Equal(t, sql.MustParseExprString("a + (b * c)").String(), Unparen(x).String())
	require.Equal(t, original, x.String())
	require.Nil(t, Unparen(nil))
}

func TestGroupCollation(t *testing.T) {
	resolve := func(x sql.Expr) (Input, error) {
		if _, ok := x.(*sql.Ident); ok {
			return Input{Kind: kindText, Collation: NoCase, Read: func() any { return "a" }}, nil
		}
		return Input{}, nil
	}
	for query, want := range map[string]bool{"x='A'": true, "x='A' COLLATE BINARY": false} {
		p, err := CompileGroup(sql.MustParseExprString(query), nil, resolve)
		require.NoError(t, err)
		v, err := p.Runner()(nil)
		require.NoError(t, err)
		require.Equal(t, want, v, query)
	}
}

func TestCompile(t *testing.T) {
	for _, tc := range []struct {
		source string
		want   any
	}{
		{"coalesce(0, 2.5)", 0.0}, {"CASE WHEN FALSE THEN 1.5 ELSE 0 END", 0.0},
		{"iif('a%' LIKE 'a!%' ESCAPE '!',1,2) - iif('a%' LIKE 'a!%' ESCAPE '#',1,2)", int64(-1)},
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

func TestRunners(t *testing.T) {
	const query = `CASE WHEN x IS NULL THEN NULL ELSE
		concat_ws(':', lower(x),
			coalesce(nullif(upper(x), 'BAD'), cast(9223372036854775807 + 1 AS text)))
		END`
	p, err := Compile(sql.MustParseExprString(query), func(sql.Expr) (Input, error) {
		return Input{Kind: kindText, Env: true}, nil
	})
	require.NoError(t, err)
	for input, want := range map[string]string{"One": "one:ONE", "Two": "two:TWO", "三": "三:三"} {
		t.Run(input, func(t *testing.T) {
			t.Parallel()
			run := p.Runner()
			for range 3 {
				_, err := run("bad")
				require.ErrorContains(t, err, "overflow")
				got, err := run(input)
				require.NoError(t, err)
				assert.Equal(t, want, got)
				got, err = run(nil)
				require.NoError(t, err)
				assert.Nil(t, got)
			}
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
		// With a preboxed argument only the result box and changed string allocate.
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

func TestExpressions(t *testing.T) {
	data, err := os.ReadFile("testdata/expressions.tsv")
	require.NoError(t, err)
	for line := range strings.Lines(string(data)) {
		if strings.HasPrefix(line, "#") {
			continue
		}
		want, source, ok := strings.Cut(strings.TrimRight(line, "\r\n"), "\t")
		require.True(t, ok, line)
		t.Run(source, func(t *testing.T) {
			expr, err := sql.ParseExprString(source)
			require.NoError(t, err)
			p, err := Compile(expr, nil)
			var got any
			if err == nil {
				got, err = p.Runner()(nil)
			}
			if message, fail := strings.CutPrefix(want, "error: "); fail {
				assert.ErrorContains(t, err, message)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, want, fmt.Sprint(got))
		})
	}
}

func TestSharedOperands(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  any
		reads int
	}{
		{"CASE x WHEN 1 THEN 10 WHEN 2 THEN 20 END", int64(20), 1},
		{"x BETWEEN 1 AND 3", true, 1},
		{"x NOT IN (abs(1),abs(3))", true, 1},
		{"x IS NOT 2", false, 1},
		{"nullif(x,3)", int64(2), 1},
		{"(x,1) < (2,3)", true, 1},
		{"CASE WHEN true THEN 1 WHEN x=2 THEN x END", int64(1), 0},
		{"coalesce(1,x)", int64(1), 0},
		{"false AND x=2", false, 0},
		{"true OR x=2", true, 0},
	} {
		t.Run(tc.query, func(t *testing.T) {
			reads := 0
			p, err := Compile(sql.MustParseExprString(tc.query), func(sql.Expr) (Input, error) {
				return Input{Kind: kindInteger, Read: func() any { reads++; return int64(2) }}, nil
			})
			require.NoError(t, err)
			value, err := p.Runner()(nil)
			require.NoError(t, err)
			assert.Equal(t, tc.want, value)
			assert.Equal(t, tc.reads, reads)
		})
	}
}

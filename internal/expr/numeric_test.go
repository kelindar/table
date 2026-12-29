package expr

import (
	"math"
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Compare the typed readers with ordinary boxed inputs, which force the
// same SQL tree through general evaluation.
func TestNumericParity(t *testing.T) {
	var n int64
	var price float64
	var present bool
	bind := func(typed bool) func(sql.Expr) (Input, error) {
		return func(x sql.Expr) (Input, error) {
			if x.(*sql.Ident).Name == "n" {
				if typed {
					return Input{Kind: "integer", Integer: func() (int64, bool) { return n, present }}, nil
				}
				return Input{Kind: "integer", Read: func() any {
					if !present {
						return nil
					}
					return n
				}}, nil
			}
			if typed {
				return Input{Kind: "number", Real: func() (float64, bool) { return price, true }}, nil
			}
			return Input{Kind: "number", Read: func() any { return price }}, nil
		}
	}
	for _, source := range []string{
		"n + 10", "2 - n", "-n", "n * -1", "n % 3", "n % 0", "n / 3", "price / n",
		"n * price + 0.5", "price - n", "price * 2", "n * 2 <= 16", "n > 9007199254740992",
		"price BETWEEN -5 AND 20", "n NOT BETWEEN 1 AND 10", "n BETWEEN NULL AND 2",
		"n IN (1,2,4,NULL)", "price NOT IN (0,1.5)", "n = n", "price > price/2",
		"n * 2 IS NULL", "coalesce(n + 1, 9)", "CASE WHEN n > 0 THEN n ELSE n - 1 END",
		"CASE WHEN n < 0 THEN FALSE ELSE n * 2 >= 3 END", "n > 0 AND price > 0",
		"abs(coalesce(n,0)) + 1", "2 * CASE WHEN n < 0 THEN -n ELSE n END", "abs(n - 1) BETWEEN n AND price",
		"n IN (price,NULL,n + 1)", "NOT (n < price OR n > 100)", "(n,price) NOT IN ((NULL,0),(1,2))",
	} {
		t.Run(source, func(t *testing.T) {
			tree := sql.MustParseExprString(source)
			fast, err := Compile(tree, bind(true))
			require.NoError(t, err)
			boxed, err := Compile(tree, bind(false))
			require.NoError(t, err)
			run, reference := fast.Runner(), boxed.Runner()
			for _, row := range []struct {
				i  int64
				f  float64
				ok bool
			}{
				{1, 2, false}, {0, 0, true}, {4, 1.5, true}, {-3, -1.25, true}, {1<<53 + 1, 5, true}, {math.MaxInt64, math.MaxFloat64, true}, {math.MinInt64, 4, true}, {8, 1, true},
			} {
				n, price, present = row.i, row.f, row.ok
				want, boxedErr := reference(nil)
				got, err := run(nil)
				if boxedErr != nil {
					assert.Error(t, err, row)
					continue
				}
				require.NoError(t, err, row)
				assert.Equal(t, want, got, row)
			}
		})
	}
}

func TestPredicateAllocations(t *testing.T) {
	for _, source := range []string{
		"score * 2 >= 1800", "CASE WHEN score * 2 >= 1800 THEN TRUE ELSE FALSE END",
		"score + 1 BETWEEN 900 AND 1100", "score * 2 IN (1800,1900)",
		"CASE WHEN TRUE THEN score * 2 ELSE score END >= 1800",
		"coalesce(NULL, score * 2, score) >= 1800", "iif(FALSE, score, score * 2) >= 1800",
	} {
		t.Run(source, func(t *testing.T) {
			var reads int
			p, err := Compile(sql.MustParseExprString(source), func(sql.Expr) (Input, error) {
				return Input{Kind: "number", Real: func() (float64, bool) { reads++; return 950, true }}, nil
			})
			require.NoError(t, err)
			run := p.Runner()
			var result any
			allocs := testing.AllocsPerRun(1000, func() { result, err = run(nil) })
			require.NoError(t, err)
			assert.Equal(t, true, result)
			assert.Equal(t, 1001, reads)
			assert.Zero(t, allocs)
		})
	}
}

func TestNumericBranches(t *testing.T) {
	for _, source := range []string{
		"CASE WHEN n > 0 THEN n + 1 ELSE 0 END",
		"coalesce(n + 1, 0)",
	} {
		t.Run(source, func(t *testing.T) {
			p, err := Compile(sql.MustParseExprString(source), func(sql.Expr) (Input, error) { return Input{Kind: "integer", Env: true}, nil })
			require.NoError(t, err)
			run := p.Runner()
			_, err = run(int64(math.MaxInt64))
			assert.ErrorContains(t, err, "overflow")
			for _, input := range []any{int64(10), nil, int64(5)} {
				got, err := run(input)
				require.NoError(t, err)
				if input == nil {
					assert.Equal(t, int64(0), got)
				} else {
					assert.Equal(t, input.(int64)+1, got)
				}
			}
		})
	}
}

func TestBranchReader(t *testing.T) {
	for _, source := range []string{
		"CASE WHEN n IS NULL THEN NULL ELSE n + 1 END",
		"coalesce(NULL, n + 1)", "ifnull(n + 1, NULL)", "iif(TRUE, n + 1, NULL)",
	} {
		t.Run(source, func(t *testing.T) {
			var n int64
			var present bool
			p, err := Compile(sql.MustParseExprString(source), func(sql.Expr) (Input, error) {
				return Input{Kind: kindInteger, Integer: func() (int64, bool) { return n, present }}, nil
			})
			require.NoError(t, err)
			read := p.Numeric()
			require.NotNil(t, read)
			n, present = math.MaxInt64, true
			_, _, _, err = read()
			assert.ErrorContains(t, err, "overflow")
			present = false
			_, _, valid, err := read()
			require.NoError(t, err)
			assert.False(t, valid)
			n, present = 1<<53, true
			value, _, valid, err := read()
			require.NoError(t, err)
			assert.True(t, valid)
			assert.Equal(t, n+1, value)
		})
	}
}

func TestNumericCasts(t *testing.T) {
	for _, tc := range []struct {
		query string
		want  any
	}{
		{"abs(n)", int64(4)}, {"abs(f)", 4.25}, {"cast(n as real)", -4.0},
		{"cast(n as integer)", int64(-4)}, {"cast(f as integer)", int64(-4)},
		{"n*n", int64(16)}, {"f*f", 18.0625},
		{"abs(CASE WHEN n < 0 THEN n END)", int64(4)}, {"coalesce(n, NULL) * 2", int64(-8)},
	} {
		t.Run(tc.query, func(t *testing.T) {
			var present bool
			p, err := Compile(sql.MustParseExprString(tc.query), func(x sql.Expr) (Input, error) {
				if id, ok := x.(*sql.Ident); ok && id.Name == "f" {
					return Input{Kind: "number", Real: func() (float64, bool) { return -4.25, present }}, nil
				}
				return Input{Kind: "integer", Integer: func() (int64, bool) { return -4, present }}, nil
			})
			require.NoError(t, err)
			run := p.Numeric()
			require.NotNil(t, run)
			_, _, ok, err := run()
			require.NoError(t, err)
			assert.False(t, ok)
			present = true
			i, f, ok, err := run()
			require.NoError(t, err)
			assert.True(t, ok)
			if p.Kind == "integer" {
				assert.Equal(t, tc.want, i)
			} else {
				assert.Equal(t, tc.want, f)
			}
		})
	}
}

func TestSharedNumber(t *testing.T) {
	for _, kind := range []string{kindInteger, kindScalar} {
		var reads int
		var value any
		p, err := Compile(sql.MustParseExprString("n*n"), func(sql.Expr) (Input, error) {
			return Input{Kind: kind, Read: func() any { reads++; return value }}, nil
		})
		require.NoError(t, err)
		run := p.Runner()
		got, err := run(nil)
		require.NoError(t, err)
		require.Nil(t, got)
		value = int64(9)
		got, err = run(nil)
		require.NoError(t, err)
		require.Equal(t, int64(81), got)
		value = int64(math.MaxInt64)
		_, err = run(nil)
		require.ErrorContains(t, err, "overflow")
		require.Equal(t, 3, reads)
	}
}

func TestOperandReuse(t *testing.T) {
	for _, tc := range []struct {
		query    string
		bindings int
		want     any
	}{
		{"n*n+n*n", 1, int64(8)},
		{"abs(n+1)/abs(n+1)", 1, 1.0},
		{"n%n", 1, int64(0)},
		{"n << n", 1, int64(8)},
		{"n = n", 1, true},
		{"(n-2)/(n-2)", 1, nil},
		{"? - ?", 2, int64(-1)},
		{"abs(?) < abs(?)", 2, true},
		{"vector_dimensions(v) + vector_dimensions(v)", 2, int64(5)},
	} {
		t.Run(tc.query, func(t *testing.T) {
			binds, reads := 0, 0
			p, err := Compile(sql.MustParseExprString(tc.query), func(sql.Expr) (Input, error) {
				binds++
				value := int64(binds + 1)
				return Input{Kind: kindInteger, Integer: func() (int64, bool) { reads++; return value, true }}, nil
			})
			require.NoError(t, err)
			got, err := p.Runner()(nil)
			require.NoError(t, err)
			assert.Equal(t, tc.want, got)
			assert.Equal(t, tc.bindings, binds)
			assert.Equal(t, tc.bindings, reads)
		})
	}
}

func TestExactNumbers(t *testing.T) {
	for _, n := range []int64{math.MinInt64, -1, 0, 1 << 53, 1<<53 + 2, math.MaxInt64 - 1023} {
		assert.True(t, ExactReal(n))
		assert.True(t, ExactInteger(float64(n)))
	}
	for _, n := range []int64{math.MinInt64 + 1, 1<<53 + 1, math.MaxInt64} {
		assert.False(t, ExactReal(n))
	}
	for _, n := range []float64{0.5, 1 << 63, math.Nextafter(-1<<63, math.Inf(-1)), math.Inf(1), math.NaN()} {
		assert.False(t, ExactInteger(n))
	}
}

func TestNumericLimits(t *testing.T) {
	bind := func(x sql.Expr) (Input, error) {
		if id, ok := x.(*sql.Ident); ok && id.Name == "n" {
			return Input{Kind: "integer", Integer: func() (int64, bool) { return math.MinInt64, true }}, nil
		}
		return Input{Kind: "number", Real: func() (float64, bool) { return math.MaxFloat64, true }}, nil
	}
	for _, query := range []string{"abs(n)", "cast(f as int)", "f*f", "__try_cast(cast(f as int))"} {
		t.Run(query, func(t *testing.T) {
			p, err := Compile(sql.MustParseExprString(query), bind)
			require.NoError(t, err)
			run := p.Numeric()
			require.NotNil(t, run)
			_, _, ok, err := run()
			if query == "__try_cast(cast(f as int))" {
				require.NoError(t, err)
				assert.False(t, ok)
			} else {
				assert.Error(t, err)
			}
		})
	}
}

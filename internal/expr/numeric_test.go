package expr

import (
	"math"
	"testing"

	sql "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Compare the typed readers with ordinary boxed inputs, which force the
// same SQL tree through the Expr VM.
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
	} {
		t.Run(source, func(t *testing.T) {
			tree := sql.MustParseExprString(source)
			fast, err := Compile(tree, bind(true))
			require.NoError(t, err)
			vm, err := Compile(tree, bind(false))
			require.NoError(t, err)
			run, reference := fast.Runner(), vm.Runner()
			for _, row := range []struct {
				i  int64
				f  float64
				ok bool
			}{
				{1, 2, false}, {0, 0, true}, {4, 1.5, true}, {-3, -1.25, true}, {1<<53 + 1, 5, true}, {math.MaxInt64, math.MaxFloat64, true}, {math.MinInt64, 4, true}, {8, 1, true},
			} {
				n, price, present = row.i, row.f, row.ok
				want, vmErr := reference(nil)
				got, err := run(nil)
				if vmErr != nil {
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
	for _, source := range []string{"score * 2 >= 1800", "CASE WHEN score * 2 >= 1800 THEN TRUE ELSE FALSE END", "score + 1 BETWEEN 900 AND 1100", "score * 2 IN (1800,1900)"} {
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

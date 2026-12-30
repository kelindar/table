package aggregate

import (
	"context"
	"errors"
	"math"
	"strconv"
	"strings"
	"testing"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGroupAllocations(t *testing.T) {
	var score float64
	p := Plan{
		keys:   []record.Expression{{Kind: kindInteger, Integer: func(*table.RowReader) (int64, bool) { return int64(score) % 10, true }}},
		inputs: []inputSlot{{Expression: record.Expression{Kind: kindNumber, Number: func(*table.RowReader) (float64, bool) { return score, true }}}},
		aggregates: []aggregate{
			{resultSpec: resultSpec{reducer: reducers.Lookup("count"), kind: kindInteger}, input: -1},
			{resultSpec: resultSpec{reducer: reducers.Lookup("sum"), kind: kindNumber}, input: 0},
			{resultSpec: resultSpec{reducer: reducers.Lookup("max"), kind: kindNumber}, input: 0},
		},
		scratch: make([]record.Value, 1),
	}
	for i := range 10 {
		score = float64(i)
		require.NoError(t, p.Add(nil))
	}
	var err error
	allocs := testing.AllocsPerRun(100, func() {
		for range 1000 {
			score++
			if err = p.Add(nil); err != nil {
				return
			}
		}
	})
	require.NoError(t, err)
	assert.Equal(t, 10, p.Rows)
	assert.Zero(t, allocs)
}

func TestFrame(t *testing.T) {
	call, ok := ast.MustParseExprString("count(*) OVER ()").(*ast.Call)
	require.True(t, ok)
	p, kind, err := NewFrame(t.Context(), nil, *call)
	require.NoError(t, err)
	require.NotNil(t, call.Over)
	require.Equal(t, kindInteger, kind)
	require.NoError(t, p.Add(nil))
	require.Equal(t, int64(1), p.FrameValue())
	p.Reset()
	require.Equal(t, int64(0), p.FrameValue())

	call.Name.Name = "sum"
	_, _, err = NewFrame(t.Context(), nil, *call)
	require.ErrorContains(t, err, "only COUNT(*)")
}

func TestExtrema(t *testing.T) {
	var score int
	p := Plan{
		inputs: []inputSlot{{Expression: record.Expression{Name: "score", Kind: kindNumber, Number: func(*table.RowReader) (float64, bool) { return float64(score), score != 0 }}}},
		aggregates: []aggregate{
			{resultSpec: resultSpec{reducer: reducers.Lookup("min"), kind: kindNumber}},
			{resultSpec: resultSpec{reducer: reducers.Lookup("max"), kind: kindNumber}},
			{resultSpec: resultSpec{reducer: reducers.Lookup("count")}},
			{resultSpec: resultSpec{reducer: reducers.Lookup("count")}, input: -1},
		},
	}
	p.bindInputs()
	require.NotNil(t, p.block)
	for range 2 {
		require.NoError(t, p.Init(&limit.Meter{Verbose: true}))
		for score = 0; score <= 257; score++ {
			require.NoError(t, p.Add(nil))
		}
		_, err := p.Finish(t.Context(), record.Result{}, 0, 1)
		require.NoError(t, err)
		assert.Equal(t, 1.0, p.states[0].Real)
		assert.Equal(t, 257.0, p.states[1].Real)
		assert.Equal(t, int64(257), p.states[0].count)
		assert.Equal(t, int64(257), p.states[2].count)
		assert.Equal(t, int64(258), p.states[3].count)
		p.Reset()
	}
}

const unknownColumn = "unknown column"
const orderedConcat = "group_concat(n,__table_order() OVER (ORDER BY n))"

// Bind a single integer column to exercise the plan independently of storage.
type numbers struct {
	filters int
	named   bool
	Binder
	n int64
}

func (*numbers) Source() *record.Result { return nil }

func (b *numbers) Expr(_ context.Context, x ast.Expr) (record.Expression, error) {
	if c, ok := x.(*ast.CollateExpr); ok {
		x = c.X
	}
	id, ok := x.(*ast.Ident)
	if !ok {
		return record.Expression{}, errors.New("expected column")
	}
	switch id.Name {
	case "active":
		return record.Expression{Kind: kindBoolean, Read: func(*table.RowReader) any {
			if b.n == 2 {
				return nil
			}
			return b.n == 1
		}}, nil
	case "price":
		return record.Expression{Name: id.Name, Kind: kindNumber, Number: func(*table.RowReader) (float64, bool) {
			return float64(b.n) / 2, b.n != 4
		}}, nil
	case "missing":
		return record.Expression{}, errors.New(unknownColumn)
	case "v":
		return record.Expression{Kind: "vector"}, nil
	case "tag":
		return record.Expression{Kind: "text", Read: func(*table.RowReader) any {
			if b.n == 2 {
				return nil
			}
			return strconv.FormatInt(b.n, 10)
		}}, nil
	case "label":
		return record.Expression{Kind: "text", Read: func(*table.RowReader) any { return "x" }}, nil
	}
	var name string
	if b.named {
		name = id.Name
	}
	return record.Expression{Name: name, Kind: "integer", Integer: func(*table.RowReader) (int64, bool) { return b.n, true }}, nil
}
func (*numbers) Has(name string) bool { return name == "n" }
func (*numbers) Value(x ast.Expr) (any, error) {
	if lit, ok := x.(*ast.StringLit); ok {
		return lit.Value, nil
	}
	return strconv.ParseInt(x.String(), 10, 64)
}

func (b *numbers) Where(_ context.Context, x ast.Expr) (record.Predicate, error) {
	b.filters++
	if id, ok := x.(*ast.Ident); ok && id.Name == "missing" {
		return nil, errors.New("unknown filter")
	}
	return func(*table.RowReader) bool { return b.n > 1 }, nil
}

func (b *numbers) plan(t *testing.T, query string) (*Plan, error) {
	t.Helper()
	stmt, err := ast.NewParser(strings.NewReader("SELECT " + query)).ParseStatement()
	require.NoError(t, err)
	n, ok := stmt.(*ast.SelectStatement)
	require.True(t, ok)
	ctx := t.Context()
	p, err := New(ctx, b, n, true)
	if err != nil {
		return nil, err
	}
	return p, p.Bind(ctx, b, n)
}

func TestReductions(t *testing.T) {
	for query, want := range map[string][]any{
		"sum(n),sum(n)," + orderedConcat + ",count(*),group_concat(n,__table_order() OVER (ORDER BY n DESC)) FILTER (WHERE n>1)": {int64(6), int64(6), "1,2,3", int64(3), "3,2"},
		"count_if(active),bool_and(active),bool_or(active) GROUP BY n ORDER BY n":                                                {int64(1), true, true, int64(0), nil, nil, int64(0), false, false},
		"n+1 GROUP BY n ORDER BY n": {int64(2), int64(3), int64(4)},
		"count(label)-count(distinct label),abs(count(distinct label))+abs(count(label))": {int64(2), int64(4)},
		"sum(n)+1,abs(min(n)-3)":                  {int64(7), int64(2)},
		"percentile_cont(n,1)":                    {3.0},
		"n AS k,count(*) GROUP BY 1,1 ORDER BY k": {int64(1), int64(1), int64(2), int64(1), int64(3), int64(1)},
		"count(*) FILTER(WHERE n>1),count(tag) FILTER(WHERE n>1),count(DISTINCT tag)": {int64(2), int64(1), int64(2)},
		"DISTINCT tag GROUP BY tag":                                          {nil, "3", "1"},
		"DISTINCT count(*) GROUP BY n":                                       {int64(1)},
		"count(*) FILTER (WHERE n>1),arg_max(n,n) FILTER (WHERE n>1),sum(n)": {int64(2), int64(3), int64(6)},
		"count(*),sum(n),avg(n),total(n),any_value(n),mode(n)":               {int64(3), int64(6), 2.0, 6.0, int64(2), int64(2)},
		"arg_min(n,label),arg_max(n,label),min(label),max(label)":            {int64(2), int64(2), "x", "x"},
		"arg_min(n,tag),arg_max(n,tag)":                                      {int64(1), int64(3)},
		"min(n),max(n),arg_min(n,n),arg_max(n,n)":                            {int64(1), int64(3), int64(1), int64(3)},
		"mode(label COLLATE nocase),max(label COLLATE nocase)":               {"x", "x"},
		"percentile_disc(n,1),percentile(n,75),median(n)":                    {3.0, 2.5, 2.0},
		"median(n),percentile(n,25),percentile_disc(n,0)":                    {2.0, 1.5, 1.0},
		"variance(n),var_pop(n),covar_pop(n,price),covar_samp(n,price)":      {2.0 / 3, 2.0 / 3, 1.0 / 3, 0.5},
		"stddev_samp(n),var_samp(n),covar_samp(n,n),weighted_avg(n,n)":       {1.0, 1.0, 1.0, 14.0 / 6.0},
		"json_group_object(label,n) FILTER (WHERE n>1)":                      {[]byte(`{"x":2,"x":3}`)},
		"count(*) GROUP BY label COLLATE nocase":                             {int64(3)},
		"json_group_object(tag,n,__table_order() OVER (ORDER BY n DESC))":    {[]byte(`{"3":3,"1":1}`)},
		"group_concat(n,' / ',__table_order() OVER (ORDER BY n DESC))":       {"3 / 2 / 1"},
		"n AS x,count(*) GROUP BY x, label ORDER BY x":                       {int64(1), int64(1), int64(2), int64(1), int64(3), int64(1)},
		"label,count(*) GROUP BY label":                                      {"x", int64(3)},
		"n AS x,n AS y GROUP BY x,y ORDER BY 1 DESC":                         {int64(3), int64(3), int64(2), int64(2), int64(1), int64(1)},
		orderedConcat:                           {"1,2,3"},
		"group_concat(n),json_group_array(n)":   {"2,3,1", []byte("[2,3,1]")},
		"n,count(*) GROUP BY 1 ORDER BY 1 DESC": {int64(3), int64(1), int64(2), int64(1), int64(1), int64(1)},
	} {
		t.Run(query, func(t *testing.T) {
			ctx := t.Context()
			b := new(numbers)
			p, err := b.plan(t, query)
			require.NoError(t, err)
			for range 2 {
				require.NoError(t, p.Init(&limit.Meter{Verbose: true, Options: limit.Options{MaxGroups: 3}}))
				for _, b.n = range []int64{2, 3, 1} {
					require.NoError(t, p.Add(nil))
				}
				out, err := p.Finish(ctx, record.Result{}, 0, 3)
				require.NoError(t, err)
				assert.Equal(t, want, out.Values)
				p.Reset()
			}
		})
	}
}

func TestGroupErrors(t *testing.T) {
	const badCollation = "unsupported collation"
	const vectorOrder = "order vectors"
	const badBoolean = "expects booleans"
	for query, want := range map[string]string{
		"sum(*)":              "only COUNT",
		"count(*) GROUP BY 2": "outside",
		"DISTINCT count(*) GROUP BY n ORDER BY n": "selected expression",
		"* GROUP BY 1":                        "explicit columns",
		"count(*) GROUP BY n COLLATE unknown": badCollation,
		"missing GROUP BY missing":            unknownColumn,
		"* GROUP BY n":                        "group key",
		"count(*) HAVING missing":             "grouped",
		"count(*) HAVING 1":                   "boolean",
		"count(*) ORDER BY n COLLATE unknown": badCollation,
		"count(*) ORDER BY 2":                 "outside",
		"count(*) ORDER BY any_value(v)":      "sort vectors",
		"1 HAVING true":                       "requires grouping",
		"sum(n) OVER ()":                      "unsupported aggregate",
		"group_concat()":                      "invalid group_concat",
		"group_concat(n,missing)":             "invalid syntax",
		"group_concat(n,1)":                   "separator",
		"json_group_object(n)":                "key and value",
		"json_group_object(missing,n)":        unknownColumn,
		"json_group_object(n,n)":              "text keys",
		"corr(n)":                             "two arguments",
		"corr(n,missing)":                     unknownColumn,
		"corr(n,label)":                       "numbers",
		"variance(active)":                    "numbers",
		"count_if(n)":                         badBoolean,
		"bool_and(n)":                         badBoolean,
		"bool_or(tag)":                        badBoolean,
		"arg_min(n,label COLLATE unknown)":    badCollation,
		"arg_min(n,v)":                        vectorOrder,
		"max(v)":                              vectorOrder,
		"max(n COLLATE unknown)":              badCollation,
		"percentile(n)":                       "value and percentile",
		"percentile(n,missing)":               "invalid syntax",
		"percentile(n,'bad')":                 "numeric percentile",
		"percentile(n,101)":                   "out of range",
		"group_concat(n,__table_order() OVER (ORDER BY v))":                 vectorOrder,
		"group_concat(n,__table_order() OVER (ORDER BY missing))":           unknownColumn,
		"group_concat(n,__table_order() OVER (ORDER BY n COLLATE unknown))": badCollation,
		"sum(n,__table_order() OVER (ORDER BY n))":                          "unsupported ordered",
		"count(*) FILTER (WHERE missing)":                                   "unknown filter",
	} {
		t.Run(query, func(t *testing.T) {
			_, err := new(numbers).plan(t, query)
			assert.ErrorContains(t, err, want)
		})
	}
}

func TestGroupLimits(t *testing.T) {
	for _, tc := range []struct {
		query  string
		budget int64
	}{
		{"n GROUP BY n", 1},
		{"label GROUP BY label", 40},
		{"DISTINCT n GROUP BY n", 64},
		{"group_concat(DISTINCT n,__table_order() OVER (ORDER BY n))", 220},
		{"count(DISTINCT label)", 144},
		{"group_concat(label)", 96},
		{"group_concat(label,__table_order() OVER (ORDER BY label))", 202},
		{"n GROUP BY n ORDER BY n", 48},
		{"count(*)", 96},
		{"median(n)", 96},
		{orderedConcat, 96},
		{orderedConcat, 201},
	} {
		t.Run(tc.query, func(t *testing.T) {
			p, err := new(numbers).plan(t, tc.query)
			require.NoError(t, err)
			m := &limit.Meter{Options: limit.Options{MaxBufferedBytes: tc.budget}}
			require.NoError(t, p.Init(m))
			if err = p.Add(nil); err == nil {
				_, err = p.Finish(t.Context(), record.Result{}, 0, 1)
			}
			assert.ErrorContains(t, err, "buffer")
		})
	}
}

func TestRepeatedKeys(t *testing.T) {
	for _, query := range []string{"count(DISTINCT n)", "mode(n)"} {
		t.Run(query, func(t *testing.T) {
			b := &numbers{n: 1}
			p, err := b.plan(t, query)
			require.NoError(t, err)
			// One group, one numeric key, one output cell.
			meter := &limit.Meter{Options: limit.Options{MaxBufferedBytes: 96 + 48 + 16, MaxGroups: 1}}
			require.NoError(t, p.Init(meter))
			for range 10 {
				require.NoError(t, p.Add(nil))
			}
			out, err := p.Finish(t.Context(), record.Result{}, 0, 1)
			require.NoError(t, err)
			assert.Equal(t, []any{int64(1)}, out.Values)
			assert.Equal(t, meter.Options.MaxBufferedBytes, meter.Memory)
		})
	}
}

func TestSharedStates(t *testing.T) {
	b := new(numbers)
	for _, tc := range []struct {
		query string
		slots int
		want  []any
	}{
		{"avg(price),total(price),sum(price),sum(distinct price)", 2, []any{1.0, 4.0, 4.0, 3.0}},
		{"sum(n),avg(n),total(n),avg(n) filter(where n>1)", 3, []any{int64(12), 2.4, 12.0, 2.75}},
		{"var_pop(price),var_samp(price),stddev_pop(price),covar_pop(n,price),covar_samp(n,price)", 2, []any{0.125, 1.0 / 6, math.Sqrt(0.125), 0.25, 1.0 / 3}},
		{"covar_pop(n,n),covar_pop(n,price),covar_pop(price,price)", 3, []any{1.04, 0.25, 0.125}},
	} {
		t.Run(tc.query, func(t *testing.T) {
			p, err := b.plan(t, tc.query)
			require.NoError(t, err)
			require.Len(t, p.aggregates, tc.slots)
			for range 2 {
				require.NoError(t, p.Init(nil))
				for _, b.n = range []int64{1, 2, 3, 2, 4} {
					require.NoError(t, p.Add(nil))
				}
				out, err := p.Finish(t.Context(), record.Result{}, 0, 1)
				require.NoError(t, err)
				require.Equal(t, tc.want, out.Values)
				p.Reset()
			}
		})
	}
}

func TestGroupReset(t *testing.T) {
	b := new(numbers)
	p, err := b.plan(t, "var_samp(n),covar_samp(n,n),weighted_avg(n,n),corr(n,n)")
	require.NoError(t, err)
	require.Len(t, p.inputs, 1)
	require.Len(t, p.aggregates, 3)
	require.NoError(t, p.Add(nil))
	out, err := p.Finish(t.Context(), record.Result{}, 0, 1)
	require.NoError(t, err)
	assert.Equal(t, []any{nil, nil, nil, nil}, out.Values)
	p.Reset()
	require.NoError(t, p.Init(nil))
	for _, b.n = range []int64{-1, 1} {
		require.NoError(t, p.Add(nil))
	}
	out, err = p.Finish(t.Context(), record.Result{}, 0, 1)
	require.NoError(t, err)
	assert.Equal(t, []any{2.0, 2.0, nil}, out.Values[:3])
	assert.InDelta(t, 1.0, out.Values[3], 1e-14)

	p, err = b.plan(t, "n GROUP BY n ORDER BY count(*)")
	require.NoError(t, err)
	for b.n = 0; b.n <= 4096; b.n++ {
		require.NoError(t, p.Add(nil))
	}
	out, err = p.Finish(t.Context(), record.Result{}, 1, 1)
	require.NoError(t, err)
	assert.Equal(t, []any{int64(1)}, out.Values)
	p.Reset()
	assert.Empty(t, p.keyData)
	assert.Empty(t, p.index.numeric)
	assert.Nil(t, p.ranks.Ranks)
	assert.Nil(t, p.sortKeys)
	require.NoError(t, p.Init(nil))
	require.GreaterOrEqual(t, cap(p.keyData), 4097)
	require.Nil(t, p.states)
	require.GreaterOrEqual(t, cap(p.counts), 4097)
	b.n = 9
	require.NoError(t, p.Add(nil))
	out, err = p.Finish(t.Context(), record.Result{}, 0, 1)
	require.NoError(t, err)
	require.Equal(t, []any{int64(9)}, out.Values)
}

func TestGroupCapacity(t *testing.T) {
	b := new(numbers)
	p, err := b.plan(t, "n,sum(n),count(*),avg(price),count(distinct n) GROUP BY n ORDER BY n")
	require.NoError(t, err)
	for i := range 2 {
		require.NoError(t, p.Init(nil))
		if i > 0 {
			require.Equal(t, maxStates, cap(p.states))
		}
		for b.n = 0; b.n <= 4096; b.n++ {
			require.NoError(t, p.Add(nil))
		}
		b.n = 4
		require.NoError(t, p.Add(nil))
		out, err := p.Finish(t.Context(), record.Result{}, 4, 1)
		require.NoError(t, err)
		require.Equal(t, []any{int64(4), int64(8), int64(2), nil, int64(1)}, out.Values)
		p.Reset()
		require.Nil(t, p.states)
	}
	require.NoError(t, p.Init(&limit.Meter{}))
	require.Nil(t, p.states)
}

func TestGroupHints(t *testing.T) {
	for _, tc := range []struct{ width, rows, want int }{
		{1, maxHint + 1, maxHint},
		{2, maxHint/2 + 1, maxHint/2 + 1},
		{4, maxHint, maxHint / 2},
	} {
		p := Plan{keys: make([]record.Expression, tc.width), Rows: tc.rows}
		p.Reset()
		require.Equal(t, tc.want, p.index.hint)
		require.NoError(t, p.Init(&limit.Meter{}))
		require.Zero(t, p.index.hint)
		require.Nil(t, p.keyData)
	}
}

func TestDistinctReuse(t *testing.T) {
	b := new(numbers)
	p, err := b.plan(t, "count(distinct n),count(distinct tag)")
	require.NoError(t, err)
	for _, n := range []int64{5000, 3, 3, 5000} {
		require.NoError(t, p.Init(nil))
		for b.n = 1; b.n <= n; b.n++ {
			require.NoError(t, p.Add(nil))
			require.NoError(t, p.Add(nil))
		}
		result, err := p.Finish(t.Context(), record.Result{}, 0, 1)
		require.NoError(t, err)
		require.Equal(t, []any{n, n - 1}, result.Values)
		p.Reset()
		require.Empty(t, p.distinctInts.keys)
		require.Empty(t, p.distinctText.keys)
	}
	require.NoError(t, p.Init(&limit.Meter{Options: limit.Options{MaxGroups: 1}}))
	b.n = 1
	require.NoError(t, p.Add(nil))
	b.n = 3
	require.ErrorContains(t, p.Add(nil), "exceeds 1 groups")
}

// Later groups displace early winners. Ties without a secondary term
// preserve the order in which groups first appeared.
func TestGroupRanks(t *testing.T) {
	for order, want := range map[string][]any{
		"n DESC":                     {int64(7), int64(6), int64(5)},
		"count(*) DESC":              {int64(5), int64(4), int64(6)},
		"count(*) DESC, n DESC":      {int64(3), int64(8), int64(6)},
		"count(*) DESC, sum(n) DESC": {int64(3), int64(8), int64(6)},
	} {
		t.Run(order, func(t *testing.T) {
			b := new(numbers)
			p, err := b.plan(t, "n GROUP BY n ORDER BY "+order)
			require.NoError(t, err)
			for range 2 {
				require.NoError(t, p.Init(&limit.Meter{}))
				for _, b.n = range []int64{1, 2, 3, 4, 5, 6, 7, 8, 4, 6, 3, 3, 5, 5, 8} {
					require.NoError(t, p.Add(nil))
				}
				out, err := p.Finish(t.Context(), record.Result{}, 1, 3)
				require.NoError(t, err)
				assert.Equal(t, want, out.Values)
				keys := p.sortKeys
				p.Reset()
				for _, v := range keys {
					require.Zero(t, v)
				}

			}
		})
	}
}

func TestSharedFilter(t *testing.T) {
	b := &numbers{named: true}
	for _, query := range []string{
		"sum(n) FILTER (WHERE n>1)",
		"sum(n) FILTER (WHERE n>1),mode(n)",
		"sum(n) FILTER (WHERE n>1.0)",
		"sum(n) FILTER (WHERE n+0>1)",
		"sum(n) FILTER (WHERE n>1),min(n),max(n)",
		"sum(n) FILTER (WHERE n>0+1)",
		"sum(n) FILTER (WHERE n BETWEEN 2 AND 3)",
	} {
		p, err := b.plan(t, query)
		require.NoError(t, err)
		require.NoError(t, p.Init(nil))
		for b.n = 1; b.n <= 3; b.n++ {
			require.NoError(t, p.Add(nil))
		}
		require.Equal(t, int64(5), p.FrameValue(), query)
	}
}

func TestPairOffsets(t *testing.T) {
	// The first pair fixes the origin. Adjacent values can cross the
	// signed boundary. Distant values sharing the same low bits must not alias.
	p := Plan{scratch: make([]record.Value, 2)}
	for pass := range 2 {
		for i := range 12 {
			x := int64(math.MaxInt64) - 4 + int64(i)
			if i == 10 {
				x -= 1<<32 + 1
			}
			k := integerPair{x, 1 << 60, true, true}
			got, fresh := p.pair(p.scratch, k)
			require.Equal(t, i, got)
			require.Equal(t, pass == 0, fresh)
			if fresh {
				require.NoError(t, p.newGroup(p.scratch))
			}
		}
		assert.Len(t, p.index.numeric, 11)
		assert.Len(t, p.index.pairs, 1)
	}
}

func TestIntegerPairs(t *testing.T) {
	var left, right *int64
	field := func(ptr **int64) record.Expression {
		return record.Expression{Kind: "integer", Integer: func(*table.RowReader) (int64, bool) {
			if *ptr == nil {
				return 0, false
			}
			return **ptr, true
		}}
	}
	p := Plan{keys: []record.Expression{field(&left), field(&right)}, scratch: make([]record.Value, 2)}
	// Cross the small-group threshold and look up the original keys again.
	pairs := [][2]*int64{
		{nil, nil}, {nil, new(int64(0))}, {new(int64(0)), nil}, {new(int64(0)), new(int64(0))},
		{new(int64(1 << 53)), new(int64(-1))}, {new(int64(1<<53 + 1)), new(int64(-1))},
		{new(int64(2)), nil}, {new(int64(3)), nil}, {new(int64(4)), nil}, {new(int64(5)), nil},
		{new(int64(-1)), new(int64(-1))}, {new(int64(1<<32 - 1)), new(int64(-1))},
		{new(int64(-1 << 31)), new(int64(1<<31 - 1))}, {new(int64(1 << 31)), new(int64(1<<31 - 1))},
	}
	for pass := range 2 {
		for i, pair := range pairs {
			left, right = pair[0], pair[1]
			for range 2 {
				require.NoError(t, p.Add(nil))
			}
			require.Equal(t, i+1, p.Rows)
			if i < 8 {
				assert.Empty(t, p.index.pairs)
				if pass == 0 {
					assert.Nil(t, p.index.pairs)
				}
			} else {
				assert.Equal(t, i+1, len(p.index.pairs)+len(p.index.numeric))
			}
			assert.Equal(t, left != nil, p.keyData[2*i].Valid)
			assert.Equal(t, right != nil, p.keyData[2*i+1].Valid)
		}
		for i, pair := range pairs {
			left, right = pair[0], pair[1]
			index, fresh := p.lookup(nil, p.scratch)
			require.False(t, fresh)
			require.Equal(t, i, index)
		}
		require.Equal(t, len(pairs), p.Rows)
		assert.Equal(t, len(pairs), len(p.index.pairs)+len(p.index.numeric))
		assert.Empty(t, p.index.multi)
		p.Reset()
	}
}

func TestFilterReuse(t *testing.T) {
	for _, named := range []bool{true, false} {
		b := &numbers{named: named}
		p, err := b.plan(t, "count(*) FILTER(WHERE n+0>1),sum(n) FILTER(WHERE n+0>1),avg(n) FILTER(WHERE n+0>1)")
		require.NoError(t, err)
		require.Equal(t, 1, b.filters)
		require.Same(t, p.aggregates[0].filter, p.aggregates[1].filter)
		calls, reads := 0, 0
		p.aggregates[0].filter.match = func(*table.RowReader) bool { calls++; return b.n > 1 }
		p.inputs[0].Integer = func(*table.RowReader) (int64, bool) { reads++; return b.n, true }
		for range 2 {
			require.NoError(t, p.Init(nil))
			for _, b.n = range []int64{0, 2, 1, 8} {
				require.NoError(t, p.Add(nil))
			}
			require.Equal(t, int64(2), p.FrameValue())
			require.Equal(t, int64(10), p.fields[1].Read())
			require.Equal(t, 5.0, p.fields[2].Read())
			p.Reset()
		}
		require.Equal(t, 8, calls)
		require.Equal(t, 4, reads)
	}
}

func TestFilterParameters(t *testing.T) {
	for predicate, want := range map[string]int{
		"n>?":             2,
		"tag='?'":         1,
		"tag='?' AND n>?": 2,
	} {
		t.Run(predicate, func(t *testing.T) {
			b := &numbers{named: true}
			call := `sum("n?") FILTER(WHERE ` + predicate + ")"
			p, err := b.plan(t, call+","+call)
			require.NoError(t, err)
			require.Equal(t, want, b.filters)
			require.Len(t, p.aggregates, want)
			require.Len(t, p.inputs, 1)
		})
	}
}

func TestRealFilter(t *testing.T) {
	for _, threshold := range []string{"1.0", "1", "1.25"} {
		b := &numbers{}
		filter := " FILTER(WHERE price>" + threshold + ")"
		p, err := b.plan(t, "count(*)"+filter+",sum(price)"+filter)
		require.NoError(t, err)
		require.NoError(t, p.Init(nil))
		for _, b.n = range []int64{2, 3, 4, 5} {
			require.NoError(t, p.Add(nil))
		}
		require.Equal(t, int64(2), p.FrameValue())
		require.Equal(t, 4.0, p.fields[1].Read())
	}
}

func TestIntegerColumns(t *testing.T) {
	field := func(name string) record.Expression {
		return record.Expression{Name: name, Integer: func(*table.RowReader) (int64, bool) { return 0, true }}
	}
	p := Plan{keys: []record.Expression{field("a"), field("b")}, inputs: []inputSlot{{Expression: field("n")}}, aggregates: []aggregate{{input: 0, filter: &inputFilter{}}}}
	require.Nil(t, p.integerColumns())
	p.aggregates = append(p.aggregates, aggregate{input: 0})
	require.Equal(t, []string{`"a":`, `"b":`, `"n":`}, p.integerColumns())
	p.keys[1] = field(`a"b`)
	require.Nil(t, p.integerColumns())
}

func projectionTable(t *testing.T, schema table.Schema) *table.Table {
	t.Helper()
	server := mock.New("example", "us-east-1")
	t.Cleanup(server.Close)
	key := aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3")
	store, err := table.New("s3://example/projection", table.WithBucket(s3.NewBucket(key, "example")))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	items, err := store.Open(t.Context(), "readings", schema)
	require.NoError(t, err)
	return items
}

func TestOrderedText(t *testing.T) {
	items := projectionTable(t, table.Schema{"tag": "TEXT"})
	b := new(numbers)
	p, err := b.plan(t, "group_concat(tag,__table_order() OVER (ORDER BY n))")
	require.NoError(t, err)
	p.inputs[0].Name = "tag"
	var reader table.RowReader
	for i, tag := range []string{"last", "first"} {
		r, receipt := items.Insert(t.Context(), func(r *table.Row) error { return r.Set("tag", tag) })
		require.NoError(t, receipt.Wait())
		stored, err := items.Read(t.Context(), r.ID())
		require.NoError(t, err)
		reader.Reset(stored)
		b.n = int64(2 - i)
		require.NoError(t, p.Add(&reader))
	}
	out, err := p.Finish(t.Context(), record.Result{}, 0, 1)
	require.NoError(t, err)
	require.Equal(t, []any{"first,last"}, out.Values)
	p.Reset()
	require.Zero(t, p.inputs[0].cached)
}

func TestIntegerProjection(t *testing.T) {
	ctx := t.Context()
	const integer = "INTEGER"
	items := projectionTable(t, table.Schema{"a": integer, "b": integer, "n": integer})
	for _, tc := range []struct {
		doc   string
		keys  int
		reads int
	}{
		{`{"n":9,"a":1}`, 1, 0},
		{`{"n":9,"b":2,"a":1}`, 2, 0},
		{`{"a":1,"b":2}`, 2, 2},
	} {
		r, receipt := items.Insert(ctx, func(r *table.Row) error { return r.UnmarshalJSON([]byte(tc.doc)) })
		require.NoError(t, receipt.Wait())
		stored, err := items.Read(ctx, r.ID())
		require.NoError(t, err)
		var reader table.RowReader
		reader.Reset(stored)
		reads := 0
		field := func(name string) record.Expression {
			return record.Expression{Name: name, Kind: kindInteger, Integer: func(r *table.RowReader) (int64, bool) {
				reads++
				return r.Get[int64](name)
			}}
		}
		p := Plan{
			keys:       []record.Expression{field("a"), field("b")}[:tc.keys],
			inputs:     []inputSlot{{Expression: field("n")}},
			aggregates: []aggregate{{input: 0}},
			scratch:    make([]record.Value, tc.keys),
		}
		p.integerFields = p.integerColumns()
		p.rowNumber++ // The fallback must forget the previous input.
		_, fresh := p.lookup(&reader, p.scratch)
		require.True(t, fresh)
		require.Equal(t, tc.reads, reads)
		require.Equal(t, tc.reads == 0, p.inputs[0].rowNumber == p.rowNumber)
		require.Equal(t, int64(1), p.scratch[0].Int)
		if p.inputs[0].rowNumber == p.rowNumber {
			require.Equal(t, int64(9), p.inputs[0].cached.Int)
		}
	}
}

func TestSingleDistinct(t *testing.T) {
	b := new(numbers)
	for query, want := range map[string]int64{"count(distinct n)": 3, "count(distinct tag)": 2} {
		p, err := b.plan(t, query)
		require.NoError(t, err)
		for range 2 {
			require.NoError(t, p.Init(&limit.Meter{Options: limit.Options{MaxGroups: int(want)}}))
			for _, b.n = range []int64{1, 2, 3, 3} {
				require.NoError(t, p.Add(nil))
			}
			require.Equal(t, want, p.FrameValue())
			b.n = 4
			require.ErrorContains(t, p.Add(nil), "groups")
			p.Reset()
			require.Empty(t, p.distinctInts.plain)
			require.Empty(t, p.distinctText.plain)
		}
	}
}

func TestMixedReducers(t *testing.T) {
	b := &numbers{named: true}
	p, err := b.plan(t, "sum(n),sum(DISTINCT n),count(DISTINCT n),avg(n) FILTER(WHERE n>1),median(n),count(tag)")
	require.NoError(t, err)
	reads := 0
	require.Equal(t, sumInput, p.aggregates[0].direct)
	require.Equal(t, anyInput, p.aggregates[1].direct)
	require.Equal(t, distinctInput, p.aggregates[2].direct)
	require.Equal(t, sumInput, p.aggregates[3].direct)
	require.Equal(t, anyInput, p.aggregates[4].direct)
	p.inputs[0].Integer = func(*table.RowReader) (int64, bool) {
		reads++
		return b.n, true
	}
	for range 2 {
		require.NoError(t, p.Init(nil))
		for _, b.n = range []int64{1, 2, 2, 7} {
			require.NoError(t, p.Add(nil))
		}
		out, err := p.Finish(t.Context(), record.Result{}, 0, 1)
		require.NoError(t, err)
		assert.Equal(t, []any{int64(12), int64(10), int64(3), 11.0 / 3, 2.0, int64(2)}, out.Values)
		require.Equal(t, "7", p.inputs[1].cached.Text)
		p.Reset()
		for i := range p.inputs {
			require.Zero(t, p.inputs[i].cached)
		}
	}
	require.Equal(t, 8, reads)
}

func TestTextExtrema(t *testing.T) {
	items := projectionTable(t, table.Schema{"tag": "TEXT", "n": "INTEGER"})
	b := new(numbers)
	p, err := b.plan(t, "min(tag),max(tag),count(tag),count(*)")
	require.NoError(t, err)
	require.Empty(t, p.TextInput())
	p.inputs[0].Name = "tag"
	require.Equal(t, "tag", p.TextInput())
	p.bindInputs()
	require.NotNil(t, p.block)
	var reader table.RowReader
	for _, tc := range []struct {
		tags []string
		want []any
	}{
		{[]string{"delta", "alpha", "zulu", ""}, []any{"", "zulu", int64(4), int64(5)}},
		{nil, []any{nil, nil, int64(0), int64(1)}},
		{[]string{"tea"}, []any{"tea", "tea", int64(1), int64(2)}},
	} {
		for i := range len(tc.tags) + 1 {
			r, _ := items.Insert(t.Context(), func(r *table.Row) error {
				if i == len(tc.tags) {
					return r.Set("n", int64(1))
				}
				return r.Set("tag", tc.tags[i])
			})
			reader.Reset(r)
			require.NoError(t, p.Add(&reader))
		}
		out, err := p.Finish(t.Context(), record.Result{}, 0, 1)
		require.NoError(t, err)
		require.Equal(t, tc.want, out.Values)
		p.Reset()
	}
}

func TestDistinctOverlap(t *testing.T) {
	for _, size := range []int{32, 5000} {
		var set distinctSet[int64]
		for pass := range 3 {
			for i := range size {
				v := int64(i - size/2)
				require.True(t, set.grouped(i%3, v))
				require.False(t, set.grouped(i%3, v))
			}
			if pass != 0 {
				for i := range size {
					v := int64(i - size/2)
					require.True(t, set.grouped(3, v))
					require.False(t, set.grouped(3, v))
					require.False(t, set.grouped(i%3, v))
				}
			}
			set.reset()
			require.Empty(t, set.first)
			require.Empty(t, set.keys)
		}
	}
}

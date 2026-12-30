package window

import (
	"context"
	"errors"
	"strconv"
	"testing"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRank(t *testing.T) {
	current := 0
	w := Engine{Current: &current, Size: 4}
	for name, want := range map[string][]any{
		"row_number": {int64(1), int64(2), int64(3), int64(4)},
		"rank":       {int64(1), int64(1), int64(1), int64(1)},
		"dense_rank": {int64(1), int64(1), int64(1), int64(1)},
	} {
		t.Run(name, func(t *testing.T) {
			d, err := w.Eval(t.Context(), &ast.Call{Name: &ast.Ident{Name: name}}, &ast.WindowDefinition{})
			require.NoError(t, err)
			assert.Equal(t, want, d.Values)
		})
	}
	rank := &ast.Call{Name: &ast.Ident{Name: "rank"}}
	frame := &ast.WindowDefinition{}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := w.Eval(ctx, rank, frame)
	assert.ErrorIs(t, err, context.Canceled)
	w.Meter = &limit.Meter{Options: limit.Options{MaxBufferedBytes: 1}}
	_, err = w.Eval(t.Context(), rank, frame)
	assert.ErrorContains(t, err, "buffer")
	fresh := Engine{Current: &current, Size: 4, Meter: &limit.Meter{Options: limit.Options{MaxBufferedBytes: 1}}}
	_, err = fresh.Eval(t.Context(), rank, frame)
	assert.ErrorContains(t, err, "buffer")
}

type series struct {
	aggregate.Binder
	current int
}

func (*series) Source() *record.Result { return nil }

func (s *series) Expr(_ context.Context, x ast.Expr) (record.Expression, error) {
	if id, ok := x.(*ast.Ident); ok {
		switch id.Name {
		case "label":
			return record.Expression{Kind: "text", Read: func(*table.RowReader) any { return "value" }}, nil
		case "missing":
			return record.Expression{}, errors.New("unknown column")
		case "v":
			return record.Expression{Kind: "vector"}, nil
		}
	}
	return record.Expression{Kind: "integer", Integer: func(*table.RowReader) (int64, bool) {
		if x.String() == "0" {
			return 0, true
		}
		return int64(s.current + 1), true
	}}, nil
}

func (s *series) Value(x ast.Expr) (any, error) {
	return strconv.ParseInt(x.String(), 10, 64)
}

func TestWindowMemory(t *testing.T) {
	for query, budget := range map[string]int64{
		"rank() OVER (ORDER BY label)": 3 * 48,
		"sum(n) OVER ()":               3 * (8 + 16),
	} {
		t.Run(query, func(t *testing.T) {
			call, ok := ast.MustParseExprString(query).(*ast.Call)
			require.True(t, ok)
			s := new(series)
			m := &limit.Meter{Options: limit.Options{MaxBufferedBytes: budget}}
			w := Engine{Current: &s.current, Size: 3, Binder: s, Meter: m}
			_, err := w.Eval(t.Context(), call, call.Over.Definition)
			require.ErrorContains(t, err, "buffer exceeds")
		})
	}
}

func TestFrameStorage(t *testing.T) {
	// Each moving frame holds one accumulator and one five-byte string.
	// Only the output strings, sort keys and row positions survive the frame.
	call, ok := ast.MustParseExprString("group_concat(label) OVER (ORDER BY n ROWS BETWEEN CURRENT ROW AND CURRENT ROW)").(*ast.Call)
	require.True(t, ok)
	s := new(series)
	m := &limit.Meter{}
	w := Engine{Current: &s.current, Size: 3, Binder: s, Meter: m}
	for i := 1; i <= 2; i++ {
		retained := int64(3*(8+40) + i*3*(16+5))
		m.Options.MaxBufferedBytes = retained + 96 + 5
		out, err := w.Eval(t.Context(), call, call.Over.Definition)
		require.NoError(t, err)
		require.Equal(t, []any{"value", "value", "value"}, out.Values)
		require.Equal(t, retained, m.Memory)
		require.Equal(t, m.Options.MaxBufferedBytes, m.Peak)
	}
}

func TestFrames(t *testing.T) {
	for query, want := range map[string][]any{
		"rank() OVER (PARTITION BY 0 ORDER BY 0)":                                          {int64(1), int64(1), int64(1)},
		"lag(n, 2, 0) OVER (ORDER BY n)":                                                   {int64(0), int64(0), int64(1)},
		"lead(n) OVER (ORDER BY n DESC)":                                                   {nil, int64(1), int64(2)},
		"first_value(n) OVER (ORDER BY n ROWS 1 PRECEDING)":                                {int64(1), int64(1), int64(2)},
		"last_value(n) OVER (ORDER BY n ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)": {int64(3), int64(3), nil},
		"sum(n) OVER (ORDER BY n ROWS BETWEEN 1 PRECEDING AND 1 FOLLOWING)":                {int64(3), int64(6), int64(5)},
		"rank() OVER (ORDER BY 0 ROWS CURRENT ROW)":                                        {int64(1), int64(1), int64(1)},
		"dense_rank() OVER (ORDER BY 0 ROWS CURRENT ROW)":                                  {int64(1), int64(1), int64(1)},
		"row_number() OVER (ORDER BY 0 ROWS CURRENT ROW)":                                  {int64(1), int64(2), int64(3)},
		"sum(n) OVER (ORDER BY 0 ROWS CURRENT ROW)":                                        {int64(1), int64(2), int64(3)},
		"last_value(n) OVER (ORDER BY 0)":                                                  {int64(3), int64(3), int64(3)},
		"sum(n) OVER (ORDER BY 0)":                                                         {int64(6), int64(6), int64(6)},
		"sum(n) OVER ()":                                                                   {int64(6), int64(6), int64(6)},
	} {
		t.Run(query, func(t *testing.T) {
			got, err := eval(t, query)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		})
	}
}

func TestWindowErrors(t *testing.T) {
	for query, want := range map[string]string{
		"rank() OVER (PARTITION BY missing)":          "unknown column",
		"rank() OVER (ORDER BY v)":                    "order vectors",
		"lag(missing) OVER ()":                        "unknown column",
		"count(DISTINCT n) OVER ()":                   "invalid window",
		"rank(n) OVER ()":                             "no arguments",
		"first_value(n,1) OVER ()":                    "invalid arguments",
		"lag(n,-1) OVER ()":                           "nonnegative",
		"lead(n,1.5) OVER ()":                         "invalid syntax",
		"unknown(n) OVER ()":                          "unsupported window",
		"sum(*) OVER ()":                              "COUNT(*)",
		"sum(n) OVER (ORDER BY n RANGE 1 PRECEDING)":  "ROWS frame",
		"sum(n) OVER (ORDER BY n ROWS 1.5 PRECEDING)": "invalid syntax",
		"rank() OVER (ORDER BY n COLLATE unknown)":    "unsupported collation",
	} {
		t.Run(query, func(t *testing.T) {
			_, err := eval(t, query)
			assert.ErrorContains(t, err, want)
		})
	}
}

func eval(t *testing.T, query string) ([]any, error) {
	t.Helper()
	x, err := ast.ParseExprString(query)
	require.NoError(t, err)
	call, ok := x.(*ast.Call)
	require.True(t, ok)
	s := new(series)
	w := Engine{Current: &s.current, Size: 3, Binder: s, Meter: &limit.Meter{Verbose: true}}
	out, err := w.Eval(t.Context(), call, call.Over.Definition)
	return out.Values, err
}

func TestOrderReuse(t *testing.T) {
	for order, passes := range map[string]int64{`"n?"`: 1, `"n?" + ?`: 2} {
		t.Run(order, func(t *testing.T) {
			s := new(series)
			w := Engine{Current: &s.current, Size: 3, Binder: s, Meter: new(limit.Meter)}
			call, ok := ast.MustParseExprString("rank() OVER (ORDER BY " + order + ")").(*ast.Call)
			require.True(t, ok)
			require.NoError(t, w.order(t.Context(), call.Over.Definition))
			first := w.Meter.Memory
			require.Positive(t, first)
			require.NoError(t, w.order(t.Context(), call.Over.Definition))
			assert.Equal(t, passes*first, w.Meter.Memory)
		})
	}
}

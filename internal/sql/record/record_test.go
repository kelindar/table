package record

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/limit"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestJSONOrdering(t *testing.T) {
	for _, tc := range []struct {
		i    int64
		f    float64
		want int
	}{
		{math.MinInt64, -1 << 63, 0}, {math.MaxInt64, 1 << 63, -1}, {0, math.Copysign(0, -1), 0},
		{2, 1.5, 1}, {1, 1.5, -1}, {-2, -1.5, -1}, {-1, -1.5, 1}, {1, 1, 0}, {9007199254740993, 9007199254740992, 1},
	} {
		i, f := ScalarValue(tc.i), ScalarValue(tc.f)
		assert.Equal(t, tc.want, Direction{}.Compare(&i, &f))
		assert.Equal(t, -tc.want, Direction{}.Compare(&f, &i))
		assert.Equal(t, tc.want == 0, i.Key(false) == f.Key(false))
		assert.Equal(t, tc.want == 0, bytes.Equal(i.AppendKey(nil, false), f.AppendKey(nil, false)))
	}
}

func TestNumericTarget(t *testing.T) {
	integer := Expression{Integer: func(*table.RowReader) (int64, bool) { panic("unexpected read") }}
	number := Expression{Number: func(*table.RowReader) (float64, bool) { panic("unexpected read") }}
	for _, tc := range []struct {
		value         any
		asInt, asReal bool
	}{
		{nil, false, false},
		{int64(math.MaxInt64), true, false},
		{int64(math.MinInt64), true, true},
		{float64(1 << 63), false, true},
		{-0.5, false, true},
		{42.0, true, true},
	} {
		i, f, ok := integer.NumericTarget(tc.value)
		assert.Equal(t, tc.asInt, ok)
		if original, isReal := tc.value.(float64); isReal {
			assert.Equal(t, original, f)
		}
		other, _, ok := number.NumericTarget(tc.value)
		assert.Equal(t, tc.asReal, ok)
		if original, isInt := tc.value.(int64); isInt {
			assert.Equal(t, original, other)
			assert.Equal(t, original, i)
		}
	}
}

func TestValues(t *testing.T) {
	for kind, x := range map[string]any{
		"null": nil, "integer": int64(-5), "number": 3.5, "boolean": true, "date": time.Unix(123, 456).UTC(),
		"text": "a\"b", "blob": []byte{0, 255}, "vector": []float32{0, -1, 1.25},
	} {
		t.Run(kind, func(t *testing.T) {
			v := ScalarValue(x)
			assert.Equal(t, x, v.Result(kind))
			assert.Equal(t, x, v.Result("scalar"))
			want, err := json.Marshal(x)
			require.NoError(t, err)
			data, err := v.AppendJSON(nil, kind)
			require.NoError(t, err)
			assert.JSONEq(t, string(want), string(data))
		})
	}
	data, err := ScalarValue([]byte("[1]")).AppendJSON(nil, "json")
	require.NoError(t, err)
	assert.Equal(t, "[1]", string(data))
}

func TestCells(t *testing.T) {
	var row table.RowReader
	assert.True(t, Expression{Kind: "vector", Name: "v"}.Missing(&row))
	for _, kind := range []string{textKind, blobKind} {
		field := Expression{Kind: kind, Name: "tag"}
		assert.True(t, field.BorrowedKey())
		assert.True(t, field.Missing(&row))
		assert.False(t, ReadValue(field, &row).Valid)
		assert.Equal(t, ReadValue(field, &row), field.Borrow(&row))
	}
	computed := Expression{Kind: blobKind, Read: func(*table.RowReader) any { return []byte{1, 2} }}
	assert.False(t, computed.BorrowedKey())
	assert.Equal(t, []byte{1, 2}, ReadValue(computed, &row).Result(blobKind))

	for _, ok := range []bool{false, true} {
		integer := Expression{Integer: func(*table.RowReader) (int64, bool) { return 1, ok }}
		number := Expression{Number: func(*table.RowReader) (float64, bool) { return 2, ok }}
		text := Expression{Read: func(*table.RowReader) any { return "ok" }}
		var out Result
		out.AppendRow(nil, []Expression{integer, number, text})
		assert.Equal(t, !ok, integer.Missing(nil))
		assert.Equal(t, !ok, number.Missing(nil))
		assert.False(t, text.Missing(nil))
		assert.Equal(t, []any{ReadValue(integer, nil).Result("integer"), ReadValue(number, nil).Result("number"), ReadValue(text, nil).Result("text")}, out.Values)
	}
}

func TestOrdering(t *testing.T) {
	for _, tc := range []struct {
		x       string
		want    int
		invalid bool
	}{
		{"+2", 1, false}, {"-2", -1, true}, {"3", -1, true}, {"1.0", -1, false}, {"x", -1, false},
	} {
		x, err := ast.ParseExprString(tc.x)
		require.NoError(t, err)
		pos, err := Position(x, 2)
		assert.Equal(t, tc.invalid, err != nil)
		assert.Equal(t, tc.want, pos)
	}
	for _, name := range []string{"binary", "nocase", "unknown"} {
		x, err := ast.ParseExprString("x COLLATE " + name)
		require.NoError(t, err)
		var dir Direction
		_, pos, err := dir.Resolve(&ast.OrderingTerm{X: x, Desc: ast.Pos{Line: 1, Column: 1}}, []string{"a", "b"}, nil, nil)
		assert.Equal(t, name == "unknown", err != nil)
		assert.Equal(t, -1, pos)
		assert.Equal(t, name == "nocase", dir.NoCase)
		a, b := ScalarValue("A"), ScalarValue("a")
		assert.Equal(t, dir.NoCase, dir.Compare(&a, &b) == 0)
		assert.Equal(t, 1, dir.Compare(&Value{}, &a))
		assert.Equal(t, -1, dir.Compare(&a, &Value{}))
		assert.Zero(t, dir.Compare(&Value{}, &Value{}))
	}
}

func TestSortTuples(t *testing.T) {
	var n int64
	order := Order{
		{Expression: Expression{Read: func(*table.RowReader) any { return "same" }}},
		{Expression: Expression{Integer: func(*table.RowReader) (int64, bool) { return n, true }}, Direction: Direction{Desc: true}},
	}
	var keys []Value
	for _, n = range []int64{1 << 60, 1<<60 + 1, 1<<60 - 1} {
		keys = order.Append(keys, nil)
	}
	offsets := []int{0, 2, 4}
	m := &limit.Meter{Verbose: true}
	Sort(m, offsets, func(a, b int) int { return order.Compare(keys, a, b) })
	assert.Equal(t, []int{2, 0, 4}, offsets)
	assert.Equal(t, 3, m.Sorted)
	assert.Zero(t, order.Compare(keys, 0, 0))
}

func TestProjectionLabels(t *testing.T) {
	names, kinds := Columns(4)
	for _, tc := range []struct {
		sql, name, want string
	}{
		{"SELECT n AS number", "n", "number"},
		{"SELECT n", "stored", "stored"},
		{"SELECT n", "", "n"},
		{"SELECT 3 + 4", "", "3 + 4"},
	} {
		stmt, err := ast.NewParser(strings.NewReader(tc.sql)).ParseStatement()
		require.NoError(t, err)
		selectStmt, ok := stmt.(*ast.SelectStatement)
		require.True(t, ok)
		names = append(names, ColumnName(selectStmt.Columns[0], tc.name))
		kinds = append(kinds, "integer")
		assert.Equal(t, tc.want, names[len(names)-1])
	}
	names = append(names, "extra")
	assert.Len(t, names, 5)
	assert.Equal(t, "integer", kinds[0])
}

func TestKeyBytes(t *testing.T) {
	key := []Value{ScalarValue("猫"), ScalarValue(int64(42)), {}, ScalarValue([]byte{1, 2})}
	assert.Equal(t, int64(165), KeyBytes(key))
	assert.Zero(t, KeyBytes(nil))
}

func TestKeyBudget(t *testing.T) {
	var seen KeySet
	m := &limit.Meter{Options: limit.Options{MaxGroups: 1, MaxBufferedBytes: 51}}
	fresh, err := seen.Add(ScalarValue("Cat").Key(true), m)
	require.NoError(t, err)
	assert.True(t, fresh)
	assert.Equal(t, int64(51), m.Memory)

	fresh, err = seen.Add(ScalarValue("CAT").Key(true), m)
	require.NoError(t, err)
	assert.False(t, fresh)
	fresh, err = seen.Add(ScalarValue("dog"), m)
	assert.ErrorContains(t, err, "exceeds 1 groups")
	assert.False(t, fresh)
	assert.Len(t, seen, 1)
	assert.Equal(t, int64(51), m.Memory)
	assert.Zero(t, m.Groups)
}

func TestSortCollation(t *testing.T) {
	var c Collations
	c.Set(0, 2, 0)
	assert.Nil(t, c)
	assert.Zero(t, c.At(1))
	c.Set(1, 2, expr.NoCase)
	for query, fold := range map[string]bool{"1": false, "2": true, "tag": true, "(tag COLLATE BINARY)": false} {
		term := &ast.OrderingTerm{X: ast.MustParseExprString(query)}
		var d Direction
		_, pos, err := d.Resolve(term, []string{"id", "tag"}, c, nil)
		require.NoError(t, err)
		assert.GreaterOrEqual(t, pos, 0)
		assert.Equal(t, fold, d.NoCase, query)
	}
}

func TestInheritedCollation(t *testing.T) {
	source := &Result{Columns: []string{"tag"}, Collations: Collations{expr.NoCase}}
	for query, fold := range map[string]bool{"(tag)": true, "tag COLLATE BINARY": false, "other": false, "tag||''": false} {
		term := &ast.OrderingTerm{X: ast.MustParseExprString(query)}
		var d Direction
		_, pos, err := d.Resolve(term, []string{"id"}, nil, source)
		require.NoError(t, err)
		assert.Equal(t, -1, pos)
		assert.Equal(t, fold, d.NoCase, query)
	}
}

func TestMixedKeys(t *testing.T) {
	for _, pair := range [][2]any{{1.25, 1.5}, {int64(5), "0"}} {
		a, b := ScalarValue(pair[0]), ScalarValue(pair[1])
		assert.Negative(t, Direction{}.Compare(&a, &b))
		assert.Positive(t, Direction{Desc: true}.Compare(&a, &b))
	}
	assert.Equal(t, []byte{0}, Value{}.AppendKey(nil, false))
}

type orderSource map[string]string

func (orderSource) Source() *Result { return nil }
func (s orderSource) Expr(_ context.Context, x ast.Expr) (Expression, error) {
	name := x.String()
	if id, ok := x.(*ast.Ident); ok {
		name = id.Name
	}
	if kind, ok := s[name]; ok {
		return Expression{Name: name, Kind: kind}, nil
	}
	return Expression{}, fmt.Errorf("unknown input %s", name)
}

func TestOrderBinding(t *testing.T) {
	src := orderSource{"n": integerKind, "v": vectorKind, "1": integerKind}
	out := Result{Columns: []string{"alias"}, Collations: Collations{expr.NoCase}}
	fields := []Expression{{Name: "projected", Kind: textKind}}
	term := func(x string) *ast.OrderingTerm { return &ast.OrderingTerm{X: ast.MustParseExprString(x)} }
	spec := ast.WindowDefinition{OrderingTerms: []*ast.OrderingTerm{term("n"), term("1")}}
	var order Order
	pos, err := order.Bind(t.Context(), src, &spec, &out, fields)
	require.NoError(t, err)
	require.Zero(t, pos)
	require.Equal(t, "projected", order[1].Name)
	require.True(t, order[1].NoCase)
	// Rebinding a window must treat the same numeric token as a constant
	// and must not inherit the previous output column's collation.
	spec.Partitions = []ast.Expr{ast.MustParseExprString("n")}
	spec.OrderingTerms = spec.OrderingTerms[1:]
	pos, err = order.Bind(t.Context(), src, &spec, &Result{}, nil)
	require.NoError(t, err)
	require.Equal(t, -1, pos)
	require.Equal(t, "1", order[1].Name)
	require.False(t, order[1].NoCase)
	for _, tc := range []struct {
		x      string
		window bool
		want   string
	}{
		{"2", false, "outside"}, {"missing", false, "unknown input"}, {"n COLLATE NOCASE", false, "requires text"}, {"v", false, "sort vectors"}, {"v", true, "order vectors"},
	} {
		t.Run(tc.x, func(t *testing.T) {
			spec := ast.WindowDefinition{OrderingTerms: []*ast.OrderingTerm{term(tc.x)}}
			result, projection := out, fields
			if tc.window {
				result, projection = Result{}, nil
			}
			_, err := order.Bind(t.Context(), src, &spec, &result, projection)
			require.ErrorContains(t, err, tc.want)
		})
	}
}

func TestTopPages(t *testing.T) {
	values := []int{9, 2, 8, 2, 0, 3, 7, 1, 5}
	want := slices.Clone(values)
	slices.Sort(want)
	for k := 1; k <= len(values)+1; k++ {
		top := Top[int]{Limit: k}
		slots := make([]int, k+1)
		compare := func(i, j int) int { return cmp.Compare(slots[i], slots[j]) }
		for _, v := range values {
			slots[top.Next] = v
			if len(top.Ranks) < k || compare(top.Next, top.Ranks[0]) < 0 {
				top.Push(top.Next+1, compare)
			}
			require.NotContains(t, top.Ranks, top.Next)
		}
		m := &limit.Meter{Verbose: true}
		require.Empty(t, top.Page(m, k, 1, compare))
		require.Zero(t, m.Sorted)
		got := make([]int, 0, k)
		for _, i := range top.Page(m, 0, math.MaxInt, compare) {
			got = append(got, slots[i])
		}
		require.Equal(t, want[:min(k, len(want))], got)
		require.Equal(t, len(got), m.Sorted)
	}
}

func TestScanKey(t *testing.T) {
	var key ScanKey
	var row table.RowReader
	f := Expression{Name: "phrase", Kind: textKind}
	_, ok := key.Text(&row, f.Name)
	require.False(t, ok)
	// Cached NULL is a hit. Neither lookup needs a reader.
	_, ok = key.Text(nil, f.Name)
	require.False(t, ok)
	require.False(t, key.Borrow(&f, nil).Valid)

	key.Value = Value{Text: "cached", Valid: true}
	require.Equal(t, "cached", key.Borrow(&f, nil).Text)
	other := Expression{Name: "_id", Kind: textKind}
	require.Equal(t, Value{Valid: true}, key.Borrow(&other, &row))
	key.Name = ""
	require.False(t, key.Borrow(&f, &row).Valid)
}

func TestReusable(t *testing.T) {
	for sql, want := range map[string]bool{
		`n > 0`:              true,
		`"a""?" = 'it''s ?'`: true,
		`"x'?" = '"?'`:       true,
		`"a""?" = ?`:         false,
		`? = '?'`:            false,
		`'it''s ?' = ?`:      false,
	} {
		x := ast.MustParseExprString(sql)
		assert.Equal(t, want, Reusable(x.String()), sql)
	}
}

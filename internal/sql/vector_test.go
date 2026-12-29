package sql

import (
	"database/sql/driver"
	"math"
	"testing"

	"github.com/kelindar/table"
	ast "github.com/rqlite/sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	activeField = "active"
	hiddenField = "hidden"
	booleanType = "BOOLEAN"
	vectorPair  = "VECTOR8(2)"
	floatPair   = "VECTOR16(2)"
)

func TestDistanceInput(t *testing.T) {
	d := distanceInput{arg: []float32{1, 2}}
	assert.True(t, d.equal([]float32{1, 2}))
	assert.False(t, d.equal([]float32{1, 3}))
	assert.False(t, d.equal("text"))
	d.arg = "text"
	assert.True(t, d.equal("text"))
	assert.False(t, d.equal([]float32{1, 2}))
}

func TestVectorProjection(t *testing.T) {
	ctx := t.Context()
	engine, _ := testEngine(t)
	docs, err := engine.Store.Open(ctx, "docs", table.Schema{"id": integerType, "v": floatPair, "w": vectorPair})
	require.NoError(t, err)
	for id, vec := range [][]float32{{3, 4}, {0, 0}, nil} {
		_, receipt := docs.Insert(ctx, func(row *table.Row) error {
			if err := row.Set("id", id); err != nil || vec == nil {
				return err
			}
			if err := row.Set("v", vec); err != nil {
				return err
			}
			return row.Set("w", vec)
		})
		require.NoError(t, receipt.Wait())
	}
	stmt := mustParse(t, `SELECT vector_dimensions(v),vector_dimensions(w),vector_norm(v),vector_normalize(v),
		dot_product(v,?),l2_distance(v,?),cosine_similarity(v,?)
		FROM docs ORDER BY id`)
	arg := driver.NamedValue{Value: []float32{3, 4}}
	out, err := stmt.Run(ctx, engine, []driver.NamedValue{arg, arg, arg}, true)
	require.NoError(t, err)
	if out.Release != nil {
		defer out.Release()
	}
	require.Len(t, out.Values, 21)
	assert.Equal(t, []any{int64(2), int64(2), 5.0, []float32{0.6, 0.8}, 25.0, 0.0}, out.Values[:6])
	assert.InDelta(t, 1.0, out.Values[6], 1e-6)
	assert.Equal(t, []any{int64(2), int64(2), 0.0, nil, 0.0, 5.0, nil}, out.Values[7:14])
	assert.Equal(t, make([]any, 7), out.Values[14:])
}

func TestVectorArguments(t *testing.T) {
	engine, _ := testEngine(t)
	_, err := engine.Store.Open(t.Context(), "docs", table.Schema{"v": floatPair})
	require.NoError(t, err)
	for _, tc := range []struct {
		expr string
		arg  any
	}{
		{"dot_product(v,?)", []float32{1}},
		{"l2_distance(v,?)", []float32{1, float32(math.Inf(1))}},
		{"cosine_distance(v,?)", []float32{0, 0}},
		{"cosine_similarity(v,?)", "no embedder"},
		{"vector_norm(?)", 1},
	} {
		stmt := mustParse(t, "SELECT "+tc.expr+" FROM docs")
		_, err := stmt.Run(t.Context(), engine, []driver.NamedValue{{Value: tc.arg}}, true)
		assert.Error(t, err, tc.expr)
	}
}

func TestVectorNulls(t *testing.T) {
	engine, _ := testEngine(t)
	docs, err := engine.Store.Open(t.Context(), "docs", table.Schema{"v": floatPair})
	require.NoError(t, err)
	for _, v := range [][]float32{nil, {1, 0}} {
		_, receipt := docs.Insert(t.Context(), func(row *table.Row) error {
			if v == nil {
				return nil
			}
			return row.Set("v", v)
		})
		require.NoError(t, receipt.Wait())
	}
	for _, fn := range []string{"cosine_similarity", "cosine_distance", "dot_product"} {
		stmt := mustParse(t, "SELECT count(*) FROM docs WHERE "+fn+"(v,?)>=0")
		out, err := stmt.Run(t.Context(), engine, []driver.NamedValue{{Value: []float32{1, 0}}}, true)
		require.NoError(t, err)
		assert.Equal(t, []any{int64(1)}, out.Values)
	}
	for _, q := range []string{"SELECT dot_product(v) FROM docs", "SELECT vector_norm(DISTINCT v) FROM docs"} {
		_, err := runSQL(t, engine, q)
		assert.Error(t, err)
	}
	validate := mustParse(t, "EXPLAIN VALIDATE SELECT cosine_similarity(v,?) FROM docs")
	_, err = validate.Run(t.Context(), engine, []driver.NamedValue{{Value: "probe"}}, true)
	assert.NoError(t, err)
}

func TestVectorPredicate(t *testing.T) {
	b := binder{schema: table.Schema{"v": floatPair}}
	for _, call := range []string{"cosine_similarity(v,?)", "cosine_distance(v,?)", "l2_distance(v,?)"} {
		x := ast.MustParseExprString(call)
		b.args = []driver.NamedValue{{Value: []float32{1, 2}}}
		field, err := b.Expr(t.Context(), x)
		require.NoError(t, err)
		assert.Nil(t, field.Value(&table.RowReader{}))
	}
}

func TestFilteredTopK(t *testing.T) {
	ctx := t.Context()
	e, srv := testEngine(t)
	srv.SetRequestLogging(false)
	docs, err := e.Store.Open(ctx, "docs", table.Schema{"n": integerType, activeField: booleanType, hiddenField: booleanType, "v": floatPair})
	require.NoError(t, err)
	seedRanking(t, docs)
	stmt := mustPrepare(t, `SELECT n FROM docs WHERE (active AND hidden=false) ORDER BY cosine_distance(v,?) LIMIT 3 OFFSET 1`)
	args := []driver.NamedValue{{Value: []float32{1, 0}}}
	out, err := stmt.Run(ctx, e, args, true)
	require.NoError(t, err)
	require.Equal(t, []any{int64(4), int64(8), int64(14)}, out.Values)
	if out.Release != nil {
		out.Release()
	}
	for _, tc := range []struct {
		where string
		want  int64
	}{
		{"active AND hidden=false AND n<20", 5},
		{"active OR hidden=false", 1571},
		{"active AND n=1", 0},
	} {
		t.Run(tc.where, func(t *testing.T) {
			got := mustRun(t, e, "SELECT count(*) FROM docs WHERE "+tc.where)
			require.Equal(t, tc.want, got.Values[0])
		})
	}
}

func seedRanking(t *testing.T, docs *table.Table) {
	ctx := t.Context()
	for i := range 2050 {
		_, receipt := docs.Insert(ctx, func(r *table.Row) error {
			require.NoError(t, r.Set("n", i))
			require.NoError(t, r.Set(activeField, i%2 == 0))
			if i%5 != 0 {
				require.NoError(t, r.Set(hiddenField, i%3 == 0))
			}
			return r.Set("v", []float32{1, float32(i)})
		})
		if i == 2049 {
			require.NoError(t, receipt.Wait())
		}
	}
}

func TestBitmapBinding(t *testing.T) {
	e, srv := testEngine(t)
	srv.SetRequestLogging(false)
	docs, err := e.Store.Open(t.Context(), "docs", table.Schema{"n": integerType, activeField: booleanType, hiddenField: booleanType, "v": floatPair})
	require.NoError(t, err)
	seedRanking(t, docs)
	stmt := mustPrepare(t, "SELECT count(*),count(*) FILTER (WHERE hidden) FROM docs WHERE active=?")
	for _, flag := range []bool{true, false, true} {
		out, err := stmt.Run(t.Context(), e, []driver.NamedValue{{Value: flag}}, true)
		require.NoError(t, err)
		var hidden int64
		for i := range 2050 {
			if (i%2 == 0) == flag && i%5 != 0 && i%3 == 0 {
				hidden++
			}
		}
		require.Equal(t, []any{int64(1025), hidden}, out.Values)
	}
	// Only row zero overflows. Its missing hidden field must not suppress an earlier error.
	const overflow = "abs(-9223372036854775808+n)>0"
	filtered := mustPrepare(t, "SELECT n,count(*) FROM docs WHERE "+overflow+" AND hidden GROUP BY n")
	_, err = filtered.Run(t.Context(), e, nil, true)
	require.ErrorContains(t, err, "overflow")
	_, err = runSQL(t, e, "SELECT count(*) FROM docs WHERE "+overflow+" AND hidden")
	require.ErrorContains(t, err, "overflow")
	_, err = runSQL(t, e, "SELECT count(*) FROM docs WHERE hidden AND "+overflow)
	require.NoError(t, err)
}

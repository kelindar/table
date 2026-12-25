package table

import (
	"context"
	"encoding/json/jsontext"
	"math"
	"strconv"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func mustFields(s Schema) fields {
	_, defs, err := s.compile()
	if err != nil {
		panic(err)
	}
	return defs
}

const legacyVectorType = "VECTOR(2)"

func TestSchemaTypes(t *testing.T) {
	for _, decl := range []string{"ENUM", "enum()", "ENUM('a',)", "ENUM('a','a')", "ENUM('x' 'y')", "ENUM('a)", "ENUM(a)", "ENUM('a')x", "enum('a','\xff')", "vector", legacyVectorType, "VECTOR64(2)", "vector32(0)", "vector(0)", "VECTOR(-1)", "vector(1.5)", "vector(1,2)", "TEXT()", "select"} {
		t.Run(decl, func(t *testing.T) {
			_, _, err := Schema{"field": decl}.compile()
			assert.ErrorIs(t, err, ErrInvalidSchema)
		})
	}
	for _, k := range []Type{TypeText, TypeReal, TypeDateTime, dictionaryText} {
		data, err := codec.Pack(legacySchema, map[string]Type{"a": k})
		require.NoError(t, err)
		s, _, err := decodeSchemaObject(data)
		if k == dictionaryText {
			assert.ErrorIs(t, err, ErrInvalidSchema)
			continue
		}
		require.NoError(t, err)
		assert.Equal(t, []string{"", "TEXT", "REAL", "DATETIME"}[k], s["a"])
		data[10]++
		_, _, err = decodeSchemaObject(data)
		assert.Error(t, err)
	}
}

func TestTypedRows(t *testing.T) {
	ctx := context.Background()
	_, bucket := testBucket(t)
	open := func() *Store {
		s, err := New("s3://table-test/typed", WithBucket(bucket))
		require.NoError(t, err)
		return s
	}
	store := open()
	schema := Schema{"v": " vector32 ( 02 ) ", "s": " text check (s in ('it''s, ok', 'Done')) "}
	tbl, err := store.Open(ctx, "items", schema)
	require.NoError(t, err)
	canonical := Schema{"v": "VECTOR32(2)", "s": "TEXT CHECK (s IN ('it''s, ok','Done'))"}
	assert.Equal(t, canonical, tbl.Schema())
	_, err = store.Open(ctx, "items", canonical)
	require.NoError(t, err)
	for _, other := range []Schema{{"s": "TEXT IN ('Done','it''s, ok')", "v": "VECTOR32(2)"}, {"s": canonical["s"], "v": "VECTOR32(3)"}} {
		_, err = store.Open(ctx, "items", other)
		assert.ErrorIs(t, err, ErrInvalidSchema)
		assert.NotEqual(t, schemaHash(canonical), schemaHash(other))
	}
	input := []float32{1, -2}
	created, receipt := tbl.Insert(ctx, func(r *Row) error {
		if err := r.Set("s", "Done"); err != nil {
			return err
		}
		return r.Set("v", input)
	})
	require.NoError(t, receipt.Wait())
	input[0] = 3
	verify := func(r Row) {
		label, ok := r.Get[string]("s")
		assert.True(t, ok)
		assert.Equal(t, "Done", label)
		v, ok := r.Get[[]float32]("v")
		require.True(t, ok)
		assert.Equal(t, []float32{1, -2}, v)
		v[0] = 9
		a, ok := r.Get[any]("v")
		assert.True(t, ok)
		assert.Equal(t, []float32{1, -2}, a)
		b, ok := r.Get[jsontext.Value]("v")
		assert.True(t, ok)
		assert.JSONEq(t, `"AACAPwAAAMA="`, string(b))
		raw, err := r.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, `{"s":"Done","v":"AACAPwAAAMA="}`, string(raw))
		require.NoError(t, r.UnmarshalJSON(raw))
	}
	verify(created)
	row, err := tbl.Read(ctx, created.ID())
	require.NoError(t, err)
	raw, err := row.decode()
	require.NoError(t, err)
	assert.JSONEq(t, `{"s":1,"v":0}`, string(raw))
	verify(row)
	require.NoError(t, tbl.writeCheckpoint(ctx))
	require.NoError(t, tbl.prune(ctx))
	require.NoError(t, store.Close(ctx))
	store = open()
	tbl, err = store.Open(ctx, "items", nil)
	require.NoError(t, err)
	row, err = tbl.Read(ctx, created.ID())
	require.NoError(t, err)
	verify(row)
	require.NoError(t, store.Close(ctx))
}

func TestTypedValidation(t *testing.T) {
	defs := mustFields(Schema{"s": "TEXT IN ('a','A')", "v": "VECTOR32(1)"})
	r := Row{schema: defs}
	for _, v := range []any{1, "b", jsontext.Value("0")} {
		assert.ErrorIs(t, r.Set("s", v), ErrInvalidValue)
	}
	for _, v := range []any{1, []float32{}, []float32{1, 2}, []float32{float32(math.Inf(1))}, []float32{float32(math.NaN())}, jsontext.Value(`"123"`), jsontext.Value(`"!!!!!!!!"`), jsontext.Value(`"AACAfw=="`)} {
		assert.ErrorIs(t, r.Set("v", v), ErrInvalidValue)
	}
	require.NoError(t, r.UnmarshalJSON([]byte(`{"s":"A","v":"AACAPw=="}`)))
	r.maxValueBytes = 3
	assert.ErrorIs(t, r.Set("v", []float32{1}), ErrTooLarge)
	tbl := Table{fields: defs}
	assert.ErrorIs(t, tbl.validateValue("v", cell{Type: TypeVector32, Text: "bad"}), ErrInvalidSegment)
	for _, n := range []float64{-1, 0.5, 2, math.NaN()} {
		assert.ErrorIs(t, tbl.validateValue("s", cell{Type: dictionaryText, Number: n}), ErrInvalidSegment)
	}
	r = Row{schema: defs, payload: []byte(`{"s":-1}`)}
	_, err := r.MarshalJSON()
	assert.ErrorIs(t, err, ErrInvalidValue)
}

func TestStoredSchema(t *testing.T) {
	stored := Schema{"v": "VECTOR( 02 )", "s": "ENUM('on','off')"}
	canonical, defs, err := decodeSchemaObject(mustPackSchema(t, stored))
	require.NoError(t, err)
	assert.Equal(t, Schema{"v": "VECTOR32(2)", "s": "TEXT CHECK (s IN ('on','off'))"}, canonical)
	// Original vector hashes use the canonical dimension.
	wire := Schema{"v": legacyVectorType, "s": stored["s"]}
	assert.Equal(t, schemaHash(wire), defs.hash(canonical))
	for _, name := range stored {
		_, _, err := Schema{"field": name}.compile()
		assert.ErrorIs(t, err, ErrInvalidSchema, name)
	}
	for _, bad := range []string{"ENUM('a','a')", "VECTOR(0)"} {
		_, _, err := decodeSchemaObject(mustPackSchema(t, Schema{"x": bad}))
		assert.ErrorIs(t, err, ErrInvalidSchema, bad)
	}
}

func TestRowSizeLimit(t *testing.T) {
	schema := Schema{"a": "TEXT", "b": "TEXT"}
	assert.Zero(t, rowSizeLimit(schema, 0))
	assert.Zero(t, rowSizeLimit(schema, -1))
	if strconv.IntSize == 64 {
		for _, size := range []int{math.MaxInt, math.MaxInt / 6, math.MaxInt / 10} {
			assert.Equal(t, int64(math.MaxInt64), rowSizeLimit(schema, size))
		}
	}
}

package integration

import (
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"math"
	"strings"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestVectorLimits(t *testing.T) {
	defs := api.Schema{"a": "VECTOR8(1)", "b": "VECTOR16(1)", "c": "VECTOR4(1)", "d": "VECTOR32(1)"}
	row := editableRow(t, defs)
	for _, tc := range []struct {
		id string
		v  any
	}{
		{"a", []float32{float32(math.NaN())}}, {"a", []float32{float32(math.Inf(1))}},
		{"b", []float32{65536}}, {"b", []float32{float32(math.NaN())}},
		{"c", []float32{float32(math.Inf(-1))}}, {"c", []float64{1}}, {"c", []float32{1, 2}},
		{"d", []float32{float32(math.NaN())}}, {"d", []float32{float32(math.Inf(1))}}, {"d", []float32{1, 2}},
	} {
		assert.ErrorIs(t, row.Set(tc.id, tc.v), api.ErrInvalidValue)
	}
	for _, x := range []float32{0, 1, -127} {
		require.NoError(t, row.Set("a", []float32{x}))
		v, ok := row.Get[[]float32]("a")
		require.True(t, ok)
		assert.InDelta(t, float64(x), float64(v[0]), math.Abs(float64(x))*1e-3)
	}
	for _, tc := range []struct {
		id  string
		raw []byte
	}{
		{"a", []byte{0, 0, 0, 0, 1}}, {"a", []byte{0, 0, 128, 63, 128}}, {"b", []byte{0, 124}}, {"c", []byte{0, 0, 128, 127}},
		{"d", []byte{0, 0, 128, 127}},
	} {
		raw := jsontext.Value(`"` + base64.StdEncoding.EncodeToString(tc.raw) + `"`)
		assert.ErrorIs(t, row.Set(tc.id, raw), api.ErrInvalidValue)
	}
	row = limitedRow(t, defs, 18)
	require.NoError(t, row.Set("c", []float32{1}))
	assert.ErrorIs(t, row.Set("a", []float32{1}), api.ErrTooLarge)
}

func TestVectorPrecision(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	const location = "s3://table-test/vector-precision"
	writer := mustStore(t, location, api.WithBucket(bucket))
	items := mustOpen(ctx, t, writer, "items", api.Schema{"v": "VECTOR32(3)"})
	want := []float32{math.Nextafter32(1, 2), math.SmallestNonzeroFloat32, -math.MaxFloat32}
	created, _ := writeValues(ctx, t, items, "", map[string]any{"v": want})
	require.NoError(t, writer.Close(ctx))

	reader := mustStore(t, location, api.WithBucket(bucket))
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	items = mustOpen(ctx, t, reader, "items", nil)
	row := mustRead(ctx, t, items, created.ID())
	got, ok := row.Get[[]float32]("v")
	require.True(t, ok)
	assert.Equal(t, want, got)
	clear(got)
	again, ok := row.Get[[]float32]("v")
	require.True(t, ok)
	assert.Equal(t, want, again)
}

func TestRowLimits(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []api.Option{api.WithBucket(bucket), api.WithMaxObjectBytes(512), api.WithMaxValueBytes(100), api.WithFlushInterval(time.Hour)}
	schema := api.Schema{}
	for _, field := range []string{"a", "b", "c", "d", "e", "f"} {
		schema[field] = textType
	}
	open := func(defs api.Schema) (*api.Store, *api.Table) {
		t.Helper()
		st := mustStore(t, "s3://table-test/row-limits", opts...)
		tbl := mustOpen(ctx, t, st, "items", defs)
		return st, tbl
	}
	writer, table := open(schema)
	created, _ := writeValues(ctx, t, table, "", nil)
	require.NoError(t, writer.Flush(ctx))
	other, concurrent := open(nil)

	// Each writer starts from the same row and adds disjoint, individually valid fields.
	value := strings.Repeat("x", 100)
	for i, field := range []string{"a", "b", "c", "d", "e", "f"} {
		target := table
		if i >= 3 {
			target = concurrent
		}
		writeValues(ctx, t, target, created.ID(), map[string]any{field: value})
	}
	require.NoError(t, writer.Flush(ctx))
	require.NoError(t, other.Flush(ctx))
	for _, target := range []*api.Table{table, concurrent} {
		require.NoError(t, target.Refresh(ctx))
		row := mustRead(ctx, t, target, created.ID())
		checkMergedRow(t, row, schema, value, 512)
	}
	require.NoError(t, writer.Close(ctx))
	require.NoError(t, other.Close(ctx))
	reopened, loaded := open(nil)
	row := mustRead(ctx, t, loaded, created.ID())
	checkMergedRow(t, row, schema, value, 512)
	require.NoError(t, reopened.Close(ctx))
}

func TestRowExpansion(t *testing.T) {
	for _, tc := range []struct {
		kind  string
		value any
	}{
		{textType, strings.Repeat("\x00", 100)},
		{realType, -math.SmallestNonzeroFloat64},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := context.Background()
			store := mustStore(t, "s3://table-test/expansion", api.WithBucket(bucket), api.WithMaxObjectBytes(256), api.WithMaxValueBytes(100))
			table := mustOpen(ctx, t, store, "items", api.Schema{valueField: tc.kind})
			created, _ := writeValues(ctx, t, table, "", map[string]any{valueField: tc.value})
			row := mustRead(ctx, t, table, created.ID())
			actual, ok := row.Get[any](valueField)
			assert.True(t, ok)
			assert.Equal(t, tc.value, actual)
			raw, err := row.MarshalJSON()
			require.NoError(t, err)
			assert.Greater(t, len(raw), 256)
			require.NoError(t, store.Close(ctx))
		})
	}
}

func TestScalarValues(t *testing.T) {
	defs := api.Schema{"n": integerType, "b": booleanType, "j": jsonType, "p": blobType}
	r := editableRow(t, defs)
	t.Run("integer", func(t *testing.T) {
		for _, n := range []int64{math.MinInt64, -1, 0, 1, 1<<53 + 1, math.MaxInt64} {
			require.NoError(t, r.Set("n", n))
			raw, ok := r.Get[jsontext.Value]("n")
			require.True(t, ok)
			require.NoError(t, r.Set("n", raw))
			got, ok := r.Get[int64]("n")
			assert.True(t, ok)
			assert.Equal(t, n, got)
			_, ok = r.Get[int8]("n")
			assert.Equal(t, n >= -128 && n <= 127, ok)
			_, ok = r.Get[uint8]("n")
			assert.Equal(t, n >= 0 && n <= 255, ok)
		}
		for _, v := range []any{1.5, "1", uint64(math.MaxInt64) + 1, jsontext.Value("1.5"), jsontext.Value("9223372036854775808"), jsontext.Value(`"2"`)} {
			assert.ErrorIs(t, r.Set("n", v), api.ErrInvalidValue)
		}
	})
	t.Run("json", func(t *testing.T) {
		for _, v := range []string{`null`, "true", `"text"`, `[1,{"a":2}]`, `1.2345678901234567890123456`} {
			require.NoError(t, r.UnmarshalJSON([]byte(`{"j":`+v+`}`)))
			got, ok := r.Get[[]byte]("j")
			assert.True(t, ok)
			assert.Equal(t, v, string(got))
		}
		require.NoError(t, r.Set("j", []byte(`{"a":1}`)))
		_, ok := r.Get[bool]("j")
		assert.False(t, ok)
		for _, bad := range []any{jsontext.Value(`{"x":1,"x":2}`), []byte(`{}` + `[]`), math.NaN(), make(chan int)} {
			assert.ErrorIs(t, r.Set("j", bad), api.ErrInvalidValue)
		}
		require.NoError(t, r.Set[any]("j", nil))
		raw, ok := r.Get[jsontext.Value]("j")
		assert.True(t, ok)
		assert.Equal(t, "null", string(raw))
	})
	t.Run("booleans and bytes", func(t *testing.T) {
		require.NoError(t, r.Set("b", true))
		assert.ErrorIs(t, r.Set("b", 1), api.ErrInvalidValue)
		assert.ErrorIs(t, r.Set("b", jsontext.Value("0")), api.ErrInvalidValue)
		assert.ErrorIs(t, r.Set("p", "a string"), api.ErrInvalidValue)
		assert.ErrorIs(t, r.Set("p", jsontext.Value(`"!!"`)), api.ErrInvalidValue)
		r = limitedRow(t, defs, 2)
		require.NoError(t, r.Set("b", true))
		assert.ErrorIs(t, r.Set("p", []byte("abc")), api.ErrTooLarge)
		assert.ErrorIs(t, r.Set("j", true), api.ErrTooLarge)
		assert.ErrorIs(t, r.UnmarshalJSON([]byte(`{"b":false,"j":[1]}`)), api.ErrTooLarge)
		b, ok := r.Get[bool]("b")
		assert.True(t, ok)
		assert.True(t, b)
	})

}

func checkMergedRow(t *testing.T, row api.Row, schema api.Schema, value string, maxBytes int64) {
	t.Helper()
	for field := range schema {
		actual, ok := row.Get[string](field)
		assert.True(t, ok, field)
		assert.Equal(t, value, actual, field)
	}
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.Greater(t, int64(len(raw)), maxBytes)
	assert.NoError(t, row.UnmarshalJSON(raw))
}

func TestRowReader(t *testing.T) {
	defs := api.Schema{nameField: textType, "x.y": realType, "n": integerType, "doc": jsonType}
	first := storedRow(t, defs, `{"name":"first","x.y":2.5,"n":9223372036854775807,"doc":1.5}`)
	var reader api.RowReader
	reader.Reset(first)
	assert.Equal(t, first.ID(), reader.ID())
	raw, found := reader.Get[gjson.Result]("doc")
	require.True(t, found)
	assert.Equal(t, 1.5, raw.Float())
	text, ok := reader.BorrowText(nameField)
	require.True(t, ok)
	assert.Equal(t, "first", text)
	value, ok := reader.Get[float64]("x.y")
	assert.True(t, ok)
	assert.Equal(t, 2.5, value)
	num, ok := reader.Get[int64]("n")
	assert.True(t, ok)
	assert.Equal(t, int64(math.MaxInt64), num)
	v, ok := reader.Get[float64]("doc")
	assert.True(t, ok)
	assert.Equal(t, 1.5, v)
	name, ok := reader.Get[string](nameField)
	assert.True(t, ok)
	reader.Reset(storedRow(t, defs, `{"name":"other"}`))
	_, ok = reader.Get[float64]("x.y")
	assert.False(t, ok)
	assert.Equal(t, "first", name)
	require.NoError(t, first.Set("x.y", 3.5))
	reader.Reset(first)
	value, ok = reader.Get[float64]("x.y")
	assert.True(t, ok)
	assert.Equal(t, 3.5, value)
}

func TestProject(t *testing.T) {
	defs := api.Schema{nameField: textType, "x.y": realType, "n": integerType, "flag": "BOOLEAN", "doc": jsonType}
	first := storedRow(t, defs, `{"name":"before","x.y":2.5,"n":9223372036854775807,"doc":[1],"flag":true}`)
	columns := map[string]int{nameField: 0, "x.y": 1, "n": 2, "doc": 3, "flag": 4, "unmapped": 5, "ignored": 12}
	var reader api.RowReader
	reader.Reset(first)
	dst := make([]any, 6)
	reader.Project(columns, dst)
	for name, index := range columns {
		if index < len(dst) {
			want, _ := first.Get[any](name)
			assert.Equal(t, want, dst[index], name)
		}
	}
	prior := dst[0]
	reader.Reset(storedRow(t, defs, `{"name":"updated projection"}`))
	reader.Project(columns, dst)
	assert.Equal(t, "before", prior)
	assert.Equal(t, []any{"updated projection", nil, nil, nil, nil, nil}, dst)
	require.NoError(t, first.Set("n", 123))
	reader.Reset(first)
	reader.Project(columns, dst)
	assert.Equal(t, int64(123), dst[2])
}

func TestReaderBlob(t *testing.T) {
	var reader api.RowReader
	r := editableRow(t, api.Schema{blobField: blobType, "thumbnail": blobType})
	require.NoError(t, r.Set(blobField, []byte{0, 255}))
	reader.Reset(r)
	data, ok := reader.Get[codec.Blob](blobField)
	require.True(t, ok)
	assert.Equal(t, []byte{0, 255}, data.Bytes)
	_, ok = reader.Get[codec.Blob]("thumbnail")
	assert.False(t, ok)
}

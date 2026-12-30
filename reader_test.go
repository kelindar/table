package table

import (
	"math"
	"testing"

	"github.com/kelindar/table/internal/codec"
	blocks "github.com/kelindar/table/internal/column"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestRowReader(t *testing.T) {
	defs := mustFields(Schema{nameField: textType, "x.y": realType, "n": integerType, "doc": jsonType})
	first := Row{base: blocks.Ref{ID: "first-row"}, schema: defs, payload: codec.Compress([]byte(`{"name":"first","x.y":2.5,"n":9223372036854775807,"doc":1.5}`))}
	var reader RowReader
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
	reader.Reset(Row{schema: defs, payload: codec.Compress([]byte(`{"name":"other"}`))})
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
	defs := mustFields(Schema{nameField: textType, "x.y": realType, "n": integerType, "flag": "BOOLEAN", "doc": jsonType})
	first := Row{schema: defs, payload: codec.Compress([]byte(`{"name":"before","x.y":2.5,"n":9223372036854775807,"doc":[1],"flag":true}`))}
	columns := map[string]int{nameField: 0, "x.y": 1, "n": 2, "doc": 3, "flag": 4, "unmapped": 5, "ignored": 12}
	var reader RowReader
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
	reader.Reset(Row{schema: defs, payload: codec.Compress([]byte(`{"name":"updated projection"}`))})
	reader.Project(columns, dst)
	assert.Equal(t, "before", prior)
	assert.Equal(t, []any{"updated projection", nil, nil, nil, nil, nil}, dst)
	require.NoError(t, first.Set("n", 123))
	reader.Reset(first)
	reader.Project(columns, dst)
	assert.Equal(t, int64(123), dst[2])
}

func TestReaderText(t *testing.T) {
	defs := mustFields(Schema{"s": "TEXT IN ('open','closed')", nameField: textType})
	var reader RowReader
	for _, tc := range []struct {
		name, doc, field, text string
		key                    int64
		found                  bool
	}{
		{"dictionary", `{"s":1}`, "s", "closed", 2, true},
		{"first label", `{"s":0}`, "s", "open", 1, true},
		{"empty", `{"name":""}`, nameField, "", 0, true},
		{"escaped", `{"name":"a\"b\n"}`, nameField, "a\"b\n", 0, true},
		{"surrogates", `{"name":"\uD83D\uDE80"}`, nameField, "🚀", 0, true},
		{"missing text", `{}`, nameField, "", 0, false},
		{"plain text", `{"name":"me"}`, nameField, "me", 0, true},
		{"missing label", `{}`, "s", "", 0, false},
		{"bad index", `{"s":2}`, "s", "", 0, false},
		{"missing schema", `{}`, "absentColumn", "", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reader.Reset(Row{schema: defs, payload: codec.Compress([]byte(tc.doc))})
			text, key, ok := reader.BorrowTextKey(tc.field)
			assert.Equal(t, tc.found, ok)
			assert.Equal(t, tc.text, text)
			assert.Equal(t, tc.key, key)
			equal, found := reader.TextEqual(tc.field, tc.text)
			assert.Equal(t, tc.found, found)
			assert.Equal(t, tc.found, equal)
			equal, found = reader.TextEqual(tc.field, "unknown")
			assert.Equal(t, tc.found, found)
			assert.False(t, equal)
		})
	}
}

func TestMissingInteger(t *testing.T) {
	var reader RowReader
	defs := mustFields(Schema{"n": integerType, "x": realType})
	reader.Reset(Row{schema: defs, payload: []byte(`{"x":1}`)})
	allocs := testing.AllocsPerRun(100, func() {
		if n, ok := reader.Get[int64]("n"); ok || n != 0 {
			t.Fatalf("missing integer returned %d, %t", n, ok)
		}
	})
	assert.Zero(t, allocs)
}

func TestReaderFallback(t *testing.T) {
	defs := mustFields(Schema{
		"s": "TEXT IN ('red','blue')", nameField: textType, "doc": jsonType,
		"x": realType, "n": integerType, "v": "VECTOR16(5)",
	})
	var reader RowReader
	t.Run("projection", func(t *testing.T) {
		reader.Reset(Row{schema: defs, payload: []byte(`{"s":0,"name":1,"extra":2,"x":3,"n":1}`)})
		dst := make([]any, 2)
		reader.Project(map[string]int{"s": 0, nameField: 1}, dst)
		assert.Equal(t, []any{"red", nil}, dst)
		state, ok := reader.Get[string]("s")
		assert.True(t, ok)
		assert.Equal(t, "red", state)
		n, ok := reader.Get[int64]("x")
		assert.True(t, ok)
		assert.Equal(t, int64(3), n)
		_, ok = reader.Get[float64]("n")
		assert.False(t, ok)
		_, ok = reader.Get[string](nameField)
		assert.False(t, ok)
		_, ok = reader.Get[bool]("x")
		assert.False(t, ok)
		_, ok = reader.Get[[]float32]("x")
		assert.False(t, ok)
		_, ok = reader.Get[[]float32]("v")
		assert.False(t, ok)
	})
	t.Run("staged JSON", func(t *testing.T) {
		row := Row{schema: defs}
		for _, doc := range []string{"", jsonTrue} {
			if doc != "" {
				require.NoError(t, row.Set("doc", rawJSON(doc)))
			}
			reader.Reset(row)
			v, ok := reader.Get[gjson.Result]("doc")
			assert.Equal(t, doc != "", ok)
			assert.Equal(t, doc, v.Raw)
			_, ok = reader.Get[gjson.Result]("x")
			assert.False(t, ok)
		}
	})
	t.Run("missing JSON", func(t *testing.T) {
		reader.Reset(Row{schema: defs, payload: []byte(`{"x":1e9999,"v":0}`)})
		_, ok := reader.Get[gjson.Result]("doc")
		assert.False(t, ok)
		_, ok = reader.Get[gjson.Result]("x")
		assert.False(t, ok)
		_, ok = reader.Get[float64]("x")
		assert.False(t, ok)
		_, ok = reader.Get[[]float32]("v")
		assert.False(t, ok)
	})
}

func TestReaderCorruption(t *testing.T) {
	var reader RowReader
	defs := mustFields(Schema{nameField: textType})
	row := Row{schema: defs, payload: []byte{0xff}}
	reader.Reset(row)
	_, ok := reader.BorrowText(nameField)
	assert.False(t, ok)
	_, ok = reader.Get[string](nameField)
	assert.False(t, ok)
	dst := []any{true}
	reader.Project(map[string]int{nameField: 0}, dst)
	assert.Nil(t, dst[0])
	_, ok = row.Get[string](nameField)
	assert.False(t, ok)
	_, err := row.MarshalJSON()
	assert.Error(t, err)
}

func TestReaderBlob(t *testing.T) {
	var reader RowReader
	r := Row{schema: mustFields(Schema{"data": blobType, "thumbnail": blobType})}
	require.NoError(t, r.Set("data", []byte{0, 255}))
	reader.Reset(r)
	data, ok := reader.Get[codec.Blob]("data")
	require.True(t, ok)
	assert.Equal(t, []byte{0, 255}, data.Bytes)
	_, ok = reader.Get[codec.Blob]("thumbnail")
	assert.False(t, ok)
}

func TestBlockBlob(t *testing.T) {
	defs := mustFields(Schema{"data": blobType, "v": vec8Pair})
	block := blocks.Block{Fields: make(map[string]*blocks.Values)}
	block.AppendBinary("data", 0, 0, []byte{1, 2})
	block.AppendBinary("data", 2, 0, nil)
	block.AppendBinary("v", 0, defs["v"].Size, make([]byte, defs["v"].Size))
	for name, field := range block.Fields {
		require.True(t, field.Seal(3, defs[name].Size))
	}
	var reader RowReader
	row := Row{schema: defs, base: blocks.Ref{Block: &block}}
	reader.Reset(row)
	blob, ok := reader.Get[codec.Blob]("data")
	require.True(t, ok)
	require.False(t, blob.Private)
	require.Equal(t, []byte{1, 2}, blob.Bytes)
	for _, name := range []string{"v", "absentColumn"} {
		_, ok = reader.Get[codec.Blob](name)
		require.False(t, ok)
	}
	for _, slot := range []uint32{1, 2} {
		row.base.Slot = slot
		reader.Reset(row)
		blob, ok = reader.Get[codec.Blob]("data")
		require.Equal(t, slot == 2, ok)
		require.Empty(t, blob.Bytes)
	}
	require.NoError(t, row.Set("data", []byte{3}))
	reader.Reset(row)
	blob, ok = reader.Get[codec.Blob]("data")
	require.True(t, ok)
	require.Equal(t, []byte{3}, blob.Bytes)
}

func TestBoundFields(t *testing.T) {
	defs := mustFields(Schema{"n": integerType, "x": realType, "data": blobType})
	r := Row{schema: defs, payload: []byte(`{"n":9007199254740993,"x":2.5,"data":0}`), data: []byte{2, 0, 255}}
	var reader RowReader
	for _, edited := range []bool{false, true} {
		if edited {
			require.NoError(t, r.Set("x", 3.5))
		}
		reader.Reset(r)
		raw, inline := reader.Get[codec.IntegerRow]("")
		require.Equal(t, !edited, inline)
		if inline {
			require.Equal(t, string(r.payload), string(raw))
		}
		n, ok := reader.Get[codec.BoundInteger]("n")
		require.True(t, ok)
		require.Equal(t, codec.BoundInteger(9007199254740993), n)
		x, ok := reader.Get[codec.BoundReal]("x")
		require.True(t, ok)
		want, ok := r.Get[float64]("x")
		require.True(t, ok)
		require.Equal(t, want, float64(x))
		var dst [1]any
		reader.Project(map[string]int{"data": 0}, dst[:])
		require.Equal(t, []byte{0, 255}, dst[0])
		projected, ok := dst[0].([]byte)
		require.True(t, ok)
		clear(projected)
		data, ok := reader.Get[codec.Blob]("data")
		require.True(t, ok)
		require.Equal(t, []byte{0, 255}, data.Bytes)
		require.False(t, data.Private)
		bound, ok := reader.Get[codec.BoundBlob]("data")
		require.True(t, ok)
		require.Equal(t, data, codec.Blob(bound))
		_, ok = reader.Get[codec.Blob]("x")
		require.False(t, ok)
	}
	reader.Reset(Row{schema: defs, payload: []byte{255}})
	_, ok := reader.Get[codec.Blob]("data")
	require.False(t, ok)
}

func TestBoundCheckpoint(t *testing.T) {
	var block blocks.Block
	block.Row.Append(0, 0, []byte(`{"n":-9223372036854775808,"x":2.5}`))
	block.Row.Append(1, 0, []byte(`{}`))
	require.True(t, block.Row.Seal(2, 0))
	defs := mustFields(Schema{"n": integerType, "x": realType})
	var reader RowReader
	reader.Reset(Row{schema: defs, base: blocks.Ref{Block: &block}})
	raw, ok := reader.Get[codec.IntegerRow]("")
	require.True(t, ok)
	var nums [3]int64
	require.True(t, raw.Decode([]string{`"n":`}, &nums))
	assert.Equal(t, int64(math.MinInt64), nums[0])
	n, ok := reader.Get[codec.BoundInteger]("n")
	require.True(t, ok)
	assert.Equal(t, codec.BoundInteger(math.MinInt64), n)
	x, ok := reader.Get[codec.BoundReal]("x")
	require.True(t, ok)
	assert.Equal(t, codec.BoundReal(2.5), x)
	_, ok = reader.Get[int64]("x")
	assert.False(t, ok)

	reader.Reset(Row{schema: defs, base: blocks.Ref{Block: &block, Slot: 1}})
	_, ok = reader.Get[codec.BoundInteger]("n")
	assert.False(t, ok)
	_, ok = reader.Get[codec.BoundReal]("x")
	assert.False(t, ok)
}

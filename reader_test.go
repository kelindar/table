package table

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"fmt"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	blocks "github.com/kelindar/table/internal/column"
	rows "github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/simd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const (
	integerType  = "INTEGER"
	booleanType  = "BOOLEAN"
	jsonType     = "JSON"
	realType     = "REAL"
	dateTimeType = "DATETIME"
	blobType     = "BLOB"
	vec16Pair    = "VECTOR16(2)"
	vec4Pair     = "VECTOR4(2)"
	vec8Pair     = "VECTOR8(2)"
	residualName = "_row"

	balanceField = "balance"
	photoField   = "photo"
	metaField    = "meta"
	priceField   = "price"
	whenField    = "when"

	legacyDate = "date"
	testActor  = "test"
	jsonTrue   = "true"
)

func TestBinaryRows(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	open := func() *Store {
		s := mustStore(t, "s3://table-test/binary", WithBucket(bucket), WithWAL(t.TempDir()))
		return s
	}
	s := open()
	schema := Schema{nameField: textType, "a": "vector8(3)", "b": "Vector16(3)", "c.x": "VECTOR4(3)"}
	tbl := mustOpen(ctx, t, s, "items", schema)
	a := []float32{-1, 0, 1}
	b := []float32{0.1, -0.2, 1}
	c := []float32{1, -2, 0}
	row, receipt := writeValues(t, tbl, ctx, "", map[string]any{nameField: "x", "a": a, "b": b, "c.x": c})
	require.NoError(t, receipt.Wait())
	id := row.ID()
	a[1], b[0] = 1, 2
	assertVectorRow(t, row, c)
	stored := mustRead(ctx, t, tbl, id)
	assertVectorRow(t, stored, c)
	raw, err := stored.MarshalJSON()
	require.NoError(t, err)
	require.NoError(t, stored.UnmarshalJSON(raw))
	assert.Empty(t, stored.editField)
	assert.Empty(t, stored.edits)
	assert.Len(t, stored.data, 34+6+18)
	c = []float32{3, 4, 8}
	_, receipt = writeValues(t, tbl, ctx, id, map[string]any{nameField: strings.Repeat("z", 512), "c.x": c})
	require.NoError(t, receipt.Wait())
	require.NoError(t, tbl.writeCheckpoint(ctx))
	require.NoError(t, tbl.prune(ctx))
	require.NoError(t, s.Close(ctx))
	s = open()
	tbl = mustOpen(ctx, t, s, "items", nil)
	stored = mustRead(ctx, t, tbl, id)
	assertVectorRow(t, stored, c)
	name, ok := stored.Get[string](nameField)
	require.True(t, ok)
	assert.Len(t, name, 512)
	require.NoError(t, s.Close(ctx))
}

func assertVectorRow(t *testing.T, row Row, c []float32) {
	t.Helper()
	got, ok := row.Get[[]float32]("a")
	require.True(t, ok)
	assert.InDeltaSlice(t, []float32{-1, 0, 1}, got, 1e-4)
	half, ok := row.Get[[]float32]("b")
	require.True(t, ok)
	assert.Equal(t, []float32{0.099975586, -0.19995117, 1}, half)
	single, ok := row.Get[[]float32]("c.x")
	require.True(t, ok)
	assert.Equal(t, c, single)
	single[0] = 0
	anyValue, ok := row.Get[any]("c.x")
	require.True(t, ok)
	assert.Equal(t, c, anyValue)
	_, ok = row.Get[[]float64]("c.x")
	assert.False(t, ok)
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	decoded := Row{schema: row.schema}
	require.NoError(t, decoded.UnmarshalJSON(raw))
	for _, id := range []string{"a", "b", "c.x"} {
		value, ok := row.Get[jsontext.Value](id)
		require.True(t, ok)
		assert.Equal(t, jsontext.Kind('"'), value.Kind())
		before, _ := row.field(id, new(rows.Buffer))
		after, _ := decoded.field(id, new(rows.Buffer))
		assert.Equal(t, before, after)
		require.NoError(t, decoded.Set(id, value))
	}
}

func TestBinaryMerge(t *testing.T) {
	defs := mustFields(Schema{"a": vec16Single, "b": vec16Single})
	old := stamp{Actor: testActor, Physical: 1}
	recent := stamp{Actor: testActor, Physical: 2}
	makeRecord := func(first, second string, n float32) recordState {
		p := rows.Payload{JSON: []byte("{}")}
		for _, id := range []string{first, second} {
			c, ok := column.CellFrom([]float32{n}, defs[id])
			require.True(t, ok)
			require.NoError(t, p.Patch(id, c, defs))
		}
		return recordState{Payload: p.Compress(), Fields: testFields(map[string]stamp{first: recent, second: old}, old)}
	}
	left, right := makeRecord("a", "b", 1), makeRecord("b", "a", 2)
	merged, err := checkpoint.MergeRecord(left, right, defs)
	require.NoError(t, err)
	row := Row{schema: defs, payload: merged.Payload}
	a, ok := row.Get[[]float32]("a")
	require.True(t, ok)
	assert.Equal(t, []float32{1}, a)
	b, ok := row.Get[[]float32]("b")
	require.True(t, ok)
	assert.Equal(t, []float32{2}, b)
	assert.Len(t, row.data, 4)
	store := checkpoint.Store{Fields: defs}
	validate := func(record recordState) error {
		return store.Validate(codec.Checkpoint{MaxClock: recent, Records: map[string]recordState{"row": record}}, keepFrames)
	}
	require.NoError(t, validate(merged))
	for _, s := range []string{`{"a":0,"b":0}`, `{"a":0,"b":1}`, `{"a":-1,"b":2}`, `{"a":0,"b":5}`, `{"a":0,"b":2.0}`, `{"a":"AAA=","b":2}`} {
		t.Run(s, func(t *testing.T) {
			invalid := right
			invalid.Payload = rows.Payload{JSON: []byte(s), Data: make([]byte, 4)}.Compress()
			assert.ErrorIs(t, validate(invalid), ErrInvalidSegment)
		})
	}
	right.Payload = rows.Payload{JSON: []byte(`{"a":-1,"b":2}`), Data: make([]byte, 4)}.Compress()
	_, err = checkpoint.MergeRecord(recordState{}, right, defs)
	assert.ErrorIs(t, err, ErrInvalidSegment)
}

func TestRetiredVectors(t *testing.T) {
	for _, name := range []string{"VECTOR(2)", "VECTOR64(2)"} {
		_, _, err := decodeSchemaObject(mustPackSchema(t, Schema{"v": name}))
		require.ErrorIs(t, err, ErrInvalidSchema)
	}
}

func TestScalarRows(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	schema := Schema{balanceField: "integer", "ok": "boolean", photoField: "blob", metaField: "json", priceField: "real", whenField: "datetime", "v": vec16Pair}
	open := func() (*Store, *Table) {
		s := mustStore(t, "s3://table-test/scalars", WithBucket(bucket), WithWAL(t.TempDir()))
		tbl := mustOpen(ctx, t, s, "items", schema)
		return s, tbl
	}
	s, tbl := open()
	meta := jsontext.Value(`{ "z": [true, null], "a": 9223372036854775807 }`)
	blob := []byte{255, 0, 1}
	date := time.Unix(42, 123).UTC()
	input := map[string]any{balanceField: int64(math.MaxInt64), "ok": false, photoField: blob, metaField: meta, priceField: 1.25, whenField: date, "v": []float32{1, -1}}
	row, receipt := writeValues(t, tbl, ctx, "", input)
	require.NoError(t, receipt.Wait())
	id := row.ID()
	blob[0] = 0
	meta[0] = '!'
	checkScalarRow(t, row)
	stored := mustRead(ctx, t, tbl, id)
	checkScalarRow(t, stored)
	checkScalarRoundTrip(t, &stored)
	require.NoError(t, tbl.writeCheckpoint(ctx))
	require.NoError(t, tbl.prune(ctx))
	require.NoError(t, s.Close(ctx))
	s, tbl = open()
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	stored = mustRead(ctx, t, tbl, id)
	checkScalarRow(t, stored)
	for field, q := range map[string]any{balanceField: uint64(math.MaxInt64), "ok": false, metaField: map[string]any{"a": int64(math.MaxInt64), "z": []any{true, nil}}, photoField: []byte{255, 0, 1}, priceField: 1.25, whenField: date} {
		var ids []string
		for m, err := range tbl.Find(ctx, field, q) {
			require.NoError(t, err)
			ids = append(ids, m.ID())
		}
		assert.Equal(t, []string{id}, ids, field)
	}
}

func checkScalarRoundTrip(t *testing.T, stored *Row) {
	t.Helper()
	data, err := stored.MarshalJSON()
	require.NoError(t, err)
	require.NoError(t, stored.UnmarshalJSON(data))
	assert.Empty(t, stored.editField)
	assert.Empty(t, stored.edits)
}

func TestBlobResize(t *testing.T) {
	defs := mustFields(Schema{"a.x": blobType, "b": blobType, "v": vec16Single, "n": integerType, "unused": blobType})
	p := rows.Payload{JSON: []byte("{}")}
	set := func(id string, value any) {
		c, ok := column.CellFrom(value, defs[id])
		require.True(t, ok)
		require.NoError(t, p.Patch(id, c, defs))
	}
	set("a.x", []byte{})
	set("v", []float32{1.5})
	set("b", []byte{7, 8})
	set("n", 42)
	for _, size := range []int{127, 128, 128, 1, 0, 1024, 0} {
		buf := bytes.Repeat([]byte{255}, size)
		set("a.x", buf)
		row := Row{schema: defs, payload: p.Compress()}
		a, ok := row.Get[[]byte]("a.x")
		require.True(t, ok)
		assert.Equal(t, buf, a)
		b, ok := row.Get[[]byte]("b")
		require.True(t, ok)
		assert.Equal(t, []byte{7, 8}, b)
		v, ok := row.Get[[]float32]("v")
		require.True(t, ok)
		assert.Equal(t, []float32{1.5}, v)
		assert.Len(t, row.data, 2+3+size+1+min(1, size/128))
	}
	old := stamp{Physical: 1, Actor: testActor}
	newer := stamp{Physical: 2, Actor: testActor}
	dst := recordState{Payload: p.Compress(), Fields: testFields(map[string]stamp{"a.x": old, "v": old, "b": old, "n": old})}
	src := rows.Payload{JSON: []byte("{}")}
	require.NoError(t, src.Patch("a.x", cell{Type: column.Blob, Text: "replacement"}, defs))
	merged, err := checkpoint.MergeRecord(dst, recordState{Payload: src.Compress(), Fields: testFields(map[string]stamp{"a.x": newer})}, defs)
	require.NoError(t, err)
	row := Row{schema: defs, payload: merged.Payload}
	got, ok := row.Get[[]byte]("a.x")
	require.True(t, ok)
	assert.Equal(t, "replacement", string(got))
	got, ok = row.Get[[]byte]("b")
	assert.True(t, ok)
	assert.Equal(t, []byte{7, 8}, got)
}
func TestRenamedFields(t *testing.T) {
	for _, decl := range []string{"NUMBER", legacyDate} {
		_, _, err := Schema{"x": decl}.compile()
		assert.ErrorIs(t, err, ErrInvalidSchema)
	}
}

func checkScalarRow(t *testing.T, row Row) {
	t.Helper()
	n, ok := row.Get[int64](balanceField)
	assert.True(t, ok)
	assert.Equal(t, int64(math.MaxInt64), n)
	b, ok := row.Get[bool]("ok")
	assert.True(t, ok)
	assert.False(t, b)
	buf, ok := row.Get[[]byte](photoField)
	require.True(t, ok)
	require.Equal(t, []byte{255, 0, 1}, buf)
	buf[0] = 0
	raw, ok := row.Get[jsontext.Value](metaField)
	require.True(t, ok)
	assert.Equal(t, `{"a":9223372036854775807,"z":[true,null]}`, string(raw))
	raw[0] = '!'
	doc, ok := row.Get[struct {
		A int64 `json:"a"`
	}](metaField)
	assert.True(t, ok)
	assert.Equal(t, int64(math.MaxInt64), doc.A)
	data, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.Contains(t, string(data), `"balance":9223372036854775807`)
	assert.Contains(t, string(data), `"photo":"/wAB"`)
	assert.Contains(t, string(data), `"ok":false`)
	assert.Contains(t, string(data), `"meta":{"a":9223372036854775807,"z":[true,null]}`)
	decoded := Row{schema: row.schema}
	require.NoError(t, decoded.UnmarshalJSON(data))
	for field := range row.schema {
		before, exists := row.Get[any](field)
		assert.True(t, exists)
		after, exists := decoded.Get[any](field)
		assert.True(t, exists)
		assert.Equal(t, before, after)
	}
}

func TestPackedReader(t *testing.T) {
	defs := mustFields(Schema{"v": vec16Pair})
	v := []float32{1, -2}
	c, ok := column.CellFrom(v, defs["v"])
	require.True(t, ok)
	p := rows.Payload{JSON: []byte(`{"v":0}`), Data: []byte(c.Text)}
	var reader RowReader
	for _, row := range []Row{
		{schema: defs, payload: p.Compress()},
		{schema: defs, editField: "v", editValue: c},
	} {
		reader.Reset(row)
		packed, ok := reader.Get[simd.Packed]("v")
		require.True(t, ok)
		assert.Equal(t, 16, packed.Width)
		assert.Equal(t, p.Data, packed.Data)
		assert.Nil(t, reader.vector)
	}
	reader.Reset(Row{schema: defs, payload: p.Compress()})
	got, ok := reader.Get[[]float32]("v")
	require.True(t, ok)
	assert.Equal(t, v, got)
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

const blobField = "data"

func TestBlockBlob(t *testing.T) {
	defs := mustFields(Schema{blobField: blobType, "v": vec8Pair})
	block := blocks.Block{Fields: make(map[string]*blocks.Values)}
	block.AppendBinary(blobField, 0, 0, []byte{1, 2})
	block.AppendBinary(blobField, 2, 0, nil)
	block.AppendBinary("v", 0, defs["v"].Size, make([]byte, defs["v"].Size))
	for name, field := range block.Fields {
		require.True(t, field.Seal(3, defs[name].Size))
	}
	var reader RowReader
	row := Row{schema: defs, base: blocks.Ref{Block: &block}}
	reader.Reset(row)
	blob, ok := reader.Get[codec.Blob](blobField)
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
		blob, ok = reader.Get[codec.Blob](blobField)
		require.Equal(t, slot == 2, ok)
		require.Empty(t, blob.Bytes)
	}
	require.NoError(t, row.Set(blobField, []byte{3}))
	reader.Reset(row)
	blob, ok = reader.Get[codec.Blob](blobField)
	require.True(t, ok)
	require.Equal(t, []byte{3}, blob.Bytes)
}

func TestBoundFields(t *testing.T) {
	defs := mustFields(Schema{"n": integerType, "x": realType, blobField: blobType})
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
		reader.Project(map[string]int{blobField: 0}, dst[:])
		require.Equal(t, []byte{0, 255}, dst[0])
		projected, ok := dst[0].([]byte)
		require.True(t, ok)
		clear(projected)
		data, ok := reader.Get[codec.Blob](blobField)
		require.True(t, ok)
		require.Equal(t, []byte{0, 255}, data.Bytes)
		require.False(t, data.Private)
		bound, ok := reader.Get[codec.BoundBlob](blobField)
		require.True(t, ok)
		require.Equal(t, data, codec.Blob(bound))
		_, ok = reader.Get[codec.Blob]("x")
		require.False(t, ok)
	}
	reader.Reset(Row{schema: defs, payload: []byte{255}})
	_, ok := reader.Get[codec.Blob](blobField)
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

func TestColumnVersions(t *testing.T) {
	ctx := t.Context()
	srv, bucket := testBucket(t)
	srv.SetRequestLogging(false)
	schema := Schema{"n": integerType, priceField: realType, "ok": booleanType, "at": dateTimeType, residualName: textType, "tag": "TEXT IN ('a','b')", "doc": jsonType, "raw": blobType, "v": vec4Pair, "v16": vec16Pair, "v8": vec8Pair}
	open := func() *Table {
		s := mustStore(t, "s3://table-test/columns", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
		return mustOpen(ctx, t, s, "items", schema)
	}
	a := open()
	id, want := fillColumnTable(t, a)
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, a.compact(ctx))
	v := pin(t, a)
	b := open()
	require.NotEmpty(t, b.columns.Pages)
	check := func(tbl *Table) { checkColumnRow(t, tbl, id, want) }
	check(b)
	editColumnTable(t, a, b, id)
	require.NoError(t, b.store.Flush(ctx))
	require.NoError(t, b.compact(ctx))
	latest := pin(t, b)
	c := open()
	check(historical(t, c, v))
	live := historical(t, c, latest)
	r := mustRead(ctx, t, live, id)
	n, _ := r.Get[int64]("n")
	price, _ := r.Get[float64](priceField)
	require.EqualValues(t, -3, n)
	require.Equal(t, 4.5, price)
	require.NoError(t, c.Unpin(ctx, v))
	require.NoError(t, c.compact(ctx))
}

func checkColumnVectors(t *testing.T, tbl *Table, id string, rr *RowReader) {
	t.Helper()
	ctx := t.Context()
	for _, field := range []string{"v", "v8", "v16"} {
		p, ok := rr.Get[simd.Packed](field)
		require.True(t, ok)
		require.NotEmpty(t, p.Data)
		xs, ok := rr.Get[[]float32](field)
		require.True(t, ok)
		require.InDelta(t, 1, xs[0], 0.01)
		found := false
		for m, err := range tbl.Find(ctx, field, []float32{1, 0}) {
			require.NoError(t, err)
			require.Equal(t, id, m.ID())
			title, _ := m.Get[string](residualName)
			require.Equal(t, "雪", title)
			found = true
			break
		}
		require.True(t, found)
	}
}

func checkColumnRow(t *testing.T, tbl *Table, id string, want []byte) {
	t.Helper()
	ctx := t.Context()
	r := mustRead(ctx, t, tbl, id)
	flag, present := r.Get[bool]("ok")
	require.True(t, present && flag)
	require.Len(t, r.base.Block.Fields, 4)
	require.Contains(t, r.base.Block.Fields, "raw")
	raw, e := r.MarshalJSON()
	require.NoError(t, e)
	assert.JSONEq(t, string(want), string(raw))
	n, ok := r.Get[int64]("n")
	require.True(t, ok)
	require.Equal(t, int64(9007199254740993), n)
	var rr RowReader
	rr.Reset(r)
	txt, key, ok := rr.BorrowTextKey("tag")
	require.True(t, ok)
	require.EqualValues(t, 2, key)
	require.Equal(t, "b", txt)
	dst := make([]any, 2)
	rr.Project(map[string]int{"n": 0, residualName: 1}, dst)
	require.Equal(t, []any{n, "雪"}, dst)
	checkColumnVectors(t, tbl, id, &rr)
	count := 0
	for m, err := range tbl.Find(ctx, residualName, "雪") {
		require.NoError(t, err)
		require.Equal(t, id, m.ID())
		count++
	}
	require.Equal(t, 1, count)
}

func fillColumnTable(t *testing.T, a *Table) (string, []byte) {
	t.Helper()
	ctx := t.Context()
	now := time.Unix(123, 999).UTC()
	vector := []float32{1, 0}
	values := map[string]any{"n": int64(9007199254740993), priceField: 2.25, "ok": true, "at": now, residualName: "雪", "tag": "b", "doc": map[string]int{"k": 1}, "raw": []byte{1, 2, 0}, "v": vector, "v16": vector, "v8": vector}
	row, _ := writeValues(t, a, ctx, "", values)
	id := row.ID()
	for i := range blockRows - 1 {
		vals := map[string]any{"n": i}
		if i%3 == 0 {
			vals["v"] = []float32{0, 1}
		}
		if i%5 == 0 {
			vals[residualName] = ""
		}
		writeValues(t, a, ctx, "", vals)
	}
	a.commandMu.Lock()
	if j := a.sealing; j != nil {
		<-j.Done
		a.installBlock(j)
	}
	a.commandMu.Unlock()
	require.NotEmpty(t, a.columns.Pages)
	packed := mustRead(ctx, t, a, id)
	require.NotNil(t, packed.base.Block)
	want, err := row.MarshalJSON()
	require.NoError(t, err)
	got, err := packed.MarshalJSON()
	require.NoError(t, err)
	require.JSONEq(t, string(want), string(got))
	require.NoError(t, packed.UnmarshalJSON(want))
	require.Empty(t, packed.editField)
	require.Empty(t, packed.edits)

	return id, want
}

func editColumnTable(t *testing.T, a, b *Table, id string) {
	t.Helper()
	ctx := t.Context()
	next, release, err := b.Cursor(ctx)
	require.NoError(t, err)
	defer release()
	snap, err := b.Snapshot(ctx, 0)
	require.NoError(t, err)
	require.NoError(t, b.Delete(ctx, id).err)
	require.NoError(t, b.Restore(ctx, id).err)
	writeValues(t, b, ctx, id, map[string]any{"n": -3})
	writeValues(t, a, ctx, id, map[string]any{priceField: 4.5})
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, a.compact(ctx))
	require.NoError(t, b.Refresh(ctx))
	for _, take := range []func() (Row, bool){next, snap} {
		seen := false
		for r, ok := take(); ok; r, ok = take() {
			if r.ID() == id {
				n, _ := r.Get[int64]("n")
				require.Equal(t, int64(9007199254740993), n)
				seen = true
			}
		}
		require.True(t, seen)
	}
}

func TestColumnDelta(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.fields = mustFields(Schema{nameField: textType, scoreField: realType, "v": vec4Pair})
	tbl.initColumns()
	const id = indexedRowID
	put := func(n int64, vec []float32) {
		t.Helper()
		v, ok := column.CellFrom(vec, tbl.fields["v"])
		require.True(t, ok)
		require.NoError(t, tbl.apply(mutation{ID: id, Field: "v", Value: v, Stamp: stamp{Actor: "delta-edit", Physical: n}}))
	}
	put(2, []float32{3, 4})
	first := mustRead(t.Context(), t, tbl, id)
	require.Equal(t, codec.BinaryRowTag, first.payload[0])
	put(3, []float32{4, 3})
	got, ok := first.Get[[]float32]("v")
	require.True(t, ok)
	require.Equal(t, []float32{3, 4}, got)
	tbl.columns.Limit = 1
	tbl.sealDelta()
	next := mustRead(t.Context(), t, tbl, id)
	require.NotNil(t, next.base.Block)
	got, ok = next.Get[[]float32]("v")
	require.True(t, ok)
	require.Equal(t, []float32{4, 3}, got)
}

func TestVectorBatches(t *testing.T) {
	const dims = 33
	for _, w := range []codec.Vector{4, 8, 16, 32} {
		fields := mustFields(Schema{"v": fmt.Sprintf("VECTOR%d(%d)", w, dims)})
		tbl := &Table{store: &Store{started: time.Now()}, fields: fields, records: make(map[string]recordState)}
		stamps := testFields(map[string]stamp{"v": {Physical: 1, Actor: "batch-test"}})
		v := make([]float32, dims)
		for i := range 2052 {
			v[dims-1] = float32(i%3 - 1)
			packed, ok := w.Encode(v, dims)
			require.True(t, ok)
			row := codec.JoinRow([]byte(`{"v":0}`), []byte(packed))
			tbl.records[fmt.Sprintf("%04d", i)] = recordState{Exists: true, Fields: stamps, Payload: codec.Compress(row)}
		}
		for _, columns := range []bool{false, true} {
			if columns {
				tbl.initColumns()
				tbl.columns.Compact(fields)
				require.Empty(t, tbl.columns.Packed)
				require.Equal(t, 2*blockRows, tbl.columns.PackedLen())
			}
			seen := make(map[string]bool)
			for hit, err := range tbl.Find(t.Context(), "v", v) {
				require.NoError(t, err)
				id, err := strconv.Atoi(hit.ID())
				require.NoError(t, err)
				require.NotEqual(t, 1, id%3)
				require.InDelta(t, 2-id%3, hit.Distance, 1e-6)
				require.False(t, seen[hit.ID()], "duplicate vector match %s", hit.ID())
				seen[hit.ID()] = true
			}
			require.Len(t, seen, 1368)
		}
	}
}

func vectorFixture(b *testing.B, w codec.Vector, decl string, dims, n int) (*Table, []float32) {
	b.Helper()
	require.GreaterOrEqual(b, n, 10, "vector search needs at least 10 rows")
	tbl := &Table{store: &Store{started: time.Now()}, fields: mustFields(Schema{"v": decl}), records: make(map[string]recordState, n)}
	stamps := testFields(map[string]stamp{"v": {Physical: 1, Actor: "vector-bench"}})
	v := make([]float32, dims)
	for i := range n {
		for j := range v {
			v[j] = float32((i*137+j*37)%997) / 997
		}
		packed, ok := w.Encode(v, dims)
		require.True(b, ok)
		data := []byte(packed)
		tbl.records[strconv.Itoa(i)] = recordState{Exists: true, Fields: stamps, Payload: codec.Compress(codec.JoinRow([]byte(`{"v":0}`), data))}
	}
	return tbl, v
}

type testEmbedder func(context.Context, string) ([]float32, error)

func (f testEmbedder) EmbedText(ctx context.Context, s string) ([]float32, error) { return f(ctx, s) }

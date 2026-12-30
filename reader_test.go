package table

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"math"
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

func TestVectorLimits(t *testing.T) {
	defs := mustFields(Schema{"a": "VECTOR8(1)", "b": vec16Single, "c": "VECTOR4(1)"})
	row := Row{schema: defs}
	for _, tc := range []struct {
		id string
		v  any
	}{
		{"a", []float32{float32(math.NaN())}}, {"a", []float32{float32(math.Inf(1))}},
		{"b", []float32{65536}}, {"b", []float32{float32(math.NaN())}},
		{"c", []float32{float32(math.Inf(-1))}}, {"c", []float64{1}}, {"c", []float32{1, 2}},
	} {
		assert.ErrorIs(t, row.Set(tc.id, tc.v), ErrInvalidValue)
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
	} {
		raw := jsontext.Value(`"` + base64.StdEncoding.EncodeToString(tc.raw) + `"`)
		assert.ErrorIs(t, row.Set(tc.id, raw), ErrInvalidValue)
	}
	row.maxValueBytes = 18
	require.NoError(t, row.Set("c", []float32{1}))
	assert.ErrorIs(t, row.Set("a", []float32{1}), ErrTooLarge)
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
	for _, name := range []string{"VECTOR(2)", "VECTOR32(2)"} {
		_, _, err := decodeSchemaObject(mustPackSchema(t, Schema{"v": name}))
		require.ErrorIs(t, err, ErrInvalidSchema)
	}
}

func TestRowLimits(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{WithBucket(bucket), WithMaxObjectBytes(512), WithMaxValueBytes(100), WithFlushInterval(time.Hour)}
	schema := Schema{}
	for _, field := range []string{"a", "b", "c", "d", "e", "f"} {
		schema[field] = textType
	}
	open := func(defs Schema) (*Store, *Table) {
		t.Helper()
		st := mustStore(t, "s3://table-test/row-limits", opts...)
		tbl := mustOpen(ctx, t, st, "items", defs)
		return st, tbl
	}
	writer, table := open(schema)
	created, receipt := table.Write(ctx, "", func(*Row) error { return nil })
	require.NoError(t, receipt.err)
	require.NoError(t, writer.Flush(ctx))
	other, concurrent := open(nil)

	// Each writer starts from the same row and adds disjoint, individually valid fields.
	value := strings.Repeat("x", writer.options.MaxValueBytes)
	for i, field := range []string{"a", "b", "c", "d", "e", "f"} {
		target := table
		if i >= 3 {
			target = concurrent
		}
		_, receipt := target.Write(ctx, created.ID(), func(row *Row) error { return row.Set(field, value) })
		require.NoError(t, receipt.err)
	}
	require.NoError(t, writer.Flush(ctx))
	require.NoError(t, other.Flush(ctx))
	for _, target := range []*Table{table, concurrent} {
		require.NoError(t, target.Refresh(ctx))
		row := mustRead(ctx, t, target, created.ID())
		checkMergedRow(t, row, schema, value, writer.options.MaxObjectBytes)
	}
	require.NoError(t, table.prune(ctx))
	require.NoError(t, writer.Close(ctx))
	require.NoError(t, other.Close(ctx))
	reopened, loaded := open(nil)
	row := mustRead(ctx, t, loaded, created.ID())
	checkMergedRow(t, row, schema, value, reopened.options.MaxObjectBytes)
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
			store := mustStore(t, "s3://table-test/expansion", WithBucket(bucket), WithMaxObjectBytes(256), WithMaxValueBytes(100))
			table := mustOpen(ctx, t, store, "items", Schema{valueField: tc.kind})
			created, _ := writeValues(t, table, ctx, "", map[string]any{valueField: tc.value})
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

func TestScalarValues(t *testing.T) {
	defs := mustFields(Schema{"n": integerType, "b": booleanType, "j": jsonType, "p": blobType})
	r := Row{schema: defs}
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
			assert.ErrorIs(t, r.Set("n", v), ErrInvalidValue)
		}
	})
	t.Run("json", func(t *testing.T) {
		for _, v := range []string{`null`, jsonTrue, `"text"`, `[1,{"a":2}]`, `1.2345678901234567890123456`} {
			require.NoError(t, r.UnmarshalJSON([]byte(`{"j":`+v+`}`)))
			got, ok := r.Get[[]byte]("j")
			assert.True(t, ok)
			assert.Equal(t, v, string(got))
		}
		require.NoError(t, r.Set("j", []byte(`{"a":1}`)))
		_, ok := r.Get[bool]("j")
		assert.False(t, ok)
		for _, bad := range []any{jsontext.Value(`{"x":1,"x":2}`), []byte(`{}` + `[]`), math.NaN(), make(chan int)} {
			assert.ErrorIs(t, r.Set("j", bad), ErrInvalidValue)
		}
		require.NoError(t, r.Set[any]("j", nil))
		raw, ok := r.Get[jsontext.Value]("j")
		assert.True(t, ok)
		assert.Equal(t, "null", string(raw))
	})
	t.Run("booleans and bytes", func(t *testing.T) {
		require.NoError(t, r.Set("b", true))
		assert.ErrorIs(t, r.Set("b", 1), ErrInvalidValue)
		assert.ErrorIs(t, r.Set("b", jsontext.Value("0")), ErrInvalidValue)
		assert.ErrorIs(t, r.Set("p", "a string"), ErrInvalidValue)
		assert.ErrorIs(t, r.Set("p", jsontext.Value(`"!!"`)), ErrInvalidValue)
		r.maxValueBytes = 2
		assert.ErrorIs(t, r.Set("p", []byte("abc")), ErrTooLarge)
		assert.ErrorIs(t, r.Set("j", true), ErrTooLarge)
		assert.ErrorIs(t, r.UnmarshalJSON([]byte(`{"b":false,"j":[1]}`)), ErrTooLarge)
		b, ok := r.Get[bool]("b")
		assert.True(t, ok)
		assert.True(t, b)
	})

	assert.False(t, column.ValidValue(defs["b"], cell{Type: column.Boolean, Integer: 2}, 0))
	assert.False(t, column.ValidValue(defs["j"], cell{Type: column.JSON, Text: `{`}, 0))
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

func checkMergedRow(t *testing.T, row Row, schema Schema, value string, maxBytes int64) {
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

const blobField = "data"

func TestReaderBlob(t *testing.T) {
	var reader RowReader
	r := Row{schema: mustFields(Schema{blobField: blobType, "thumbnail": blobType})}
	require.NoError(t, r.Set(blobField, []byte{0, 255}))
	reader.Reset(r)
	data, ok := reader.Get[codec.Blob](blobField)
	require.True(t, ok)
	assert.Equal(t, []byte{0, 255}, data.Bytes)
	_, ok = reader.Get[codec.Blob]("thumbnail")
	assert.False(t, ok)
}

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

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

	"github.com/kelindar/table/internal/codec"
	column "github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/simd"
	"github.com/kelindar/table/internal/wal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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
	jsonTrue   = "true"
)

func TestRowFreeze(t *testing.T) {
	for _, tc := range []struct {
		name     string
		size     int
		capacity int
		data     []byte
		inline   bool
	}{
		{"small", 64, 64, nil, true},
		{"large", 65, 65, nil, false},
		{"shrunk", 16, 512, nil, false},
		{"binary", 14, 14, []byte{1, 2}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := make([]byte, 0, tc.capacity)
			doc = append(doc, `{"name":"`+strings.Repeat("x", tc.size-11)+`"}`...)
			payload := rowPayload{json: doc, data: tc.data}.freeze(cacheRows)
			assert.Equal(t, tc.inline, payload[0] == '{')
			var edit rowPayload
			require.NoError(t, edit.load(payload, 0))
			assert.Equal(t, doc, edit.json)
			assert.Equal(t, tc.data, edit.data)
			edit.json[0] = '!'
			var snapshot rowPayload
			require.NoError(t, snapshot.load(payload, 0))
			assert.Equal(t, byte('{'), snapshot.json[0])
		})
	}
}

func TestRowCapacity(t *testing.T) {
	const data = `{"f00":42,"f01":42,"f02":42,"f03":42,"f04":42,"f05":42,"f06":42,"f07":42,"f08":42,"f09":42,"f10":42,"f11":42,"f12":42,"f13":42,"f14":42,"f15":42}`
	for _, capacity := range []int{len(data), len(data) * 2} {
		p := rowPayload{json: append(make([]byte, 0, capacity), data...)}
		frame := p.freeze(keepFrames)
		require.NotEqual(t, byte('{'), frame[0])
		decoded, err := codec.Decompress(frame, int64(len(data)))
		require.NoError(t, err)
		assert.Equal(t, data, string(decoded))

		cached := p.freeze(cacheRows)
		assert.LessOrEqual(t, cap(cached), cap(frame))
		if len(data) <= cap(frame) {
			assert.Equal(t, data, string(cached))
		}
		var edited rowPayload
		require.NoError(t, edited.load(cached, 0))
		edited.json[0] = '!'
		assert.NotEqual(t, byte('!'), cached[0])
	}
}

func TestBinaryRows(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	open := func() *Store {
		s, err := New("s3://table-test/binary", WithBucket(bucket), WithWAL(t.TempDir()))
		require.NoError(t, err)
		return s
	}
	s := open()
	schema := Schema{"name": "TEXT", "a": "vector8(3)", "b": "Vector16(3)", "c.x": "VECTOR32(3)"}
	tbl, err := s.Open(ctx, "items", schema)
	require.NoError(t, err)
	a := []float32{-1, 0, 1}
	b := []float32{0.1, -0.2, 1}
	c := []float32{1, -2, math.SmallestNonzeroFloat32}
	row, receipt := writeValues(t, tbl, ctx, "", map[string]any{"name": "x", "a": a, "b": b, "c.x": c})
	require.NoError(t, receipt.Wait())
	id := row.ID()
	a[1], b[0] = 1, 2
	verify := func(row Row) {
		got, ok := row.Get[[]float32]("a")
		require.True(t, ok)
		assert.Equal(t, []float32{-1, 0, 1}, got)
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
		copy := Row{schema: tbl.fields}
		require.NoError(t, copy.UnmarshalJSON(raw))
		for _, id := range []string{"a", "b", "c.x"} {
			value, ok := row.Get[jsontext.Value](id)
			require.True(t, ok)
			assert.Equal(t, jsontext.Kind('"'), value.Kind())
			before, _ := row.field(id, new(rowBuffer))
			after, _ := copy.field(id, new(rowBuffer))
			assert.Equal(t, before, after)
			require.NoError(t, copy.Set(id, value))
		}
	}
	verify(row)
	stored, err := tbl.Read(ctx, id)
	require.NoError(t, err)
	verify(stored)
	raw, err := stored.MarshalJSON()
	require.NoError(t, err)
	require.NoError(t, stored.UnmarshalJSON(raw))
	assert.Empty(t, stored.editField)
	assert.Empty(t, stored.edits)
	assert.Len(t, stored.data, 7+6+12)
	c = []float32{3, 4, 5}
	_, receipt = writeValues(t, tbl, ctx, id, map[string]any{"name": strings.Repeat("z", 512), "c.x": c})
	require.NoError(t, receipt.Wait())
	require.NoError(t, tbl.writeCheckpoint(ctx))
	require.NoError(t, tbl.prune(ctx))
	require.NoError(t, s.Close(ctx))
	s = open()
	tbl, err = s.Open(ctx, "items", nil)
	require.NoError(t, err)
	stored, err = tbl.Read(ctx, id)
	require.NoError(t, err)
	verify(stored)
	name, ok := stored.Get[string]("name")
	require.True(t, ok)
	assert.Len(t, name, 512)
	require.NoError(t, s.Close(ctx))
}

func TestVectorLimits(t *testing.T) {
	defs := mustFields(Schema{"a": "VECTOR8(1)", "b": "VECTOR16(1)", "c": "VECTOR32(1)"})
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
	for _, x := range []float32{0, math.SmallestNonzeroFloat32, -math.MaxFloat32} {
		require.NoError(t, row.Set("a", []float32{x}))
		v, ok := row.Get[[]float32]("a")
		require.True(t, ok)
		assert.InDelta(t, float64(x), float64(v[0]), math.Abs(float64(x))*1e-6)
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
	row.maxValueBytes = 4
	require.NoError(t, row.Set("c", []float32{1}))
	assert.ErrorIs(t, row.Set("a", []float32{1}), ErrTooLarge)
}

func TestBinaryMerge(t *testing.T) {
	defs := mustFields(Schema{"a": "VECTOR32(1)", "b": "VECTOR32(1)"})
	old := stamp{Actor: "test", Physical: 1}
	recent := stamp{Actor: "test", Physical: 2}
	makeRecord := func(first, second string, n float32) recordState {
		p := rowPayload{json: []byte("{}")}
		for _, id := range []string{first, second} {
			c, ok := cellFrom([]float32{n}, defs[id])
			require.True(t, ok)
			require.NoError(t, p.patch(id, c, defs))
		}
		return recordState{Payload: p.compress(), Existence: old, Fields: map[string]stamp{first: recent, second: old}}
	}
	left, right := makeRecord("a", "b", 1), makeRecord("b", "a", 2)
	merged, err := mergeRecord(left, right, defs)
	require.NoError(t, err)
	row := Row{schema: defs, payload: merged.Payload}
	a, ok := row.Get[[]float32]("a")
	require.True(t, ok)
	assert.Equal(t, []float32{1}, a)
	b, ok := row.Get[[]float32]("b")
	require.True(t, ok)
	assert.Equal(t, []float32{2}, b)
	assert.Len(t, row.data, 8)
	tbl := Table{fields: defs}
	validate := func(record recordState) error {
		return tbl.validateCheckpoint(diskCheckpoint{MaxClock: recent, Records: map[string]recordState{"row": record}}, keepFrames)
	}
	require.NoError(t, validate(merged))
	for _, s := range []string{`{"a":0,"b":0}`, `{"a":0,"b":2}`, `{"a":-1,"b":4}`, `{"a":0,"b":5}`, `{"a":0,"b":4.0}`, `{"a":"AAAAAA==","b":4}`} {
		t.Run(s, func(t *testing.T) {
			invalid := right
			invalid.Payload = rowPayload{json: []byte(s), data: make([]byte, 8)}.compress()
			assert.ErrorIs(t, validate(invalid), ErrInvalidSegment)
		})
	}
	right.Payload = rowPayload{json: []byte(`{"a":-1,"b":4}`), data: make([]byte, 8)}.compress()
	_, err = mergeRecord(recordState{}, right, defs)
	assert.ErrorIs(t, err, ErrInvalidSegment)
	_, err = splitRow([]byte{2})
	assert.ErrorIs(t, err, ErrInvalidValue)
	broken := rowPayload{json: []byte(`{"a":8}`), data: make([]byte, 4)}
	assert.ErrorIs(t, broken.patch("a", cell{Type: column.Vector32, Text: "abcd"}, defs), ErrInvalidValue)
}

func TestLegacyVectors(t *testing.T) {
	legacy := Schema{"v": legacyVectorType}
	data, err := codec.Pack(objectSchema, legacy)
	require.NoError(t, err)
	schema, defs, err := decodeSchemaObject(data)
	require.NoError(t, err)
	assert.Equal(t, Schema{"v": "VECTOR32(2)"}, schema)
	assert.Equal(t, schemaHash(legacy), defs.hash(schema))
	old := cell{Type: column.LegacyVector, Text: "AACAPwAAAMA="}
	m := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "test"}, Existence: existenceVisible, Values: map[string]cell{"v": old}}
	tbl := Table{fields: defs, records: make(map[string]recordState), store: &Store{options: options{MaxStorePendingWrites: 10, MaxStorePendingBytes: 1024}}}
	frame, err := codec.Pack(objectMutation, m)
	require.NoError(t, err)
	require.NoError(t, tbl.replay(wal.Position{}, frame))
	assert.Equal(t, column.Vector32, tbl.queue[0].Mutation.Values["v"].Type)
	for _, p := range [][]byte{tbl.records["row"].Payload, codec.Compress([]byte(`{"v":"AACAPwAAAMA="}`))} {
		row := Row{schema: defs, payload: p}
		got, ok := row.Get[[]float32]("v")
		require.True(t, ok)
		assert.Equal(t, []float32{1, -2}, got)
	}
	old.Text = "bad"
	assert.ErrorIs(t, tbl.validateEdit("v", &old), ErrInvalidSegment)
	assert.ErrorIs(t, tbl.validateEdit("x", &old), ErrInvalidSegment)
}

func TestVectorUpgrade(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	schema := Schema{"e": "VECTOR(1)", "name": "TEXT"}
	server.PutObject("upgrade/tables/items/schema.bin", mustPackSchema(t, schema))
	m := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "old"}, Existence: existenceVisible, Field: "e", Value: cell{Type: column.LegacyVector, Text: "AACAPw=="}}
	data, err := codec.Pack(objectSegment, segment{ID: "old", SchemaHash: schemaHash(schema), Mutations: []mutation{m}})
	require.NoError(t, err)
	server.PutObject("upgrade/tables/items/segments/old.bin", data)
	s, err := New("s3://table-test/upgrade", WithBucket(bucket))
	require.NoError(t, err)
	_, err = s.Open(ctx, "items", schema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	tbl, err := s.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Equal(t, "VECTOR32(1)", tbl.Schema()["e"])
	row, err := tbl.Read(ctx, "row")
	require.NoError(t, err)
	value, ok := row.Get[[]float32]("e")
	require.True(t, ok)
	assert.Equal(t, []float32{1}, value)
	_, receipt := writeValues(t, tbl, ctx, "row", map[string]any{"e": []float32{2}, "name": "abc"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, tbl.writeCheckpoint(ctx))
	require.NoError(t, tbl.prune(ctx))
	require.NoError(t, s.Close(ctx))
	s, err = New("s3://table-test/upgrade", WithBucket(bucket))
	require.NoError(t, err)
	tbl, err = s.Open(ctx, "items", Schema{"e": "VECTOR32(1)", "name": "TEXT"})
	require.NoError(t, err)
	row, err = tbl.Read(ctx, "row")
	require.NoError(t, err)
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"abc","e":"AAAAQA=="}`, string(raw))
	require.NoError(t, s.Close(ctx))
}

func TestRowLimits(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	opts := []Option{WithBucket(bucket), WithMaxObjectBytes(512), WithMaxValueBytes(100), WithFlushInterval(time.Hour)}
	schema := Schema{}
	for _, field := range []string{"a", "b", "c", "d", "e", "f"} {
		schema[field] = "TEXT"
	}
	open := func(defs Schema) (*Store, *Table) {
		t.Helper()
		st, err := New("s3://table-test/row-limits", opts...)
		require.NoError(t, err)
		tbl, err := st.Open(ctx, "items", defs)
		require.NoError(t, err)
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
		row, err := target.Read(ctx, created.ID())
		require.NoError(t, err)
		checkMergedRow(t, row, schema, value, writer.options.MaxObjectBytes)
	}
	require.NoError(t, table.prune(ctx))
	require.NoError(t, writer.Close(ctx))
	require.NoError(t, other.Close(ctx))
	reopened, loaded := open(nil)
	row, err := loaded.Read(ctx, created.ID())
	require.NoError(t, err)
	checkMergedRow(t, row, schema, value, reopened.options.MaxObjectBytes)
	require.NoError(t, reopened.Close(ctx))
}

func TestRowExpansion(t *testing.T) {

	for _, tc := range []struct {
		kind  string
		value any
	}{
		{"TEXT", strings.Repeat("\x00", 100)},
		{realType, -math.SmallestNonzeroFloat64},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := context.Background()
			store, err := New("s3://table-test/expansion", WithBucket(bucket), WithMaxObjectBytes(256), WithMaxValueBytes(100))
			require.NoError(t, err)
			table, err := store.Open(ctx, "items", Schema{valueField: tc.kind})
			require.NoError(t, err)
			created, _ := writeValues(t, table, ctx, "", map[string]any{valueField: tc.value})
			row, err := table.Read(ctx, created.ID())
			require.NoError(t, err)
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

func TestDecompressionLimit(t *testing.T) {
	payload := codec.Compress([]byte(`{"value":"` + strings.Repeat("x", 512) + `"}`))
	// An oversized advertised size is rejected before decoding even a truncated body.
	_, err := decompressRowPayload(payload[:len(payload)-1], 16)
	assert.ErrorIs(t, err, ErrTooLarge)
}

func TestScalarRows(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	schema := Schema{balanceField: "integer", "ok": "boolean", photoField: "blob", metaField: "json", priceField: "real", whenField: "datetime", "v": vec16Pair}
	open := func() (*Store, *Table) {
		s, err := New("s3://table-test/scalars", WithBucket(bucket), WithWAL(t.TempDir()))
		require.NoError(t, err)
		tbl, err := s.Open(ctx, "items", schema)
		require.NoError(t, err)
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
	stored, err := tbl.Read(ctx, id)
	require.NoError(t, err)
	checkScalarRow(t, stored)
	checkScalarRoundTrip(t, &stored)
	require.NoError(t, tbl.writeCheckpoint(ctx))
	require.NoError(t, tbl.prune(ctx))
	require.NoError(t, s.Close(ctx))
	s, tbl = open()
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	stored, err = tbl.Read(ctx, id)
	require.NoError(t, err)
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
	tbl := Table{fields: defs}
	assert.ErrorIs(t, tbl.validateValue("b", cell{Type: column.Boolean, Integer: 2}), ErrInvalidSegment)
	assert.ErrorIs(t, tbl.validateValue("j", cell{Type: column.JSON, Text: `{`}), ErrInvalidSegment)
}

func TestBlobResize(t *testing.T) {
	defs := mustFields(Schema{"a.x": blobType, "b": blobType, "v": "VECTOR32(1)", "n": integerType, "unused": blobType})
	p := rowPayload{json: []byte("{}")}
	set := func(id string, value any) {
		c, ok := cellFrom(value, defs[id])
		require.True(t, ok)
		require.NoError(t, p.patch(id, c, defs))
	}
	set("a.x", []byte{})
	set("v", []float32{1.5})
	set("b", []byte{7, 8})
	set("n", 42)
	for _, size := range []int{127, 128, 128, 1, 0, 1024, 0} {
		buf := bytes.Repeat([]byte{255}, size)
		set("a.x", buf)
		row := Row{schema: defs, payload: p.compress()}
		a, ok := row.Get[[]byte]("a.x")
		require.True(t, ok)
		assert.Equal(t, buf, a)
		b, ok := row.Get[[]byte]("b")
		require.True(t, ok)
		assert.Equal(t, []byte{7, 8}, b)
		v, ok := row.Get[[]float32]("v")
		require.True(t, ok)
		assert.Equal(t, []float32{1.5}, v)
		assert.Len(t, row.data, 4+3+size+1+min(1, size/128))
	}
	old := stamp{Physical: 1, Actor: "test"}
	newer := stamp{Physical: 2, Actor: "test"}
	dst := recordState{Payload: p.compress(), Fields: map[string]stamp{"a.x": old, "v": old, "b": old, "n": old}}
	src := rowPayload{json: []byte("{}")}
	require.NoError(t, src.patch("a.x", cell{Type: column.Blob, Text: "replacement"}, defs))
	merged, err := mergeRecord(dst, recordState{Payload: src.compress(), Fields: map[string]stamp{"a.x": newer}}, defs)
	require.NoError(t, err)
	row := Row{schema: defs, payload: merged.Payload}
	got, ok := row.Get[[]byte]("a.x")
	require.True(t, ok)
	assert.Equal(t, "replacement", string(got))
	got, ok = row.Get[[]byte]("b")
	assert.True(t, ok)
	assert.Equal(t, []byte{7, 8}, got)
}
func TestInvalidBlob(t *testing.T) {
	defs := mustFields(Schema{"b": blobType})
	for _, data := range [][]byte{{128}, {9, 1}} {
		invalid := rowPayload{json: []byte(`{"b":0}`), data: data}
		assert.ErrorIs(t, invalid.patch("b", cell{Type: column.Blob}, defs), ErrInvalidValue)
	}
}

func TestRenamedFields(t *testing.T) {
	for _, decl := range []string{"NUMBER", legacyDate} {
		_, _, err := Schema{"x": decl}.compile()
		assert.ErrorIs(t, err, ErrInvalidSchema)
	}
	data, err := codec.Pack(objectSchema, Schema{"z": "NUMBER", "a": "DATE"})
	require.NoError(t, err)
	schema, defs, err := decodeSchemaObject(data)
	require.NoError(t, err)
	assert.Equal(t, Schema{"z": realType, "a": dateTimeType}, schema)
	assert.Equal(t, uint64(0x82bf67602b1d2cd), defs.hash(schema))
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
	c, ok := cellFrom(v, defs["v"])
	require.True(t, ok)
	p := rowPayload{json: []byte(`{"v":0}`), data: []byte(c.Text)}
	var reader RowReader
	for _, row := range []Row{
		{schema: defs, payload: p.compress()},
		{schema: defs, editField: "v", editValue: c},
	} {
		reader.Reset(row)
		packed, ok := reader.Get[simd.Packed]("v")
		require.True(t, ok)
		assert.Equal(t, 16, packed.Width)
		assert.Equal(t, p.data, packed.Data)
		assert.Nil(t, reader.vector)
	}
	reader.Reset(Row{schema: defs, payload: p.compress()})
	got, ok := reader.Get[[]float32]("v")
	require.True(t, ok)
	assert.Equal(t, v, got)
}

func TestVectorSegment(t *testing.T) {
	for _, name := range []string{"VECTOR8(768)", "VECTOR16(768)", "VECTOR32(768)"} {
		d := mustFields(Schema{"v": name})["v"]
		c, ok := cellFrom(make([]float32, d.Dims), d)
		require.True(t, ok)
		tbl := Table{fields: fields{"v": d}}
		seg := segment{ID: "vector-segment", Mutations: []mutation{{ID: "vector-row", Stamp: stamp{Physical: 1, Actor: "vector-writer"}, Field: "v", Value: c}}}
		require.NoError(t, tbl.validateSegment(seg))
		assert.Zero(t, testing.AllocsPerRun(100, func() {
			if err := tbl.validateSegment(seg); err != nil {
				t.Fatal(err)
			}
		}), name)
	}
}

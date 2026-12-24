package table

import (
	"encoding/base64"
	"encoding/json/jsontext"
	"math"
	"strings"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/wal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBinaryRows(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	open := func() *Store {
		s, err := New("s3://table-test/binary", WithBucket(bucket), WithWAL(t.TempDir()))
		require.NoError(t, err)
		return s
	}
	s := open()
	schema := Schema{"name": "TEXT", "a": "vector8(3)", "b": "Vector16(3)", "c": "VECTOR32(3)", "d.x": "VECTOR64(3)"}
	tbl, err := s.Open(ctx, "items", schema)
	require.NoError(t, err)
	a := []float32{-1, 0, 1}
	b := []float32{0.1, -0.2, 1}
	c := []float32{1, -2, math.SmallestNonzeroFloat32}
	d := []float64{math.Pi, math.MaxFloat64, -1}
	row, receipt := writeValues(t, tbl, ctx, "", map[string]any{"name": "x", "a": a, "b": b, "c": c, "d.x": d})
	require.NoError(t, receipt.Wait())
	id := row.ID()
	a[1], b[0], d[0] = 1, 2, 0
	verify := func(row Row) {
		got, ok := row.Get[[]float32]("a")
		require.True(t, ok)
		assert.Equal(t, []float32{-1, 0, 1}, got)
		half, ok := row.Get[[]float32]("b")
		require.True(t, ok)
		assert.Equal(t, []float32{0.099975586, -0.19995117, 1}, half)
		single, ok := row.Get[[]float32]("c")
		require.True(t, ok)
		assert.Equal(t, c, single)
		double, ok := row.Get[[]float64]("d.x")
		require.True(t, ok)
		assert.Equal(t, []float64{math.Pi, math.MaxFloat64, -1}, double)
		double[0] = 0
		anyValue, ok := row.Get[any]("d.x")
		require.True(t, ok)
		assert.Equal(t, math.Pi, anyValue.([]float64)[0])
		_, ok = row.Get[[]float32]("d.x")
		assert.False(t, ok)
		raw, err := row.MarshalJSON()
		require.NoError(t, err)
		copy := Row{schema: tbl.fields}
		require.NoError(t, copy.UnmarshalJSON(raw))
		for _, id := range []string{"a", "b", "c", "d.x"} {
			value, ok := row.Get[jsontext.Value](id)
			require.True(t, ok)
			assert.Equal(t, jsontext.Kind('"'), value.Kind())
			before, _ := row.field(id)
			after, _ := copy.field(id)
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
	assert.Len(t, stored.data, 7+6+12+24)
	c = []float32{3, 4, 5}
	_, receipt = writeValues(t, tbl, ctx, id, map[string]any{"name": strings.Repeat("z", 512), "c": c})
	require.NoError(t, receipt.Wait())
	require.NoError(t, tbl.Checkpoint(ctx))
	require.NoError(t, tbl.Prune(ctx))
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
	defs := mustFields(Schema{"a": "VECTOR8(1)", "b": "VECTOR16(1)", "c": "VECTOR32(1)", "d": "VECTOR64(1)"})
	row := Row{schema: defs}
	for _, tc := range []struct {
		id string
		v  any
	}{
		{"a", []float32{float32(math.NaN())}}, {"a", []float32{float32(math.Inf(1))}},
		{"b", []float32{65536}}, {"b", []float32{float32(math.NaN())}},
		{"c", []float32{float32(math.Inf(-1))}}, {"d", []float32{1}}, {"d", []float64{1, 2}}, {"d", []float64{math.Inf(1)}},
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
		{"a", []byte{0, 0, 0, 0, 1}}, {"a", []byte{0, 0, 128, 63, 128}}, {"b", []byte{0, 124}}, {"c", []byte{0, 0, 128, 127}}, {"d", []byte{0, 0, 0, 0, 0, 0, 240, 127}},
	} {
		raw := jsontext.Value(`"` + base64.StdEncoding.EncodeToString(tc.raw) + `"`)
		assert.ErrorIs(t, row.Set(tc.id, raw), ErrInvalidValue)
	}
	row.maxValueBytes = 4
	require.NoError(t, row.Set("c", []float32{1}))
	assert.ErrorIs(t, row.Set("a", []float32{1}), ErrTooLarge)
	assert.ErrorIs(t, row.Set("d", []float64{1}), ErrTooLarge)
}

func TestBinaryMerge(t *testing.T) {
	defs := mustFields(Schema{"a": "VECTOR32(1)", "b": "VECTOR32(1)"})
	old := stamp{Actor: "test", Physical: 1}
	recent := stamp{Actor: "test", Physical: 2}
	makeRecord := func(first, second string, n float32) recordState {
		p := rowPayload{json: []byte("{}")}
		for _, id := range []string{first, second} {
			c, ok := encodeVector([]float32{n}, defs[id])
			require.True(t, ok)
			require.NoError(t, p.patch(id, c))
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
		return tbl.validateCheckpoint(diskCheckpoint{MaxClock: recent, Records: map[string]recordState{"row": record}})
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
	assert.ErrorIs(t, broken.patch("a", cell{Type: TypeVector32, Text: "abcd"}), ErrInvalidValue)
}

func TestLegacyVectors(t *testing.T) {
	legacy := Schema{"v": "VECTOR(2)"}
	data, err := codec.Pack(objectSchema, legacy)
	require.NoError(t, err)
	schema, defs, err := decodeSchemaObject(data)
	require.NoError(t, err)
	assert.Equal(t, Schema{"v": "VECTOR32(2)"}, schema)
	assert.Equal(t, schemaHash(legacy), defs.hash(schema))
	old := cell{Type: legacyVector, Text: "AACAPwAAAMA="}
	m := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "test"}, Existence: existenceVisible, Values: map[string]cell{"v": old}}
	tbl := Table{fields: defs, records: make(map[string]recordState), store: &Store{options: options{MaxStorePendingWrites: 10, MaxStorePendingBytes: 1024}}}
	frame, err := codec.Pack(objectMutation, m)
	require.NoError(t, err)
	require.NoError(t, tbl.replay(wal.Position{}, frame))
	assert.Equal(t, TypeVector32, tbl.queue[0].mutation.Values["v"].Type)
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
	m := mutation{ID: "row", Stamp: stamp{Physical: 1, Actor: "old"}, Existence: existenceVisible, Field: "e", Value: cell{Type: legacyVector, Text: "AACAPw=="}}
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
	require.NoError(t, tbl.Checkpoint(ctx))
	require.NoError(t, tbl.Prune(ctx))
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

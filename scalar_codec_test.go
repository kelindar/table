package table

import (
	"bytes"
	"encoding/json/jsontext"
	"math"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestScalarRows(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	schema := Schema{"balance": "integer", "ok": "boolean", "photo": "blob", "meta": "json", "price": "real", "when": "datetime", "v": "VECTOR16(2)"}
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
	input := map[string]any{"balance": int64(math.MaxInt64), "ok": false, "photo": blob, "meta": meta, "price": 1.25, "when": date, "v": []float32{1, -1}}
	row, receipt := writeValues(t, tbl, ctx, "", input)
	require.NoError(t, receipt.Wait())
	id := row.ID()
	blob[0] = 0
	meta[0] = '!'
	verify := func(row Row) {
		n, ok := row.Get[int64]("balance")
		assert.True(t, ok)
		assert.Equal(t, int64(math.MaxInt64), n)
		b, ok := row.Get[bool]("ok")
		assert.True(t, ok)
		assert.False(t, b)
		buf, ok := row.Get[[]byte]("photo")
		require.True(t, ok)
		require.Equal(t, []byte{255, 0, 1}, buf)
		buf[0] = 0
		raw, ok := row.Get[jsontext.Value]("meta")
		require.True(t, ok)
		assert.Equal(t, `{"a":9223372036854775807,"z":[true,null]}`, string(raw))
		raw[0] = '!'
		doc, ok := row.Get[struct {
			A int64 `json:"a"`
		}]("meta")
		assert.True(t, ok)
		assert.Equal(t, int64(math.MaxInt64), doc.A)
		data, err := row.MarshalJSON()
		require.NoError(t, err)
		assert.Contains(t, string(data), `"balance":9223372036854775807`)
		assert.Contains(t, string(data), `"photo":"/wAB"`)
		assert.Contains(t, string(data), `"ok":false`)
		assert.Contains(t, string(data), `"meta":{"a":9223372036854775807,"z":[true,null]}`)
		copy := Row{schema: tbl.fields}
		require.NoError(t, copy.UnmarshalJSON(data))
		for field := range schema {
			before, exists := row.Get[any](field)
			assert.True(t, exists)
			after, exists := copy.Get[any](field)
			assert.True(t, exists)
			assert.Equal(t, before, after)
		}
	}
	verify(row)
	stored, err := tbl.Read(ctx, id)
	require.NoError(t, err)
	verify(stored)
	data, err := stored.MarshalJSON()
	require.NoError(t, err)
	require.NoError(t, stored.UnmarshalJSON(data))
	assert.Empty(t, stored.editField)
	assert.Empty(t, stored.edits)
	require.NoError(t, tbl.writeCheckpoint(ctx))
	require.NoError(t, tbl.prune(ctx))
	require.NoError(t, s.Close(ctx))
	s, tbl = open()
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	stored, err = tbl.Read(ctx, id)
	require.NoError(t, err)
	verify(stored)
	for field, q := range map[string]any{"balance": uint64(math.MaxInt64), "ok": false, "meta": map[string]any{"a": int64(math.MaxInt64), "z": []any{true, nil}}, "photo": []byte{255, 0, 1}, "price": 1.25, "when": date} {
		var ids []string
		for m, err := range tbl.Find(ctx, field, q) {
			require.NoError(t, err)
			ids = append(ids, m.ID())
		}
		assert.Equal(t, []string{id}, ids, field)
	}
}

func TestScalarValues(t *testing.T) {
	defs := mustFields(Schema{"n": "INTEGER", "b": "BOOLEAN", "j": "JSON", "p": "BLOB"})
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
		for _, v := range []string{`null`, `true`, `"text"`, `[1,{"a":2}]`, `1.2345678901234567890123456`} {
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
	assert.ErrorIs(t, tbl.validateValue("b", cell{Type: TypeBoolean, Integer: 2}), ErrInvalidSegment)
	assert.ErrorIs(t, tbl.validateValue("j", cell{Type: TypeJSON, Text: `{`}), ErrInvalidSegment)
}

func TestBlobResize(t *testing.T) {
	defs := mustFields(Schema{"a.x": "BLOB", "b": "BLOB", "v": "VECTOR32(1)", "n": "INTEGER", "unused": "BLOB"})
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
	require.NoError(t, src.patch("a.x", cell{Type: TypeBlob, Text: "replacement"}, defs))
	merged, err := mergeRecord(dst, recordState{Payload: src.compress(), Fields: map[string]stamp{"a.x": newer}}, defs)
	require.NoError(t, err)
	row := Row{schema: defs, payload: merged.Payload}
	got, ok := row.Get[[]byte]("a.x")
	require.True(t, ok)
	assert.Equal(t, "replacement", string(got))
	got, ok = row.Get[[]byte]("b")
	assert.True(t, ok)
	assert.Equal(t, []byte{7, 8}, got)
	for _, data := range [][]byte{{128}, {9, 1}} {
		invalid := rowPayload{json: []byte(`{"b":0}`), data: data}
		assert.ErrorIs(t, invalid.patch("b", cell{Type: TypeBlob}, defs), ErrInvalidValue)
	}
}

func TestRenamedFields(t *testing.T) {
	for _, decl := range []string{"NUMBER", "date"} {
		_, _, err := Schema{"x": decl}.compile()
		assert.ErrorIs(t, err, ErrInvalidSchema)
	}
	data, err := codec.Pack(objectSchema, Schema{"z": "NUMBER", "a": "DATE"})
	require.NoError(t, err)
	schema, defs, err := decodeSchemaObject(data)
	require.NoError(t, err)
	assert.Equal(t, Schema{"z": "REAL", "a": "DATETIME"}, schema)
	assert.Equal(t, uint64(0x82bf67602b1d2cd), defs.hash(schema))
}

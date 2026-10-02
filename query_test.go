package table

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"math"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func rawJSON(value string) jsontext.Value { return jsontext.Value(value) }

func TestRowSetGet(t *testing.T) {
	row := Row{schema: map[string]Field{
		"text":   {Type: TypeText},
		"number": {Type: TypeNumber},
		"date":   {Type: TypeDate},
		"select": {Type: TypeSelect},
	}}
	wantTime := time.Unix(12, 34)
	require.NoError(t, row.Set("text", "hello"))
	require.NoError(t, row.Set("number", int64(42)))
	require.NoError(t, row.Set("date", wantTime))
	require.NoError(t, row.Set("select", "first"))

	text, ok := row.Get[string]("text")
	assert.True(t, ok)
	assert.Equal(t, "hello", text)
	text, ok = row.Get[string]("select")
	assert.True(t, ok)
	assert.Equal(t, "first", text)
	number, ok := row.Get[float64]("number")
	assert.True(t, ok)
	assert.Equal(t, float64(42), number)
	date, ok := row.Get[time.Time]("date")
	assert.True(t, ok)
	assert.True(t, wantTime.Equal(date))
	nanos, ok := row.Get[int64]("date")
	assert.True(t, ok)
	assert.Equal(t, wantTime.UnixNano(), nanos)
	count, ok := row.Get[int]("number")
	assert.True(t, ok)
	assert.Equal(t, 42, count)
	_, ok = row.Get[string]("missing")
	assert.False(t, ok)

	anyNumber, ok := row.Get[any]("number")
	assert.True(t, ok)
	assert.Equal(t, float64(42), anyNumber)
	raw, ok := row.Get[jsontext.Value]("text")
	assert.True(t, ok)
	assert.Equal(t, `"hello"`, string(raw))
	raw, ok = row.Get[jsontext.Value]("number")
	assert.True(t, ok)
	assert.Equal(t, "42", string(raw))
	raw, ok = row.Get[jsontext.Value]("date")
	assert.True(t, ok)
	assert.True(t, jsontext.Value(raw).IsValid())
	assert.Nil(t, dynamicValue(cell{}))

	// A Set changes only this row's value map.
	require.NoError(t, row.Set("text", "local"))
	text, ok = row.Get[string]("text")
	assert.True(t, ok)
	assert.Equal(t, "local", text)
}

func TestRowSetJSON(t *testing.T) {
	row := Row{schema: map[string]Field{
		"text":   {Type: TypeText},
		"number": {Type: TypeNumber},
		"date":   {Type: TypeDate},
		"select": {Type: TypeSelect},
	}}
	date := jsontext.Value(`"2024-01-02T03:04:05.000000006Z"`)
	for field, value := range map[string]jsontext.Value{
		"text":   rawJSON(`"from-json"`),
		"number": rawJSON(`12.5`),
		"date":   date,
		"select": rawJSON(`"choice"`),
	} {
		require.NoError(t, row.Set(field, value))
	}
	text, ok := row.Get[string]("text")
	assert.True(t, ok)
	assert.Equal(t, "from-json", text)
	number, ok := row.Get[float64]("number")
	assert.True(t, ok)
	assert.Equal(t, 12.5, number)
	gotDate, ok := row.Get[time.Time]("date")
	assert.True(t, ok)
	assert.Equal(t, "2024-01-02T03:04:05.000000006Z", gotDate.Format(time.RFC3339Nano))

	for _, tc := range []struct {
		field string
		value jsontext.Value
	}{
		{"missing", rawJSON(`"value"`)},
		{"text", rawJSON(`12`)},
		{"number", rawJSON(`"12"`)},
		{"number", rawJSON(`null`)},
		{"number", rawJSON(`{}`)},
		{"number", rawJSON(`[]`)},
		{"number", rawJSON(`1e9999`)},
		{"number", rawJSON(`-1e9999`)},
		{"number", rawJSON(`"NaN"`)},
		{"number", rawJSON(`"Infinity"`)},
		{"number", rawJSON(`"-Infinity"`)},
		{"date", rawJSON(`"not-a-date"`)},
		{"date", rawJSON(`"1000-01-01T00:00:00Z"`)},
		{"date", rawJSON(`"9999-01-01T00:00:00Z"`)},
		{"select", rawJSON(`null`)},
	} {
		assert.ErrorIs(t, row.Set(tc.field, tc.value), ErrInvalidValue, tc.field)
	}
	assert.ErrorIs(t, row.Set("text", jsontext.Value(``)), ErrInvalidValue)

	raw, ok := row.Get[jsontext.Value]("text")
	assert.True(t, ok)
	assert.True(t, bytes.Equal(raw, jsontext.Value(`"from-json"`)))
}

func BenchmarkSetJSON(b *testing.B) {
	for _, tc := range []struct {
		name  string
		kind  Type
		value jsontext.Value
	}{
		{"number", TypeNumber, rawJSON(`12.5`)},
		{"date", TypeDate, rawJSON(`"2024-01-02T03:04:05.000000006Z"`)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			row := Row{schema: Schema{"value": {Type: tc.kind}}, edits: make(map[string]cell)}
			b.ReportAllocs()
			for b.Loop() {
				if err := row.Set("value", tc.value); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRowSetNumbers(t *testing.T) {
	row := Row{schema: map[string]Field{"n": {Type: TypeNumber}}}
	for _, input := range []any{float64(1), float32(2), int(3), int8(4), int16(5), int32(6), int64(7), uint(8), uint8(9), uint16(10), uint32(11), uint64(12)} {
		require.NoError(t, row.Set("n", input))
	}
	got, ok := row.Get[float64]("n")
	assert.True(t, ok)
	assert.Equal(t, float64(12), got)
	integer, ok := row.Get[uint64]("n")
	assert.True(t, ok)
	assert.Equal(t, uint64(12), integer)
	require.NoError(t, row.Set("n", 12.5))
	_, ok = row.Get[int]("n")
	assert.False(t, ok)

	for _, input := range []any{math.NaN(), math.Inf(1), math.Inf(-1), uint64(1<<53 + 1), int64(1<<53 + 1), true} {
		assert.ErrorIs(t, row.Set("n", input), ErrInvalidValue)
	}
	assert.ErrorIs(t, row.Set("n", time.Time{}), ErrInvalidValue)
	tooEarly := time.Date(1000, time.January, 1, 0, 0, 0, 0, time.UTC)
	dateRow := Row{schema: map[string]Field{"d": {Type: TypeDate}}}
	assert.ErrorIs(t, dateRow.Set("d", tooEarly), ErrInvalidValue)

	invalidType := Row{schema: map[string]Field{"invalid": {Type: Type(99)}}}
	assert.ErrorIs(t, invalidType.Set("invalid", rawJSON(`1`)), ErrInvalidValue)
	_, ok = as[jsontext.Value](cell{Type: TypeNumber, Number: math.NaN()})
	assert.False(t, ok)
	_, ok = as[bool](cell{Type: TypeText, Text: "true"})
	assert.False(t, ok)
	_, ok = numberAs[complex64](1)
	assert.False(t, ok)
}

func TestRowNumberJSON(t *testing.T) {
	for _, number := range []float64{0, math.Copysign(0, -1), 1.25, -17, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		row := Row{
			schema:  Schema{"name": {Type: TypeText}, "number": {Type: TypeNumber}},
			payload: codec.Compress([]byte(`{"name":"kept","number":1}`)),
		}
		require.NoError(t, row.Set("number", number))
		raw, err := row.MarshalJSON()
		require.NoError(t, err)
		var decoded struct {
			Name   string  `json:"name"`
			Number float64 `json:"number"`
		}
		require.NoError(t, json.Unmarshal(raw, &decoded))
		assert.Equal(t, "kept", decoded.Name)
		assert.Equal(t, number, decoded.Number)
		assert.Equal(t, math.Signbit(number), math.Signbit(decoded.Number))
	}
}

func TestNumberGet(t *testing.T) {
	row := Row{schema: map[string]Field{"n": {Type: TypeNumber}}}
	require.NoError(t, row.Set("n", 12))
	tests := []struct {
		name string
		get  func() (any, bool)
		want any
	}{
		{"float32", func() (any, bool) { v, ok := row.Get[float32]("n"); return v, ok }, float32(12)},
		{"int", func() (any, bool) { v, ok := row.Get[int]("n"); return v, ok }, int(12)},
		{"int8", func() (any, bool) { v, ok := row.Get[int8]("n"); return v, ok }, int8(12)},
		{"int16", func() (any, bool) { v, ok := row.Get[int16]("n"); return v, ok }, int16(12)},
		{"int32", func() (any, bool) { v, ok := row.Get[int32]("n"); return v, ok }, int32(12)},
		{"int64", func() (any, bool) { v, ok := row.Get[int64]("n"); return v, ok }, int64(12)},
		{"uint", func() (any, bool) { v, ok := row.Get[uint]("n"); return v, ok }, uint(12)},
		{"uint8", func() (any, bool) { v, ok := row.Get[uint8]("n"); return v, ok }, uint8(12)},
		{"uint16", func() (any, bool) { v, ok := row.Get[uint16]("n"); return v, ok }, uint16(12)},
		{"uint32", func() (any, bool) { v, ok := row.Get[uint32]("n"); return v, ok }, uint32(12)},
		{"uint64", func() (any, bool) { v, ok := row.Get[uint64]("n"); return v, ok }, uint64(12)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got, ok := test.get()
			assert.True(t, ok)
			assert.Equal(t, test.want, got)
		})
	}

	for _, tc := range []struct {
		value float64
		get   func() bool
	}{
		{256, func() bool { _, ok := row.Get[int8]("n"); return ok }},
		{-1, func() bool { _, ok := row.Get[uint8]("n"); return ok }},
		{0.1, func() bool { _, ok := row.Get[float32]("n"); return ok }},
	} {
		require.NoError(t, row.Set("n", tc.value))
		assert.False(t, tc.get())
	}
}

func TestTableEach(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New(bucket, "query")
	require.NoError(t, err)
	table, err := store.Create(ctx, "items", Schema{
		"name":  {Type: TypeText},
		"score": {Type: TypeNumber},
	})
	require.NoError(t, err)
	created, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "one", "score": 3.5})
	require.NoError(t, receipt.Wait(context.Background()))
	id := created.ID()

	var seen int
	for row := range table.Each(ctx) {
		seen++
		assert.Equal(t, id, row.ID())
		name, ok := row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "one", name)
		require.NoError(t, row.Set("name", "changed"))
		name, ok = row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "changed", name)
	}
	assert.Equal(t, 1, seen)

	unchanged, found, err := table.Read(ctx, id)
	require.NoError(t, err)
	require.True(t, found)
	name, ok := unchanged.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "one", name)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	seen = 0
	for range table.Each(canceled) {
		seen++
	}
	assert.Zero(t, seen)
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

	canceled, cancel = context.WithCancel(ctx)
	for range table.Each(canceled) {
		cancel()
	}
	cancel()
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

	receipt, err = table.Delete(ctx, id)
	require.NoError(t, err)
	require.NoError(t, receipt.Wait(context.Background()))
	seen = 0
	for range table.Each(ctx) {
		seen++
	}
	assert.Zero(t, seen)
	require.NoError(t, store.Close(ctx))
}

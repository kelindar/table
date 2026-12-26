package table

import (
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"math"
	"runtime"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	rows "github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const numberField = "number"

func TestCloneEdits(t *testing.T) {
	row := Row{schema: mustFields(testSchema())}
	require.NoError(t, row.Set(nameField, "original"))
	require.NoError(t, row.Set(scoreField, 1))
	clone := row.Clone()
	require.NoError(t, clone.Set(nameField, "clone"))
	require.NoError(t, row.Set(scoreField, 2))
	name, ok := row.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "original", name)
	name, ok = clone.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "clone", name)
	score, ok := clone.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 1, score)
}

func TestCloneCached(t *testing.T) {
	payload := codec.Compress([]byte(`{"name":"before","score":1}`))
	row := Row{schema: mustFields(testSchema()), payload: payload}
	name, ok := row.Get[string](nameField)
	require.True(t, ok)
	assert.Equal(t, "before", name)
	decoded := &row.payload[0]

	score, ok := row.Get[float64](scoreField)
	require.True(t, ok)
	assert.Equal(t, 1.0, score)
	assert.Same(t, decoded, &row.payload[0])

	require.NoError(t, row.Set(nameField, "parent"))
	require.NoError(t, row.Set(scoreField, 2))
	clone := row.Clone()
	assert.Same(t, &row.payload[0], &clone.payload[0])
	require.NoError(t, clone.Set(nameField, "clone"))
	require.NoError(t, row.Set(scoreField, 3))

	name, ok = row.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "parent", name)
	name, ok = clone.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "clone", name)
	score, ok = row.Get[float64](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 3.0, score)
	score, ok = clone.Get[float64](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 2.0, score)
	data, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"parent","score":3}`, string(data))
	data, err = clone.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"clone","score":2}`, string(data))
	original, err := new(rows.Buffer).Unpack(payload, 0)
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"before","score":1}`, string(original.JSON))
	assert.JSONEq(t, string(original.JSON), string(row.payload))
}

func TestCloneScan(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/clone", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	created, receipt := table.Insert(ctx, func(row *Row) error {
		return row.Set(nameField, "before")
	})
	require.NoError(t, receipt.Wait())
	var snapshot Row
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		snapshot = row.Clone()
	}
	require.Equal(t, created.ID(), snapshot.ID())
	_, receipt = table.Write(ctx, created.ID(), func(row *Row) error {
		return row.Set(nameField, "after")
	})
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Close(ctx))
	name, ok := snapshot.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "before", name)
}

func TestRowSetGet(t *testing.T) {
	row := Row{schema: mustFields(Schema{
		"text":      textType,
		numberField: realType,
		legacyDate:  dateTimeType,
		statusField: "TEXT IN ('first','choice')",
	})}
	wantTime := time.Unix(12, 34)
	require.NoError(t, row.Set("text", "discarded"))
	require.NoError(t, row.Set("text", "hello"))
	require.NoError(t, row.Set(numberField, int64(42)))
	require.NoError(t, row.Set(legacyDate, wantTime))
	require.NoError(t, row.Set(statusField, "first"))

	text, ok := row.Get[string]("text")
	assert.True(t, ok)
	assert.Equal(t, "hello", text)
	text, ok = row.Get[string](statusField)
	assert.True(t, ok)
	assert.Equal(t, "first", text)
	number, ok := row.Get[float64](numberField)
	assert.True(t, ok)
	assert.Equal(t, float64(42), number)
	date, ok := row.Get[time.Time](legacyDate)
	assert.True(t, ok)
	assert.True(t, wantTime.Equal(date))
	nanos, ok := row.Get[int64](legacyDate)
	assert.True(t, ok)
	assert.Equal(t, wantTime.UnixNano(), nanos)
	count, ok := row.Get[int](numberField)
	assert.True(t, ok)
	assert.Equal(t, 42, count)
	_, ok = row.Get[string]("missing")
	assert.False(t, ok)

	checkRowConversions(t, row)
}

func checkRowConversions(t *testing.T, row Row) {
	t.Helper()
	anyNumber, ok := row.Get[any](numberField)
	assert.True(t, ok)
	assert.Equal(t, float64(42), anyNumber)
	raw, ok := row.Get[jsontext.Value]("text")
	assert.True(t, ok)
	assert.Equal(t, `"hello"`, string(raw))
	raw, ok = row.Get[jsontext.Value](numberField)
	assert.True(t, ok)
	assert.Equal(t, "42", string(raw))
	raw, ok = row.Get[jsontext.Value](legacyDate)
	assert.True(t, ok)
	assert.True(t, jsontext.Value(raw).IsValid())
	assert.Nil(t, cell{}.Value())

	// A Set changes only this row's value map.
	require.NoError(t, row.Set("text", "local"))
	text, ok := row.Get[string]("text")
	assert.True(t, ok)
	assert.Equal(t, "local", text)
}

func BenchmarkRowGet(b *testing.B) {
	schema := mustFields(testSchema())
	payload := codec.Compress([]byte(`{"name":"hello","score":12.5}`))
	for i, label := range []string{"one", "two"} {
		b.Run("cold/"+label, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				row := Row{payload: payload, schema: schema}
				benchmarkGetFields(b, &row, i == 1)
			}
		})
		b.Run("warm/"+label, func(b *testing.B) {
			row := Row{payload: payload, schema: schema}
			benchmarkGetFields(b, &row, i == 1)
			b.ReportAllocs()
			for b.Loop() {
				benchmarkGetFields(b, &row, i == 1)
			}
		})
	}
}

func benchmarkGetFields(b *testing.B, row *Row, both bool) {
	name, ok := row.Get[string](nameField)
	if !ok {
		b.Fatal("missing name")
	}
	if both {
		if _, ok := row.Get[float64](scoreField); !ok {
			b.Fatal("missing score")
		}
	}
	runtime.KeepAlive(name)
}

func TestRowSetNumbers(t *testing.T) {
	row := Row{schema: mustFields(Schema{"n": realType})}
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
	dateRow := Row{schema: mustFields(Schema{"d": dateTimeType})}
	assert.ErrorIs(t, dateRow.Set("d", tooEarly), ErrInvalidValue)

	invalidType := Row{schema: fields{"invalid": {}}}
	assert.ErrorIs(t, invalidType.Set("invalid", rawJSON(`1`)), ErrInvalidValue)

}

func TestRowNumberJSON(t *testing.T) {
	for _, number := range []float64{0, math.Copysign(0, -1), 1.25, -17, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		row := Row{
			schema:  mustFields(Schema{nameField: textType, numberField: realType}),
			payload: codec.Compress([]byte(`{"name":"kept","number":1}`)),
		}
		require.NoError(t, row.Set(numberField, number))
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
	row := Row{schema: mustFields(Schema{"n": realType})}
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

func TestRowChanges(t *testing.T) {
	field, one, many := rowChanges(Row{})
	assert.Empty(t, field)
	assert.Empty(t, one)
	assert.Nil(t, many)

	field, one, many = rowChanges(Row{edits: map[string]cell{nameField: {Type: column.Text, Text: "one"}}})
	assert.Equal(t, nameField, field)
	assert.Equal(t, cell{Type: column.Text, Text: "one"}, one)
	assert.Nil(t, many)

	_, _, many = rowChanges(Row{edits: map[string]cell{
		nameField:  {Type: column.Text, Text: "one"},
		scoreField: {Type: column.Real, Number: 2},
	}})
	assert.Len(t, many, 2)
}

package table

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"maps"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	rows "github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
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

const (
	jsonTextField = "text"
	jsonScore     = `{"score":12.5}`
	jsonPair      = `{"name":"hello","score":12.5}`
	jsonInline    = `{"score":1}`
	jsonBefore    = `{"name":"before","score":1}`
)

func rawJSON(value string) jsontext.Value { return jsontext.Value(value) }

func TestRowSetJSON(t *testing.T) {
	const escapedField = "escaped"
	row := Row{schema: mustFields(Schema{
		jsonTextField: textType,
		escapedField:  textType,
		numberField:   realType,
		legacyDate:    dateTimeType,
		statusField:   "TEXT IN ('first','choice')",
	})}
	date := jsontext.Value(`"2024-01-02T03:04:05.000000006Z"`)
	for field, value := range map[string]jsontext.Value{
		jsonTextField: rawJSON(`"from-json"`),
		escapedField:  rawJSON(`"quote: \" and newline:\n"`),
		numberField:   rawJSON(`12.5`),
		legacyDate:    date,
		statusField:   rawJSON(`"choice"`),
	} {
		require.NoError(t, row.Set(field, value))
	}
	text, ok := row.Get[string](jsonTextField)
	assert.True(t, ok)
	assert.Equal(t, "from-json", text)
	escaped, ok := row.Get[string](escapedField)
	assert.True(t, ok)
	assert.Equal(t, "quote: \" and newline:\n", escaped)
	number, ok := row.Get[float64](numberField)
	assert.True(t, ok)
	assert.Equal(t, 12.5, number)
	gotDate, ok := row.Get[time.Time](legacyDate)
	assert.True(t, ok)
	assert.Equal(t, "2024-01-02T03:04:05.000000006Z", gotDate.Format(time.RFC3339Nano))
	require.NoError(t, row.Set(numberField, rawJSON(`1.25e+2`)))
	number, ok = row.Get[float64](numberField)
	assert.True(t, ok)
	assert.Equal(t, 125.0, number)
	require.NoError(t, row.Set(numberField, rawJSON(`-0`)))
	number, ok = row.Get[float64](numberField)
	assert.True(t, ok)
	assert.True(t, math.Signbit(number))

	checkInvalidJSON(t, &row)
	raw, ok := row.Get[jsontext.Value](jsonTextField)
	assert.True(t, ok)
	assert.True(t, bytes.Equal(raw, jsontext.Value(`"from-json"`)))
}

func checkInvalidJSON(t *testing.T, row *Row) {
	t.Helper()
	for _, tc := range []struct {
		field string
		value jsontext.Value
	}{
		{"undeclared", rawJSON(`"value"`)},
		{jsonTextField, rawJSON(`12`)},
		{numberField, rawJSON(`"12"`)},
		{numberField, rawJSON(`null`)},
		{numberField, rawJSON(`{}`)},
		{numberField, rawJSON(`[]`)},
		{numberField, rawJSON(`1e9999`)},
		{numberField, rawJSON(`-1e9999`)},
		{numberField, rawJSON(`"NaN"`)},
		{numberField, rawJSON(`"Infinity"`)},
		{numberField, rawJSON(`"-Infinity"`)},
		{legacyDate, rawJSON(`"not-a-date"`)},
		{legacyDate, rawJSON(`"2024-01-02T3:04:05Z"`)},
		{legacyDate, rawJSON(`"2024-01-02T03:04:05,1Z"`)},
		{legacyDate, rawJSON(`"2024-01-02T03:04:05+24:00"`)},
		{legacyDate, rawJSON(`"2024-01-02T03:04:05+01:60"`)},
		{legacyDate, rawJSON(`"1000-01-01T00:00:00Z"`)},
		{legacyDate, rawJSON(`"9999-01-01T00:00:00Z"`)},
		{statusField, rawJSON(`null`)},
	} {
		assert.ErrorIs(t, row.Set(tc.field, tc.value), ErrInvalidValue, tc.field)
	}
	assert.ErrorIs(t, row.Set(jsonTextField, jsontext.Value(``)), ErrInvalidValue)
}

func BenchmarkSetJSON(b *testing.B) {
	for _, tc := range []struct {
		name  string
		kind  string
		value jsontext.Value
	}{
		{numberField, realType, rawJSON(`12.5`)},
		{legacyDate, dateTimeType, rawJSON(`"2024-01-02T03:04:05.000000006Z"`)},
	} {
		b.Run(tc.name, func(b *testing.B) {
			row := Row{schema: mustFields(Schema{"value": tc.kind}), edits: make(map[string]cell)}
			b.ReportAllocs()
			for b.Loop() {
				if err := row.Set("value", tc.value); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestRowMarshalJSON(t *testing.T) {
	t.Run("zero", func(t *testing.T) {
		var row Row
		data, err := row.MarshalJSON()
		require.NoError(t, err)
		assert.Equal(t, "{}", string(data))
		assert.Empty(t, row.ID())
		_, ok := row.Get[string](nameField)
		assert.False(t, ok)
	})
	t.Run("dictionary and binary edits", func(t *testing.T) {
		payload := rows.Payload{JSON: []byte(`{"kind":0,"one":0,"two":2}`), Data: []byte{1, 1, 1, 2}}
		row := Row{schema: mustFields(Schema{"kind": "TEXT IN ('old','new')", "one": blobType, "two": blobType}), payload: payload.Compress()}
		original := row.Clone()
		require.NoError(t, row.Set("kind", "new"))
		raw, err := row.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, `{"kind":"new","one":"AQ==","two":"Ag=="}`, string(raw))

		_, ok := row.Get[[]byte]("one")
		require.True(t, ok)
		require.NoError(t, row.Set("two", []byte{3}))
		raw, err = row.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, `{"kind":"new","one":"AQ==","two":"Aw=="}`, string(raw))
		raw, err = original.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, `{"kind":"old","one":"AQ==","two":"Ag=="}`, string(raw))
	})

	t.Run("cached output is owned", func(t *testing.T) {
		row := Row{
			schema:  mustFields(testSchema()),
			payload: codec.Compress([]byte(jsonBefore)),
		}
		_, ok := row.Get[string](nameField)
		require.True(t, ok)

		var marshaler interface{ MarshalJSON() ([]byte, error) } = row
		data, err := marshaler.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, jsonBefore, string(data))
		data[0] = '!'

		data, err = marshaler.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, jsonBefore, string(data))
	})
}

func TestRowUnmarshal(t *testing.T) {
	const updated = `{"score":2}`
	for _, tc := range []struct {
		name   string
		staged string
		input  string
		want   string
	}{
		{"empty object", "", `{}`, `{}`},
		{"one", "", jsonScore, jsonScore},
		{"two", "", jsonPair, jsonPair},
		{"replace inline", jsonInline, updated, updated},
		{"promote inline", jsonInline, `{"name":"hello"}`, `{"name":"hello","score":1}`},
		{"replace map", jsonBefore, updated, `{"name":"before","score":2}`},
		{"keep map", jsonBefore, `{}`, jsonBefore},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := Row{schema: mustFields(testSchema())}
			switch tc.staged {
			case jsonInline:
				require.NoError(t, row.Set(scoreField, 1))
			case jsonBefore:
				require.NoError(t, row.Set(nameField, "before"))
				require.NoError(t, row.Set(scoreField, 1))
			}
			snapshot := row
			require.NoError(t, row.UnmarshalJSON([]byte(tc.input)))
			data, err := row.MarshalJSON()
			require.NoError(t, err)
			assert.JSONEq(t, tc.want, string(data))
			if tc.staged != "" {
				data, err = snapshot.MarshalJSON()
				require.NoError(t, err)
				assert.JSONEq(t, tc.staged, string(data))
			}
		})
	}
}

func TestJSONRollback(t *testing.T) {
	for _, staged := range []string{"inline", "map"} {
		for _, tc := range []struct {
			name  string
			input string
			err   error
		}{
			{"unknown field", `{"score":2,"missing":3}`, ErrInvalidValue},
			{"size limit", `{"score":2,"name":"too-long"}`, ErrTooLarge},
			{"wrong type", `{"score":2,"name":false}`, ErrInvalidValue},
		} {
			t.Run(staged+"/"+tc.name, func(t *testing.T) {
				row := Row{schema: mustFields(testSchema()), maxValueBytes: 7}
				require.NoError(t, row.Set(nameField, "before"))
				if staged == "map" {
					require.NoError(t, row.Set(scoreField, 1))
				}
				before := row
				before.edits = maps.Clone(row.edits)
				assert.ErrorIs(t, row.UnmarshalJSON([]byte(tc.input)), tc.err)
				assert.Equal(t, before, row)
			})
		}
	}
}

func TestJSONStaging(t *testing.T) {
	t.Run("stored equality", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema()), payload: codec.Compress([]byte(jsonBefore))}
		require.NoError(t, row.UnmarshalJSON([]byte(jsonInline)))
		assert.JSONEq(t, jsonBefore, string(row.payload))
		field, _, values := rowChanges(row)
		assert.Empty(t, field)
		assert.Empty(t, values)
		require.NoError(t, row.Set(scoreField, 2))
		require.NoError(t, row.UnmarshalJSON([]byte(jsonInline)))
		field, value, values := rowChanges(row)
		assert.Equal(t, scoreField, field)
		assert.Equal(t, cell{Type: column.Real, Number: 1}, value)
		assert.Empty(t, values)
	})

	t.Run("cache rollback", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema()), payload: codec.Compress([]byte(jsonBefore))}
		before := row
		assert.ErrorIs(t, row.UnmarshalJSON([]byte(`{"name":"before","missing":2}`)), ErrInvalidValue)
		assert.Equal(t, before, row)
	})

	t.Run("corrupt payload", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema()), payload: []byte("broken")}
		require.NoError(t, row.Set(scoreField, 1))
		before := row
		assert.Error(t, row.UnmarshalJSON([]byte(`{"score":2,"name":"hello"}`)))
		assert.Equal(t, before, row)
	})

	t.Run("owns input", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema())}
		data := []byte(`{"name":"before"}`)
		require.NoError(t, row.UnmarshalJSON(data))
		clear(data)
		name, ok := row.Get[string](nameField)
		assert.True(t, ok)
		assert.Equal(t, "before", name)
	})
}

func TestJSONWrite(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/json-staging", WithBucket(bucket), WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	tbl := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := tbl.Write(ctx, "", func(row *Row) error {
		return row.UnmarshalJSON([]byte(jsonInline))
	})
	require.NotNil(t, receipt.done)
	require.NoError(t, row.Set(scoreField, 99))
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())
	stored := mustRead(ctx, t, tbl, row.ID())
	score, ok := stored.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 1, score)
	_, receipt = tbl.Write(ctx, row.ID(), func(row *Row) error {
		return row.UnmarshalJSON([]byte(jsonInline))
	})
	assert.NoError(t, receipt.err)
	assert.Nil(t, receipt.done)
}

func BenchmarkUnmarshalJSON(b *testing.B) {
	schema := mustFields(testSchema())
	for _, tc := range []struct {
		name    string
		data    string
		payload string
	}{
		{"one", jsonScore, ""},
		{"two", jsonPair, ""},
		{"empty", `{}`, ""},
		{"stored", jsonScore, jsonInline},
		{"unchanged", jsonScore, jsonScore},
	} {
		b.Run(tc.name, func(b *testing.B) {
			data := []byte(tc.data)
			var payload []byte
			if tc.payload != "" {
				payload = codec.Compress([]byte(tc.payload))
			}
			b.ReportAllocs()
			for b.Loop() {
				row := Row{schema: schema, payload: payload}
				if err := row.UnmarshalJSON(data); err != nil {
					b.Fatal(err)
				}
				runtime.KeepAlive(row)
			}
		})
	}
}

func TestMarshalEdits(t *testing.T) {
	defs := mustFields(Schema{
		"s": "TEXT IN ('red','blue')", "unset": "TEXT IN ('on','off')",
		"img": blobType, "icon": blobType, "spare": blobType,
	})
	r := Row{schema: defs, payload: []byte(`{"s":0,"img":0,"icon":2}`), data: []byte{1, 1, 1, 2}}
	require.NoError(t, r.Set("img", []byte("x")))
	require.NoError(t, r.Set("s", "blue"))
	raw, err := r.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"s":"blue","img":"eA==","icon":"Ag=="}`, string(raw))
	r.data = r.data[:2]
	_, err = r.MarshalJSON()
	assert.ErrorIs(t, err, ErrInvalidValue)
}

func TestDocumentOwnership(t *testing.T) {
	defs := mustFields(Schema{"doc": jsonType})
	var r RowReader
	load := func(payload string) {
		r.Reset(Row{schema: defs, payload: codec.Compress([]byte(payload))})
	}
	load(`{"doc":{"key":"first"}}`)
	parsed, ok := r.Get[gjson.Result]("doc")
	require.True(t, ok)
	raw, ok := r.Get[jsontext.Value]("doc")
	require.True(t, ok)
	values, ok := r.Get[map[string]string]("doc")
	require.True(t, ok)

	load(`{"doc":{"key":"other"}}`)
	next, ok := r.Get[gjson.Result]("doc")
	require.True(t, ok)
	assert.Equal(t, "other", next.Get("key").String())
	assert.Equal(t, "first", parsed.Get("key").String())
	assert.Equal(t, "first", values["key"])
	assert.JSONEq(t, `{"key":"first"}`, string(raw))
}

func TestCompactImport(t *testing.T) {
	defs := mustFields(Schema{"s": textType, "n": integerType, "b": booleanType, "v": realType, "j": jsonType})
	for _, doc := range []string{
		`{"s":"hi","n":9223372036854775807,"b":false,"v":-1.5e2,"j":null}`,
		`{"s":"","b":true,"n":-1}`, `{"v":3.14,"s":"tail"}`,
		`{"s":"\"雪\\","n":-42,"b":true}`, `{"s":"abc\n\t\uD83D\uDE00","j":null}`,
	} {
		buf := []byte(doc)
		require.True(t, codec.VisitCompact(buf, func(string, gjson.Result) bool { return true }))
		row := Row{schema: defs}
		require.NoError(t, row.UnmarshalJSON(buf))
		clear(buf)
		data, err := row.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, doc, string(data))
	}
	for _, doc := range []string{
		`{"s":"a","s":"b"}`, `{"s":"a","\u0073":"b"}`, `{"s":"a",}`,
		`{"s":"\uD800"}`, `{"s":"\q"}`, `{"s":"x\","n":0}`, "{\"s\":\"\xff\"}",
		`{"s":"a","v":01}`, `{"v":1e}`, `{"s":"x","b":trueX}`,
		`{"s":"x","n":3.14}`, `{"s":"x","n":9223372036854775808}`,
	} {
		row := Row{schema: defs}
		require.NoError(t, row.Set("s", "original"))
		require.ErrorIs(t, row.UnmarshalJSON([]byte(doc)), ErrInvalidValue, doc)
		got, ok := row.Get[string]("s")
		require.True(t, ok)
		assert.Equal(t, "original", got)
	}
}

func TestBlobJSON(t *testing.T) {
	defs := mustFields(Schema{"b": blobType})
	data := []byte(strings.Repeat("\x00\xfe\xff", 123) + "a")
	row := Row{schema: defs}
	require.NoError(t, row.Set("b", data))
	want := `"` + base64.StdEncoding.EncodeToString(data) + `"`
	v, ok := row.Get[jsontext.Value]("b")
	require.True(t, ok)
	assert.Equal(t, want, string(v))
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.Equal(t, `{"b":`+want+`}`, string(raw))
}

func BenchmarkImport(b *testing.B) {
	defs := mustFields(Schema{nameField: textType, scoreField: realType, "tag": textType})
	s := strings.Repeat("a", 4096)
	for _, tc := range []struct{ name, doc string }{
		{"single", `{"name":"` + s + `"}`},
		{"mixed", `{"name":"` + s + `","score":3.14,"tag":"red"}`},
		{"trailing", `{"name":"` + s + `","score":3.14}`},
		{"escaped", `{"name":"` + s + `\n"}`},
	} {
		data := []byte(tc.doc)
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r := Row{schema: defs}
				if err := r.UnmarshalJSON(data); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkReadEscaped(b *testing.B) {
	row := Row{schema: mustFields(testSchema()), payload: codec.Compress([]byte(`{"name":"a\n` + strings.Repeat("a", 4096) + `"}`))}
	var reader RowReader
	for b.Loop() {
		reader.Reset(row)
		if _, ok := reader.Get[string](nameField); !ok {
			b.Fatal("missing name")
		}
	}
}

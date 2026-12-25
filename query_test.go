package table

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"errors"
	"maps"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/rowcodec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func rawJSON(value string) jsontext.Value { return jsontext.Value(value) }

func TestRowClone(t *testing.T) {
	t.Run("staged", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema())}
		require.NoError(t, row.Set("name", "original"))
		require.NoError(t, row.Set("score", 1))
		clone := row.Clone()
		require.NoError(t, clone.Set("name", "clone"))
		require.NoError(t, row.Set("score", 2))
		name, ok := row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "original", name)
		name, ok = clone.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "clone", name)
		score, ok := clone.Get[int]("score")
		assert.True(t, ok)
		assert.Equal(t, 1, score)
	})

	t.Run("cached", func(t *testing.T) {
		payload := codec.Compress([]byte(`{"name":"before","score":1}`))
		row := Row{schema: mustFields(testSchema()), payload: payload}
		name, ok := row.Get[string]("name")
		require.True(t, ok)
		assert.Equal(t, "before", name)
		decoded := &row.payload[0]

		score, ok := row.Get[float64]("score")
		require.True(t, ok)
		assert.Equal(t, 1.0, score)
		assert.Same(t, decoded, &row.payload[0])

		require.NoError(t, row.Set("name", "parent"))
		require.NoError(t, row.Set("score", 2))
		clone := row.Clone()
		assert.Same(t, &row.payload[0], &clone.payload[0])
		require.NoError(t, clone.Set("name", "clone"))
		require.NoError(t, row.Set("score", 3))

		name, ok = row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "parent", name)
		name, ok = clone.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "clone", name)
		score, ok = row.Get[float64]("score")
		assert.True(t, ok)
		assert.Equal(t, 3.0, score)
		score, ok = clone.Get[float64]("score")
		assert.True(t, ok)
		assert.Equal(t, 2.0, score)
		data, err := row.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"parent","score":3}`, string(data))
		data, err = clone.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"clone","score":2}`, string(data))
		original, err := decompressRowPayload(payload, 0)
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"before","score":1}`, string(original.json))
		assert.JSONEq(t, string(original.json), string(row.payload))
	})

	t.Run("scan", func(t *testing.T) {
		_, bucket := testBucket(t)
		ctx := context.Background()
		store, err := New("s3://table-test/clone", WithBucket(bucket))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
		table, err := store.Open(ctx, "items", testSchema())
		require.NoError(t, err)
		created, receipt := table.Insert(ctx, func(row *Row) error {
			return row.Set("name", "before")
		})
		require.NoError(t, receipt.Wait())
		var snapshot Row
		for row, err := range table.Each(ctx) {
			require.NoError(t, err)
			snapshot = row.Clone()
		}
		require.Equal(t, created.ID(), snapshot.ID())
		_, receipt = table.Write(ctx, created.ID(), func(row *Row) error {
			return row.Set("name", "after")
		})
		require.NoError(t, receipt.Wait())
		require.NoError(t, store.Close(ctx))
		name, ok := snapshot.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "before", name)
	})
}

func TestRowSetGet(t *testing.T) {
	row := Row{schema: mustFields(Schema{
		"text":   "TEXT",
		"number": "REAL",
		"date":   "DATETIME",
		"status": "TEXT IN ('first','choice')",
	})}
	wantTime := time.Unix(12, 34)
	require.NoError(t, row.Set("text", "discarded"))
	require.NoError(t, row.Set("text", "hello"))
	require.NoError(t, row.Set("number", int64(42)))
	require.NoError(t, row.Set("date", wantTime))
	require.NoError(t, row.Set("status", "first"))

	text, ok := row.Get[string]("text")
	assert.True(t, ok)
	assert.Equal(t, "hello", text)
	text, ok = row.Get[string]("status")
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
	row := Row{schema: mustFields(Schema{
		"text":    "TEXT",
		"escaped": "TEXT",
		"number":  "REAL",
		"date":    "DATETIME",
		"status":  "TEXT IN ('first','choice')",
	})}
	date := jsontext.Value(`"2024-01-02T03:04:05.000000006Z"`)
	for field, value := range map[string]jsontext.Value{
		"text":    rawJSON(`"from-json"`),
		"escaped": rawJSON(`"quote: \" and newline:\n"`),
		"number":  rawJSON(`12.5`),
		"date":    date,
		"status":  rawJSON(`"choice"`),
	} {
		require.NoError(t, row.Set(field, value))
	}
	text, ok := row.Get[string]("text")
	assert.True(t, ok)
	assert.Equal(t, "from-json", text)
	escaped, ok := row.Get[string]("escaped")
	assert.True(t, ok)
	assert.Equal(t, "quote: \" and newline:\n", escaped)
	number, ok := row.Get[float64]("number")
	assert.True(t, ok)
	assert.Equal(t, 12.5, number)
	gotDate, ok := row.Get[time.Time]("date")
	assert.True(t, ok)
	assert.Equal(t, "2024-01-02T03:04:05.000000006Z", gotDate.Format(time.RFC3339Nano))
	require.NoError(t, row.Set("number", rawJSON(`1.25e+2`)))
	number, ok = row.Get[float64]("number")
	assert.True(t, ok)
	assert.Equal(t, 125.0, number)
	require.NoError(t, row.Set("number", rawJSON(`-0`)))
	number, ok = row.Get[float64]("number")
	assert.True(t, ok)
	assert.True(t, math.Signbit(number))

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
		{"date", rawJSON(`"2024-01-02T3:04:05Z"`)},
		{"date", rawJSON(`"2024-01-02T03:04:05,1Z"`)},
		{"date", rawJSON(`"2024-01-02T03:04:05+24:00"`)},
		{"date", rawJSON(`"2024-01-02T03:04:05+01:60"`)},
		{"date", rawJSON(`"1000-01-01T00:00:00Z"`)},
		{"date", rawJSON(`"9999-01-01T00:00:00Z"`)},
		{"status", rawJSON(`null`)},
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
		kind  string
		value jsontext.Value
	}{
		{"number", "REAL", rawJSON(`12.5`)},
		{"date", "DATETIME", rawJSON(`"2024-01-02T03:04:05.000000006Z"`)},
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
		_, ok := row.Get[string]("name")
		assert.False(t, ok)
	})
	t.Run("dictionary and binary edits", func(t *testing.T) {
		const blob = "BLOB"
		payload := rowPayload{json: []byte(`{"kind":0,"one":0,"two":2}`), data: []byte{1, 1, 1, 2}}
		row := Row{schema: mustFields(Schema{"kind": "TEXT IN ('old','new')", "one": blob, "two": blob}), payload: payload.compress()}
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
			payload: codec.Compress([]byte(`{"name":"before","score":1}`)),
		}
		_, ok := row.Get[string]("name")
		require.True(t, ok)

		var marshaler interface{ MarshalJSON() ([]byte, error) } = row
		data, err := marshaler.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"before","score":1}`, string(data))
		data[0] = '!'

		data, err = marshaler.MarshalJSON()
		require.NoError(t, err)
		assert.JSONEq(t, `{"name":"before","score":1}`, string(data))
	})
}

func BenchmarkRowGet(b *testing.B) {
	schema := mustFields(testSchema())
	payload := codec.Compress([]byte(`{"name":"hello","score":12.5}`))
	for _, tc := range []struct {
		name   string
		fields int
	}{
		{"one", 1},
		{"two", 2},
	} {
		b.Run("cold/"+tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				row := Row{payload: payload, schema: schema}
				name, ok := row.Get[string]("name")
				if !ok {
					b.Fatal("missing name")
				}
				if tc.fields == 2 {
					if _, ok := row.Get[float64]("score"); !ok {
						b.Fatal("missing score")
					}
				}
				runtime.KeepAlive(name)
			}
		})
		b.Run("warm/"+tc.name, func(b *testing.B) {
			row := Row{payload: payload, schema: schema}
			_, ok := row.Get[string]("name")
			if !ok {
				b.Fatal("missing name")
			}
			if tc.fields == 2 {
				if _, ok := row.Get[float64]("score"); !ok {
					b.Fatal("missing score")
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				name, ok := row.Get[string]("name")
				if !ok {
					b.Fatal("missing name")
				}
				if tc.fields == 2 {
					if _, ok := row.Get[float64]("score"); !ok {
						b.Fatal("missing score")
					}
				}
				runtime.KeepAlive(name)
			}
		})
	}
}

func TestRowUnmarshal(t *testing.T) {
	for _, tc := range []struct {
		name   string
		staged string
		input  string
		want   string
	}{
		{"empty", "", `{}`, `{}`},
		{"one", "", `{"score":12.5}`, `{"score":12.5}`},
		{"two", "", `{"name":"hello","score":12.5}`, `{"name":"hello","score":12.5}`},
		{"replace inline", `{"score":1}`, `{"score":2}`, `{"score":2}`},
		{"promote inline", `{"score":1}`, `{"name":"hello"}`, `{"name":"hello","score":1}`},
		{"replace map", `{"name":"before","score":1}`, `{"score":2}`, `{"name":"before","score":2}`},
		{"keep map", `{"name":"before","score":1}`, `{}`, `{"name":"before","score":1}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			row := Row{schema: mustFields(testSchema())}
			switch tc.staged {
			case `{"score":1}`:
				require.NoError(t, row.Set("score", 1))
			case `{"name":"before","score":1}`:
				require.NoError(t, row.Set("name", "before"))
				require.NoError(t, row.Set("score", 1))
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

	t.Run("rollback", func(t *testing.T) {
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
					require.NoError(t, row.Set("name", "before"))
					if staged == "map" {
						require.NoError(t, row.Set("score", 1))
					}
					before := row
					before.edits = maps.Clone(row.edits)
					assert.ErrorIs(t, row.UnmarshalJSON([]byte(tc.input)), tc.err)
					assert.Equal(t, before, row)
				})
			}
		}
	})

	t.Run("stored equality", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema()), payload: codec.Compress([]byte(`{"name":"before","score":1}`))}
		require.NoError(t, row.UnmarshalJSON([]byte(`{"score":1}`)))
		assert.JSONEq(t, `{"name":"before","score":1}`, string(row.payload))
		field, _, values := rowChanges(row)
		assert.Empty(t, field)
		assert.Empty(t, values)
		require.NoError(t, row.Set("score", 2))
		require.NoError(t, row.UnmarshalJSON([]byte(`{"score":1}`)))
		field, value, values := rowChanges(row)
		assert.Equal(t, "score", field)
		assert.Equal(t, cell{Type: TypeReal, Number: 1}, value)
		assert.Empty(t, values)
	})

	t.Run("cache rollback", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema()), payload: codec.Compress([]byte(`{"name":"before","score":1}`))}
		before := row
		assert.ErrorIs(t, row.UnmarshalJSON([]byte(`{"name":"before","missing":2}`)), ErrInvalidValue)
		assert.Equal(t, before, row)
	})

	t.Run("corrupt payload", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema()), payload: []byte("broken")}
		require.NoError(t, row.Set("score", 1))
		before := row
		assert.Error(t, row.UnmarshalJSON([]byte(`{"score":2,"name":"hello"}`)))
		assert.Equal(t, before, row)
	})

	t.Run("owns input", func(t *testing.T) {
		row := Row{schema: mustFields(testSchema())}
		data := []byte(`{"name":"before"}`)
		require.NoError(t, row.UnmarshalJSON(data))
		clear(data)
		name, ok := row.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "before", name)
	})
}

func TestJSONWrite(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/json-staging", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	tbl, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	row, receipt := tbl.Write(ctx, "", func(row *Row) error {
		return row.UnmarshalJSON([]byte(`{"score":1}`))
	})
	require.NotNil(t, receipt.done)
	require.NoError(t, row.Set("score", 99))
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())
	stored, err := tbl.Read(ctx, row.ID())
	require.NoError(t, err)
	score, ok := stored.Get[int]("score")
	assert.True(t, ok)
	assert.Equal(t, 1, score)
	_, receipt = tbl.Write(ctx, row.ID(), func(row *Row) error {
		return row.UnmarshalJSON([]byte(`{"score":1}`))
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
		{"one", `{"score":12.5}`, ""},
		{"two", `{"name":"hello","score":12.5}`, ""},
		{"empty", `{}`, ""},
		{"stored", `{"score":12.5}`, `{"score":1}`},
		{"unchanged", `{"score":12.5}`, `{"score":12.5}`},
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

func TestRowSetNumbers(t *testing.T) {
	row := Row{schema: mustFields(Schema{"n": "REAL"})}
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
	dateRow := Row{schema: mustFields(Schema{"d": "DATETIME"})}
	assert.ErrorIs(t, dateRow.Set("d", tooEarly), ErrInvalidValue)

	invalidType := Row{schema: fields{"invalid": {}}}
	assert.ErrorIs(t, invalidType.Set("invalid", rawJSON(`1`)), ErrInvalidValue)
	_, ok = as[jsontext.Value](cell{Type: TypeReal, Number: math.NaN()})
	assert.False(t, ok)
	_, ok = as[bool](cell{Type: TypeText, Text: jsonTrue})
	assert.False(t, ok)
	_, ok = numberAs[complex64](1)
	assert.False(t, ok)
}

func TestRowNumberJSON(t *testing.T) {
	for _, number := range []float64{0, math.Copysign(0, -1), 1.25, -17, math.MaxFloat64, math.SmallestNonzeroFloat64} {
		row := Row{
			schema:  mustFields(Schema{"name": "TEXT", "number": "REAL"}),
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
	row := Row{schema: mustFields(Schema{"n": "REAL"})}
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
	store, err := New("s3://table-test/query", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", Schema{
		"name":  "TEXT",
		"score": "REAL",
	})
	require.NoError(t, err)
	created, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "one", "score": 3.5})
	require.NoError(t, receipt.Wait())
	id := created.ID()

	var seen int
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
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

	unchanged, err := table.Read(ctx, id)
	require.NoError(t, err)
	name, ok := unchanged.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "one", name)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	seen = 0
	for row, err := range table.Each(canceled) {
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, err, context.Canceled)
		seen++
	}
	assert.Equal(t, 1, seen)
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

	canceled, cancel = context.WithCancel(ctx)
	for _, err := range table.Each(canceled) {
		if err != nil {
			assert.ErrorIs(t, err, context.Canceled)
			break
		}
		cancel()
	}
	cancel()
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

	receipt = table.Delete(ctx, id)
	require.NoError(t, receipt.Wait())
	seen = 0
	for _, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Zero(t, seen)
	require.NoError(t, store.Close(ctx))
}

type scanStore struct {
	objectStore
	err error
}

func (s scanStore) ReadVersion(context.Context, string) ([]byte, string, error) {
	return nil, "", s.err
}

func TestEachErrors(t *testing.T) {
	t.Run("wake", func(t *testing.T) {
		_, bucket := testBucket(t)
		ctx := context.Background()
		store, err := New("s3://table-test/scan-errors", WithBucket(bucket), WithRefreshInterval(time.Hour))
		require.NoError(t, err)
		original := store.storage
		t.Cleanup(func() {
			store.storage = original
			assert.NoError(t, store.Close(ctx))
		})
		table, err := store.Open(ctx, "items", testSchema())
		require.NoError(t, err)
		_, receipt := writeValues(t, table, ctx, "", map[string]any{"name": "present"})
		require.NoError(t, receipt.Wait())
		hibernateTable(ctx, t, table)

		failure := errors.New("storage unavailable")
		store.storage = scanStore{objectStore: original, err: failure}
		seen := 0
		for row, err := range table.Each(ctx) {
			seen++
			assert.Empty(t, row.ID())
			assert.ErrorIs(t, err, failure)
		}
		assert.Equal(t, 1, seen)
		assert.NoError(t, ctx.Err())

		store.storage = original
		seen = 0
		for row, err := range table.Each(ctx) {
			require.NoError(t, err)
			assert.NotEmpty(t, row.ID())
			seen++
		}
		assert.Equal(t, 1, seen)
	})

	t.Run("cancellation", func(t *testing.T) {
		table := benchmarkReadTable()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		rows, failures := 0, 0
		for row, err := range table.Each(ctx) {
			if err != nil {
				failures++
				assert.Empty(t, row.ID())
				assert.ErrorIs(t, err, context.Canceled)
				continue
			}
			rows++
			cancel()
		}
		assert.Equal(t, 1, rows)
		assert.Equal(t, 1, failures)
	})

	t.Run("break", func(t *testing.T) {
		table := benchmarkReadTable()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		seen := 0
		for _, err := range table.Each(ctx) {
			require.NoError(t, err)
			seen++
			cancel()
			break
		}
		assert.Equal(t, 1, seen)
		_, err := table.Read(context.Background(), "row-0000")
		assert.NoError(t, err)
	})
}

func TestRowReader(t *testing.T) {
	defs := mustFields(Schema{"name": "TEXT", "x.y": "REAL", "n": "INTEGER", "doc": "JSON"})
	first := Row{id: "first", schema: defs, payload: codec.Compress([]byte(`{"name":"first","x.y":2.5,"n":9223372036854775807,"doc":1.5}`))}
	var reader RowReader
	reader.Reset(first)
	assert.Equal(t, first.ID(), reader.ID())
	raw, found := reader.Get[gjson.Result]("doc")
	require.True(t, found)
	assert.Equal(t, 1.5, raw.Float())
	text, ok := reader.BorrowText("name")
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
	name, ok := reader.Get[string]("name")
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
	defs := mustFields(Schema{"name": "TEXT", "x.y": "REAL", "n": "INTEGER", "flag": "BOOLEAN", "doc": "JSON"})
	first := Row{schema: defs, payload: codec.Compress([]byte(`{"name":"before","x.y":2.5,"n":9223372036854775807,"doc":[1],"flag":true}`))}
	columns := map[string]int{"name": 0, "x.y": 1, "n": 2, "doc": 3, "flag": 4, "missing": 5, "ignored": 12}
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
	reader.Reset(Row{schema: defs, payload: codec.Compress([]byte(`{"name":"after"}`))})
	reader.Project(columns, dst)
	assert.Equal(t, "before", prior)
	assert.Equal(t, []any{"after", nil, nil, nil, nil, nil}, dst)
	require.NoError(t, first.Set("n", 123))
	reader.Reset(first)
	reader.Project(columns, dst)
	assert.Equal(t, int64(123), dst[2])
}

func TestReaderText(t *testing.T) {
	defs := mustFields(Schema{"s": "TEXT IN ('open','closed')", "name": "TEXT"})
	var reader RowReader
	for _, tc := range []struct {
		name, doc, field, text string
		key                    int64
		found                  bool
	}{
		{"dictionary", `{"s":1}`, "s", "closed", 2, true},
		{"first", `{"s":0}`, "s", "open", 1, true},
		{"text", `{"name":"me"}`, "name", "me", 0, true},
		{"missing", `{}`, "s", "", 0, false},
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
	defs := mustFields(Schema{"n": "INTEGER", "x": "REAL"})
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
		"s": "TEXT IN ('red','blue')", "name": "TEXT", "doc": "JSON",
		"x": "REAL", "n": "INTEGER", "v": "VECTOR32(5)",
	})
	var reader RowReader
	t.Run("projection", func(t *testing.T) {
		reader.Reset(Row{schema: defs, payload: []byte(`{"s":0,"name":1,"extra":2,"x":3,"n":1}`)})
		dst := make([]any, 2)
		reader.Project(map[string]int{"s": 0, "name": 1}, dst)
		assert.Equal(t, []any{"red", nil}, dst)
		state, ok := reader.Get[string]("s")
		assert.True(t, ok)
		assert.Equal(t, "red", state)
		n, ok := reader.Get[int64]("x")
		assert.True(t, ok)
		assert.Equal(t, int64(3), n)
		_, ok = reader.Get[float64]("n")
		assert.False(t, ok)
		_, ok = reader.Get[string]("name")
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
	defs := mustFields(Schema{"name": "TEXT"})
	row := Row{schema: defs, payload: []byte{0xff}}
	reader.Reset(row)
	_, ok := reader.BorrowText("name")
	assert.False(t, ok)
	_, ok = reader.Get[string]("name")
	assert.False(t, ok)
	dst := []any{true}
	reader.Project(map[string]int{"name": 0}, dst)
	assert.Nil(t, dst[0])
	_, ok = row.Get[string]("name")
	assert.False(t, ok)
	_, err := row.MarshalJSON()
	assert.Error(t, err)
}

func TestMarshalEdits(t *testing.T) {
	const blob = "BLOB"
	defs := mustFields(Schema{
		"s": "TEXT IN ('red','blue')", "empty": "TEXT IN ('on','off')",
		"img": blob, "icon": blob, "spare": blob,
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

func TestRealLimits(t *testing.T) {
	for _, tc := range []struct {
		value            float64
		signed, unsigned bool
	}{
		{-0x1p63, true, false}, {-0.5, false, false}, {0, true, true},
		{0x1p63, false, true}, {0x1p64, false, false},
	} {
		t.Run(strconv.FormatFloat(tc.value, 'g', -1, 64), func(t *testing.T) {
			n, ok := numberAs[int64](tc.value)
			assert.Equal(t, tc.signed, ok)
			if ok {
				assert.Equal(t, tc.value, float64(n))
			}
			u, ok := numberAs[uint64](tc.value)
			assert.Equal(t, tc.unsigned, ok)
			if ok {
				assert.Equal(t, tc.value, float64(u))
			}
		})
	}
}

func TestDocumentOwnership(t *testing.T) {
	defs := mustFields(Schema{"doc": "JSON"})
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
	defs := mustFields(Schema{"s": "TEXT", "n": "INTEGER", "b": "BOOLEAN", "v": "REAL", "j": "JSON"})
	for _, doc := range []string{
		`{"s":"hi","n":9223372036854775807,"b":false,"v":-1.5e2,"j":null}`,
		`{"s":"","b":true,"n":-1}`, `{"v":3.14,"s":"tail"}`,
		`{"s":"\"雪\\","n":-42,"b":true}`, `{"s":"abc\n\t\uD83D\uDE00","j":null}`,
	} {
		buf := []byte(doc)
		require.True(t, rowcodec.VisitCompact(buf, func(string, gjson.Result) bool { return true }))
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
	defs := mustFields(Schema{"name": "TEXT", "score": "REAL", "tag": "TEXT"})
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
		if _, ok := reader.Get[string]("name"); !ok {
			b.Fatal("missing name")
		}
	}
}

package integration

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json/jsontext"
	"github.com/kelindar/table/internal/codec"
	"github.com/tidwall/gjson"
	"math"
	"strings"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCloneEdits(t *testing.T) {
	row := editableRow(t, testSchema())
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

func TestCloneScan(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/clone", api.WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	created, receipt := table.Insert(ctx, func(row *api.Row) error {
		return row.Set(nameField, "before")
	})
	require.NoError(t, receipt.Wait())
	var snapshot api.Row
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		snapshot = row.Clone()
	}
	require.Equal(t, created.ID(), snapshot.ID())
	_, receipt = table.Write(ctx, created.ID(), func(row *api.Row) error {
		return row.Set(nameField, "after")
	})
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Close(ctx))
	name, ok := snapshot.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "before", name)
}

func TestRowSetGet(t *testing.T) {
	row := editableRow(t, api.Schema{
		"text":      textType,
		numberField: realType,
		legacyDate:  dateTimeType,
		statusField: "TEXT IN ('first','choice')",
	})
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

func checkRowConversions(t *testing.T, row api.Row) {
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
	assert.Nil(t, schema.Cell{}.Value())

	// A Set changes only this row's value map.
	require.NoError(t, row.Set("text", "local"))
	text, ok := row.Get[string]("text")
	assert.True(t, ok)
	assert.Equal(t, "local", text)
}

func TestNumberGet(t *testing.T) {
	row := editableRow(t, api.Schema{"n": realType})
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

func TestRowSetJSON(t *testing.T) {
	const escapedField = "escaped"
	row := editableRow(t, api.Schema{
		jsonTextField: textType,
		escapedField:  textType,
		numberField:   realType,
		legacyDate:    dateTimeType,
		statusField:   "TEXT IN ('first','choice')",
	})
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

func checkInvalidJSON(t *testing.T, row *api.Row) {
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
		assert.ErrorIs(t, row.Set(tc.field, tc.value), api.ErrInvalidValue, tc.field)
	}
	assert.ErrorIs(t, row.Set(jsonTextField, jsontext.Value(``)), api.ErrInvalidValue)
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
			row := editableRow(t, testSchema())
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

func TestRowSetNumbers(t *testing.T) {
	row := editableRow(t, api.Schema{"n": realType})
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
		assert.ErrorIs(t, row.Set("n", input), api.ErrInvalidValue)
	}
	assert.ErrorIs(t, row.Set("n", time.Time{}), api.ErrInvalidValue)
	tooEarly := time.Date(1000, time.January, 1, 0, 0, 0, 0, time.UTC)
	dateRow := editableRow(t, api.Schema{"d": dateTimeType})
	assert.ErrorIs(t, dateRow.Set("d", tooEarly), api.ErrInvalidValue)

}

func TestCompactImport(t *testing.T) {
	base := editableRow(t, api.Schema{"s": textType, "n": "INTEGER", "b": "BOOLEAN", "v": realType, "j": "JSON"})
	for _, doc := range []string{
		`{"s":"hi","n":9223372036854775807,"b":false,"v":-1.5e2,"j":null}`,
		`{"s":"","b":true,"n":-1}`, `{"v":3.14,"s":"tail"}`,
		`{"s":"\"雪\\","n":-42,"b":true}`, `{"s":"abc\n\t\uD83D\uDE00","j":null}`,
	} {
		buf := []byte(doc)
		require.True(t, codec.VisitCompact(buf, func(string, gjson.Result) bool { return true }))
		row := base.Clone()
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
		row := base.Clone()
		require.NoError(t, row.Set("s", "original"))
		require.ErrorIs(t, row.UnmarshalJSON([]byte(doc)), api.ErrInvalidValue, doc)
		got, ok := row.Get[string]("s")
		require.True(t, ok)
		assert.Equal(t, "original", got)
	}
}

func TestBlobJSON(t *testing.T) {
	base := editableRow(t, api.Schema{"b": "BLOB"})
	data := []byte(strings.Repeat("\x00\xfe\xff", 123) + "a")
	row := base.Clone()
	require.NoError(t, row.Set("b", data))
	want := `"` + base64.StdEncoding.EncodeToString(data) + `"`
	v, ok := row.Get[jsontext.Value]("b")
	require.True(t, ok)
	assert.Equal(t, want, string(v))
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.Equal(t, `{"b":`+want+`}`, string(raw))
}

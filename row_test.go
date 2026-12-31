package table

import (
	"context"
	"encoding/json/jsontext"
	json "encoding/json/v2"
	"maps"
	"math"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	blocks "github.com/kelindar/table/internal/column"
	rows "github.com/kelindar/table/internal/row"
	column "github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const numberField = "number"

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

func TestInvalidFieldType(t *testing.T) {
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

func TestCheckpointMerge(t *testing.T) {
	old := stamp{Physical: 1, Actor: "a"}
	newerExistence := stamp{Physical: 3, Actor: "b"}
	newerField := stamp{Physical: 2, Actor: "c"}
	currentPayload := codec.Compress([]byte(`{"name":"old","score":1}`))
	current := recordState{
		Exists: true, Fields: testFields(map[string]stamp{nameField: old, scoreField: old}, newerExistence), Payload: currentPayload,
	}
	incoming := recordState{
		Exists: false, Fields: testFields(map[string]stamp{nameField: newerField}, old), Payload: codec.Compress([]byte(`{"name":"new"}`)),
	}

	merged, err := checkpoint.MergeRecord(current, incoming, nil)
	require.NoError(t, err)
	assert.True(t, merged.Exists)
	assert.Equal(t, newerExistence, merged.Existence)
	assert.Equal(t, newerField, fieldStamp(merged.Fields, nameField))
	assert.Equal(t, old, fieldStamp(merged.Fields, scoreField))
	row := Row{payload: merged.Payload, schema: mustFields(testSchema())}
	name, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "new", name)
	assert.Equal(t, currentPayload, current.Payload)
}

func TestMergeLiterals(t *testing.T) {
	const category = "kind"
	old := stamp{Physical: 1, Actor: "w"}
	next := stamp{Physical: 2, Actor: "w"}
	doc := []byte(`{"a.b":9007199254740993,"f":false,"caption":"quoted \"word\"","kind":1}`)
	incoming := recordState{Payload: doc, Fields: testFields(map[string]stamp{"a.b": next, "f": next, "caption": next, category: next})}
	current := recordState{Payload: []byte(`{"kind":0}`), Fields: testFields(map[string]stamp{category: old})}
	defs := fields{
		"a.b": {Kind: column.Integer}, "f": {Kind: column.Boolean}, "caption": {Kind: column.Text},
		category: {Kind: column.Dictionary, Labels: []string{"one", "two"}},
	}
	merged, err := checkpoint.MergeRecord(current, incoming, defs)
	require.NoError(t, err)
	row := Row{schema: defs, payload: merged.Payload}
	n, ok := row.Get[int64]("a.b")
	require.True(t, ok)
	assert.Equal(t, int64(9007199254740993), n)
	raw, err := row.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"a.b":9007199254740993,"f":false,"caption":"quoted \"word\"","kind":"two"}`, string(raw))
	assert.Equal(t, `{"a.b":9007199254740993,"f":false,"caption":"quoted \"word\"","kind":1}`, string(doc))
}

func TestCheckpointAdopt(t *testing.T) {
	marker := stamp{Physical: 1, Actor: "checkpoint"}
	payload := codec.Compress([]byte(`{"name":"saved"}`))
	records := map[string]recordState{
		"row": {
			Exists: true, Fields: testFields(map[string]stamp{nameField: marker}, marker), Payload: payload,
		},
	}
	table := &Table{records: make(map[string]recordState)}
	require.NoError(t, table.mergeCheckpoint(codec.Checkpoint{MaxClock: marker, Records: records}))

	table.records["local"] = recordState{}
	assert.Contains(t, records, "local", "a cold table takes the checkpoint record map")
	assert.Equal(t, payload, table.records["row"].Payload)

	t.Run("nil records", func(t *testing.T) {
		var empty Table
		require.NoError(t, empty.mergeCheckpoint(codec.Checkpoint{}))
		assert.NotNil(t, empty.records)
	})
}

func TestCheckpointLocalState(t *testing.T) {
	const local = "local"
	localName := stamp{Physical: 3, Actor: local}
	localScore := stamp{Physical: 1, Actor: local}
	remote := stamp{Physical: 2, Actor: "checkpoint"}
	stalePayload := codec.Compress([]byte(`{"name":"stale","score":2}`))
	localPayload := codec.Compress([]byte(`{"name":"local","score":1}`))
	restoredPayload := codec.Compress([]byte(`{"name":"visible"}`))
	hiddenPayload := codec.Compress([]byte(`{"name":"hidden"}`))
	newPayload := codec.Compress([]byte(`{"name":"new","score":5}`))
	incoming := map[string]recordState{
		"row": {
			Exists: true, Fields: testFields(map[string]stamp{nameField: remote, scoreField: remote}, remote), Payload: stalePayload,
		},
		"restored": {
			Fields: testFields(map[string]stamp{nameField: remote}, remote), Payload: hiddenPayload,
		},
		"new": {
			Exists: true, Fields: testFields(map[string]stamp{nameField: remote, scoreField: remote}, remote), Payload: newPayload,
		},
	}
	before := slices.Clone(incoming["row"].Payload)
	existing := map[string]recordState{
		"row": {
			Fields: testFields(map[string]stamp{nameField: localName, scoreField: localScore}, localName), Payload: localPayload,
		},
		"restored": {
			Exists: true, Fields: testFields(map[string]stamp{nameField: localName}, localName), Payload: restoredPayload,
		},
	}
	table := &Table{records: existing}
	require.NoError(t, table.mergeCheckpoint(codec.Checkpoint{MaxClock: remote, Records: incoming}))

	merged := table.records["row"]
	assert.False(t, merged.Exists, "a newer recovered delete wins")
	assert.Equal(t, localName, merged.Existence)
	assert.True(t, table.records["restored"].Exists, "a newer recovered restore wins")
	assert.Equal(t, localName, table.records["restored"].Existence)
	assert.Equal(t, localName, fieldStamp(merged.Fields, nameField))
	assert.Equal(t, remote, fieldStamp(merged.Fields, scoreField))
	assert.Equal(t, before, incoming["row"].Payload)
	assert.Equal(t, remote, fieldStamp(incoming["row"].Fields, nameField))
	assert.Equal(t, remote, fieldStamp(incoming["row"].Fields, scoreField))
	assert.Equal(t, newPayload, table.records["new"].Payload)

	checkLocalFields(t, merged.Payload, local)

	edited := stamp{Physical: 4, Actor: local}
	require.NoError(t, table.apply(mutation{ID: "row", Stamp: edited, Field: nameField, Value: cell{Type: column.Text, Text: "edited"}}))
	assert.Equal(t, edited, fieldStamp(table.records["row"].Fields, nameField))
	assert.Equal(t, before, incoming["row"].Payload)
	assert.Equal(t, remote, fieldStamp(incoming["row"].Fields, nameField))

	t.Run("ownership", func(t *testing.T) {
		newRow := table.records["new"]
		newRow.Advance(nameField, edited)
		assert.Equal(t, edited, fieldStamp(incoming["new"].Fields, nameField), "an unseen row transfers its field stamps")
		table.records["extra"] = recordState{}
		assert.NotContains(t, incoming, "extra", "an existing table keeps its record map")
	})
}

func checkLocalFields(t *testing.T, payload []byte, want string) {
	t.Helper()
	row := Row{base: blocks.Ref{ID: "row"}, payload: payload, schema: mustFields(testSchema())}
	name, ok := row.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, want, name)
	score, ok := row.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 2, score)

}

func TestRowFieldNames(t *testing.T) {
	const original = "original"
	for _, field := range []string{"plain", "a.b", "a\\b", ":name", "@this", "a|b", "#", "*", "?", "[name]"} {
		t.Run(field, func(t *testing.T) {
			fields := mustFields(Schema{field: textType})
			table := &Table{fields: fields, records: make(map[string]recordState)}
			require.NoError(t, table.apply(mutation{ID: "row", Stamp: stamp{Physical: 1}, Field: field, Value: cell{Type: column.Text, Text: original}}))
			row := Row{base: blocks.Ref{ID: "row"}, payload: table.records["row"].Payload, schema: fields}
			value, ok := row.Get[string](field)
			require.True(t, ok)
			assert.Equal(t, original, value)
			merged, err := checkpoint.MergeRecord(recordState{}, table.records["row"], table.fields)
			require.NoError(t, err)
			mergedRow := Row{base: blocks.Ref{ID: "row"}, payload: merged.Payload, schema: fields}
			value, ok = mergedRow.Get[string](field)
			assert.True(t, ok)
			assert.Equal(t, original, value)
		})
	}
}

func TestColumnFallback(t *testing.T) {
	tbl := benchmarkReadTable()
	tbl.store.options.MaxObjectBytes = 8 << 20
	c := codec.Checkpoint{Records: tbl.records, MaxClock: tbl.records["row-0000"].Existence}
	legacy, err := codec.Pack(checkpoint.ObjectRows, c)
	require.NoError(t, err)
	packed, err := checkpoint.Pack(c, tbl.fields, tbl.store.options.MaxObjectBytes)
	require.NoError(t, err)
	require.Less(t, len(packed), len(legacy))
	loaded, err := checkpoint.UnpackColumns(packed, tbl.fields, tbl.hash, tbl.maxValueBytes())
	require.NoError(t, err)
	require.NotNil(t, loaded.Records["row-0000"].Base)

	// Splitting a column shard can leave a small row-encoded range.
	for id := range loaded.Records {
		if id != "row-0000" {
			delete(loaded.Records, id)
		}
	}
	data, err := checkpoint.Pack(loaded, tbl.fields, tbl.store.options.MaxObjectBytes)
	require.NoError(t, err)
	var restored codec.Checkpoint
	require.NoError(t, codec.Unpack(checkpoint.ObjectRows, data, &restored))
	require.NoError(t, tbl.disk().Checkpoints().Validate(restored, cacheRows))
	r := tbl.row("row-0000", restored.Records["row-0000"].Payload)
	name, ok := r.Get[string](nameField)
	require.True(t, ok)
	require.Equal(t, r.ID(), name)

	tbl.hash++
	_, err = checkpoint.UnpackColumns(packed, tbl.fields, tbl.hash, tbl.maxValueBytes())
	require.ErrorIs(t, err, ErrInvalidSegment)
}

func TestColumnInput(t *testing.T) {
	tbl := benchmarkReadTable()
	_, err := checkpoint.PackColumns(codec.Checkpoint{}, tbl.fields)
	require.ErrorIs(t, err, ErrInvalidSegment)
	for _, bad := range [][]byte{{1}, []byte(`{"score":false}`), []byte(`{"name":"one","name":"two"}`)} {
		tbl.records["bad"] = recordState{Exists: true, Payload: bad}
		_, err := checkpoint.PackColumns(codec.Checkpoint{Records: tbl.records}, tbl.fields)
		require.Error(t, err)
	}
	tbl.initColumns()
	require.Contains(t, tbl.records, "bad")
	require.NotEmpty(t, tbl.records["bad"].Payload)
}

func TestColumnMerge(t *testing.T) {
	tbl := benchmarkReadTable()
	other := benchmarkReadTable()
	other.initColumns()
	const id = "row-0021"
	r := other.record(id)
	tbl.records["extra"] = tbl.records[id]
	delete(tbl.records, id)
	// Start with a separate, valid index that lacks the incoming ID.
	tbl.initColumns()
	require.NoError(t, tbl.mergeCheckpoint(codec.Checkpoint{Records: map[string]recordState{id: r}}))
	require.Equal(t, r.Base, tbl.record(id).Base)
	require.Len(t, tbl.columns.Pages, 2)
	before := tbl.record(id)
	otherStamp := stamp{Physical: 3, Actor: "other-column-writer"}
	r.Advance(scoreField, otherStamp)
	r.Advance(nameField, otherStamp)
	merged, err := checkpoint.MergeRecord(recordState{Base: before.Base}, r, tbl.fields)
	require.NoError(t, err)
	require.Nil(t, merged.Base)
	row := tbl.row(id, merged.Payload)
	value, ok := row.Get[float64](scoreField)
	require.True(t, ok)
	require.Equal(t, 21.0, value)
	_, err = checkpoint.MergeRecord(recordState{Payload: []byte{1}}, r, tbl.fields)
	require.Error(t, err)
	r.Fields = testFields(map[string]stamp{"absent": {Physical: 4, Actor: "other-column-writer"}})
	_, err = checkpoint.MergeRecord(recordState{}, r, tbl.fields)
	require.ErrorIs(t, err, ErrInvalidSegment)
}
func TestMergePayload(t *testing.T) {
	clock := stamp{Physical: 1, Actor: "w"}
	restored := recordState{Fields: codec.Fields{Existence: clock}, Exists: true}
	got, err := checkpoint.MergeRecord(recordState{}, restored, nil)
	require.NoError(t, err)
	assert.Equal(t, restored, got)
	restored.Fields = testFields(map[string]stamp{nameField: clock}, clock)
	restored.Payload = codec.Compress([]byte("{}"))
	items := Table{records: map[string]recordState{"x": {}}}
	err = items.mergeCheckpoint(codec.Checkpoint{Records: map[string]recordState{"x": restored}})
	assert.ErrorIs(t, err, ErrInvalidSegment)
	assert.Empty(t, items.records["x"])
	restored.Payload = codec.Compress([]byte(`{"name":"valid"}`))
	_, err = checkpoint.MergeRecord(recordState{Payload: []byte{0xff}}, restored, nil)
	assert.Error(t, err)
}

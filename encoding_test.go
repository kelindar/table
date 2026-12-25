package table

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/kelindar/table/internal/codec"
	column "github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSchemaHash(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
		hash   uint64
	}{
		{name: "empty", hash: 0xc44bdff4074eecdb},
		{name: "scalar", schema: Schema{"a": "TEXT"}, hash: 0x7a513a99e57d087e},
		{name: "mixed", schema: Schema{"z": "REAL", "a": "DATETIME"}, hash: 0x82bf67602b1d2cd},
		{name: "long", schema: Schema{strings.Repeat("field", 512): "ENUM('a')"}, hash: 0x30f1510dae66bc9a},
	} {
		t.Run(tc.name, func(t *testing.T) { assert.Equal(t, tc.hash, schemaHash(tc.schema)) })
	}
}

func TestSchemaRoundTrip(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	schema := testSchema()
	store, err := New("s3://table-test/schema-round-trip", WithBucket(bucket))
	require.NoError(t, err)
	table, err := store.Open(ctx, "items", schema)
	require.NoError(t, err)
	object, found := server.GetObject("schema-round-trip/tables/items/schema.bin")
	require.True(t, found)
	var persisted Schema
	require.NoError(t, codec.Unpack(objectSchema, object.Content, &persisted))
	assert.Equal(t, schema, persisted)
	assert.Equal(t, schemaHash(persisted), table.hash)
	delete(schema, "name")
	assert.Contains(t, table.Schema(), "name")
	require.NoError(t, store.Close(ctx))
	store, err = New("s3://table-test/schema-round-trip", WithBucket(bucket))
	require.NoError(t, err)
	table, err = store.Open(ctx, "items", nil)
	require.NoError(t, err)
	assert.Equal(t, persisted, table.Schema())
	require.NoError(t, store.Close(ctx))
}

func TestSchemaVersion(t *testing.T) {
	data, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	data[4] = 8
	_, _, err = decodeSchemaObject(data)
	assert.Error(t, err, "obsolete schemas must be rejected")
}

func BenchmarkSchemaHash(b *testing.B) {
	for _, width := range []int{2, 16, 64} {
		b.Run(fmt.Sprintf("fields-%d", width), func(b *testing.B) {
			schema := make(Schema, width)
			for i := range width {
				id := fmt.Sprintf("field-%d", i)
				schema[id] = "TEXT"
			}
			b.ReportAllocs()
			for b.Loop() {
				schemaHash(schema)
			}
		})
	}
}

func TestEncodingValidation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		schema Schema
	}{
		{name: "empty", schema: Schema{}},
		{name: "empty ID", schema: Schema{"": "TEXT"}},
		{name: "unknown type", schema: Schema{"x": ""}},
		{name: "unsupported type", schema: Schema{"x": "SELECT"}},
	} {
		t.Run(tc.name, func(t *testing.T) { _, _, err := tc.schema.compile(); assert.Error(t, err) })
	}
	_, _, compileErr := testSchema().compile()
	assert.NoError(t, compileErr)

	for _, id := range []string{"", ".", "..", "a/b", `a\b`} {
		assert.ErrorIs(t, validateID(id), ErrInvalidID)
	}
	assert.NoError(t, validateID("row-1"))

	assert.True(t, maps.Equal(testSchema(), maps.Clone(testSchema())))
	assert.True(t, maps.Equal(Schema{"a": "TEXT", "b": "REAL"}, Schema{"b": "REAL", "a": "TEXT"}))
	assert.False(t, maps.Equal(testSchema(), Schema{"other": "TEXT"}))
	assert.Equal(t, "TEXT", testSchema()["name"])
	assert.Equal(t, schemaHash(Schema{"a": "TEXT", "b": "REAL"}), schemaHash(Schema{"b": "REAL", "a": "TEXT"}))

	copy := maps.Clone(testSchema())
	delete(copy, "name")
	assert.Contains(t, testSchema(), "name")
}

func TestEncodingHelpers(t *testing.T) {
	marker := stamp{Physical: 1, Logical: 2, Actor: "a"}
	field, one, many := rowChanges(Row{})
	assert.Empty(t, field)
	assert.Empty(t, one)
	assert.Nil(t, many)

	field, one, many = rowChanges(Row{edits: map[string]cell{nameField: {Type: column.Text, Text: "one"}}})
	assert.Equal(t, "name", field)
	assert.Equal(t, cell{Type: column.Text, Text: "one"}, one)
	assert.Nil(t, many)

	_, _, many = rowChanges(Row{edits: map[string]cell{
		nameField:  {Type: column.Text, Text: "one"},
		scoreField: {Type: column.Real, Number: 2},
	}})
	assert.Len(t, many, 2)

	assert.True(t, newer(stamp{Physical: 2}, marker))
	assert.True(t, newer(stamp{Physical: 1, Logical: 2}, stamp{Physical: 1, Logical: 1}))
	assert.True(t, newer(stamp{Physical: 1, Logical: 2, Actor: "b"}, stamp{Physical: 1, Logical: 2, Actor: "a"}))
	assert.False(t, newer(marker, marker))
}

func TestObjectDecodeErrors(t *testing.T) {
	original, err := codec.Pack(objectSegment, segment{ID: "segment"})
	require.NoError(t, err)

	mutations := map[string]func([]byte){
		"magic":    func(data []byte) { data[0] = 'X' },
		"version":  func(data []byte) { data[4]++ },
		"kind":     func(data []byte) { data[5]++ },
		"length":   func(data []byte) { data[9]++ },
		"checksum": func(data []byte) { data[10]++ },
	}
	for name, mutate := range mutations {
		t.Run(name, func(t *testing.T) {
			data := append([]byte(nil), original...)
			mutate(data)
			assert.Error(t, codec.Unpack(objectSegment, data, &segment{}))
		})
	}
	assert.Error(t, codec.Unpack(objectSegment, original[:5], &segment{}))
	assert.Error(t, codec.Unpack(objectSegment, append(original, 1), &segment{}))

	_, err = codec.Pack(objectSegment, func() {})
	assert.Error(t, err)
	assert.Error(t, codec.Unpack(objectSchema, original, &segment{}))

	badVersion, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	badVersion[4]++
	_, _, err = decodeSchemaObject(badVersion)
	assert.Error(t, err)

	badHash, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	badHash[10]++
	_, _, err = decodeSchemaObject(badHash)
	assert.Error(t, err)

	invalidSchema, err := codec.Pack(objectSchema, Schema{})
	require.NoError(t, err)
	_, _, err = decodeSchemaObject(invalidSchema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, _, err = decodeSchemaObject(invalidSchema)
	assert.True(t, errors.Is(err, ErrInvalidSchema))
}

func FuzzObjectUnpack(f *testing.F) {
	data, err := codec.Pack(objectSegment, segment{ID: "seed"})
	require.NoError(f, err)
	f.Add(data)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoded segment
		_ = codec.Unpack(objectSegment, data, &decoded)
	})
}

func FuzzSegmentValidate(f *testing.F) {
	marker := stamp{Physical: 1, Actor: "actor"}
	data, err := codec.Pack(objectSegment, segment{
		ID:        "seed",
		Mutations: []mutation{{ID: "row", Stamp: marker, Existence: existenceVisible}},
	})
	require.NoError(f, err)
	f.Add(data)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoded segment
		if codec.Unpack(objectSegment, data, &decoded) != nil {
			return
		}
		table := &Table{fields: mustFields(Schema{"name": "TEXT"})}
		_ = table.validateSegment(decoded)
	})
}

// Only the mutation belongs on disk. Queue metadata is local to this process.
func TestQueuedSegment(t *testing.T) {
	const segmentID = "wire-compatibility"
	writes := []mutation{
		{ID: "row1", Stamp: stamp{Physical: 123, Logical: 2, Actor: "peer"}, Existence: existenceVisible, Field: nameField, Value: cell{Type: column.Text, Text: "Ada"}},
		{ID: "row2", Values: map[string]cell{scoreField: {Type: column.Integer, Integer: -1}}},
		{ID: "row3", Existence: existenceDeleted},
	}
	items := make([]queued, len(writes))
	for i, m := range writes {
		items[i] = queued{Mutation: m, size: 123, done: make(chan struct{})}
		items[i].pos.Index = uint64(i + 1)
	}
	want, err := codec.Pack(objectSegment, segment{ID: segmentID, SchemaHash: 123, Mutations: writes})
	require.NoError(t, err)
	got, err := codec.Pack(objectSegment, segmentOf[queued]{ID: segmentID, SchemaHash: 123, Mutations: items})
	require.NoError(t, err)
	assert.Equal(t, want, got)
}

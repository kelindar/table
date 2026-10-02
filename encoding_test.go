package table

import (
	"errors"
	"fmt"
	"maps"
	"strings"
	"testing"

	"github.com/kelindar/table/internal/codec"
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
		{name: "scalar", schema: Schema{"a": {Name: "Alpha", Type: TypeText}}, hash: 0xd8ffdadec7a8e028},
		{name: "mixed", schema: Schema{"z": {Name: "Z", Type: TypeNumber}, "a": {Name: "A", Type: TypeDate}}, hash: 0x83f0ab0f4cc38ec9},
		{name: "long", schema: Schema{"long": {Name: strings.Repeat("field", 512), Type: TypeSelect}}, hash: 0xea0dcc0268893ed2},
	} {
		t.Run(tc.name, func(t *testing.T) { assert.Equal(t, tc.hash, schemaHash(tc.schema)) })
	}
}

func BenchmarkSchemaHash(b *testing.B) {
	for _, width := range []int{2, 16, 64} {
		b.Run(fmt.Sprintf("fields-%d", width), func(b *testing.B) {
			schema := make(Schema, width)
			for i := range width {
				id := fmt.Sprintf("field-%d", i)
				schema[id] = Field{Name: id, Type: TypeText}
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
		{name: "empty ID", schema: Schema{"": {Type: TypeText}}},
		{name: "unknown type", schema: Schema{"x": {Type: 0}}},
		{name: "unsupported type", schema: Schema{"x": {Type: TypeSelect + 1}}},
	} {
		t.Run(tc.name, func(t *testing.T) { assert.Error(t, tc.schema.validate()) })
	}
	assert.NoError(t, testSchema().validate())

	for _, id := range []string{"", ".", "..", "a/b", `a\b`} {
		assert.ErrorIs(t, validateID(id), ErrInvalidID)
	}
	assert.NoError(t, validateID("row-1"))

	assert.True(t, maps.Equal(testSchema(), maps.Clone(testSchema())))
	assert.True(t, maps.Equal(Schema{"a": {Type: TypeText}, "b": {Type: TypeNumber}}, Schema{"b": {Type: TypeNumber}, "a": {Type: TypeText}}))
	assert.False(t, maps.Equal(testSchema(), Schema{"other": {Type: TypeText}}))
	assert.False(t, maps.Equal(testSchema(), Schema{"name": {Name: "Name", Type: TypeText}}))
	assert.Equal(t, schemaHash(Schema{"a": {Type: TypeText}, "b": {Type: TypeNumber}}), schemaHash(Schema{"b": {Type: TypeNumber}, "a": {Type: TypeText}}))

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

	field, one, many = rowChanges(Row{edits: map[string]cell{"name": {Type: TypeText, Text: "one"}}})
	assert.Equal(t, "name", field)
	assert.Equal(t, cell{Type: TypeText, Text: "one"}, one)
	assert.Nil(t, many)

	_, _, many = rowChanges(Row{edits: map[string]cell{
		"name":  {Type: TypeText, Text: "one"},
		"score": {Type: TypeNumber, Number: 2},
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

	mutations := []func([]byte){
		func(data []byte) { data[0] = 'X' },
		func(data []byte) { data[4]++ },
		func(data []byte) { data[5]++ },
		func(data []byte) { data[9]++ },
		func(data []byte) { data[10]++ },
	}
	for _, mutate := range mutations {
		data := append([]byte(nil), original...)
		mutate(data)
		assert.Error(t, codec.Unpack(objectSegment, data, &segment{}))
	}
	assert.Error(t, codec.Unpack(objectSegment, original[:5], &segment{}))
	assert.Error(t, codec.Unpack(objectSegment, append(original, 1), &segment{}))

	_, err = codec.Pack(objectSegment, func() {})
	assert.Error(t, err)
	assert.Error(t, codec.Unpack(objectSchema, original, &segment{}))

	badVersion, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	badVersion[4]++
	_, err = decodeSchemaObject(badVersion)
	assert.Error(t, err)

	badHash, err := codec.Pack(objectSchema, testSchema())
	require.NoError(t, err)
	badHash[10]++
	_, err = decodeSchemaObject(badHash)
	assert.Error(t, err)

	invalidSchema, err := codec.Pack(objectSchema, Schema{})
	require.NoError(t, err)
	_, err = decodeSchemaObject(invalidSchema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = decodeSchemaObject(invalidSchema)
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
		table := &Table{schema: map[string]Field{"name": {Type: TypeText}}}
		_ = table.validateSegment(decoded)
	})
}

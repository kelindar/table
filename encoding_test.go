package table

import (
	"errors"
	"maps"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
	assert.Equal(t, diskSchemaFor(Schema{"a": {Type: TypeText}, "b": {Type: TypeNumber}}).Hash, diskSchemaFor(Schema{"b": {Type: TypeNumber}, "a": {Type: TypeText}}).Hash)

	copy := maps.Clone(testSchema())
	delete(copy, "name")
	assert.Contains(t, testSchema(), "name")
}

func TestEncodingHelpers(t *testing.T) {
	marker := stamp{Physical: 1, Logical: 2, Actor: "a"}
	field, one, many := stampRow(Row{}, marker)
	assert.Empty(t, field)
	assert.Empty(t, one)
	assert.Nil(t, many)

	field, one, many = stampRow(Row{fields: map[string]rowField{"name": {value: cell{Type: TypeText, Text: "one"}, changed: true}}}, marker)
	assert.Equal(t, "name", field)
	assert.Equal(t, cell{Type: TypeText, Text: "one"}, one.Value)
	assert.Nil(t, many)

	_, _, many = stampRow(Row{fields: map[string]rowField{
		"name":  {value: cell{Type: TypeText, Text: "one"}, changed: true},
		"score": {value: cell{Type: TypeNumber, Number: 2}, changed: true},
	}}, marker)
	assert.Len(t, many, 2)

	field, one, many = stampRow(Row{state: recordState{Fields: map[string]stampedValue{
		"name": {Value: cell{Type: TypeText, Text: "one"}},
	}}}, marker)
	assert.Empty(t, field)
	assert.Empty(t, one)
	assert.Nil(t, many)

	record := copyRow("row", recordState{Fields: map[string]stampedValue{"name": {Value: cell{Type: TypeText, Text: "one"}}}}, nil, nil)
	record.fields["name"] = rowField{value: cell{Type: TypeText, Text: "changed"}}
	assert.Equal(t, cell{Type: TypeText, Text: "changed"}, record.fields["name"].value)

	assert.True(t, newer(stamp{Physical: 2}, marker))
	assert.True(t, newer(stamp{Physical: 1, Logical: 2}, stamp{Physical: 1, Logical: 1}))
	assert.True(t, newer(stamp{Physical: 1, Logical: 2, Actor: "b"}, stamp{Physical: 1, Logical: 2, Actor: "a"}))
	assert.False(t, newer(marker, marker))
}

func TestObjectDecodeErrors(t *testing.T) {
	original, err := codec.Pack(objectSegment, segment{Version: formatVersion, ID: "segment"})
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

	badVersionSchema := diskSchemaFor(testSchema())
	badVersionSchema.Version++
	badVersion, err := codec.Pack(objectSchema, badVersionSchema)
	require.NoError(t, err)
	var schema diskSchema
	assert.NoError(t, codec.Unpack(objectSchema, badVersion, &schema))
	badVersion[4]++
	_, err = decodeSchemaObject(badVersion)
	assert.Error(t, err)

	badHashSchema := diskSchemaFor(testSchema())
	badHashSchema.Hash = 1
	badHash, err := codec.Pack(objectSchema, badHashSchema)
	require.NoError(t, err)
	_, err = decodeSchemaObject(badHash)
	assert.ErrorIs(t, err, ErrInvalidSchema)

	invalidSchema, err := codec.Pack(objectSchema, diskSchemaFor(Schema{}))
	require.NoError(t, err)
	_, err = decodeSchemaObject(invalidSchema)
	assert.ErrorIs(t, err, ErrInvalidSchema)
	_, err = decodeSchemaObject(invalidSchema)
	assert.True(t, errors.Is(err, ErrInvalidSchema))
}

func FuzzObjectUnpack(f *testing.F) {
	data, err := codec.Pack(objectSegment, segment{Version: formatVersion, ID: "seed"})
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
		Version: formatVersion, ID: "seed", CreatedAt: 1,
		Mutations: []mutation{{ID: "row", Stamp: marker, SetExist: true, Exists: true}},
	})
	require.NoError(f, err)
	f.Add(data)
	f.Add([]byte("bad"))
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoded segment
		if codec.Unpack(objectSegment, data, &decoded) != nil {
			return
		}
		table := &Table{fields: map[string]Field{"name": {Type: TypeText}}}
		_ = table.validateSegment(decoded)
	})
}

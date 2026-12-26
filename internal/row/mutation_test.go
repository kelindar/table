package row

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplay(t *testing.T) {
	records := make(map[string]codec.Record)
	m := Mutation{ID: "x", Stamp: codec.Stamp{Physical: 2}, Existence: Visible, Field: "a", Value: schema.Cell{Type: schema.Integer, Integer: 7}}
	require.NoError(t, m.Apply(records, nil))
	first := records[m.ID]
	require.True(t, first.Exists)
	assert.JSONEq(t, `{"a":7}`, string(first.Payload))
	m.Stamp.Physical = 1
	m.Existence = Deleted
	m.Field = ""
	m.Values = map[string]schema.Cell{"a": {Type: schema.Integer, Integer: 8}, "b": {Type: schema.Boolean, Integer: 1}}
	require.NoError(t, m.Apply(records, nil))
	current := records[m.ID]
	assert.True(t, current.Exists)
	assert.JSONEq(t, `{"a":7,"b":true}`, string(current.Payload))
	assert.Equal(t, first.Existence, current.Fields["a"])
	assert.Equal(t, m.Stamp, current.Fields["b"])
	require.NoError(t, m.Apply(records, nil))
	assert.Same(t, &current.Payload[0], &records[m.ID].Payload[0])
	m.Stamp.Physical = 3
	m.Values = nil
	require.NoError(t, m.Apply(records, nil))
	assert.False(t, records[m.ID].Exists)
	assert.Equal(t, current.Payload, records[m.ID].Payload)
}

func TestVectorEdits(t *testing.T) {
	_, defs, err := schema.Compile(map[string]string{"a": "VECTOR32(1)", "b": "VECTOR32(1)"})
	require.NoError(t, err)
	a, ok := schema.CellFrom([]float32{1}, defs["a"])
	require.True(t, ok)
	b, ok := schema.CellFrom([]float32{2}, defs["b"])
	require.True(t, ok)
	for _, values := range []map[string]schema.Cell{{"a": a}, {"a": a, "b": b}} {
		m := Mutation{Values: values}
		frame, changed, err := m.Prepare(codec.Record{}, defs, CacheRows)
		require.NoError(t, err)
		require.True(t, changed)
		raw, err := new(Buffer).Cached(frame)
		require.NoError(t, err)
		for field, want := range values {
			got, packed, ok := Lookup(nil, &raw, field, defs[field])
			require.True(t, ok)
			assert.Equal(t, want, got)
			assert.Equal(t, []byte(want.Text), packed)
		}
	}
}

func TestFailedEdit(t *testing.T) {
	m := Mutation{ID: "x", Values: map[string]schema.Cell{"b": {Type: schema.Blob, Text: "abc"}}}
	for _, payload := range [][]byte{{255}, []byte(`{"b":55}`)} {
		records := map[string]codec.Record{"x": {Payload: payload}}
		require.Error(t, m.Apply(records, nil))
		assert.Equal(t, codec.Record{Payload: payload}, records["x"])
	}
}

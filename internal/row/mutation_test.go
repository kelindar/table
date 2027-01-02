package row

import (
	"maps"
	"math"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReplay(t *testing.T) {
	var batch Replay
	records := make(map[string]codec.Record)
	m := Mutation{ID: "x", Stamp: codec.Stamp{Physical: 2}, Existence: Visible, Field: "a", Value: schema.Cell{Type: schema.Integer, Integer: 7}}
	require.NoError(t, m.Apply(records, nil, &batch))
	first := records[m.ID]
	initial := batch.Growth
	require.Greater(t, initial, int64(len(first.Payload)))
	require.True(t, first.Exists)
	assert.JSONEq(t, `{"a":7}`, string(first.Payload))
	m.Stamp.Physical = 1
	m.Existence = Deleted
	m.Field = ""
	m.Values = map[string]schema.Cell{"a": {Type: schema.Integer, Integer: 8}, "b": {Type: schema.Boolean, Integer: 1}}
	require.NoError(t, m.Apply(records, nil, &batch))
	current := records[m.ID]
	assert.True(t, current.Exists)
	assert.JSONEq(t, `{"a":7,"b":true}`, string(current.Payload))
	assert.Equal(t, map[string]codec.Stamp{"a": first.Existence, "b": m.Stamp}, maps.Collect(current.All))
	require.NoError(t, m.Apply(records, nil, &batch))
	assert.Same(t, &current.Payload[0], &records[m.ID].Payload[0])
	assert.Equal(t, first.Existence, batch.Clock)
	assert.Equal(t, initial+int64(len(current.Payload)-len(first.Payload)), batch.Growth)
	m.Stamp.Physical = 3
	m.Values = nil
	require.NoError(t, m.Apply(records, nil, &batch))
	assert.Equal(t, m.Stamp, batch.Clock)
	assert.False(t, records[m.ID].Exists)
	assert.Equal(t, current.Payload, records[m.ID].Payload)
}

func TestVectorEdits(t *testing.T) {
	_, defs, err := schema.Compile(map[string]string{"a": "VECTOR16(1)", "b": "VECTOR16(1)"})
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
		require.Error(t, m.Apply(records, nil, new(Replay)))
		assert.Equal(t, codec.Record{Payload: payload}, records["x"])
	}
}

func TestValid(t *testing.T) {
	const score = "score"
	defs := map[string]schema.Definition{
		"name": {Kind: schema.Text},
		score:  {Kind: schema.Real},
	}
	valid := Mutation{ID: "row", Stamp: codec.Stamp{Physical: 1, Actor: "actor"}, Field: "name", Value: schema.Cell{Type: schema.Text, Text: "Alice"}}
	require.True(t, valid.Valid(defs, 5))
	cases := map[string]func(*Mutation){
		"row ID":        func(m *Mutation) { m.ID = "bad/id" },
		"field ID":      func(m *Mutation) { m.Field = "missing" },
		"value type":    func(m *Mutation) { m.Value.Type = schema.Real },
		"value payload": func(m *Mutation) { m.Value.Number = 3 },
		"value length":  func(m *Mutation) { m.Value.Text = "longer" },
		"zero clock":    func(m *Mutation) { m.Stamp.Physical = 0 },
		"missing actor": func(m *Mutation) { m.Stamp.Actor = "" },
		"non-finite":    func(m *Mutation) { m.Field = score; m.Value = schema.Cell{Type: schema.Real, Number: math.NaN()} },
		"two forms": func(m *Mutation) {
			m.Values = map[string]schema.Cell{score: {Type: schema.Real, Number: 1}}
		},
		"no operation": func(m *Mutation) { m.Existence = Unchanged; m.Field = ""; m.Value = schema.Cell{} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			m := valid
			mutate(&m)
			assert.False(t, m.Valid(defs, 5))
		})
	}
}

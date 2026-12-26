package segment

import (
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWire(t *testing.T) {
	m := row.Mutation{ID: "row", Stamp: codec.Stamp{Physical: 123, Actor: "peer"}, Existence: row.Visible}
	s := Segment[row.Mutation]{ID: "xxxxxxxxxxxxxxxxxxxxxx", SchemaHash: 321, Mutations: []row.Mutation{m}}
	data, err := s.Encode(100)
	require.NoError(t, err)
	legacy, err := codec.Pack(2, struct {
		ID         string
		SchemaHash uint64
		Mutations  []row.Mutation
	}{s.ID, s.SchemaHash, s.Mutations})
	require.NoError(t, err)
	assert.Equal(t, legacy, data)
	assert.True(t, Fits(m, s.SchemaHash, int64(len(data))))
	assert.False(t, Fits(m, s.SchemaHash, int64(len(data)-1)))
	var decoded Segment[row.Mutation]
	require.NoError(t, codec.Unpack(Kind, legacy, &decoded))
	assert.True(t, Valid(decoded, nil, 0))
	decoded.Mutations[0].ID = "bad/id"
	assert.False(t, Valid(decoded, nil, 0))
	decoded.Mutations = nil
	assert.False(t, Valid(decoded, nil, 0))
}

func TestPrefix(t *testing.T) {
	count, size := Prefix(0, 0, nil)
	assert.Zero(t, count)
	assert.Zero(t, size)
	sizes := []int64{3, 5, 1}
	for _, tc := range []struct {
		limit int64
		count int
		size  int64
	}{
		{1, 1, 3}, {7, 1, 3}, {8, 2, 8}, {9, 3, 9},
	} {
		count, size := Prefix(len(sizes), Overhead+tc.limit, func(i int) int64 { return sizes[i] })
		assert.Equal(t, tc.count, count)
		assert.Equal(t, tc.size, size)
	}
}

func TestVectorSegment(t *testing.T) {
	for _, name := range []string{"VECTOR8(768)", "VECTOR16(768)", "VECTOR4(768)"} {
		_, defs, err := schema.Compile(map[string]string{"v": name})
		require.NoError(t, err)
		d := defs["v"]
		c, ok := schema.CellFrom(make([]float32, d.Dims), d)
		require.True(t, ok)

		seg := Segment[row.Mutation]{ID: "vector-segment", Mutations: []row.Mutation{{ID: "vector-row", Stamp: codec.Stamp{Physical: 1, Actor: "vector-writer"}, Field: "v", Value: c}}}
		require.True(t, Valid(seg, defs, 0))
		assert.Zero(t, testing.AllocsPerRun(100, func() {
			if !Valid(seg, defs, 0) {
				t.Fatal("valid vector rejected")
			}
		}), name)
	}
}

func FuzzSegmentValidate(f *testing.F) {
	marker := codec.Stamp{Physical: 1, Actor: "writer"}
	data, err := codec.Pack(Kind, Segment[row.Mutation]{
		ID:        "seed",
		Mutations: []row.Mutation{{ID: "row", Stamp: marker, Existence: row.Visible}},
	})
	require.NoError(f, err)
	f.Add(data)
	f.Add([]byte("bad"))
	defs := map[string]schema.Definition{"name": {Kind: schema.Text}}
	f.Fuzz(func(t *testing.T, data []byte) {
		var decoded Segment[row.Mutation]
		if codec.Unpack(Kind, data, &decoded) != nil {
			return
		}
		if Valid(decoded, defs, 0) {
			require.NotEmpty(t, decoded.Mutations)
		}
	})
}

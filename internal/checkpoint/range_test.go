package checkpoint

import (
	"crypto/rand"
	"io/fs"
	"strconv"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestRangeReplay(t *testing.T) {
	ctx := t.Context()
	s := testStore(t, 1<<20)
	s.Limit = Target
	s.Fields[nameField] = schema.Definition{Kind: schema.Blob}
	s.Paged = true
	memory, err := store.Connect(":memory:", nil, Target, false)
	require.NoError(t, err)
	reader := segment.Reader{Objects: memory.Objects, Table: "items", Hash: s.Hash, Fields: s.Fields, MaxValueBytes: s.MaxValueBytes}

	// Force at least one retry in narrower ranges before the first checkpoint.
	names := make([]string, 17)
	data := make([]byte, 512<<10)
	for i := range names {
		rand.Read(data)
		id := strconv.Itoa(i)
		stamp := codec.Stamp{Physical: int64(i + 1), Actor: columnActor}
		m := row.Mutation{ID: id, Stamp: stamp, Existence: row.Visible, Field: nameField, Value: schema.Cell{Type: schema.Blob, Text: string(data)}}
		seg := segment.Segment[row.Mutation]{ID: id, SchemaHash: s.Hash, Mutations: []row.Mutation{m}}
		encoded, err := seg.Encode(int64(len(data)))
		require.NoError(t, err)
		names[i] = id + ".bin"
		require.NoError(t, memory.Objects.Write(ctx, store.Key("", reader.Table, "segments/"+names[i]), encoded))
	}
	next := Manifest{Meta: codec.Checkpoint{SchemaHash: s.Hash}}
	built, err := s.Build(ctx, Manifest{}, next, names, reader)
	require.NoError(t, err)
	require.True(t, built.Valid())
	require.Greater(t, len(built.Shards), 1)
	assert.EqualValues(t, len(names), built.Meta.MaxClock.Physical)
	seen := 0
	for i := range built.Shards {
		records, err := s.ReadRange(ctx, Pointer{}, *built, built.Span(i))
		require.NoError(t, err)
		for id, r := range records {
			n, err := strconv.Atoi(id)
			require.NoError(t, err)
			assert.EqualValues(t, n+1, r.Existence.Physical)
			assert.Equal(t, i, Index(built.Shards, id))
			seen++
		}
	}
	assert.Equal(t, len(names), seen)
}

func TestMissingRange(t *testing.T) {
	ctx := t.Context()
	s := testStore(t, 8192)
	s.Paged = true
	memory, err := store.Connect(":memory:", nil, 8192, false)
	require.NoError(t, err)
	reader := segment.Reader{Objects: memory.Objects}
	previous := Manifest{Shards: []Shard{{ID: "missing", End: ^uint64(0)}}}
	_, err = s.ReadRange(ctx, Pointer{}, previous, previous.Span(0))
	assert.ErrorIs(t, err, fs.ErrNotExist)
	for _, m := range []Manifest{previous, {}} {
		_, err = s.Build(ctx, m, Manifest{}, []string{"missing.bin"}, reader)
		assert.ErrorIs(t, err, fs.ErrNotExist)
	}
}

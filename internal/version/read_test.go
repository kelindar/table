package version

import (
	"io/fs"
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadHistory(t *testing.T) {
	ctx := t.Context()
	_, bucket := storetest.Bucket(t, nil)
	parts := checkpoint.Parts{Bucket: store.New(bucket, 128), Dir: "checkpoints", Limit: 128}
	var root Root[uint64]
	c, err := root.ReadCatalog(ctx, parts)
	require.NoError(t, err)
	var zero checkpoint.Pointer
	c.Tail = c.Tail.Add(1, zero, zero, []string{firstSegment})
	page, err := parts.Write(ctx, PageTag, c.Tail)
	require.NoError(t, err)
	c.Seal(1, page)
	c.Tail = c.Tail.Add(2, zero, zero, []string{secondSegment})
	root.Index, err = parts.Write(ctx, HistoryTag, c)
	require.NoError(t, err)
	_, err = root.ReadCatalog(ctx, parts)
	assert.ErrorIs(t, err, checkpoint.ErrInvalidSegment)
	root.Last = 2
	got, err := root.ReadCatalog(ctx, parts)
	require.NoError(t, err)
	for i, name := range []string{firstSegment, secondSegment} {
		pins, err := got.ReadPage(ctx, parts, i)
		require.NoError(t, err)
		require.Len(t, pins, 1)
		assert.Equal(t, []string{name}, pins[0].Segments)
	}
	got.Pages[0].Last = 0
	_, err = got.ReadPage(ctx, parts, 0)
	assert.ErrorIs(t, err, checkpoint.ErrInvalidSegment)
	parts.Discard(ctx, page)
	_, err = got.ReadPage(ctx, parts, 0)
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

func TestReadPrefix(t *testing.T) {
	ctx := t.Context()
	_, bucket := storetest.Bucket(t, nil)
	parts := checkpoint.Parts{Bucket: store.New(bucket, 128), Dir: "checkpoints", Limit: 128}
	first, err := parts.Write(ctx, ChunkTag, Chunk{Segments: []string{firstSegment}})
	require.NoError(t, err)
	last, err := parts.Write(ctx, ChunkTag, Chunk{Previous: first, Segments: []string{secondSegment}})
	require.NoError(t, err)
	names, err := ReadPrefix(ctx, parts, last, nil)
	require.NoError(t, err)
	assert.Equal(t, []string{secondSegment, firstSegment}, names)
	live := map[string]int{first.ID: int(first.Parts)}
	names, err = ReadPrefix(ctx, parts, last, live)
	require.NoError(t, err)
	assert.Equal(t, []string{secondSegment}, names)
	assert.Equal(t, int(last.Parts), live[last.ID])
	invalid, err := parts.Write(ctx, ChunkTag, Chunk{})
	require.NoError(t, err)
	_, err = ReadPrefix(ctx, parts, invalid, nil)
	assert.ErrorIs(t, err, checkpoint.ErrInvalidSegment)
}

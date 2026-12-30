package version

import (
	"context"
	"fmt"
	"io/fs"
	"math"
	"slices"
	"testing"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const historyDir = "checkpoints"

func TestChange(t *testing.T) {
	ctx := t.Context()
	server, bucket := storetest.Bucket(t, nil)
	parts := checkpoint.Parts{Bucket: store.New(bucket, 256), Dir: historyDir, Limit: 256}
	var root Root[uint64]
	var prefix Snapshot
	listing := func(context.Context, Root[uint64]) ([]string, error) { return []string{firstSegment}, nil }
	change := Change{Parts: parts, Prefix: &prefix}
	require.NoError(t, root.Update(ctx, &change, 0, listing, nil))
	change.Commit(ctx)
	assert.EqualValues(t, 1, root.Last)
	before := server.ListObjects(parts.Dir)

	// A rejected publication must leave the committed index readable.
	retry := root
	change = Change{Parts: parts, Prefix: &prefix}
	require.NoError(t, retry.Update(ctx, &change, 0, listing, nil))
	change.Discard(ctx)
	assert.ElementsMatch(t, before, server.ListObjects(parts.Dir))
	change = Change{Parts: parts}
	require.ErrorIs(t, retry.Update(ctx, &change, 0, listing, nil), fs.ErrNotExist)
	retry = root
	assert.ErrorIs(t, retry.Update(ctx, &Change{Parts: parts}, 2, nil, nil), ErrNotFound)
	change = Change{Parts: parts}
	require.NoError(t, root.Update(ctx, &change, 1, nil, nil))
	change.Commit(ctx)
	assert.Empty(t, server.ListObjects(parts.Dir))
	assert.Zero(t, root.Index)
	assert.EqualValues(t, 1, root.Last)
}

func fullTail(t *testing.T, parts checkpoint.Parts) (checkpoint.Pointer, []string) {
	t.Helper()
	names := make([]string, PageSize/8+1)
	for i := range names {
		names[i] = fmt.Sprintf("row-%04d.bin", i)
	}
	var c Catalog
	var zero checkpoint.Pointer
	for i := range PageSize {
		c.Tail = c.Tail.Add(uint64(i+1), zero, zero, names)
	}
	index, err := parts.Write(t.Context(), HistoryTag, c)
	require.NoError(t, err)
	return index, names
}

func TestPageChange(t *testing.T) {
	ctx := t.Context()
	_, bucket := storetest.Bucket(t, nil)
	parts := checkpoint.Parts{Bucket: store.New(bucket, 1024), Dir: historyDir, Limit: 1024}
	index, names := fullTail(t, parts)
	root := Root[uint64]{Index: index, Last: PageSize}
	var prefix Snapshot
	change := Change{Parts: parts, Prefix: &prefix}
	require.NoError(t, root.Update(ctx, &change, 0, func(context.Context, Root[uint64]) ([]string, error) { return slices.Clone(names), nil }, nil))
	change.Commit(ctx)
	_, err := parts.Read(ctx, index)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	assert.Equal(t, names, prefix.Segments)
	c, err := root.ReadCatalog(ctx, parts)
	require.NoError(t, err)
	require.Len(t, c.Pages, 1)
	assert.NotEmpty(t, c.Tail[0].Prefix)
	assert.Empty(t, c.Tail[0].Segments)

	change = Change{Parts: parts}
	require.NoError(t, root.Update(ctx, &change, 1, nil, nil))
	change.Commit(ctx)
	_, err = parts.Read(ctx, c.Pages[0].Data)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	c, err = root.ReadCatalog(ctx, parts)
	require.NoError(t, err)
	pins, err := c.ReadPage(ctx, parts, 0)
	require.NoError(t, err)
	assert.Len(t, pins[0].Pins, PageSize-1)
	assert.EqualValues(t, 2, pins[0].Pins[0].Number)
}

func TestStaleListing(t *testing.T) {
	ctx := t.Context()
	server, bucket := storetest.Bucket(t, nil)
	parts := checkpoint.Parts{Bucket: store.New(bucket, 1024), Dir: historyDir, Limit: 1024}
	index, names := fullTail(t, parts)
	root := Root[uint64]{Index: index, Last: PageSize}
	before := server.ListObjects(parts.Dir)
	change := Change{Parts: parts, Prefix: new(Snapshot)}
	// A stale listing fails after the page and prefix have both been uploaded.
	listing := func(context.Context, Root[uint64]) ([]string, error) { return names[1:], nil }
	require.ErrorIs(t, root.Update(ctx, &change, 0, listing, nil), fs.ErrNotExist)
	assert.NotZero(t, change.after)
	assert.NotZero(t, change.chunk)
	assert.ElementsMatch(t, before, server.ListObjects(parts.Dir))
}

func TestPinFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		last uint64
		want error
	}{
		{"overflow", math.MaxUint64, store.ErrTooLarge},
		{"listing", 0, fs.ErrPermission},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := Root[uint64]{Last: tc.last}
			listing := func(context.Context, Root[uint64]) ([]string, error) { return nil, fs.ErrPermission }
			assert.ErrorIs(t, root.Update(t.Context(), &Change{}, 0, listing, nil), tc.want)
			assert.Equal(t, Root[uint64]{Last: tc.last}, root)
		})
	}
}

func TestPrefixCache(t *testing.T) {
	ctx := t.Context()
	_, bucket := storetest.Bucket(t, nil)
	parts := checkpoint.Parts{Bucket: store.New(bucket, 256), Dir: historyDir, Limit: 256}
	head, err := parts.Write(ctx, ChunkTag, Chunk{Segments: []string{firstSegment}})
	require.NoError(t, err)
	var prefix Snapshot
	change := Change{Parts: parts, Prefix: &prefix}
	idle := func() bool { return false }
	last := Generation{Prefix: head}
	_, err = change.withoutPrefix(ctx, last, head, []string{secondSegment}, idle)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	parts.Discard(ctx, head)
	// A repeated listing uses the validated prefix even after the remote object disappears.
	names, err := change.withoutPrefix(ctx, last, head, []string{firstSegment, secondSegment}, idle)
	require.NoError(t, err)
	assert.Equal(t, []string{secondSegment}, names)

	last.Segments = make([]string, IdlePrefixLimit)
	next := checkpoint.Pointer{ID: "next", Parts: 1}
	names, err = change.prefixSegments(ctx, last, next, idle)
	require.NoError(t, err)
	assert.Len(t, names, IdlePrefixLimit+1)
	assert.Zero(t, prefix)
	_, err = change.withoutPrefix(ctx, last, head, nil, idle)
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

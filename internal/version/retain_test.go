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

func TestRetain(t *testing.T) {
	ctx := t.Context()
	_, bucket := storetest.Bucket(t, nil)
	objects := checkpoint.Store{Parts: checkpoint.Parts{Bucket: store.New(bucket, 128), Dir: "tables/items/checkpoints", Limit: 128}}
	var plan Retention[uint64]
	var root Root[uint64]
	const liveShard = "live"
	current := checkpoint.Manifest{Shards: []checkpoint.Shard{{ID: liveShard, End: ^uint64(0)}}}
	require.NoError(t, plan.Retain(ctx, objects, root, current))
	assert.Empty(t, plan.Live)

	// The live manifest is supplied by the caller. Only the older one exists in storage.
	root.Head = checkpoint.Pointer{ID: "current", Parts: 2}
	previous, err := objects.WriteManifest(ctx, checkpoint.Manifest{Shards: []checkpoint.Shard{{ID: "older", End: ^uint64(0)}}})
	require.NoError(t, err)
	prefix, err := objects.Write(ctx, ChunkTag, Chunk{Segments: []string{firstSegment}})
	require.NoError(t, err)
	var c Catalog
	c.Tail = c.Tail.Add(1, root.Head, prefix, nil).Add(2, previous, prefix, []string{secondSegment})
	page, err := objects.Write(ctx, PageTag, c.Tail)
	require.NoError(t, err)
	c.Seal(2, page)
	c.Tail = c.Tail.Add(3, previous, prefix, nil)
	root.Last = 3
	root.Index, err = objects.Write(ctx, HistoryTag, c)
	require.NoError(t, err)
	plan.Names = []string{firstSegment, secondSegment, "free.bin"}
	require.NoError(t, plan.Retain(ctx, objects, root, current))
	assert.Equal(t, []string{"free.bin"}, plan.Prunable())
	assert.Equal(t, map[string]int{
		root.Index.ID: int(root.Index.Parts), page.ID: int(page.Parts), prefix.ID: int(prefix.Parts),
		root.Head.ID: int(root.Head.Parts), previous.ID: int(previous.Parts), liveShard: 1, "older": 1,
	}, plan.Live)

	// Missing objects at each level must stop collection before any sweep.
	for _, pointer := range []checkpoint.Pointer{previous, prefix, page, root.Index} {
		objects.Discard(ctx, pointer)
		assert.ErrorIs(t, plan.Retain(ctx, objects, root, current), fs.ErrNotExist)
	}
}

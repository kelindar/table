package persistence_test

import (
	"context"
	"io/fs"
	"maps"
	"math"
	"strings"
	"testing"

	"github.com/kelindar/s3/mock"
	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/persistence"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/version"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestVersionShards(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	before := seedShards(t, items)
	after := maps.Clone(before)
	v, delta, old := pinShardEdit(t, items, after)
	oldKey := items.disk.Key("checkpoints/" + old + ".bin")
	last := items.pin(t)
	require.NoError(t, items.compact(ctx))
	peer := openShards(t, server.URL())
	checkScores(ctx, t, peer.historical(t, v), before)
	view := peer.historical(t, delta)
	checkScores(ctx, t, view, after)
	require.NoError(t, peer.Unpin(ctx, v))
	require.NoError(t, peer.compact(ctx))
	checkScores(ctx, t, peer.historical(t, delta), after)
	_, held := server.GetObject(oldKey)
	require.True(t, held)
	require.NoError(t, peer.Unpin(ctx, delta))
	require.NoError(t, peer.compact(ctx))
	_, ok := server.GetObject(oldKey)
	assert.False(t, ok)
	assert.Empty(t, server.ListObjects(items.disk.Key("segments/")))
	checkScores(ctx, t, view, after)
	checkScores(ctx, t, peer.historical(t, last), after)
	checkScores(ctx, t, peer.Table, after)
}

func pinShardEdit(t *testing.T, items *shards, after map[string]int64) (api.Version, api.Version, string) {
	t.Helper()
	ctx := t.Context()
	m, head, err := items.manifest(ctx)
	require.NoError(t, err)
	v := items.pin(t)

	var old string
	for id := range after {
		old = m.Shards[checkpoint.Index(m.Shards, id)].ID
		after[id] = 100
		items.write(t, id, scoreField, 100)
		break
	}

	prior, _, err := items.disk.ReadRoot(ctx)
	require.NoError(t, err)
	objects, err := items.disk.Reader.Objects.List(ctx, items.disk.Key("checkpoints"))
	require.NoError(t, err)
	delta := items.pin(t)
	root, _, err := items.disk.ReadRoot(ctx)
	require.NoError(t, err)
	assert.Equal(t, head, root.Head)
	created, err := items.disk.Reader.Objects.List(ctx, items.disk.Key("checkpoints"))
	require.NoError(t, err)
	assert.Len(t, created, len(objects)-int(prior.Index.Parts)+int(root.Index.Parts))
	require.NoError(t, items.compact(ctx))
	n, _, err := items.manifest(ctx)
	require.NoError(t, err)
	for _, s := range m.Shards {
		if s.ID != old {
			assert.Contains(t, n.Shards, s)
		}
	}
	return v, delta, old
}

func TestVersionDamage(t *testing.T) {
	const deltaStage = "delta"
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	items.write(t, "", scoreField, 1)
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.publish(ctx))
	items.write(t, "", scoreField, 2)
	v := items.pin(t)
	root, _, err := items.disk.ReadRoot(ctx)
	require.NoError(t, err)
	c, err := root.ReadCatalog(ctx, items.disk.Parts())
	require.NoError(t, err)
	require.Len(t, c.Tail[0].Segments, 1)
	for stage, key := range map[string]string{
		"root":     items.disk.Key("checkpoint.bin"),
		"versions": items.disk.Key("checkpoints/" + root.Index.Part(0)),
		"base":     items.disk.Key("checkpoints/" + root.Head.ID + ".bin"),
		deltaStage: items.disk.Key("segments/" + c.Tail[0].Segments[0]),
	} {
		t.Run(stage, func(t *testing.T) {
			data, err := items.disk.Reader.Objects.Read(ctx, key)
			require.NoError(t, err)
			defer server.PutObject(key, data)
			if stage != "root" {
				require.True(t, server.DeleteObject(key))
				_, err = items.Version(ctx, v)
				assert.ErrorIs(t, err, fs.ErrNotExist)
				if stage != deltaStage {
					_, err = items.Pin(ctx)
					assert.ErrorIs(t, err, fs.ErrNotExist)
				}
			}
			server.PutObject(key, []byte("invalid"))
			_, err = items.Version(ctx, v)
			assert.Error(t, err)
			if stage != deltaStage {
				_, err = items.Pin(ctx)
				assert.Error(t, err)
				assert.Error(t, items.compact(ctx))
			}
		})
	}
	assert.Equal(t, 2, items.historical(t, v).Stats().Rows)
}

func TestVersionIndex(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	root := tableRoot{Last: math.MaxUint64}
	err := root.Update(ctx, &version.Change{Parts: items.disk.Parts(), Prefix: new(version.Snapshot)}, 0, nil, nil)
	require.ErrorIs(t, err, api.ErrTooLarge)
	for _, pins := range []map[api.Version]version.Snapshot{
		{0: {}}, {2: {}}, {1: {Head: checkpoint.Pointer{ID: ".."}}}, {1: {Segments: []string{"../escape.bin"}}},
	} {
		var c version.Catalog
		for v, p := range pins {
			c.Tail = c.Tail.Add(uint64(v), p.Head, checkpoint.Pointer{}, p.Segments)
		}
		data, err := codec.Pack(version.HistoryTag, c)
		require.NoError(t, err)
		head := checkpoint.Pointer{ID: "bad", Parts: 1}
		server.PutObject(items.disk.Key("checkpoints/"+head.Part(0)), data)
		_, err = (tableRoot{Index: head, Last: 1}).ReadCatalog(ctx, items.disk.Parts())
		assert.ErrorIs(t, err, api.ErrInvalidSegment)
	}
}

func TestVersionSuffix(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	var id string
	for i := 1; i <= 10; i++ {
		row := items.write(t, id, scoreField, i)
		id = row.ID()
		require.EqualValues(t, i, items.pin(t))
	}
	require.NoError(t, items.compact(ctx))
	require.EqualValues(t, 11, items.pin(t))
	for _, step := range []struct{ remove, want api.Version }{
		{5, 10}, {1, 10}, {10, 9}, {9, 8}, {8, 7}, {6, 7}, {7, 4}, {3, 4}, {4, 2}, {2, 0},
	} {
		require.NoError(t, items.Unpin(ctx, step.remove))
		require.NoError(t, items.compact(ctx))
		names, err := items.disk.SegmentNames(ctx)
		require.NoError(t, err)
		require.Len(t, names, int(step.want))
		if step.want != 0 {
			checkScores(ctx, t, items.historical(t, step.want), map[string]int64{id: int64(step.want)})
		}
	}
	checkScores(ctx, t, items.historical(t, 11), map[string]int64{id: 10})
}

// Coverage is live bookkeeping. Sharing an old checkpoint must never
// require keeping its old coverage parts after a newer publication.
func TestVersionCoverage(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	var id string
	for i := range persistence.SegmentLimit {
		row := items.write(t, id, scoreField, i)
		id = row.ID()
		require.NoError(t, items.store.Flush(ctx))
	}
	v := items.pin(t)
	original := items.disk.Reader.Objects
	items.disk.Reader.Objects = failCoverage{original}
	err := items.compact(ctx)
	items.disk.Reader.Objects = original
	require.ErrorIs(t, err, storetest.ErrCheckpointCrash)
	checkScores(ctx, t, items.historical(t, v), map[string]int64{id: persistence.SegmentLimit - 1})
	require.NoError(t, items.compact(ctx))
	root, _, err := items.disk.ReadRoot(ctx)
	require.NoError(t, err)
	checkCoverageDamage(t, items, server, root, v)
	peer := openShards(t, server.URL())
	checkScores(ctx, t, peer.Table, map[string]int64{id: persistence.SegmentLimit - 1})
	peer.write(t, id, scoreField, 123)
	delta := peer.pin(t)
	require.NoError(t, peer.compact(ctx))
	for i := range root.Coverage.Parts {
		_, ok := server.GetObject(items.disk.Key("checkpoints/" + root.Coverage.Part(i)))
		require.False(t, ok)
	}
	require.NoError(t, items.Refresh(ctx))
	checkScores(ctx, t, items.historical(t, v), map[string]int64{id: persistence.SegmentLimit - 1})
	checkScores(ctx, t, items.historical(t, delta), map[string]int64{id: 123})
	require.NoError(t, items.Unpin(ctx, v))
	require.NoError(t, items.compact(ctx))
	names, err := items.disk.SegmentNames(ctx)
	require.NoError(t, err)
	assert.Len(t, names, 1)
	checkScores(ctx, t, peer.historical(t, delta), map[string]int64{id: 123})
}

func checkCoverageDamage(t *testing.T, items *shards, server *mock.Server, root tableRoot, v api.Version) {
	t.Helper()
	ctx := t.Context()
	require.Greater(t, root.Coverage.Parts, uint32(1))
	m, err := items.disk.Checkpoints().ReadManifest(ctx, root.Head, row.KeepFrames)
	require.NoError(t, err)
	assert.Empty(t, m.Meta.Coverage)
	key := items.disk.Key("checkpoints/" + root.Coverage.Part(1))
	part, err := items.disk.Reader.Objects.Read(ctx, key)
	require.NoError(t, err)
	defer server.PutObject(key, part)
	require.True(t, server.DeleteObject(key))
	_, err = items.Pin(ctx)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	server.PutObject(key, []byte("corrupt"))
	_, err = items.Pin(ctx)
	assert.Error(t, err)
	assert.Error(t, items.compact(ctx))
	assert.Equal(t, 1, items.historical(t, v).Stats().Rows)
}

// Without an archived manifest the collector cannot know which shards to keep.
func TestVersionMissingManifest(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	before := seedShards(t, items)
	baseRoot, _, err := items.disk.ReadRoot(ctx)
	require.NoError(t, err)
	base := baseRoot.Head
	require.Greater(t, base.Parts, uint32(1))
	for range version.PageSize {
		items.pin(t)
	}
	row := items.write(t, "", scoreField, 99)
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.compact(ctx))
	last := items.pin(t)
	prefix := items.disk.Key("checkpoints/")
	key := items.disk.Key("checkpoints/" + base.Part(1))
	part, err := items.disk.Reader.Objects.Read(ctx, key)
	require.NoError(t, err)
	require.True(t, server.DeleteObject(key))
	reachable := server.ListObjects(prefix)
	require.ErrorIs(t, items.compact(ctx), fs.ErrNotExist)
	require.ElementsMatch(t, reachable, server.ListObjects(prefix))
	peer := openShards(t, server.URL())
	_, err = peer.historical(t, last).Read(ctx, row.ID())
	require.NoError(t, err)
	server.PutObject(key, part)
	require.NoError(t, peer.compact(ctx))
	checkScores(ctx, t, peer.historical(t, 1), before)
}

type failCoverage struct{ store.Objects }

func (s failCoverage) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if strings.HasSuffix(key, ".1.bin") {
		return "", false, storetest.ErrCheckpointCrash
	}
	return s.Objects.Create(ctx, key, data)
}

func TestVersionMultipart(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	for i := range 20 {
		items.write(t, "", scoreField, i)
		require.EqualValues(t, i+1, items.pin(t))
	}
	root, _, err := items.disk.ReadRoot(ctx)
	require.NoError(t, err)
	require.Greater(t, root.Index.Parts, uint32(1))
	require.NoError(t, items.compact(ctx))
	peer := openShards(t, server.URL())
	for i := range 20 {
		n, err := peer.historical(t, api.Version(i+1)).Count(ctx)
		require.NoError(t, err)
		require.Equal(t, i+1, n)
	}
}

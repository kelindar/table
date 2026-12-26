package table

import (
	"context"
	"io/fs"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/version"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Every pin adds a durable segment before compaction. Include obsolete
// indexes in the measurement so temporary storage growth is visible.
func TestVersionGrowth(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	store := mustStore(t, "s3://table-test/growth", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	items := mustOpen(ctx, t, store, "items", testSchema())
	calls := new(objectCalls)
	store.storage = countedStore{store.storage, calls}
	const count = 128
	var id string
	for i := 1; i <= count; i++ {
		row, _ := writeValues(t, items, ctx, id, map[string]any{scoreField: i})
		id = row.ID()
		require.EqualValues(t, i, pin(t, items))
		if i&(i-1) == 0 {
			objects := server.ListObjects(items.key("checkpoints/"))
			var total int
			for _, key := range objects {
				obj, ok := server.GetObject(key)
				require.True(t, ok)
				total += len(obj.Content)
			}
			assert.LessOrEqual(t, total, 80*i)
			assert.Len(t, objects, 1)
			t.Logf("%d pins, %d metadata objects, %d bytes retained, %d bytes uploaded", i, len(objects), total, calls.written.Load())
		}
	}
	require.NoError(t, items.compact(ctx))
	for _, v := range []Version{1, count / 2, count} {
		checkScores(t, ctx, historical(t, items, v), map[string]int64{id: int64(v)})
	}
}

func TestVersionLegacy(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	legacy := make(map[Version]snapshot)
	var id string
	for _, v := range []Version{1, 3, 5} {
		row, _ := writeValues(t, items, ctx, id, map[string]any{scoreField: int(v)})
		id = row.ID()
		require.NoError(t, items.store.Flush(ctx))
		names, err := items.segmentNames(ctx)
		require.NoError(t, err)
		legacy[v] = snapshot{Segments: names}
	}
	// A valid frame containing a truncated map must fail before migration.
	bad, err := items.writeParts(ctx, objectVersions, uint8(1))
	require.NoError(t, err)
	_, err = items.readCatalog(ctx, tableRoot{Last: 5, Index: bad})
	require.Error(t, err)
	index, err := items.writeParts(ctx, objectVersions, legacy)
	require.NoError(t, err)
	data, err := codec.Pack(objectRoot, struct {
		Head  checkpoint.Pointer
		Last  Version
		Index checkpoint.Pointer
	}{Last: 5, Index: index})
	require.NoError(t, err)
	server.PutObject(items.key("checkpoint.bin"), data)
	peer := openShards(t, server.URL())
	checkScores(t, ctx, historical(t, peer, 3), map[string]int64{id: 3})
	_, err = peer.Version(ctx, 4)
	assert.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, peer.Unpin(ctx, 3))
	require.EqualValues(t, 6, pin(t, peer))
	require.NoError(t, peer.compact(ctx))
	again := openShards(t, server.URL())
	for v, score := range map[Version]int64{1: 1, 5: 5, 6: 5} {
		checkScores(t, ctx, historical(t, again, v), map[string]int64{id: score})
	}
}

func TestVersionSuffix(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	var id string
	for i := 1; i <= 10; i++ {
		row, _ := writeValues(t, items, ctx, id, map[string]any{scoreField: i})
		id = row.ID()
		require.EqualValues(t, i, pin(t, items))
	}
	require.NoError(t, items.compact(ctx))
	require.EqualValues(t, 11, pin(t, items))
	for _, step := range []struct{ remove, want Version }{
		{5, 10}, {1, 10}, {10, 9}, {9, 8}, {8, 7}, {6, 7}, {7, 4}, {3, 4}, {4, 2}, {2, 0},
	} {
		require.NoError(t, items.Unpin(ctx, step.remove))
		require.NoError(t, items.compact(ctx))
		names, err := items.segmentNames(ctx)
		require.NoError(t, err)
		require.Len(t, names, int(step.want))
		if step.want != 0 {
			checkScores(t, ctx, historical(t, items, step.want), map[string]int64{id: int64(step.want)})
		}
	}
	checkScores(t, ctx, historical(t, items, 11), map[string]int64{id: 10})
}

func TestVersionCleanup(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	first := pin(t, items)
	original := items.store.storage
	items.store.storage = &failCheckpointDelete{objectStore: original, fail: true}
	second := pin(t, items)
	items.store.storage = original
	require.Len(t, server.ListObjects(items.key("checkpoints/")), 2)
	require.NoError(t, items.compact(ctx))
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	assert.Len(t, server.ListObjects(items.key("checkpoints/")), int(root.Index.Parts)+1)
	peer := openShards(t, server.URL())
	checkScores(t, ctx, historical(t, peer, first), nil)
	checkScores(t, ctx, historical(t, peer, second), nil)
}

type staleIndex struct {
	objectStore
	key     string
	replace func()
}

func (s staleIndex) Read(ctx context.Context, key string) ([]byte, error) {
	if key == s.key {
		s.replace()
	}
	return s.objectStore.Read(ctx, key)
}

func TestVersionIndexRace(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	a := openShards(t, server.URL())
	b := openShards(t, server.URL())
	first := pin(t, a)
	storage := a.store.storage
	defer func() { a.store.storage = storage }()
	for _, operation := range []string{"open view", "publish pin", "release pin", "compact table"} {
		t.Run(operation, func(t *testing.T) {
			root, _, err := a.readRoot(ctx)
			require.NoError(t, err)
			key := a.key("checkpoints/" + root.Index.Part(0))
			a.store.storage = staleIndex{storage, key, func() { pin(t, b) }}
			switch operation {
			case "open view":
				historical(t, a, first)
			case "publish pin":
				pin(t, a)
			case "release pin":
				require.NoError(t, a.Unpin(ctx, first))
			case "compact table":
				require.NoError(t, a.compact(ctx))
			}
			_, found := server.GetObject(key)
			require.False(t, found)
		})
	}
	_, err := b.Version(ctx, first)
	require.ErrorIs(t, err, ErrNotFound)
	for v := Version(2); v <= 6; v++ {
		checkScores(t, ctx, historical(t, b, v), nil)
	}
}

type lostPublication struct{ objectStore }

func (s lostPublication) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	tag, ok, err := s.objectStore.Replace(ctx, key, etag, data)
	if err == nil && ok {
		return "", false, errInjectedCheckpointCrash
	}
	return tag, ok, err
}

func TestVersionAmbiguity(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	first := pin(t, items)
	original := items.store.storage
	items.store.storage = lostPublication{original}
	_, err := items.Pin(ctx)
	assert.ErrorIs(t, err, errInjectedCheckpointCrash)
	items.store.storage = original
	peer := openShards(t, server.URL())
	require.EqualValues(t, 3, pin(t, peer))
	require.NoError(t, peer.compact(ctx))
	checkScores(t, ctx, historical(t, peer, first), nil)
	checkScores(t, ctx, historical(t, peer, 2), nil)
}

// Coverage is live bookkeeping. Sharing an old checkpoint must never
// require keeping its old coverage parts after a newer publication.
func TestVersionCoverage(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	var id string
	for i := range checkpointSegmentLimit {
		row, _ := writeValues(t, items, ctx, id, map[string]any{scoreField: i})
		id = row.ID()
		require.NoError(t, items.store.Flush(ctx))
	}
	v := pin(t, items)
	original := items.store.storage
	items.store.storage = failPart{objectStore: original}
	err := items.compact(ctx)
	items.store.storage = original
	require.ErrorIs(t, err, errInjectedCheckpointCrash)
	checkScores(t, ctx, historical(t, items, v), map[string]int64{id: checkpointSegmentLimit - 1})
	require.NoError(t, items.compact(ctx))
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	checkCoverageDamage(t, items, server, root, v)
	peer := openShards(t, server.URL())
	checkScores(t, ctx, peer, map[string]int64{id: checkpointSegmentLimit - 1})
	writeValues(t, peer, ctx, id, map[string]any{scoreField: 123})
	delta := pin(t, peer)
	require.NoError(t, peer.compact(ctx))
	for i := range root.Coverage.Parts {
		_, ok := server.GetObject(items.key("checkpoints/" + root.Coverage.Part(i)))
		require.False(t, ok)
	}
	require.NoError(t, items.Refresh(ctx))
	checkScores(t, ctx, historical(t, items, v), map[string]int64{id: checkpointSegmentLimit - 1})
	checkScores(t, ctx, historical(t, items, delta), map[string]int64{id: 123})
	require.NoError(t, items.Unpin(ctx, v))
	require.NoError(t, items.compact(ctx))
	names, err := items.segmentNames(ctx)
	require.NoError(t, err)
	assert.Len(t, names, 1)
	checkScores(t, ctx, historical(t, peer, delta), map[string]int64{id: 123})
}

// Pin enough snapshots to seal the first checkpoint generation, then
// read an archived page while another store replaces it.
func TestVersionPages(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	open := func() *Table {
		store := mustStore(t, "s3://table-test/pages", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		return mustOpen(ctx, t, store, "items", testSchema())
	}
	a := open()
	row, _ := writeValues(t, a, ctx, "", map[string]any{scoreField: 1})
	for i := range version.PageSize {
		require.EqualValues(t, i+1, pin(t, a))
	}
	// A long run of identical snapshots must page even without compaction.
	writeValues(t, a, ctx, row.ID(), map[string]any{scoreField: 2})
	v := pin(t, a)
	key := checkPageDamage(t, a, server)
	b := open()
	require.NoError(t, b.compact(ctx))
	require.NoError(t, a.Unpin(ctx, v))
	storage := a.store.storage
	a.store.storage = staleIndex{storage, key, func() { require.NoError(t, b.Unpin(ctx, 1)) }}
	view := historical(t, a, version.PageSize)
	a.store.storage = storage
	checkScores(t, ctx, view, map[string]int64{row.ID(): 1})
	_, err := a.Version(ctx, 1)
	require.ErrorIs(t, err, ErrNotFound)
	_, ok := server.GetObject(key)
	require.False(t, ok)
	for i := Version(2); i <= version.PageSize; i++ {
		require.NoError(t, b.Unpin(ctx, i))
	}
	require.NoError(t, b.compact(ctx))
	assert.Len(t, server.ListObjects(a.key("checkpoints/")), 1)
	again := open()
	checkScores(t, ctx, again, map[string]int64{row.ID(): 2})
	require.Equal(t, v+1, pin(t, again))
	checkScores(t, ctx, view, map[string]int64{row.ID(): 1})
}

func checkCoverageDamage(t *testing.T, items *Table, server *mock.Server, root tableRoot, v Version) {
	t.Helper()
	ctx := t.Context()
	require.Greater(t, root.Coverage.Parts, uint32(1))
	m, err := items.readManifest(ctx, root.Head, keepFrames)
	require.NoError(t, err)
	assert.Empty(t, m.Meta.Coverage)
	key := items.key("checkpoints/" + root.Coverage.Part(1))
	part, err := items.store.storage.Read(ctx, key)
	require.NoError(t, err)
	defer server.PutObject(key, part)
	require.True(t, server.DeleteObject(key))
	_, err = items.Pin(ctx)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	server.PutObject(key, []byte("corrupt"))
	_, err = items.Pin(ctx)
	assert.Error(t, err)
	assert.Error(t, items.compact(ctx))
	assert.Equal(t, 1, historical(t, items, v).Stats().Rows)
}

func checkPageDamage(t *testing.T, a *Table, server *mock.Server) string {
	t.Helper()
	ctx := t.Context()
	root, _, err := a.readRoot(ctx)
	require.NoError(t, err)
	c, err := a.readCatalog(ctx, root)
	require.NoError(t, err)
	require.Len(t, c.Pages, 1)
	p := c.Pages[0]
	key := a.key("checkpoints/" + p.Data.Part(0))
	part, err := a.store.storage.Read(ctx, key)
	require.NoError(t, err)
	defer server.PutObject(key, part)
	require.True(t, server.DeleteObject(key))
	require.ErrorIs(t, a.Unpin(ctx, 1), fs.ErrNotExist)
	require.ErrorIs(t, a.compact(ctx), fs.ErrNotExist)
	server.PutObject(key, []byte("broken"))
	_, err = a.Version(ctx, 1)
	assert.Error(t, err)
	invalid, err := codec.Pack(objectPage, version.Groups{{Pins: []version.Boundary{{Number: p.Last + 1}}}})
	require.NoError(t, err)
	server.PutObject(key, invalid)
	assert.ErrorIs(t, a.compact(ctx), ErrInvalidSegment)
	// A damaged page must not prevent reading a later, independent snapshot.
	assert.Equal(t, 1, historical(t, a, Version(p.Last+1)).Stats().Rows)
	return key
}

// Leave a partial second page, then retry the same pin from another store.
func TestVersionPageRecovery(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	for i := range 2 * version.PageSize {
		require.EqualValues(t, i+1, pin(t, items))
	}
	for _, after := range []bool{false, true} {
		runVersionCrash(t, server.URL(), crashPage, after)
		peer := openShards(t, server.URL())
		for _, v := range []Version{1, version.PageSize, version.PageSize + 1, 2 * version.PageSize} {
			checkScores(t, ctx, historical(t, peer, v), nil)
		}
		_, err := peer.Version(ctx, 2*version.PageSize+1)
		require.ErrorIs(t, err, ErrNotFound)
	}
	before := server.ListObjects(items.key("checkpoints/"))
	original := items.store.storage
	for _, directory := range []bool{false, true} {
		items.store.storage = failPart{original, directory}
		_, err := items.Pin(ctx)
		items.store.storage = original
		require.ErrorIs(t, err, errInjectedCheckpointCrash)
		require.ElementsMatch(t, before, server.ListObjects(items.key("checkpoints/")))
	}
	require.EqualValues(t, 2*version.PageSize+1, pin(t, items))
	require.NoError(t, items.compact(ctx))
	peer := openShards(t, server.URL())
	root, _, err := peer.readRoot(ctx)
	require.NoError(t, err)
	c, err := peer.readCatalog(ctx, root)
	require.NoError(t, err)
	require.Len(t, c.Pages, 2)
	// Only the published checkpoint, directory and two pages may remain.
	want := 1 + int(root.Index.Parts+c.Pages[0].Data.Parts+c.Pages[1].Data.Parts)
	assert.Len(t, server.ListObjects(items.key("checkpoints/")), want)
	require.NoError(t, peer.Unpin(ctx, version.PageSize+1))
	assert.ErrorIs(t, items.Unpin(ctx, version.PageSize+1), ErrNotFound)
	for _, v := range []Version{version.PageSize, version.PageSize + 2, 2*version.PageSize + 1} {
		checkScores(t, ctx, historical(t, items, v), nil)
	}
}

type failPart struct {
	objectStore
	directory bool
}

func (s failPart) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if s.directory && codec.Validate(objectHistory, data) == nil || !s.directory && strings.HasSuffix(key, ".1.bin") {
		return "", false, errInjectedCheckpointCrash
	}
	return s.objectStore.Create(ctx, key, data)
}

// Without an archived manifest the collector cannot know which shards to keep.
func TestVersionMissingManifest(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	before := seedShards(t, items)
	base, _, err := items.readCheckpointPointer(ctx)
	require.NoError(t, err)
	require.Greater(t, base.Parts, uint32(1))
	for range version.PageSize {
		pin(t, items)
	}
	row, _ := writeValues(t, items, ctx, "", map[string]any{scoreField: 99})
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.compact(ctx))
	last := pin(t, items)
	prefix := items.key("checkpoints/")
	key := items.key("checkpoints/" + base.Part(1))
	part, err := items.store.storage.Read(ctx, key)
	require.NoError(t, err)
	require.True(t, server.DeleteObject(key))
	reachable := server.ListObjects(prefix)
	require.ErrorIs(t, items.compact(ctx), fs.ErrNotExist)
	require.ElementsMatch(t, reachable, server.ListObjects(prefix))
	peer := openShards(t, server.URL())
	mustRead(ctx, t, historical(t, peer, last), row.ID())
	server.PutObject(key, part)
	require.NoError(t, peer.compact(ctx))
	checkScores(t, ctx, historical(t, peer, 1), before)
}

// Each edit creates a fresh segment, without any intervening checkpoint.
// Retire the original page before reopening pins that share its segment names.
func TestVersionChunks(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	open := func() *Table {
		store := mustStore(t, "s3://table-test/chunks", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		return mustOpen(ctx, t, store, "items", testSchema())
	}
	a, b := open(), open()
	hibernateTable(ctx, t, b)
	calls := new(objectCalls)
	monitor := &chunkReads{objectStore: countedStore{a.store.storage, calls}}
	a.store.storage = monitor
	const count = 3 * version.PageSize / 2
	var id string
	for i := 1; i <= count; i++ {
		row, _ := writeValues(t, a, ctx, id, map[string]any{scoreField: i})
		id = row.ID()
		if i == version.PageSize/2+1 {
			checkChunkFailures(t, a, server)
		}
		require.EqualValues(t, i, pin(t, a))
	}
	require.Zero(t, monitor.reads, "local seals should not fetch the prefix chain")
	a.store.storage = monitor.objectStore
	checkChunkLayout(t, a, server, calls)
	// A sleeping writer loads the prefix once and reuses it without loading rows.
	remote := &chunkReads{objectStore: b.store.storage}
	b.store.storage = remote
	for i := range 3 {
		require.EqualValues(t, count+i+1, pin(t, b))
	}
	require.False(t, b.isActive())
	require.Equal(t, 2, remote.reads)
	for v := Version(count + 3); v > count; v-- {
		require.NoError(t, b.Unpin(ctx, v))
	}
	b.store.storage = remote.objectStore
	require.NoError(t, a.compact(ctx))
	for v := Version(version.PageSize / 2); v > 0; v-- {
		require.NoError(t, a.Unpin(ctx, v))
	}
	require.NoError(t, a.compact(ctx))
	peer := open()
	for _, v := range []Version{129, 256, 257, count} {
		checkScores(t, ctx, historical(t, peer, v), map[string]int64{id: int64(v)})
	}
	for v := Version(count); v > version.PageSize/2; v-- {
		require.NoError(t, peer.Unpin(ctx, v))
	}
	peer.maintain(ctx)
	peer.maintain(ctx)
	require.Empty(t, server.ListObjects(a.key("segments/")))
	require.Len(t, server.ListObjects(a.key("checkpoints/")), 1)
	checkScores(t, ctx, open(), map[string]int64{id: count})
}

type chunkReads struct {
	objectStore
	reads int
}

func (c *chunkReads) Read(ctx context.Context, key string) ([]byte, error) {
	data, err := c.objectStore.Read(ctx, key)
	if err == nil && codec.Validate(version.ChunkTag, data) == nil {
		c.reads++
	}
	return data, err
}

type interruptChunk struct {
	objectStore
	tag byte
}

func (s interruptChunk) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if codec.Validate(s.tag, data) == nil {
		return "", false, errInjectedCheckpointCrash
	}
	return s.objectStore.Create(ctx, key, data)
}

func checkChunkLayout(t *testing.T, a *Table, server *mock.Server, calls *objectCalls) {
	t.Helper()
	ctx := t.Context()
	root, _, err := a.readRoot(ctx)
	require.NoError(t, err)
	require.Empty(t, root.Head.ID)
	c, err := a.readCatalog(ctx, root)
	require.NoError(t, err)
	require.Len(t, c.Pages, 2)
	require.Less(t, calls.written.Load(), int64(3*version.PageSize/2*3000))
	tip := c.Tail[0].Prefix
	require.NotEmpty(t, tip.ID)
	checkChunkDamage(t, a, server, tip)
}
func checkChunkFailures(t *testing.T, a *Table, server *mock.Server) {
	t.Helper()
	before := server.ListObjects(a.key("checkpoints/"))
	original := a.store.storage
	for _, tag := range []byte{version.ChunkTag, version.HistoryTag} {
		a.store.storage = interruptChunk{original, tag}
		_, err := a.Pin(t.Context())
		a.store.storage = original
		require.ErrorIs(t, err, errInjectedCheckpointCrash)
		require.ElementsMatch(t, before, server.ListObjects(a.key("checkpoints/")))
	}
}

func checkChunkDamage(t *testing.T, a *Table, server *mock.Server, tip checkpoint.Pointer) {
	t.Helper()
	ctx := t.Context()
	key := a.key("checkpoints/" + tip.Part(0))
	original, err := a.store.storage.Read(ctx, key)
	require.NoError(t, err)
	defer server.PutObject(key, original)
	require.True(t, server.DeleteObject(key))
	require.ErrorIs(t, a.compact(ctx), fs.ErrNotExist)
	server.PutObject(key, []byte("bad"))
	_, err = a.Version(ctx, 257)
	require.Error(t, err)
	for _, invalid := range []version.Chunk{
		{Previous: tip, Segments: []string{"cycle.bin"}},
		{Segments: []string{"../unsafe.bin"}},
	} {
		data, err := codec.Pack(version.ChunkTag, invalid)
		require.NoError(t, err)
		server.PutObject(key, data)
		_, err = a.Version(ctx, 257)
		require.ErrorIs(t, err, ErrInvalidSegment)
		require.ErrorIs(t, a.compact(ctx), ErrInvalidSegment)
	}
}

func TestRootUpgrade(t *testing.T) {
	data, err := codec.Pack(objectLiveRoot, struct {
		Head            checkpoint.Pointer
		Last            Version
		Index, Coverage checkpoint.Pointer
	}{checkpoint.Pointer{ID: "head"}, 5, checkpoint.Pointer{ID: "index", Parts: 1}, checkpoint.Pointer{ID: "coverage", Parts: 2}})
	require.NoError(t, err)
	var root tableRoot
	require.True(t, root.decode(data))
	require.True(t, root.validIndex())
	require.EqualValues(t, 5, root.Last)
	require.EqualValues(t, 2, root.Coverage.Parts)
	require.Zero(t, root.Released)
	data, err = codec.Pack(objectLiveRoot, struct {
		Head            checkpoint.Pointer
		Last            Version
		Index, Coverage checkpoint.Pointer
		Released        Version
	}{root.Head, root.Last, root.Index, root.Coverage, 2})
	require.NoError(t, err)
	require.True(t, root.decode(data))
	require.EqualValues(t, 2, root.pendingRelease())
}

package table

import (
	"context"
	"crypto/rand"
	"io/fs"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/column"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPages(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	const location = "s3://table-test/sharded"
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	pin, err := writer.Pin(ctx)
	require.NoError(t, err)
	s := mustStore(t, location, WithBucket(bucket), WithMaxMemory(4096))
	reads := &checkpointReads{objectStore: s.storage}
	s.storage = reads
	items := mustOpen(ctx, t, s, "items", nil)
	p := items.pages.current
	require.Greater(t, len(p.slots), 1)
	for i := range p.slots {
		require.Nil(t, p.slots[i])
	}
	reads.reads = 0
	require.NoError(t, items.Refresh(ctx))
	assert.Same(t, p, items.pages.current)
	assert.Zero(t, reads.reads, "a quiet refresh should reuse the manifest")
	for id := range scores {
		mustRead(ctx, t, items, id)
		mustRead(ctx, t, items, id)
		break
	}
	assert.Equal(t, 1, reads.reads)
	assert.Positive(t, items.Stats().Rows)
	checkScores(ctx, t, items, scores)
	assert.Less(t, s.cache.lru.Len(), len(p.slots))
	assert.LessOrEqual(t, s.cache.used, s.cache.budget)
	count, err := items.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, len(scores), count)
	version, err := items.Version(ctx, pin)
	require.NoError(t, err)
	checkScores(ctx, t, version, scores)
	assert.ErrorIs(t, version.Refresh(ctx), ErrReadOnly)
	assert.LessOrEqual(t, s.cache.used, s.cache.budget)
	require.NoError(t, s.Close(ctx))
	assert.Zero(t, s.cache.used)
	_, err = items.Read(ctx, "missing")
	assert.ErrorIs(t, err, ErrClosed)
}

func TestScanCleanup(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	writeValues(t, writer, ctx, "tail", map[string]any{scoreField: 88})
	scores["tail"] = 88
	require.NoError(t, writer.store.Flush(ctx))
	s := mustStore(t, "s3://table-test/sharded", WithBucket(bucket), WithMaxMemory(1), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	items := mustOpen(ctx, t, s, "items", nil)
	seen := make(map[string]int64)
	before := s.Stats().Gets
	for r, err := range items.Each(ctx) {
		require.NoError(t, err)
		if len(seen) == 0 {
			require.Less(t, s.Stats().Gets-before, uint64(len(items.pages.current.slots)))
			require.Len(t, server.ListObjects("sharded/tables/items/scans/"), 1)
			// Replace every shard while the reader is paused on its first row.
			for id, score := range scores {
				writeValues(t, writer, ctx, id, map[string]any{scoreField: score + 100})
			}
			writeValues(t, writer, ctx, "late", map[string]any{scoreField: 99})
			require.NoError(t, writer.store.Close(ctx))
			require.Len(t, server.ListObjects("sharded/tables/items/segments/"), 1)
		}
		score, ok := r.Get[int64](scoreField)
		require.True(t, ok)
		require.NotContains(t, seen, r.ID())
		seen[r.ID()] = score
	}
	assert.Equal(t, scores, seen)
	require.Empty(t, server.ListObjects("sharded/tables/items/scans/"))
	// The next scan starts with a stale head and must reopen before yielding.
	for id := range scores {
		scores[id] += 100
	}
	scores["late"] = 99
	checkScores(ctx, t, items, scores)
	require.Empty(t, server.ListObjects("sharded/tables/items/scans/"))

	// A later compaction can reclaim the files held by the scan.
	items.requestSweep()
	require.NoError(t, items.compact(ctx))
	require.Empty(t, server.ListObjects("sharded/tables/items/segments/"))
	root, _, err := items.disk().ReadRoot(ctx)
	require.NoError(t, err)
	assert.Zero(t, root.Last)
}

func TestScanStorage(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	const location = "s3://table-test/sharded"
	s := mustStore(t, location, WithBucket(bucket), WithMaxMemory(1<<20), WithRefreshInterval(time.Hour))
	s.storage = failedDrain{s.storage} // Read-only credentials cannot write scan pins.
	items := mustOpen(ctx, t, s, "items", nil)
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for _, err := range items.Each(canceled) {
		require.ErrorIs(t, err, context.Canceled)
	}
	checkScores(ctx, t, items, scores)
	before := s.Stats()
	n, err := items.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, len(scores), n)
	checkScores(ctx, t, items, scores)
	n, err = items.Count(canceled)
	require.ErrorIs(t, err, context.Canceled)
	require.Zero(t, n)
	assert.Equal(t, before, s.Stats())
	require.NoError(t, s.Close(ctx))
	for _, err := range items.Each(ctx) {
		require.ErrorIs(t, err, ErrClosed)
	}
}

func TestPageRefreshUpload(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/refresh-upload", WithBucket(bucket), WithMaxMemory(1<<20), WithRefreshInterval(time.Hour))
	items := mustOpen(ctx, t, s, "items", testSchema())
	require.NoError(t, duringListing(t, items, func() {
		writeValues(t, items, ctx, "new", map[string]any{scoreField: 1})
		require.NoError(t, s.Flush(ctx))
	}))
	mustRead(ctx, t, items, "new")

	// A peer can also checkpoint and prune the new upload before the root read.
	peer := mustStore(t, "s3://table-test/refresh-upload", WithBucket(bucket), WithRefreshInterval(time.Hour))
	other := mustOpen(ctx, t, peer, "items", nil)
	require.NoError(t, duringListing(t, items, func() {
		writeValues(t, items, ctx, "later", map[string]any{scoreField: 2})
		require.NoError(t, s.Flush(ctx))
		require.NoError(t, other.writeCheckpoint(ctx))
		require.NoError(t, other.prune(ctx))
	}))
	assert.Empty(t, items.pages.current.segments)
	mustRead(ctx, t, items, "later")
	require.NoError(t, peer.Close(ctx))
	require.NoError(t, s.Close(ctx))
}

func TestPageUploads(t *testing.T) {
	first := mutation{ID: "row", Stamp: stamp{Physical: 1}}
	last := mutation{ID: "row", Stamp: stamp{Physical: 2}}
	original := []mutation{first, last}
	current := &pageSet{segments: []string{"last.bin"}}
	items := &Table{known: make(segmentListing), pages: &pages{current: current, pending: map[string][]mutation{"row": original}}}

	// A refresh can see an upload before the local worker confirms it.
	items.uploaded(&batch{key: "last.bin", items: []queued{{Mutation: last}}})
	assert.Same(t, current, items.pages.current)
	assert.Equal(t, []mutation{first}, items.pages.pending["row"])
	current.manifest.Meta.Coverage = []string{"first.bin"}
	items.uploaded(&batch{key: "first.bin", items: []queued{{Mutation: first}}})
	assert.Same(t, current, items.pages.current)
	assert.Empty(t, items.pages.pending)
	assert.Equal(t, []mutation{first, last}, original)
}

func TestPageCancellation(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/cancel", WithBucket(bucket), WithMaxMemory(1<<20), WithFlushInterval(time.Hour))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	items := mustOpen(ctx, t, s, "items", testSchema())
	for _, id := range []string{"a", "b"} {
		writeValues(t, items, ctx, id, map[string]any{scoreField: 1})
	}
	scan, cancel := context.WithCancel(ctx)
	defer cancel()
	seen := 0
	for _, err := range items.Find(scan, scoreField, 1) {
		if seen == 0 {
			require.NoError(t, err)
			cancel()
		} else {
			require.ErrorIs(t, err, context.Canceled)
		}
		seen++
	}
	require.Equal(t, 2, seen)
	_, release, err := items.Cursor(&column.Seek{Context: scan})
	assert.ErrorIs(t, err, context.Canceled)
	assert.Nil(t, release)
	for _, err := range items.Each(scan) {
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestPageReuse(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	scores := seedShards(t, openShards(t, server.URL()))
	s := mustStore(t, "s3://table-test/sharded", WithBucket(bucket), WithMaxMemory(1<<20), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	reads := &checkpointReads{objectStore: s.storage}
	s.storage = reads
	items := mustOpen(ctx, t, s, "items", nil)
	require.Greater(t, len(items.pages.current.slots), 1)
	checkScores(ctx, t, items, scores)
	var changed string
	seen := map[string]int64{}
	for r, err := range items.Each(ctx) {
		require.NoError(t, err)
		if changed == "" {
			for id := range scores {
				if id != r.ID() {
					changed = id
					break
				}
			}
			writeValues(t, items, ctx, changed, map[string]any{scoreField: 99})
			require.NoError(t, s.Flush(ctx))
		}
		seen[r.ID()], _ = r.Get[int64](scoreField)
	}
	assert.Equal(t, scores, seen)
	scores[changed] = 99
	reads.reads = 0
	before := s.Stats()
	n, err := items.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, len(scores), n)
	checkScores(ctx, t, items, scores)
	assert.Equal(t, before.Puts, s.Stats().Puts, "a locally held scan needs no remote pin")
	assert.EqualValues(t, 2, s.Stats().Gets-before.Gets, "one shard and one new segment")
	assert.Equal(t, 1, reads.reads, "only the modified shard should be reloaded")
}

func TestPageRouting(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	for i := range 4 {
		id := strconv.Itoa(i)
		writeValues(t, writer, ctx, id, map[string]any{scoreField: i})
		require.NoError(t, writer.store.Flush(ctx))
		scores[id] = int64(i)
	}
	s := mustStore(t, "s3://table-test/sharded", WithBucket(bucket), WithMaxMemory(1), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	items := mustOpen(ctx, t, s, "items", nil)
	shards := len(items.pages.current.manifest.Shards)
	require.Greater(t, shards, 2)
	// Nothing fits in the cache. Each segment touches one shard and is
	// read once more to establish its destination on the first scan.
	for _, extra := range []int{8, 4} {
		before := s.Stats().Gets
		checkScores(ctx, t, items, scores)
		// One root read validates the temporary scan pin.
		assert.EqualValues(t, shards+extra+1, s.Stats().Gets-before)
	}
	canceled, cancel := context.WithCancel(ctx)
	defer cancel()
	for _, err := range items.Each(canceled) {
		require.NoError(t, err)
		cancel()
		break
	}
	require.Empty(t, server.ListObjects("sharded/tables/items/scans/"))
	writeValues(t, writer, ctx, "0", map[string]any{scoreField: 10})
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, items.Refresh(ctx))
	scores["0"] = 10
	checkScores(ctx, t, items, scores)
}

func TestPageFlush(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	const budget = 4096
	s := mustStore(t, "s3://table-test/flush", WithBucket(bucket), WithMaxMemory(budget),
		WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	items := mustOpen(ctx, t, s, "items", testSchema())
	write := func(id string, score int) {
		writeValues(t, items, ctx, id, map[string]any{scoreField: score})
	}
	write("a", 0)
	require.NoError(t, s.Flush(ctx))
	write("a", 1)
	write("b", 2)
	mustRead(ctx, t, items, "b")
	require.Positive(t, s.pendingBytes)
	assert.LessOrEqual(t, s.cache.used+s.pendingBytes, int64(budget))
	seen := make(map[string]int)
	for row, err := range items.Each(ctx) {
		require.NoError(t, err)
		if len(seen) == 0 {
			require.NoError(t, s.Flush(ctx))
			write("b", 3)
			write("c", 4)
			require.NoError(t, items.Refresh(ctx))
		}
		score, ok := row.Get[int](scoreField)
		require.True(t, ok)
		seen[row.ID()] = score
	}
	assert.Equal(t, map[string]int{"a": 1, "b": 2}, seen)
	checkScores(ctx, t, items, map[string]int64{"a": 1, "b": 3, "c": 4})
	require.NoError(t, s.Flush(ctx))
	assert.EqualValues(t, budget, s.cache.budget)
	checkScores(ctx, t, items, map[string]int64{"a": 1, "b": 3, "c": 4})
}

func TestPageOptions(t *testing.T) {
	for _, opt := range []Option{WithMaxMemory(-1), WithMaxMemory(32)} {
		_, err := New(":memory:", opt)
		assert.Error(t, err)
	}
	_, bucket := testBucket(t)
	ctx := t.Context()
	const location = "s3://table-test/options"
	s := mustStore(t, location, WithBucket(bucket), WithMaxMemory(1))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	items := mustOpen(ctx, t, s, "items", testSchema())
	_, receipt := items.Write(ctx, "absent", func(*Row) error { return nil })
	require.ErrorIs(t, receipt.Wait(), ErrBackpressure)
	_, err := items.Read(ctx, "absent")
	assert.ErrorIs(t, err, ErrNotFound)
	next, err := items.Snapshot(ctx, 0)
	require.NoError(t, err)
	_, ok := next()
	assert.False(t, ok)
	next, stop, err := items.Cursor(ctx)
	require.NoError(t, err)
	_, ok = next()
	assert.False(t, ok)
	stop()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = items.Count(canceled)
	assert.ErrorIs(t, err, context.Canceled)
	assert.ErrorIs(t, items.Refresh(canceled), context.Canceled)
}

func TestPageRows(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	const location = "s3://table-test/columns"
	const active = "active"
	s := mustStore(t, location, WithBucket(bucket))
	writer := mustOpen(ctx, t, s, "items", Schema{"b": "BLOB", active: "BOOLEAN"})
	for i := range 96 {
		writeValues(t, writer, ctx, strconv.Itoa(i), map[string]any{"b": []byte{byte(i)}, active: i%2 == 0})
	}
	require.NoError(t, s.Close(ctx))
	reader := mustStore(t, location, WithBucket(bucket), WithMaxMemory(1))
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	items := mustOpen(ctx, t, reader, "items", nil)
	count := 0
	for match, err := range items.Find(ctx, active, true) {
		require.NoError(t, err)
		clone := match.Clone()
		require.NotNil(t, clone.base.Block)
		require.Equal(t, 1, clone.base.Block.Len())
		b, ok := clone.Get[[]byte]("b")
		require.True(t, ok)
		assert.Equal(t, clone.ID(), strconv.Itoa(int(b[0])))
		count++
	}
	assert.Equal(t, 48, count)
	assert.Zero(t, reader.cache.used)
	for _, err := range items.Find(ctx, active, true) {
		require.NoError(t, err)
		break
	}
	r, receipt := items.Write(ctx, "0", func(*Row) error { return nil })
	require.NoError(t, receipt.Wait())
	require.Equal(t, 1, r.base.Block.Len())
	err := items.DeleteIf(ctx, "0", func(r Row) error {
		assert.Equal(t, 1, r.base.Block.Len())
		return ErrReadOnly
	}).Wait()
	assert.ErrorIs(t, err, ErrReadOnly)
}

func TestPageFilters(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	const location = "s3://table-test/filters"
	const active = "active"
	s := mustStore(t, location, WithBucket(bucket), WithMaxObjectBytes(8192))
	items := mustOpen(ctx, t, s, "items", Schema{active: booleanType, blobField: blobType})
	want := map[bool][]string{}
	for i := range 256 {
		id := strconv.Itoa(i)
		data := make([]byte, 256)
		rand.Read(data)
		writeValues(t, items, ctx, id, map[string]any{active: i%2 == 0, blobField: data})
		if i >= 2 {
			want[i%2 == 0] = append(want[i%2 == 0], id)
		}
	}
	require.NoError(t, s.Close(ctx))
	want[false] = append(want[false], "0")
	want[true] = append(want[true], "new")

	reader := mustStore(t, location, WithBucket(bucket), WithMaxMemory(1<<20), WithFlushInterval(time.Hour))
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	items = mustOpen(ctx, t, reader, "items", nil)
	require.Greater(t, len(items.pages.current.slots), 1)
	writeValues(t, items, ctx, "0", map[string]any{active: false})
	require.NoError(t, reader.Flush(ctx))
	require.NoError(t, items.Delete(ctx, "1").err)
	n, err := items.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 255, n)
	writeValues(t, items, ctx, "new", map[string]any{active: true})
	n, err = items.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, 256, n)
	for _, flag := range []bool{true, false, true} {
		var ids []string
		for m, err := range items.Find(ctx, active, flag) {
			require.NoError(t, err)
			ids = append(ids, m.ID())
		}
		assert.ElementsMatch(t, want[flag], ids)
	}
}

func TestPagedTail(t *testing.T) {
	ctx := t.Context()
	u := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(t.TempDir()), "/")}
	location := u.String()
	writer := mustStore(t, location, WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, writer.Close(ctx)) }()
	live := mustOpen(ctx, t, writer, "items", Schema{blobField: "BLOB"})
	// Leave more than a shard of incompressible rows outside the checkpoint.
	const size = 512 << 10
	const rows = 17
	data := make([]byte, size)
	for i := range rows {
		rand.Read(data)
		data[0] = byte(i)
		_, receipt := live.Write(ctx, strconv.Itoa(i), func(r *Row) error { return r.Set(blobField, data) })
		require.NoError(t, writer.Flush(ctx))
		require.NoError(t, receipt.Wait())
	}
	reader := mustStore(t, location, WithMaxMemory(2<<20), WithFlushInterval(time.Hour))
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	items := mustOpen(ctx, t, reader, "items", nil)
	mustRead(ctx, t, items, "1")

	// Pending rows must be applied exactly once even when replay splits the tail.
	require.NoError(t, items.Delete(ctx, "1").err)
	writeValues(t, items, ctx, "2", map[string]any{blobField: []byte("updated")})
	writeValues(t, items, ctx, "new", map[string]any{blobField: []byte("inserted")})
	checkTail(t, items, size, rows)
}

func checkTail(t *testing.T, items *Table, size, rows int) {
	t.Helper()
	seen := map[string]bool{}
	for r, err := range items.Each(t.Context()) {
		require.NoError(t, err)
		b, ok := r.Get[[]byte](blobField)
		require.True(t, ok)
		switch r.ID() {
		case "2":
			assert.Equal(t, "updated", string(b))
		case "new":
			assert.Equal(t, "inserted", string(b))
		default:
			require.Len(t, b, size)
			assert.Equal(t, r.ID(), strconv.Itoa(int(b[0])))
		}
		assert.False(t, seen[r.ID()])
		seen[r.ID()] = true
	}
	assert.Len(t, seen, rows)
	assert.False(t, seen["1"])
	assert.True(t, seen["2"] && seen["new"])
}

type replacedManifest struct {
	objectStore
	skip    int
	replace func()
}

func (s *replacedManifest) Read(ctx context.Context, key string) ([]byte, error) {
	if s.replace != nil && strings.Contains(key, "/checkpoints/") {
		if s.skip > 0 {
			s.skip--
			return s.objectStore.Read(ctx, key)
		}
		s.replace()
		s.replace = nil
		return nil, fs.ErrNotExist
	}
	return s.objectStore.Read(ctx, key)
}

func TestPageRefresh(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	s := mustStore(t, "s3://table-test/sharded", WithBucket(bucket), WithMaxMemory("20%"), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	s.storage = &replacedManifest{objectStore: s.storage, replace: func() {
		writeValues(t, writer, ctx, "extra", map[string]any{scoreField: 99})
		require.NoError(t, writer.store.Flush(ctx))
		require.NoError(t, writer.writeCheckpoint(ctx))
		scores["extra"] = 99
	}}
	items := mustOpen(ctx, t, s, "items", nil)
	require.Contains(t, scores, "extra")
	checkScores(ctx, t, items, scores)
}

func TestScanRetry(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	s := mustStore(t, "s3://table-test/sharded", WithBucket(bucket), WithMaxMemory(1), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, s.Close(ctx)) }()
	store := &replacedManifest{objectStore: s.storage}
	s.storage = store
	items := mustOpen(ctx, t, s, "items", nil)
	// Lose the second shard after the first has already been captured.
	store.skip = 1
	store.replace = func() {
		writeValues(t, writer, ctx, "late", map[string]any{scoreField: 99})
		require.NoError(t, writer.store.Close(ctx))
		scores["late"] = 99
	}
	count, err := items.Count(ctx)
	require.NoError(t, err)
	require.Contains(t, scores, "late")
	assert.Equal(t, len(scores), count)
}

func TestPagePrune(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	const location = "s3://table-test/prune"
	writer := mustStore(t, location, WithBucket(bucket))
	live := mustOpen(ctx, t, writer, "items", testSchema())
	writeValues(t, live, ctx, "first", map[string]any{scoreField: 1})
	require.NoError(t, writer.Flush(ctx))
	open := func() *Table {
		s := mustStore(t, location, WithBucket(bucket), WithMaxMemory(1<<20), WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
		items := mustOpen(ctx, t, s, "items", nil)
		require.Len(t, items.pages.current.segments, 1)
		return items
	}
	reader, peer := open(), open()
	require.NoError(t, writer.Close(ctx))
	require.Empty(t, server.ListObjects("prune/tables/items/segments/"))
	mustRead(ctx, t, reader, "first")
	calls := 0
	_, receipt := peer.Write(ctx, "first", func(r *Row) error {
		calls++
		score, ok := r.Get[int](scoreField)
		assert.True(t, ok)
		assert.Equal(t, 1, score)
		return r.Set(scoreField, 2)
	})
	require.NoError(t, receipt.Wait())
	assert.Equal(t, 1, calls)
}

func TestPageCursor(t *testing.T) {
	ctx := t.Context()
	server, bucket := testBucket(t)
	const location = "s3://table-test/paged"
	writer := mustStore(t, location, WithBucket(bucket))
	live := mustOpen(ctx, t, writer, "items", testSchema())
	writeValues(t, live, ctx, "first", map[string]any{scoreField: 1})
	require.NoError(t, writer.Close(ctx))

	writer = mustStore(t, location, WithBucket(bucket), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, writer.Close(ctx)) }()
	live = mustOpen(ctx, t, writer, "items", nil)
	writeValues(t, live, ctx, "second", map[string]any{scoreField: 2})
	require.NoError(t, writer.Flush(ctx))
	reader := mustStore(t, location, WithBucket(bucket), WithMaxMemory(1))
	defer func() { assert.NoError(t, reader.Close(ctx)) }()
	items := mustOpen(ctx, t, reader, "items", nil)
	r := new(RowReader)
	q := &column.Seek{Context: ctx, Reader: r}
	q.Field = scoreField
	_, release, err := items.Cursor(q)
	require.NoError(t, err)
	require.Nil(t, release)
	q.Field = ""
	_, release, err = items.Cursor(q)
	require.NoError(t, err)
	defer release()
	var ids []string
	for q.NextDirect() {
		ids = append(ids, r.ID())
	}
	assert.NoError(t, q.ScanError)
	assert.ElementsMatch(t, []string{"first", "second"}, ids)

	t.Run("missing objects", func(t *testing.T) {
		keys := server.ListObjects("paged/tables/items/segments/")
		require.Len(t, keys, 1)
		require.True(t, server.DeleteObject(keys[0]))
		_, err := items.Count(ctx)
		assert.ErrorContains(t, err, "segment")
		require.NoError(t, items.Refresh(ctx))
		keys = server.ListObjects("paged/tables/items/checkpoints/")
		require.Len(t, keys, 1)
		require.True(t, server.DeleteObject(keys[0]))
		_, err = items.Read(ctx, "first")
		assert.ErrorContains(t, err, "checkpoint")
	})
}

func seedPoints(t *testing.T, rows int) string {
	t.Helper()
	ctx := t.Context()
	u := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(t.TempDir()), "/")}
	location := u.String()
	writer := mustStore(t, location)
	live := mustOpen(ctx, t, writer, "items", Schema{blobField: "BLOB", "v": "VECTOR32(2)", scoreField: "INTEGER"})

	data := make([]byte, 16<<10)
	for i := range rows {
		rand.Read(data)
		data[0] = byte(i)
		writeValues(t, live, ctx, strconv.Itoa(i), map[string]any{blobField: data, "v": []float32{float32(i), 1}, scoreField: i})
		if i%128 == 127 {
			require.NoError(t, writer.Flush(ctx))
		}
	}
	require.NoError(t, writer.Close(ctx))
	return location
}

func TestPagePoints(t *testing.T) {
	ctx := t.Context()
	const rows = 640
	location := seedPoints(t, rows)
	s := mustStore(t, location, WithMaxMemory(128<<10), WithRefreshInterval(time.Hour), WithFlushInterval(time.Hour))
	items := mustOpen(ctx, t, s, "items", nil)
	checkPointCache(t, items)
	checkPointReaders(t, items)
	pin, err := items.Pin(ctx)
	require.NoError(t, err)
	view, err := items.Version(ctx, pin)
	require.NoError(t, err)
	writeValues(t, items, ctx, "1", map[string]any{scoreField: 999})
	require.NoError(t, items.Delete(ctx, "2").err)
	checkPointScan(t, items, 999, rows-1)
	checkPointScan(t, view, 1, rows)
	require.NoError(t, s.Close(ctx))
	_, err = view.Read(ctx, "1")
	require.ErrorIs(t, err, ErrClosed)
	resident := mustStore(t, location)
	defer func() { require.NoError(t, resident.Close(ctx)) }()
	items = mustOpen(ctx, t, resident, "items", nil)
	checkPointScan(t, items, 999, rows-1)
	view, err = items.Version(ctx, pin)
	require.NoError(t, err)
	checkPointScan(t, view, 1, rows)
}

func checkPointCache(t *testing.T, items *Table) {
	t.Helper()
	ctx := t.Context()
	s := items.store
	p := items.pages.current
	require.Greater(t, len(p.slots), 1)
	first := mustRead(ctx, t, items, "1")
	require.Len(t, s.cache.points, 1)
	again := mustRead(ctx, t, items, "1")
	require.Same(t, first.base.Block, again.base.Block)
	for _, slot := range p.slots {
		require.Nil(t, slot)
	}
	_, err := items.Read(ctx, "missing")
	require.ErrorIs(t, err, ErrNotFound)
	for i := range 20 {
		r := mustRead(ctx, t, items, strconv.Itoa(i))
		v, ok := r.Get[[]float32]("v")
		require.True(t, ok)
		require.Equal(t, []float32{float32(i), 1}, v)
	}
	require.Less(t, len(s.cache.points), 20)
	require.LessOrEqual(t, s.cache.used, s.cache.budget)
}

func checkPointScan(t *testing.T, items *Table, want int64, n int) {
	t.Helper()
	ctx := t.Context()
	r := mustRead(ctx, t, items, "1")
	score, ok := r.Get[int64](scoreField)
	require.True(t, ok)
	require.Equal(t, want, score)
	count, err := items.Count(ctx)
	require.NoError(t, err)
	require.Equal(t, n, count)
	seen := make(map[string]bool)
	for r, err := range items.Each(ctx) {
		require.NoError(t, err)
		b, ok := r.Get[[]byte](blobField)
		require.True(t, ok)
		id, err := strconv.Atoi(r.ID())
		require.NoError(t, err)
		require.Equal(t, byte(id), b[0])
		seen[r.ID()] = true
	}
	require.Len(t, seen, n)
}

func checkPointReaders(t *testing.T, items *Table) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := items.Read(ctx, "1")
	require.ErrorIs(t, err, context.Canceled)
	results := make(chan error, 8)
	for range cap(results) {
		go func() {
			r, err := items.Read(t.Context(), "101")
			if err == nil {
				b, ok := r.Get[[]byte](blobField)
				assert.True(t, ok)
				assert.Equal(t, byte(101), b[0])
			}
			results <- err
		}()
	}
	for range cap(results) {
		require.NoError(t, <-results)
	}
	// A full page already in the cache also serves point reads.
	items.store.cache.resize(32 << 20)
	_, err = items.Count(t.Context())
	require.NoError(t, err)
	mustRead(t.Context(), t, items, "256")
}

func TestSparsePage(t *testing.T) {
	block := &column.Block{Part: 2}
	d := pageData{records: map[string]recordState{"remaining": {Exists: true, Base: &column.Ref{Block: block}}}}
	require.Positive(t, d.index())
	require.Len(t, d.blocks, 3)
	require.True(t, d.blocks[2].Visible.Contains(0))
}

func TestBinaryCache(t *testing.T) {
	ctx := t.Context()
	u := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(t.TempDir()), "/")}
	writer := mustStore(t, u.String())
	live := mustOpen(ctx, t, writer, "items", Schema{blobField: "BLOB"})
	data := make([]byte, 16<<10)
	for i := range 600 {
		rand.Read(data)
		data[0] = byte(i)
		writeValues(t, live, ctx, strconv.Itoa(i), map[string]any{blobField: data})
		if i%128 == 127 {
			require.NoError(t, writer.Flush(ctx))
		}
	}
	require.NoError(t, writer.Close(ctx))
	s := mustStore(t, u.String(), WithMaxMemory(1<<20), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	defer func() { require.NoError(t, s.Close(ctx)) }()
	items := mustOpen(ctx, t, s, "items", nil)
	first := mustRead(ctx, t, items, "1")
	require.Nil(t, first.base.Block)
	require.NotEmpty(t, s.cache.points)
	pin, err := items.Pin(ctx)
	require.NoError(t, err)
	view, err := items.Version(ctx, pin)
	require.NoError(t, err)
	writeValues(t, items, ctx, "1", map[string]any{blobField: []byte{9}})
	changed := mustRead(ctx, t, items, "1")
	value, ok := changed.Get[[]byte](blobField)
	require.True(t, ok)
	require.Equal(t, []byte{9}, value)
	for i := range 100 {
		r := mustRead(ctx, t, view, strconv.Itoa(i))
		b, ok := r.Get[[]byte](blobField)
		require.True(t, ok)
		require.Equal(t, byte(i), b[0])
		b[0] = 255
	}
	require.NoError(t, s.Close(ctx))
	b, ok := first.Get[[]byte](blobField)
	require.True(t, ok)
	require.Equal(t, byte(1), b[0])
}

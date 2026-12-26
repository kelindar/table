package table

import (
	"context"
	"fmt"
	"io/fs"
	"maps"
	"math"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pin(t *testing.T, items *Table) Version {
	t.Helper()
	v, err := items.Pin(t.Context())
	require.NoError(t, err)
	return v
}

func historical(t *testing.T, items *Table, v Version) *Table {
	t.Helper()
	view, err := items.Version(t.Context(), v)
	require.NoError(t, err)
	return view
}

func TestVersion(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	open := func() *Table {
		s := mustStore(t, "s3://table-test/versions", WithBucket(bucket), WithFlushInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
		return mustOpen(ctx, t, s, "items", Schema{scoreField: realType, "vec": vec32Pair})
	}
	items := open()
	row, r := writeValues(t, items, ctx, "", map[string]any{scoreField: 1, "vec": []float32{1, 0}})
	id := row.ID()
	require.EqualValues(t, 1, pin(t, items))
	require.NoError(t, r.Wait())
	writeValues(t, items, ctx, id, map[string]any{scoreField: 2})
	other, _ := writeValues(t, items, ctx, "", map[string]any{scoreField: 3})
	require.NoError(t, items.Delete(ctx, id).err)
	require.EqualValues(t, 2, pin(t, items))
	require.NoError(t, items.writeCheckpoint(ctx))
	require.NoError(t, items.prune(ctx))
	require.NoError(t, items.Restore(ctx, id).err)
	require.EqualValues(t, 3, pin(t, items))
	require.NoError(t, items.store.Close(ctx))
	items = open()
	first := historical(t, items, 1)
	checkScores(t, ctx, first, map[string]int64{id: 1})
	checkScores(t, ctx, historical(t, items, 2), map[string]int64{other.ID(): 3})
	checkScores(t, ctx, historical(t, items, 3), map[string]int64{id: 2, other.ID(): 3})
	for field, query := range map[string]any{scoreField: 1, "vec": []float32{1, 0}} {
		var ids []string
		for m, err := range first.Find(ctx, field, query) {
			require.NoError(t, err)
			ids = append(ids, m.ID())
		}
		assert.Equal(t, []string{id}, ids)
	}
	require.NoError(t, items.Unpin(ctx, 1))
	assert.ErrorIs(t, items.Unpin(ctx, 1), ErrNotFound)
	_, err := items.Version(ctx, 1)
	assert.ErrorIs(t, err, ErrNotFound)
	assert.Equal(t, id, mustRead(ctx, t, first, id).ID())
}

func TestVersionReadOnly(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	_, err := items.Version(ctx, 1)
	require.ErrorIs(t, err, ErrNotFound)
	v := pin(t, items)
	view := historical(t, items, v)
	edit := func(*Row) error { t.Fatal("called edit"); return nil }
	_, a := view.Insert(ctx, edit)
	_, b := view.Write(ctx, "row", edit)
	_, err = view.Pin(ctx)
	for _, e := range []error{a.Wait(), b.Wait(), view.Delete(ctx, "row").Wait(), view.Restore(ctx, "row").Wait(), view.Refresh(ctx), view.Unpin(ctx, v), err} {
		assert.ErrorIs(t, e, ErrReadOnly)
	}
	assert.ErrorIs(t, items.Unpin(ctx, 0), ErrNotFound)
	require.NoError(t, items.Unpin(ctx, v))
	require.NoError(t, items.store.Close(ctx))
	_, err = items.Version(ctx, v)
	assert.ErrorIs(t, err, ErrClosed)
	_, err = items.Pin(ctx)
	assert.ErrorIs(t, err, ErrClosed)
	count, err := view.Count(ctx)
	require.NoError(t, err)
	assert.Zero(t, count)
	assert.EqualValues(t, 2, pin(t, openShards(t, server.URL())))
}

func TestVersionShards(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	before := seedShards(t, items)
	after := maps.Clone(before)
	v, delta, old := pinShardEdit(t, items, after)
	oldKey := items.key("checkpoints/" + old + ".bin")
	last := pin(t, items)
	require.NoError(t, items.compact(ctx))
	peer := openShards(t, server.URL())
	checkScores(t, ctx, historical(t, peer, v), before)
	view := historical(t, peer, delta)
	checkScores(t, ctx, view, after)
	require.NoError(t, peer.Unpin(ctx, v))
	require.NoError(t, peer.compact(ctx))
	checkScores(t, ctx, historical(t, peer, delta), after)
	_, held := server.GetObject(oldKey)
	require.True(t, held)
	require.NoError(t, peer.Unpin(ctx, delta))
	require.NoError(t, peer.compact(ctx))
	_, ok := server.GetObject(oldKey)
	assert.False(t, ok)
	assert.Empty(t, server.ListObjects(items.key("segments/")))
	checkScores(t, ctx, view, after)
	checkScores(t, ctx, historical(t, peer, last), after)
	checkScores(t, ctx, peer, after)
}

func pinShardEdit(t *testing.T, items *Table, after map[string]int64) (Version, Version, string) {
	t.Helper()
	ctx := t.Context()
	head, _, err := items.readCheckpointPointer(ctx)
	require.NoError(t, err)
	m, err := items.readManifest(ctx, head, keepFrames)
	require.NoError(t, err)
	v := pin(t, items)

	var old string
	for id := range after {
		old = m.Shards[checkpoint.Index(m.Shards, id)].ID
		after[id] = 100
		writeValues(t, items, ctx, id, map[string]any{scoreField: 100})
		break
	}

	prior, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	objects, err := items.store.storage.List(ctx, items.key("checkpoints"))
	require.NoError(t, err)
	delta := pin(t, items)
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	assert.Equal(t, head, root.Head)
	created, err := items.store.storage.List(ctx, items.key("checkpoints"))
	require.NoError(t, err)
	assert.Len(t, created, len(objects)-int(prior.Index.Parts)+int(root.Index.Parts))
	require.NoError(t, items.compact(ctx))
	next, _, err := items.readCheckpointPointer(ctx)
	require.NoError(t, err)
	n, err := items.readManifest(ctx, next, keepFrames)
	require.NoError(t, err)
	for _, s := range m.Shards {
		if s.ID != old {
			assert.Contains(t, n.Shards, s)
		}
	}
	return v, delta, old
}

func TestVersionWriters(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	base := openShards(t, server.URL())
	shared, _ := writeValues(t, base, ctx, "", map[string]any{scoreField: 0})
	require.NoError(t, base.store.Flush(ctx))
	const writers = 4
	var ids [writers]string
	var numbers [writers]Version
	var views [writers]*Table
	t.Run("concurrent", func(t *testing.T) {
		for i := range writers {
			items := openShards(t, server.URL())
			t.Run(fmt.Sprint(i), func(t *testing.T) {
				t.Parallel()
				writeValues(t, items, ctx, shared.ID(), map[string]any{scoreField: i + 1})
				if i == 0 {
					writeValues(t, items, ctx, shared.ID(), map[string]any{nameField: "merged"})
				}
				row, r := writeValues(t, items, ctx, "", map[string]any{scoreField: i})
				ids[i] = row.ID()
				require.NoError(t, items.store.Flush(ctx))
				require.NoError(t, r.Wait())
				require.NoError(t, items.Refresh(ctx))
				numbers[i] = pin(t, items)
				views[i] = historical(t, items, numbers[i])
				require.NoError(t, items.compact(ctx))
			})
		}
	})
	require.ElementsMatch(t, []Version{1, 2, 3, 4}, numbers[:])
	require.NoError(t, base.Refresh(ctx))
	last := historical(t, base, writers)
	row := mustRead(ctx, t, last, shared.ID())
	name, _ := row.Get[string](nameField)
	assert.Equal(t, "merged", name)
	current := mustRead(ctx, t, base, shared.ID())
	want, _ := current.Get[int64](scoreField)
	got, _ := row.Get[int64](scoreField)
	assert.Equal(t, want, got)
	for i, id := range ids {
		mustRead(ctx, t, last, id)
		mustRead(ctx, t, views[i], id)
		reopened := historical(t, base, numbers[i])
		assert.Equal(t, views[i].records, reopened.records)
	}
}

func TestVersionRebase(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	a := openShards(t, server.URL())
	b := openShards(t, server.URL())
	first := pin(t, a)
	second := pin(t, a)
	for _, remove := range []bool{false, true} {
		writeValues(t, a, ctx, "", map[string]any{scoreField: 4})
		require.NoError(t, a.store.Flush(ctx))
		barrier := &checkpointReplaceBarrier{objectStore: a.store.storage, entered: make(chan struct{}, 1), release: make(chan struct{})}
		a.store.storage = barrier
		done := make(chan error, 1)
		go func() {
			if remove {
				done <- a.Unpin(ctx, first)
				return
			}
			_, err := a.Pin(ctx)
			done <- err
		}()
		select {
		case <-barrier.entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		// Collect even the paused writer's unpublished index. It must retry
		// from the new checkpoint, including any segments pruned meanwhile.
		require.NoError(t, b.writeCheckpoint(ctx))
		require.NoError(t, b.prune(ctx))
		close(barrier.release)
		require.NoError(t, <-done)
		a.store.storage = barrier.objectStore
	}
	_, err := b.Version(ctx, first)
	require.ErrorIs(t, err, ErrNotFound)
	checkScores(t, ctx, historical(t, b, second), nil)
	n, err := historical(t, b, 3).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

const (
	crashUpload     = "upload"
	crashIndex      = "index"
	crashCoverage   = "coverage"
	crashPage       = "page"
	crashUnpin      = "unpin"
	crashCheckpoint = "checkpoint"
)

type versionCrash struct {
	objectStore
	stage string
	after bool
}

func (s versionCrash) stop(stage string, after bool) {
	if s.stage == stage && s.after == after {
		os.Exit(crashExit)
	}
}

func (s versionCrash) Write(ctx context.Context, key string, data []byte) error {
	s.stop(crashUpload, false)
	err := s.objectStore.Write(ctx, key, data)
	if err == nil {
		s.stop(crashUpload, true)
	}
	return err
}

func (s versionCrash) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	// Interrupt multipart uploads at the second part. Coverage precedes
	// the sharded manifest and a sealed page precedes the directory.
	stage := "manifest"
	suffix := ".0.bin"
	switch s.stage {
	case crashCoverage, crashPage:
		stage, suffix = s.stage, ".1.bin"
	case crashIndex:
		stage = crashIndex
	}
	if !strings.HasSuffix(key, suffix) {
		return s.objectStore.Create(ctx, key, data)
	}
	s.stop(stage, false)
	etag, ok, err := s.objectStore.Create(ctx, key, data)
	if err == nil && ok {
		s.stop(stage, true)
	}
	return etag, ok, err
}
func (s versionCrash) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	stage := crashCheckpoint
	if s.stage == "pin" || s.stage == crashUnpin {
		stage = s.stage
	}
	s.stop(stage, false)
	tag, ok, err := s.objectStore.Replace(ctx, key, etag, data)
	if err == nil && ok {
		s.stop(stage, true)
	}
	return tag, ok, err
}

func (s versionCrash) Delete(ctx context.Context, key string) error {
	stage := "collect"
	if strings.Contains(key, "/segments/") {
		stage = "prune"
	}
	s.stop(stage, false)
	err := s.objectStore.Delete(ctx, key)
	if err == nil {
		s.stop(stage, true)
	}
	return err
}

func crashVersionWriter(t *testing.T, url string) {
	t.Helper()
	items := openShards(t, url)
	stage := os.Getenv("TABLE_VERSION_STAGE")
	items.store.storage = versionCrash{items.store.storage, stage, os.Getenv("TABLE_VERSION_AFTER") == "true"}
	ctx := t.Context()
	switch stage {
	case crashUpload:
		writeValues(t, items, ctx, "", map[string]any{scoreField: 99})
		require.NoError(t, items.store.Flush(ctx))
	case crashIndex, crashPage, "pin":
		pin(t, items)
	case crashUnpin:
		require.NoError(t, items.Unpin(ctx, 2))
	default:
		require.NoError(t, items.compact(ctx))
	}
	t.Fatal("missed crash point")
}

func runVersionCrash(t *testing.T, url, stage string, after bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestVersionRecovery$")
	cmd.Env = append(os.Environ(), "TABLE_VERSION_URL="+url, "TABLE_VERSION_STAGE="+stage, fmt.Sprintf("TABLE_VERSION_AFTER=%t", after))
	out, err := cmd.CombinedOutput()
	require.Error(t, err)
	require.NotNil(t, cmd.ProcessState)
	require.Equal(t, crashExit, cmd.ProcessState.ExitCode(), "%s", out)
	require.NotContains(t, string(out), "DATA RACE")
}

func TestVersionRecovery(t *testing.T) {
	if url := os.Getenv("TABLE_VERSION_URL"); url != "" {
		crashVersionWriter(t, url)
		return
	}
	for _, stage := range []string{crashUpload, crashIndex, "pin", crashUnpin, crashCoverage, "manifest", crashCheckpoint, "collect", "prune"} {
		for _, after := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/after=%t", stage, after), func(t *testing.T) {
				checkVersionCrash(t, stage, after)
			})
		}
	}
}

func TestVersionFailures(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	row, _ := writeValues(t, items, ctx, "", map[string]any{scoreField: 4})
	v := pin(t, items)
	require.NoError(t, items.writeCheckpoint(ctx))
	require.NoError(t, items.prune(ctx))
	require.NotEmpty(t, server.ListObjects(items.key("segments/")))
	original := items.store.storage
	defer func() { items.store.storage = original }()
	items.store.storage = &failCheckpointReplace{original, true}
	_, err := items.Pin(ctx)
	assert.ErrorIs(t, err, errInjectedCheckpointCrash)
	items.store.storage = checkpointListing{objectStore: original, err: fs.ErrPermission}
	_, err = items.Pin(ctx)
	assert.ErrorIs(t, err, fs.ErrPermission)
	items.store.storage = original
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = items.Pin(canceled)
	assert.ErrorIs(t, err, context.Canceled)
	_, err = items.Version(canceled, v)
	assert.ErrorIs(t, err, context.Canceled)
	assert.EqualValues(t, 2, pin(t, items))
	require.NoError(t, items.Unpin(ctx, v))
	require.NoError(t, items.compact(ctx))
	assert.Empty(t, server.ListObjects(items.key("segments/")))
	mustRead(ctx, t, historical(t, items, 2), row.ID())
	require.NoError(t, items.store.Close(ctx))
	assert.ErrorIs(t, items.Unpin(ctx, 2), ErrClosed)
}

func TestVersionDamage(t *testing.T) {
	const deltaStage = "delta"
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	writeValues(t, items, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.writeCheckpoint(ctx))
	writeValues(t, items, ctx, "", map[string]any{scoreField: 2})
	v := pin(t, items)
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	c, err := items.readCatalog(ctx, root)
	require.NoError(t, err)
	require.Len(t, c.Tail[0].Segments, 1)
	for stage, key := range map[string]string{
		"root":     items.key("checkpoint.bin"),
		"versions": items.key("checkpoints/" + root.Index.Part(0)),
		"base":     items.key("checkpoints/" + root.Head.ID + ".bin"),
		deltaStage: items.key("segments/" + c.Tail[0].Segments[0]),
	} {
		t.Run(stage, func(t *testing.T) {
			data, err := items.store.storage.Read(ctx, key)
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
	assert.Equal(t, 2, historical(t, items, v).Stats().Rows)
}

func TestVersionIndex(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	root := tableRoot{Last: math.MaxUint64}
	err := items.updateIndex(ctx, &root, 0, &pageChange{})
	require.ErrorIs(t, err, ErrTooLarge)
	for _, pins := range []map[Version]snapshot{
		{0: {}}, {2: {}}, {1: {Head: checkpoint.Pointer{ID: ".."}}}, {1: {Segments: []string{"../escape.bin"}}},
	} {
		data, err := codec.Pack(objectVersions, pins)
		require.NoError(t, err)
		head := checkpoint.Pointer{ID: "bad", Parts: 1}
		server.PutObject(items.key("checkpoints/"+head.Part(0)), data)
		_, err = items.readCatalog(ctx, tableRoot{Index: head, Last: 1})
		assert.ErrorIs(t, err, ErrInvalidSegment)
	}
}

func TestVersionMultipart(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	for i := range 20 {
		writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		require.EqualValues(t, i+1, pin(t, items))
	}
	root, _, err := items.readRoot(ctx)
	require.NoError(t, err)
	require.Greater(t, root.Index.Parts, uint32(1))
	require.NoError(t, items.compact(ctx))
	peer := openShards(t, server.URL())
	for i := range 20 {
		n, err := historical(t, peer, Version(i+1)).Count(ctx)
		require.NoError(t, err)
		require.Equal(t, i+1, n)
	}
}

func TestVersionOptIn(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/opt-in", WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	for _, id := range []string{"one", "two"} {
		items := mustOpen(ctx, t, store, id, testSchema())
		_, receipt := writeValues(t, items, ctx, "", map[string]any{scoreField: 1})
		require.NoError(t, receipt.Wait())
		require.NoError(t, store.Flush(ctx))
		require.NoError(t, items.runActive(ctx, items.compact))
		root, _, err := items.readRoot(ctx)
		require.NoError(t, err)
		assert.NotEmpty(t, root.Head.ID)
		assert.Zero(t, root.Last)
		assert.Zero(t, root.Index)
		assert.EqualValues(t, 1, pin(t, items))
	}
}

func TestVersionOpenRace(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	a := openShards(t, server.URL())
	row, _ := writeValues(t, a, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, a.compact(ctx))
	v := pin(t, a)
	b := openShards(t, server.URL())
	pause := &pausedShard{objectStore: b.store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	b.store.storage = pause
	done := make(chan error, 1)
	go func() { _, err := b.Version(ctx, v); done <- err }()
	select {
	case <-pause.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	writeValues(t, a, ctx, row.ID(), map[string]any{scoreField: 2})
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, a.Unpin(ctx, v))
	require.NoError(t, a.compact(ctx))
	close(pause.release)
	require.ErrorIs(t, <-done, ErrNotFound)
}

func checkVersionCrash(t *testing.T, stage string, after bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	before := seedShards(t, items)
	require.EqualValues(t, 1, pin(t, items))
	require.EqualValues(t, 2, pin(t, items))
	row, r := writeValues(t, items, ctx, "", map[string]any{scoreField: 55})
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, r.Wait())
	if stage == crashCoverage {
		for i := range checkpointSegmentLimit {
			writeValues(t, items, ctx, row.ID(), map[string]any{scoreField: i})
			require.NoError(t, items.store.Flush(ctx))
		}
	}
	if stage == "collect" {
		// Simulate an abandoned index part from a failed publication.
		_, err := items.writeParts(ctx, objectHistory, versions{})
		require.NoError(t, err)
	}
	runVersionCrash(t, server.URL(), stage, after)
	peer := openShards(t, server.URL())
	live := mustRead(ctx, t, peer, row.ID())
	if stage == crashCoverage {
		score, ok := live.Get[int64](scoreField)
		require.True(t, ok)
		assert.EqualValues(t, checkpointSegmentLimit-1, score)
	}
	want := len(before) + 1
	if stage == crashUpload && after {
		want++
	}
	assert.Equal(t, want, peer.Stats().Rows)
	checkScores(t, ctx, historical(t, peer, 1), before)
	if stage == crashUnpin && after {
		_, err := peer.Version(ctx, 2)
		assert.ErrorIs(t, err, ErrNotFound)
	} else {
		checkScores(t, ctx, historical(t, peer, 2), before)
	}
	next := Version(3)
	if stage == "pin" && after {
		mustRead(ctx, t, historical(t, peer, 3), row.ID())
		next++
	}
	require.Equal(t, next, pin(t, peer))
	require.NoError(t, peer.compact(ctx))
	again := openShards(t, server.URL())
	checkScores(t, ctx, historical(t, again, 1), before)
	mustRead(ctx, t, historical(t, again, next), row.ID())
}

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

func TestVersionGroups(t *testing.T) {
	const a, b, c = "a.bin", "b.bin", "c.bin"
	var pins versions
	for i, names := range [][]string{{a}, {a, b}, {a, c}, {c}, {}} {
		pins = pins.add(Version(i+1), checkpoint.Pointer{}, names)
	}
	require.Len(t, pins, 4)
	require.Equal(t, []string{a, b}, pins[0].Segments)
	require.Equal(t, []string{a, c}, pins[1].Segments)
	require.True(t, pins.valid(0, 5))
	for name, invalid := range map[string]versions{
		"no groups":   nil,
		"no pins":     {{}},
		"negative":    {{Pins: []boundary{{1, -1}}}},
		"overflow":    {{Pins: []boundary{{1, 1}}}},
		"duplicate":   {{Pins: []boundary{{1, 0}, {1, 0}}}},
		"inverted":    {{Pins: []boundary{{2, 0}}}, {Pins: []boundary{{1, 0}}}},
		"unreachable": {{Pins: []boundary{{1, 0}}, Segments: []string{a}}},
		"future":      {{Pins: []boundary{{6, 0}}}},
	} {
		assert.False(t, invalid.valid(0, 5), name)
	}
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
		require.False(t, found, operation)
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
	for i := range pageSize {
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
	view := historical(t, a, pageSize)
	a.store.storage = storage
	checkScores(t, ctx, view, map[string]int64{row.ID(): 1})
	_, err := a.Version(ctx, 1)
	require.ErrorIs(t, err, ErrNotFound)
	_, ok := server.GetObject(key)
	require.False(t, ok)
	for i := Version(2); i <= pageSize; i++ {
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
	invalid, err := codec.Pack(objectPage, versions{{Pins: []boundary{{p.Last + 1, 0}}}})
	require.NoError(t, err)
	server.PutObject(key, invalid)
	assert.ErrorIs(t, a.compact(ctx), ErrInvalidSegment)
	// A damaged page must not prevent reading a later, independent snapshot.
	assert.Equal(t, 1, historical(t, a, p.Last+1).Stats().Rows)
	return key
}

func TestVersionDirectory(t *testing.T) {
	data := checkpoint.Pointer{ID: "page", Parts: 1}
	for _, test := range []struct {
		name  string
		pages []page
		valid bool
	}{
		{"no index entries", nil, false},
		{"future", []page{{3, data}}, false},
		{"overlapping ranges", []page{{1, data}, {1, data}}, false},
		{"no parts", []page{{1, checkpoint.Pointer{ID: "no-parts"}}}, false},
		{"unsafe", []page{{1, checkpoint.Pointer{ID: "../unsafe", Parts: 1}}}, false},
		{"ok", []page{{1, data}}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.valid, catalog{Pages: test.pages}.valid(2))
		})
	}
}

func TestVersionPageSize(t *testing.T) {
	head := checkpoint.Pointer{ID: "same-generation"}
	pins := versions{{Head: head, Pins: make([]boundary, pageSize), Segments: make([]string, pageSize/8+1)}}
	c := catalog{Tail: pins}
	assert.False(t, c.full(head))
	assert.True(t, c.full(checkpoint.Pointer{ID: "next"}))
	pins[0].Pins = append(pins[0].Pins, make([]boundary, 8)...)
	assert.True(t, c.full(head))
	pins[0].Segments = nil
	assert.True(t, c.full(head))
	c.Pages = make([]page, pageSize/4)
	assert.False(t, c.full(head))
	pins[0].Pins = make([]boundary, 2*pageSize)
	assert.True(t, c.full(head))
}

// Leave a partial second page, then retry the same pin from another store.
func TestVersionPageRecovery(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	for i := range 2 * pageSize {
		require.EqualValues(t, i+1, pin(t, items))
	}
	for _, after := range []bool{false, true} {
		runVersionCrash(t, server.URL(), crashPage, after)
		peer := openShards(t, server.URL())
		for _, v := range []Version{1, pageSize, pageSize + 1, 2 * pageSize} {
			checkScores(t, ctx, historical(t, peer, v), nil)
		}
		_, err := peer.Version(ctx, 2*pageSize+1)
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
	require.EqualValues(t, 2*pageSize+1, pin(t, items))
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
	require.NoError(t, peer.Unpin(ctx, pageSize+1))
	assert.ErrorIs(t, items.Unpin(ctx, pageSize+1), ErrNotFound)
	for _, v := range []Version{pageSize, pageSize + 2, 2*pageSize + 1} {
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
	for range pageSize {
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

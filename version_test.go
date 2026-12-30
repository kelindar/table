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

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/version"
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
		return mustOpen(ctx, t, s, "items", Schema{scoreField: realType, "vec": vec16Pair})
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
	checkScores(ctx, t, first, map[string]int64{id: 1})
	checkScores(ctx, t, historical(t, items, 2), map[string]int64{other.ID(): 3})
	checkScores(ctx, t, historical(t, items, 3), map[string]int64{id: 2, other.ID(): 3})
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
	checkScores(ctx, t, historical(t, peer, v), before)
	view := historical(t, peer, delta)
	checkScores(ctx, t, view, after)
	require.NoError(t, peer.Unpin(ctx, v))
	require.NoError(t, peer.compact(ctx))
	checkScores(ctx, t, historical(t, peer, delta), after)
	_, held := server.GetObject(oldKey)
	require.True(t, held)
	require.NoError(t, peer.Unpin(ctx, delta))
	require.NoError(t, peer.compact(ctx))
	_, ok := server.GetObject(oldKey)
	assert.False(t, ok)
	assert.Empty(t, server.ListObjects(items.key("segments/")))
	checkScores(ctx, t, view, after)
	checkScores(ctx, t, historical(t, peer, last), after)
	checkScores(ctx, t, peer, after)
}

func pinShardEdit(t *testing.T, items *Table, after map[string]int64) (Version, Version, string) {
	t.Helper()
	ctx := t.Context()
	head, _, err := items.readCheckpointPointer(ctx)
	require.NoError(t, err)
	m, err := items.checkpoints().ReadManifest(ctx, head, keepFrames)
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
	n, err := items.checkpoints().ReadManifest(ctx, next, keepFrames)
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
	checkScores(ctx, t, historical(t, b, second), nil)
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
	c, err := root.ReadCatalog(ctx, items.parts())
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
	err := root.Update(ctx, &version.Change{Parts: items.parts(), Prefix: &items.prefix}, 0, items.uncovered, items.isActive)
	require.ErrorIs(t, err, ErrTooLarge)
	for _, pins := range []map[Version]snapshot{
		{0: {}}, {2: {}}, {1: {Head: checkpoint.Pointer{ID: ".."}}}, {1: {Segments: []string{"../escape.bin"}}},
	} {
		var c version.Catalog
		for v, p := range pins {
			c.Tail = c.Tail.Add(uint64(v), p.Head, checkpoint.Pointer{}, p.Segments)
		}
		data, err := codec.Pack(version.HistoryTag, c)
		require.NoError(t, err)
		head := checkpoint.Pointer{ID: "bad", Parts: 1}
		server.PutObject(items.key("checkpoints/"+head.Part(0)), data)
		_, err = (tableRoot{Index: head, Last: 1}).ReadCatalog(ctx, items.parts())
		assert.ErrorIs(t, err, ErrInvalidSegment)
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
		_, err := items.parts().Write(ctx, version.HistoryTag, version.Groups{})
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
	checkScores(ctx, t, historical(t, peer, 1), before)
	if stage == crashUnpin && after {
		_, err := peer.Version(ctx, 2)
		assert.ErrorIs(t, err, ErrNotFound)
	} else {
		checkScores(ctx, t, historical(t, peer, 2), before)
	}
	next := Version(3)
	if stage == "pin" && after {
		mustRead(ctx, t, historical(t, peer, 3), row.ID())
		next++
	}
	require.Equal(t, next, pin(t, peer))
	require.NoError(t, peer.compact(ctx))
	again := openShards(t, server.URL())
	checkScores(ctx, t, historical(t, again, 1), before)
	mustRead(ctx, t, historical(t, again, next), row.ID())
}

func TestPinColumns(t *testing.T) {
	ctx := t.Context()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/pin-columns", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	t.Cleanup(func() { require.NoError(t, s.Close(context.Background())) })
	items := mustOpen(ctx, t, s, "items", testSchema())
	var id string
	for i := range 32 {
		r, _ := writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		id = r.ID()
	}
	require.NoError(t, s.Flush(ctx))
	require.NoError(t, items.compact(ctx))
	writeValues(t, items, ctx, id, map[string]any{scoreField: 100})
	v := pin(t, items)
	writeValues(t, items, ctx, id, map[string]any{scoreField: 200})
	view := historical(t, items, v)
	r := mustRead(ctx, t, view, id)
	score, ok := r.Get[int](scoreField)
	require.True(t, ok)
	assert.Equal(t, 100, score)
}

// BenchmarkPinHistory isolates index growth by pinning an unchanged row.
// Use a fixed iteration count to compare histories of the same length.
func BenchmarkPinHistory(b *testing.B) {
	server, bucket := testBucket(b)
	server.SetRequestLogging(false)
	ctx := b.Context()
	store := mustStore(b, "s3://table-test/history", WithBucket(bucket), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(b, store.Close(ctx)) }()
	calls := new(storetest.Calls)
	store.storage = calls.Count(store.storage)
	items := mustOpen(ctx, b, store, "items", Schema{scoreField: realType})
	row, r := items.Insert(ctx, func(row *Row) error { return row.Set(scoreField, 1) })
	require.NoError(b, r.Wait())
	base := storedBytes(server)
	read, written := calls.Read.Load(), calls.Written.Load()
	before := store.Stats()
	var last Version
	for b.Loop() {
		v, err := items.Pin(ctx)
		if err != nil || v != last+1 {
			b.Fatalf("pin after %d: %d, %v", last, v, err)
		}
		last = v
	}
	after := store.Stats()
	n := float64(b.N)
	b.ReportMetric(float64(calls.Read.Load()-read)/n, "read-B/pin")
	b.ReportMetric(float64(calls.Written.Load()-written)/n, "upload-B/pin")
	b.ReportMetric(float64(storedBytes(server)-base)/n, "retained-B/pin")
	b.ReportMetric(float64(after.Puts-before.Puts)/n, "puts/pin")
	b.ReportMetric(float64(after.Lists-before.Lists)/n, "lists/pin")
	b.ReportMetric(float64(after.Gets-before.Gets)/n, "gets/pin")
	b.ReportMetric(float64(after.Deletes-before.Deletes)/n, "deletes/pin")
	for _, v := range []Version{1, last} {
		view, err := items.Version(ctx, v)
		require.NoError(b, err)
		_, err = view.Read(ctx, row.ID())
		require.NoError(b, err)
	}
	retained := storedBytes(server)
	start := time.Now()
	for v := Version(1); v <= last; v++ {
		require.NoError(b, items.Unpin(ctx, v))
	}
	require.NoError(b, items.runActive(ctx, items.compact))
	b.ReportMetric(float64(time.Since(start).Microseconds())/n, "cleanup-us/pin")
	b.ReportMetric(float64(storedBytes(server)-retained)/n, "cleanup-delta-B/pin")
	_, err := items.Version(ctx, last)
	require.ErrorIs(b, err, ErrNotFound)
	_, err = items.Read(ctx, row.ID())
	require.NoError(b, err)
}

func TestVersionCache(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	a, b := openShards(t, server.URL()), openShards(t, server.URL())
	row, _ := writeValues(t, a, ctx, "", map[string]any{scoreField: 1})
	first := pin(t, a)
	view := historical(t, b, first)
	server.SetRequestLogging(true)
	gets, heads := len(server.GetRequestsWithMethod("GET")), len(server.GetRequestsWithMethod("HEAD"))
	// Every independent reopen validates once. Reading the held view is local.
	const opens = 5
	for range opens {
		require.Same(t, view, historical(t, b, first))
		mustRead(ctx, t, view, row.ID())
	}
	require.Len(t, server.GetRequestsWithMethod("GET"), gets)
	require.Len(t, server.GetRequestsWithMethod("HEAD"), heads+opens)
	other := pin(t, a)
	before := b.store.Stats()
	require.Same(t, view, historical(t, b, first))
	assert.EqualValues(t, 1, b.store.Stats().Gets-before.Gets)
	require.NoError(t, a.Unpin(ctx, other))
	require.Same(t, view, historical(t, b, first))
	require.NoError(t, a.Unpin(ctx, first))
	_, err := b.Version(ctx, first)
	require.ErrorIs(t, err, ErrNotFound)
	before = b.store.Stats()
	_, err = view.Version(ctx, first)
	require.ErrorIs(t, err, ErrNotFound)
	require.Equal(t, before.Gets, b.store.Stats().Gets)
	n, err := view.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
}

func TestReleaseValidation(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	a, b := openShards(t, server.URL()), openShards(t, server.URL())
	first := pin(t, a)
	view := historical(t, a, first)
	_, err := a.Version(ctx, first+1)
	require.ErrorIs(t, err, ErrNotFound)
	second := pin(t, a)
	historical(t, a, second)
	require.NoError(t, a.Unpin(ctx, second))
	before := a.store.Stats().Gets
	_, err = a.Version(ctx, second)
	require.ErrorIs(t, err, ErrNotFound)
	require.Equal(t, before, a.store.Stats().Gets)
	server.SetRequestLogging(true)
	heads := len(server.GetRequestsWithMethod("HEAD"))
	require.Same(t, view, historical(t, a, first))
	require.Equal(t, before, a.store.Stats().Gets)
	require.Len(t, server.GetRequestsWithMethod("HEAD"), heads+1)
	third := pin(t, a)
	require.NoError(t, b.Unpin(ctx, first))
	require.NoError(t, a.Unpin(ctx, third))
	_, err = a.Version(ctx, first)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestVersionEviction(t *testing.T) {
	items := orderedTable(t)
	v := pin(t, items)
	first := historical(t, items, v)
	for range items.store.versions {
		historical(t, items, pin(t, items))
	}
	require.NotSame(t, first, historical(t, items, v))
}

type versionWait struct {
	context.Context
	ready chan struct{}
}

func (c versionWait) Done() <-chan struct{} {
	select {
	case c.ready <- struct{}{}:
	default:
	}
	return c.Context.Done()
}

func TestVersionBatch(t *testing.T) {
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	server.SetRequestLogging(true)
	v := pin(t, items)
	view := historical(t, items, v)
	before := items.store.Stats().Gets
	heads := len(server.GetRequestsWithMethod("HEAD"))
	// Hold a preceding check open while all readers queue behind it.
	barrier := make(chan struct{})
	items.validation = &versionCheck{started: true, done: barrier}
	results := make(chan *Table, 8)
	for i := range cap(results) {
		source := items
		if i%2 == 1 {
			source = view
		}
		ctx := versionWait{t.Context(), make(chan struct{}, 1)}
		go func() {
			got, err := source.Version(ctx, v)
			assert.NoError(t, err)
			results <- got
		}()
		<-ctx.ready
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := items.Version(canceled, v)
	assert.ErrorIs(t, err, context.Canceled)
	close(barrier)
	for range cap(results) {
		require.Same(t, view, <-results)
	}
	require.Equal(t, before, items.store.Stats().Gets)
	require.Len(t, server.GetRequestsWithMethod("HEAD"), heads+1)
	require.NoError(t, items.Unpin(t.Context(), v))
	_, err = items.Version(t.Context(), v)
	require.ErrorIs(t, err, ErrNotFound)
}

func TestVersionLeaderCancel(t *testing.T) {
	items := orderedTable(t)
	v := pin(t, items)
	view := historical(t, items, v)
	barrier := make(chan struct{})
	defer close(barrier)
	items.validation = &versionCheck{started: true, done: barrier}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	first := versionWait{ctx, make(chan struct{}, 1)}
	second := versionWait{t.Context(), make(chan struct{}, 1)}
	leader := make(chan error, 1)
	go func() {
		_, err := items.Version(first, v)
		leader <- err
	}()
	<-first.ready
	follower := make(chan *Table, 1)
	go func() {
		got, err := items.Version(second, v)
		assert.NoError(t, err)
		follower <- got
	}()
	<-second.ready
	cancel()
	require.ErrorIs(t, <-leader, context.Canceled)
	require.Same(t, view, <-follower)
}

func TestVersionLoaderWait(t *testing.T) {
	items := orderedTable(t)
	v := pin(t, items)
	root, _, err := items.readRoot(t.Context())
	require.NoError(t, err)
	_, done, load := items.store.versionSlot(items.id, v, root.Released)
	require.True(t, load)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = items.loadVersion(ctx, root, v)
	require.ErrorIs(t, err, context.Canceled)

	waiting := versionWait{t.Context(), make(chan struct{}, 1)}
	result := make(chan error, 1)
	go func() {
		_, err := items.loadVersion(waiting, root, v)
		result <- err
	}()
	<-waiting.ready
	require.NoError(t, items.store.Close(t.Context()))
	items.store.finishVersion(done, nil)
	require.ErrorIs(t, <-result, ErrClosed)
}

func TestSharedMembership(t *testing.T) {
	server, _ := testBucket(t)
	a, b := openShards(t, server.URL()), openShards(t, server.URL())
	first, second, third := pin(t, a), pin(t, a), pin(t, a)
	one, two := historical(t, b, first), historical(t, b, second)
	require.NoError(t, a.Unpin(t.Context(), third))
	require.Same(t, one, historical(t, b, first))
	before := b.store.Stats()
	require.Same(t, two, historical(t, b, second))
	require.Equal(t, before.Gets, b.store.Stats().Gets)
	require.NoError(t, a.Unpin(t.Context(), second))
	require.Same(t, one, historical(t, b, first))
	_, err := b.Version(t.Context(), second)
	require.ErrorIs(t, err, ErrNotFound)
}

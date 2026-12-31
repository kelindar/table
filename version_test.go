package table

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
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
		barrier := storetest.NewReplaceBarrier(a.store.storage, 1)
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
		case <-barrier.Entered:
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
		// Collect even the paused writer's unpublished index. It must retry
		// from the new checkpoint, including any segments pruned meanwhile.
		require.NoError(t, b.writeCheckpoint(ctx))
		require.NoError(t, b.prune(ctx))
		close(barrier.Release)
		require.NoError(t, <-done)
		a.store.storage = barrier.Objects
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
	items.store.storage = &storetest.FailReplace{Objects: original, Fail: true}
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
	pause := storetest.NewPausedShard(b.store.storage)
	b.store.storage = pause
	done := make(chan error, 1)
	go func() { _, err := b.Version(ctx, v); done <- err }()
	select {
	case <-pause.Entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	writeValues(t, a, ctx, row.ID(), map[string]any{scoreField: 2})
	require.NoError(t, a.store.Flush(ctx))
	require.NoError(t, a.Unpin(ctx, v))
	require.NoError(t, a.compact(ctx))
	close(pause.Release)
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
		_, err := items.disk().Parts().Write(ctx, version.HistoryTag, version.Groups{})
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

func TestVersionLoaderWait(t *testing.T) {
	items := orderedTable(t)
	v := pin(t, items)
	root, _, err := items.disk().ReadRoot(t.Context())
	require.NoError(t, err)
	_, done, load := items.store.versions.Slot(items.id, v, root.Released)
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
	items.store.versions.Finish(done, nil)
	require.ErrorIs(t, <-result, ErrClosed)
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
	calls := new(storetest.Calls)
	store.storage = calls.Count(store.storage)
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
			t.Logf("%d pins, %d metadata objects, %d bytes retained, %d bytes uploaded", i, len(objects), total, calls.Written.Load())
		}
	}
	require.NoError(t, items.compact(ctx))
	for _, v := range []Version{1, count / 2, count} {
		checkScores(ctx, t, historical(t, items, v), map[string]int64{id: int64(v)})
	}
}

func TestVersionCleanup(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	first := pin(t, items)
	original := items.store.storage
	items.store.storage = &storetest.FailDelete{Objects: original, Fail: true}
	second := pin(t, items)
	items.store.storage = original
	require.Len(t, server.ListObjects(items.key("checkpoints/")), 2)
	require.NoError(t, items.compact(ctx))
	root, _, err := items.disk().ReadRoot(ctx)
	require.NoError(t, err)
	assert.Len(t, server.ListObjects(items.key("checkpoints/")), int(root.Index.Parts)+1)
	peer := openShards(t, server.URL())
	checkScores(ctx, t, historical(t, peer, first), nil)
	checkScores(ctx, t, historical(t, peer, second), nil)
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
			root, _, err := a.disk().ReadRoot(ctx)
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
		checkScores(ctx, t, historical(t, b, v), nil)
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
	checkScores(ctx, t, historical(t, peer, first), nil)
	checkScores(ctx, t, historical(t, peer, 2), nil)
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
	checkScores(ctx, t, view, map[string]int64{row.ID(): 1})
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
	checkScores(ctx, t, again, map[string]int64{row.ID(): 2})
	require.Equal(t, v+1, pin(t, again))
	checkScores(ctx, t, view, map[string]int64{row.ID(): 1})
}

func checkPageDamage(t *testing.T, a *Table, server *mock.Server) string {
	t.Helper()
	ctx := t.Context()
	root, _, err := a.disk().ReadRoot(ctx)
	require.NoError(t, err)
	c, err := root.ReadCatalog(ctx, a.disk().Parts())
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
	invalid, err := codec.Pack(version.PageTag, version.Groups{{Pins: []version.Boundary{{Number: p.Last + 1}}}})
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
			checkScores(ctx, t, historical(t, peer, v), nil)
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
	root, _, err := peer.disk().ReadRoot(ctx)
	require.NoError(t, err)
	c, err := root.ReadCatalog(ctx, peer.disk().Parts())
	require.NoError(t, err)
	require.Len(t, c.Pages, 2)
	// Only the published checkpoint, directory and two pages may remain.
	want := 1 + int(root.Index.Parts+c.Pages[0].Data.Parts+c.Pages[1].Data.Parts)
	assert.Len(t, server.ListObjects(items.key("checkpoints/")), want)
	require.NoError(t, peer.Unpin(ctx, version.PageSize+1))
	assert.ErrorIs(t, items.Unpin(ctx, version.PageSize+1), ErrNotFound)
	for _, v := range []Version{version.PageSize, version.PageSize + 2, 2*version.PageSize + 1} {
		checkScores(ctx, t, historical(t, items, v), nil)
	}
}

type failPart struct {
	objectStore
	directory bool
}

func (s failPart) Create(ctx context.Context, key string, data []byte) (string, bool, error) {
	if s.directory && codec.Validate(version.HistoryTag, data) == nil || !s.directory && strings.HasSuffix(key, ".1.bin") {
		return "", false, errInjectedCheckpointCrash
	}
	return s.objectStore.Create(ctx, key, data)
}

func checkSleepingPins(t *testing.T, b *Table, count Version) {
	t.Helper()
	ctx := t.Context()
	// A sleeping writer loads the prefix once and reuses it without loading rows.
	remote := &chunkReads{objectStore: b.store.storage}
	b.store.storage = remote
	for i := range 3 {
		require.EqualValues(t, count+Version(i)+1, pin(t, b))
	}
	require.False(t, b.isActive())
	require.Equal(t, 2, remote.reads)
	for v := count + 3; v > count; v-- {
		require.NoError(t, b.Unpin(ctx, v))
	}
	b.store.storage = remote.objectStore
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
	calls := new(storetest.Calls)
	monitor := &chunkReads{objectStore: calls.Count(a.store.storage)}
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
	checkSleepingPins(t, b, count)
	require.NoError(t, a.compact(ctx))
	for v := Version(version.PageSize / 2); v > 0; v-- {
		require.NoError(t, a.Unpin(ctx, v))
	}
	require.NoError(t, a.compact(ctx))
	peer := open()
	for _, v := range []Version{129, 256, 257, count} {
		checkScores(ctx, t, historical(t, peer, v), map[string]int64{id: int64(v)})
	}
	for v := Version(count); v > version.PageSize/2; v-- {
		require.NoError(t, peer.Unpin(ctx, v))
	}
	peer.maintain(ctx)
	peer.maintain(ctx)
	require.Empty(t, server.ListObjects(a.key("segments/")))
	require.Len(t, server.ListObjects(a.key("checkpoints/")), 1)
	checkScores(ctx, t, open(), map[string]int64{id: count})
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

func checkChunkLayout(t *testing.T, a *Table, server *mock.Server, calls *storetest.Calls) {
	t.Helper()
	ctx := t.Context()
	root, _, err := a.disk().ReadRoot(ctx)
	require.NoError(t, err)
	require.Empty(t, root.Head.ID)
	c, err := root.ReadCatalog(ctx, a.disk().Parts())
	require.NoError(t, err)
	require.Len(t, c.Pages, 2)
	require.Less(t, calls.Written.Load(), int64(3*version.PageSize/2*3000))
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

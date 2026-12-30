package table

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"math/rand/v2"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/version"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openShards(t *testing.T, url string) *Table {
	t.Helper()
	store := mustStore(t, "s3://table-test/sharded", WithBucket(testBucketAt(url)), WithMaxObjectBytes(512), WithRefreshInterval(time.Hour), WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	items := mustOpen(t.Context(), t, store, "items", testSchema())
	return items
}

func seedShards(t *testing.T, items *Table) map[string]int64 {
	t.Helper()
	ctx := t.Context()
	scores := make(map[string]int64)
	for i := range 48 {
		row, r := writeValues(t, items, ctx, "", map[string]any{scoreField: i})
		require.NoError(t, r.err)
		scores[row.ID()] = int64(i)
	}
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.writeCheckpoint(ctx))
	require.NoError(t, items.prune(ctx))
	return scores
}

func checkStableShards(t *testing.T, writer *Table, url string, scores map[string]int64) (checkpoint.Manifest, *Table, *storetest.Calls) {
	t.Helper()
	ctx := t.Context()
	before, _, err := writer.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.Greater(t, len(before.Shards), 1)
	head, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	require.Greater(t, head.Parts, uint32(1))
	require.NoError(t, writer.writeCheckpoint(ctx))
	same, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	assert.Equal(t, head, same, "no new segments or orphan objects")
	reader := openShards(t, url)
	checkScores(ctx, t, reader, scores)
	calls := new(storetest.Calls)
	reader.store.storage = calls.Count(reader.store.storage)
	require.NoError(t, reader.Refresh(ctx))
	assert.EqualValues(t, 2, calls.Requests.Load())

	return before, reader, calls
}

func TestShardRefresh(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	before, reader, calls := checkStableShards(t, writer, server.URL(), scores)

	var id string
	for id = range scores {
		break
	}
	_, r := writeValues(t, writer, ctx, id, map[string]any{scoreField: 100})
	require.NoError(t, r.err)
	scores[id] = 100
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	after, _, err := writer.readCheckpointVersion(ctx)
	require.NoError(t, err)
	touched := checkpoint.Index(before.Shards, id)
	live := map[string]bool{}
	for _, s := range after.Shards {
		live[s.ID] = true
	}
	for i, s := range before.Shards {
		assert.Equal(t, i != touched, live[s.ID])
	}
	head, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	objects := server.ListObjects("sharded/tables/items/checkpoints/")
	assert.Len(t, objects, len(after.Shards)+int(head.Parts))
	calls.Requests.Store(0)
	require.NoError(t, reader.Refresh(ctx))
	assert.EqualValues(t, 2+int(head.Parts)+len(after.Shards)-len(before.Shards)+1, calls.Requests.Load())
	checkScores(ctx, t, reader, scores)
	checkScores(ctx, t, openShards(t, server.URL()), scores)

	// Missing data in a stable generation is an error, not a reason to spin.
	key := writer.key("checkpoints/" + after.Shards[0].ID + ".bin")
	object, ok := server.GetObject(key)
	require.True(t, ok)
	server.DeleteObject(key)
	err = writer.Refresh(ctx)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	server.PutObject(key, object.Content)
}

type pausedShard struct {
	objectStore
	entered, release chan struct{}
	paused           atomic.Bool
}

func (s *pausedShard) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/checkpoints/") && strings.Count(key, ".") == 1 {
		if s.paused.CompareAndSwap(false, true) {
			close(s.entered)
			select {
			case <-s.release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
	}
	return s.objectStore.Read(ctx, key)
}

func (s *checkpointReplaceBarrier) raceWriters(ctx context.Context, t *testing.T, first, second *Table) {
	t.Helper()
	results := make(chan error, 2)
	for _, items := range []*Table{first, second} {
		go func() {
			if err := items.store.Flush(ctx); err != nil {
				results <- err
				return
			}
			results <- items.writeCheckpoint(ctx)
		}()
	}

	for range 2 {
		select {
		case <-s.entered:
		case err := <-results:
			t.Fatalf("early checkpoint result: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(s.release)
	for range 2 {
		require.NoError(t, <-results)
	}
}

func TestShardWriters(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	reader := openShards(t, server.URL())
	first := openShards(t, server.URL())
	scores := seedShards(t, first)
	second := openShards(t, server.URL())
	pause := &pausedShard{objectStore: reader.store.storage, entered: make(chan struct{}), release: make(chan struct{})}
	reader.store.storage = pause
	refreshed := make(chan error, 1)
	go func() { refreshed <- reader.Refresh(ctx) }()
	select {
	case <-pause.entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	barrier := &checkpointReplaceBarrier{objectStore: first.store.storage, entered: make(chan struct{}, 2), release: make(chan struct{})}
	first.store.storage = barrier
	second.store.storage = barrier

	// Change every range so the reader's in-flight shard gets collected.
	for id := range scores {
		scores[id]++
		_, r := writeValues(t, first, ctx, id, map[string]any{scoreField: scores[id]})
		require.NoError(t, r.err)
		_, r = writeValues(t, second, ctx, id, map[string]any{nameField: "second"})
		require.NoError(t, r.err)
	}
	barrier.raceWriters(ctx, t, first, second)
	require.NoError(t, first.prune(ctx))
	close(pause.release)
	require.NoError(t, <-refreshed)
	for _, items := range []*Table{reader, openShards(t, server.URL())} {
		checkScores(ctx, t, items, scores)
		for row, err := range items.Each(ctx) {
			require.NoError(t, err)
			name, ok := row.Get[string](nameField)
			assert.True(t, ok)
			assert.Equal(t, "second", name)
		}
	}
}

// Terminate a real process after all parts are durable, on either side
// of the one conditional write that makes them visible.
type crashPointer struct {
	objectStore
	after bool
}

func (s crashPointer) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if s.after {
		version, ok, err := s.objectStore.Replace(ctx, key, etag, data)
		if err != nil || !ok {
			return version, ok, err
		}
	}
	os.Exit(crashExit)
	return "", false, nil
}

func TestShardRecovery(t *testing.T) {
	const beforeReplace, afterReplace = "before", "after"
	if url := os.Getenv("TABLE_SHARD_TEST_URL"); url != "" {
		items := openShards(t, url)
		items.store.storage = crashPointer{items.store.storage, os.Getenv("TABLE_SHARD_STAGE") == afterReplace}
		require.NoError(t, items.writeCheckpoint(t.Context()))
		t.Fatal("checkpoint did not reach publication")
	}
	for _, stage := range []string{beforeReplace, afterReplace} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			server, _ := testBucket(t)
			server.SetRequestLogging(false)
			items := openShards(t, server.URL())
			scores := seedShards(t, items)
			old, _, err := items.readCheckpointPointer(ctx)
			require.NoError(t, err)
			for id := range scores {
				require.NoError(t, items.Delete(ctx, id).err)
				delete(scores, id)
				break
			}
			require.NoError(t, items.store.Flush(ctx))
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestShardRecovery$")
			cmd.Env = append(os.Environ(), "TABLE_SHARD_TEST_URL="+server.URL(), "TABLE_SHARD_STAGE="+stage)
			out, err := cmd.CombinedOutput()
			require.Error(t, err)
			require.NotNil(t, cmd.ProcessState)
			require.Equal(t, crashExit, cmd.ProcessState.ExitCode(), "%s", out)
			require.NotContains(t, string(out), "DATA RACE")
			head, _, err := items.readCheckpointPointer(ctx)
			require.NoError(t, err)
			assert.Equal(t, stage == beforeReplace, head == old)
			recovered := openShards(t, server.URL())
			checkScores(ctx, t, recovered, scores)
			require.NoError(t, recovered.writeCheckpoint(ctx))
			require.NoError(t, recovered.prune(ctx))
			checkScores(ctx, t, openShards(t, server.URL()), scores)
			head, _, err = recovered.readCheckpointPointer(ctx)
			require.NoError(t, err)
			m, err := recovered.checkpoints().ReadManifest(ctx, head, keepFrames)
			require.NoError(t, err)
			assert.Len(t, server.ListObjects("sharded/tables/items/checkpoints/"), len(m.Shards)+int(head.Parts))
		})
	}
}

func TestShardUpgrade(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	writer := openShards(t, server.URL())
	row, _ := writeValues(t, writer, ctx, "", map[string]any{scoreField: 7})
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	head, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	require.Zero(t, head.Parts)
	reader := openShards(t, server.URL())

	// Force conversion from the single-object format, then interrupt cleanup.
	scores := seedShards(t, writer)
	scores[row.ID()] = 7
	require.NoError(t, reader.Refresh(ctx))
	checkScores(ctx, t, reader, scores)
	_, r := writeValues(t, writer, ctx, row.ID(), map[string]any{scoreField: 9})
	require.NoError(t, r.err)
	require.NoError(t, writer.store.Flush(ctx))
	scores[row.ID()] = 9
	original := writer.store.storage
	writer.store.storage = &failCheckpointDelete{objectStore: original, fail: true}
	assert.ErrorIs(t, writer.writeCheckpoint(ctx), errInjectedCheckpointCrash)
	writer.store.storage = original
	require.NoError(t, writer.prune(ctx))
	checkScores(ctx, t, openShards(t, server.URL()), scores)
	require.NoError(t, writer.writeCheckpoint(ctx))
	m, _, err := writer.readCheckpointVersion(ctx)
	require.NoError(t, err)
	head, _, err = writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	assert.Len(t, server.ListObjects("sharded/tables/items/checkpoints/"), len(m.Shards)+int(head.Parts))
	require.NoError(t, reader.Refresh(ctx))
	checkScores(ctx, t, reader, scores)
}

func TestShardCoverage(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	reader := openShards(t, server.URL())
	behind := openShards(t, server.URL())

	for i := range 2 {
		row, r := writeValues(t, writer, ctx, "", map[string]any{scoreField: i})
		require.NoError(t, r.err)
		scores[row.ID()] = int64(i)
		require.NoError(t, writer.store.Flush(ctx))
		require.NoError(t, reader.Refresh(ctx))
		require.NoError(t, writer.writeCheckpoint(ctx))
		require.NoError(t, writer.prune(ctx))
		head, _, err := writer.readCheckpointPointer(ctx)
		require.NoError(t, err)
		calls := new(storetest.Calls)
		original := reader.store.storage
		reader.store.storage = calls.Count(original)
		require.NoError(t, reader.Refresh(ctx))
		reader.store.storage = original
		assert.EqualValues(t, 2+head.Parts, calls.Requests.Load(), "only list, pointer and manifest")
		assert.Equal(t, head.ID, reader.checkpoint)
		checkScores(ctx, t, reader, scores)
	}
	require.NoError(t, behind.Refresh(ctx))
	checkScores(ctx, t, behind, scores)
}

type blockedShards struct {
	objectStore
	started      chan struct{}
	release      chan struct{}
	active, peak atomic.Int32
}

func (s *blockedShards) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/checkpoints/") && strings.Count(key, ".") == 1 {
		n := s.active.Add(1)
		defer s.active.Add(-1)
		for peak := s.peak.Load(); n > peak; peak = s.peak.Load() {
			if s.peak.CompareAndSwap(peak, n) {
				break
			}
		}
		select {
		case s.started <- struct{}{}:
		default:
		}
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return s.objectStore.Read(ctx, key)
}

func TestShardParallelism(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	reader := openShards(t, server.URL())
	scores := seedShards(t, openShards(t, server.URL()))
	gate := &blockedShards{objectStore: reader.store.storage, started: make(chan struct{}, store.MaxShardReads), release: make(chan struct{})}
	reader.store.storage = gate
	done := make(chan error, 1)
	go func() { done <- reader.Refresh(ctx) }()
	for range store.MaxShardReads {
		select {
		case <-gate.started:
		case err := <-done:
			t.Fatalf("refresh ended before parallel reads: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(gate.release)
	require.NoError(t, <-done)
	assert.EqualValues(t, store.MaxShardReads, gate.peak.Load())
	checkScores(ctx, t, reader, scores)
}

func TestMissingManifest(t *testing.T) {
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	_, err := items.buildCheckpoint(t.Context(), tableRoot{Head: checkpoint.Pointer{ID: "partial", Parts: 1}}, 1, &compaction{})
	assert.ErrorIs(t, err, fs.ErrNotExist)
}

func TestShardBounds(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	clock := stamp{Physical: 2, Actor: "w"}
	meta := codec.Checkpoint{SchemaHash: items.hash, MaxClock: clock, Records: map[string]recordState{"item": {Fields: codec.Fields{Existence: clock}, Exists: true}}}
	head, err := items.checkpoints().WriteManifest(ctx, checkpoint.Manifest{Meta: meta})
	require.NoError(t, err)
	m := checkpoint.Manifest{Shards: []checkpoint.Shard{{End: 0, ID: "a"}, {End: ^uint64(0), ID: "b"}}}
	i := checkpoint.Index(m.Shards, "item")
	m.Shards[i].ID = head.ID
	_, err = items.checkpoints().ReadShard(ctx, m, i, keepFrames)
	assert.ErrorIs(t, err, ErrInvalidSegment, "shard clock exceeds manifest clock")
	m.Meta.MaxClock = clock
	records, err := items.checkpoints().ReadShard(ctx, m, i, keepFrames)
	require.NoError(t, err)
	assert.True(t, records["item"].Exists)
	assert.Equal(t, clock, records["item"].Existence)

	// A cached immutable object still needs revalidation when its lower
	// bound changes. Leave both IDs and the last upper bound untouched.
	m.Meta.SchemaHash = items.hash
	empty, err := items.checkpoints().WriteManifest(ctx, checkpoint.Manifest{Meta: m.Meta})
	require.NoError(t, err)
	m.Shards[0].ID = empty.ID
	head, err = items.checkpoints().WriteManifest(ctx, m)
	require.NoError(t, err)
	require.NoError(t, items.refreshCheckpoint(ctx, tableRoot{Head: head}))
	m.Shards[0].End = ^uint64(0) - 1
	head, err = items.checkpoints().WriteManifest(ctx, m)
	require.NoError(t, err)
	require.ErrorIs(t, items.refreshCheckpoint(ctx, tableRoot{Head: head}), ErrInvalidSegment)
	m.Shards[0].End = 0

	m.Shards[0].ID, m.Shards[1].ID = m.Shards[1].ID, m.Shards[0].ID
	_, err = items.checkpoints().ReadShard(ctx, m, 1-i, keepFrames)
	assert.ErrorIs(t, err, ErrInvalidSegment, "record belongs in the other shard")
}

type panicShard struct{ objectStore }

func (s panicShard) Read(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/checkpoints/") && strings.Count(key, ".") == 1 {
		panic("shard unavailable")
	}
	return s.objectStore.Read(ctx, key)
}

func TestShardPanic(t *testing.T) {
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	reader := openShards(t, server.URL())
	scores := seedShards(t, openShards(t, server.URL()))
	original := reader.store.storage
	reader.store.storage = panicShard{original}
	require.ErrorContains(t, reader.Refresh(t.Context()), "storage panic: shard unavailable")
	require.Empty(t, reader.checkpoint)
	require.Empty(t, reader.shards)
	reader.store.storage = original
	require.NoError(t, reader.Refresh(t.Context()))
	checkScores(t.Context(), t, reader, scores)
}

var errInjectedCheckpointCrash = errors.New("injected checkpoint crash")

type failCheckpointReplace struct {
	objectStore
	fail bool
}

func (s *failCheckpointReplace) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if s.fail {
		s.fail = false
		return "", false, errInjectedCheckpointCrash
	}
	return s.objectStore.Replace(ctx, key, etag, data)
}

type failCheckpointDelete struct {
	objectStore
	deleteBeforeFailure int
	fail                bool
}

func (s *failCheckpointDelete) Delete(ctx context.Context, key string) error {
	switch {
	case s.fail && s.deleteBeforeFailure == 0:
		s.fail = false
		return errInjectedCheckpointCrash
	case s.fail:
		s.deleteBeforeFailure--
	}
	return s.objectStore.Delete(ctx, key)
}

type checkpointReplaceBarrier struct {
	objectStore
	entered chan struct{}
	release chan struct{}
}

func (s *checkpointReplaceBarrier) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	select {
	case s.entered <- struct{}{}:
	default:
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return "", false, ctx.Err()
	}
	return s.objectStore.Replace(ctx, key, etag, data)
}

type checkpointListBarrier struct {
	objectStore
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (s *checkpointListBarrier) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	entries, err := s.objectStore.List(ctx, key)
	if err != nil {
		return nil, err
	}
	if strings.HasSuffix(key, "/segments") {
		s.once.Do(func() {
			close(s.entered)
			select {
			case <-s.release:
			case <-ctx.Done():
			}
		})
	}
	return entries, nil
}

func TestCheckpointPublishCrash(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/checkpoint-publish-crash", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(t, table, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, receipt.Wait())
	require.NoError(t, table.writeCheckpoint(ctx))
	pointerBefore, ok := server.GetObject("checkpoint-publish-crash/tables/items/checkpoint.bin")
	require.True(t, ok)
	oldPointer := append([]byte(nil), pointerBefore.Content...)
	_, receipt = table.Write(ctx, row.ID(), func(row *Row) error { return row.Set(scoreField, 2) })
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))

	base := store.storage
	store.storage = &failCheckpointReplace{objectStore: base, fail: true}
	err := table.writeCheckpoint(ctx)
	assert.ErrorIs(t, err, errInjectedCheckpointCrash)
	store.storage = base
	pointerAfter, ok := server.GetObject("checkpoint-publish-crash/tables/items/checkpoint.bin")
	require.True(t, ok)
	assert.Equal(t, oldPointer, pointerAfter.Content)

	readerStore := mustStore(t, "s3://table-test/checkpoint-publish-crash", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	result := mustRead(ctx, t, reader, row.ID())
	score, ok := result.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 2, score)
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCheckpointConcurrentRebase(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	firstStore := mustStore(t, "s3://table-test/checkpoint-race", WithBucket(bucket))
	first := mustOpen(ctx, t, firstStore, "items", testSchema())
	_, receipt := writeValues(t, first, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, receipt.Wait())
	require.NoError(t, firstStore.Flush(ctx))
	require.NoError(t, first.writeCheckpoint(ctx))

	secondStore := mustStore(t, "s3://table-test/checkpoint-race", WithBucket(bucket))
	second := mustOpen(ctx, t, secondStore, "items", nil)
	_, receipt = writeValues(t, first, ctx, "", map[string]any{scoreField: 2})
	require.NoError(t, receipt.Wait())
	require.NoError(t, firstStore.Flush(ctx))
	barrier := &checkpointReplaceBarrier{objectStore: firstStore.storage, entered: make(chan struct{}, 2), release: make(chan struct{})}
	firstStore.storage = barrier
	secondStore.storage = barrier
	errs := make(chan error, 2)
	go func() { errs <- first.writeCheckpoint(ctx) }()
	go func() { errs <- second.writeCheckpoint(ctx) }()
	for range 2 {
		select {
		case <-barrier.entered:
		case <-time.After(2 * time.Second):
			close(barrier.release)
			t.Fatal("checkpoint builders did not reach conditional publication")
		}
	}
	close(barrier.release)
	assert.NoError(t, <-errs)
	assert.NoError(t, <-errs)
	firstStore.storage = barrier.objectStore
	secondStore.storage = barrier.objectStore
	require.NoError(t, firstStore.Close(ctx))
	require.NoError(t, secondStore.Close(ctx))
}

func TestRefreshPruneRace(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore := mustStore(t, "s3://table-test/checkpoint-reader-race", WithBucket(bucket))
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	readerStore := mustStore(t, "s3://table-test/checkpoint-reader-race", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{nameField: "durable"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, writerStore.Flush(ctx))

	barrier := &checkpointListBarrier{objectStore: readerStore.storage, entered: make(chan struct{}), release: make(chan struct{})}
	readerStore.storage = barrier
	refreshResult := make(chan error, 1)
	go func() { refreshResult <- reader.Refresh(ctx) }()
	select {
	case <-barrier.entered:
	case <-time.After(2 * time.Second):
		close(barrier.release)
		t.Fatal("reader did not enter segment listing")
	}
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	close(barrier.release)
	require.NoError(t, <-refreshResult)
	loaded := mustRead(ctx, t, reader, row.ID())
	name, ok := loaded.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "durable", name)

	readerStore.storage = barrier.objectStore
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, writerStore.Close(ctx))
}

func TestRefreshMissingSegment(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	writerStore := mustStore(t, "s3://table-test/refresh-missing", WithBucket(bucket))
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	readerStore := mustStore(t, "s3://table-test/refresh-missing", WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	_, receipt := writeValues(t, writer, ctx, "", map[string]any{nameField: "uncovered"})
	require.NoError(t, receipt.Wait())
	require.NoError(t, writerStore.Flush(ctx))

	barrier := &checkpointListBarrier{objectStore: readerStore.storage, entered: make(chan struct{}), release: make(chan struct{})}
	readerStore.storage = barrier
	refreshResult := make(chan error, 1)
	go func() { refreshResult <- reader.Refresh(ctx) }()
	select {
	case <-barrier.entered:
	case <-time.After(2 * time.Second):
		close(barrier.release)
		t.Fatal("reader did not enter segment listing")
	}
	segments := server.ListObjects("refresh-missing/tables/items/segments/")
	require.Len(t, segments, 1)
	server.DeleteObject(segments[0])
	close(barrier.release)
	assert.ErrorIs(t, <-refreshResult, fs.ErrNotExist)

	readerStore.storage = barrier.objectStore
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, writerStore.Close(ctx))
}

func TestCheckpointInvalid(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	for _, head := range []checkpoint.Pointer{{Parts: 1}, {ID: "../outside", Parts: 1}} {
		data, err := (tableRoot{Head: head}).Encode()
		require.NoError(t, err)
		require.NoError(t, items.store.storage.Write(ctx, items.key("checkpoint.bin"), data))
		assert.ErrorIs(t, items.writeCheckpoint(ctx), ErrInvalidSegment)
		retry, err := items.retryCheckpoint(ctx, "old", fs.ErrNotExist)
		assert.False(t, retry)
		assert.ErrorIs(t, err, ErrInvalidSegment)
	}
}

func TestCheckpointLists(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	// Empty sweeps publish nothing. Give prune a real checkpoint to inspect.
	require.NoError(t, items.writeCheckpoint(ctx))
	head, _, err := items.readCheckpointPointer(ctx)
	require.NoError(t, err)
	require.Empty(t, head.ID)
	writeValues(t, items, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.writeCheckpoint(ctx))
	original := items.store.storage
	defer func() { items.store.storage = original }()
	items.store.storage = checkpointListing{objectStore: original, err: fs.ErrPermission}
	assert.ErrorIs(t, items.writeCheckpoint(ctx), fs.ErrPermission)
	_, err = items.buildCheckpoint(ctx, tableRoot{}, 0, &compaction{})
	assert.ErrorIs(t, err, fs.ErrPermission)
	assert.ErrorIs(t, items.prune(ctx), fs.ErrPermission)
	items.store.storage = checkpointListing{objectStore: original, err: fs.ErrNotExist}
	assert.NoError(t, items.prune(ctx))
	files := fstest.MapFS{"note.txt": {}, "archive/file": {}}
	entries, err := files.ReadDir(".")
	require.NoError(t, err)
	items.store.storage = checkpointListing{objectStore: original, entries: entries}
	assert.NoError(t, items.prune(ctx))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = items.segmentNames(canceled)
	assert.ErrorIs(t, err, context.Canceled)
	_, err = items.checkpointObjects(canceled)
	assert.ErrorIs(t, err, context.Canceled)
}

func TestMergePayload(t *testing.T) {
	clock := stamp{Physical: 1, Actor: "w"}
	restored := recordState{Fields: codec.Fields{Existence: clock}, Exists: true}
	got, err := checkpoint.MergeRecord(recordState{}, restored, nil)
	require.NoError(t, err)
	assert.Equal(t, restored, got)
	restored.Fields = testFields(map[string]stamp{nameField: clock}, clock)
	restored.Payload = codec.Compress([]byte("{}"))
	items := Table{records: map[string]recordState{"x": {}}}
	err = items.mergeCheckpoint(codec.Checkpoint{Records: map[string]recordState{"x": restored}})
	assert.ErrorIs(t, err, ErrInvalidSegment)
	assert.Empty(t, items.records["x"])
	restored.Payload = codec.Compress([]byte(`{"name":"valid"}`))
	_, err = checkpoint.MergeRecord(recordState{Payload: []byte{0xff}}, restored, nil)
	assert.Error(t, err)
}

// BenchmarkCompact measures an incremental checkpoint including cleanup.
// Retaining a version keeps the original segment and checkpoint alive.
func BenchmarkCompact(b *testing.B) {
	for _, pinned := range []bool{false, true} {
		b.Run(fmt.Sprintf("pinned=%t", pinned), func(b *testing.B) {
			ctx := b.Context()
			server, bucket := testBucket(b)
			server.SetRequestLogging(false)
			store := mustStore(b, "s3://table-test/compaction", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
			b.Cleanup(func() { require.NoError(b, store.Close(context.Background())) })
			items := mustOpen(ctx, b, store, "items", testSchema())
			var id string
			for i := range 1000 {
				row, r := items.Insert(ctx, func(r *Row) error { return r.Set(scoreField, i) })
				require.NoError(b, r.err)
				id = row.ID()
			}
			require.NoError(b, store.Flush(ctx))
			require.NoError(b, items.compact(ctx))
			if pinned {
				_, r := items.Write(ctx, id, func(r *Row) error { return r.Set(scoreField, -1) })
				require.NoError(b, r.err)
				_, err := items.Pin(ctx)
				require.NoError(b, err)
			}
			calls := new(storetest.Calls)
			store.storage = calls.Count(store.storage)
			var requests, read int64
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				b.StopTimer()
				_, r := items.Write(ctx, id, func(r *Row) error { return r.Set(scoreField, i) })
				require.NoError(b, r.err)
				require.NoError(b, store.Flush(ctx))
				calls.Requests.Store(0)
				calls.Read.Store(0)
				b.StartTimer()
				if err := items.compact(ctx); err != nil {
					b.Fatal(err)
				}
				requests += calls.Requests.Load()
				read += calls.Read.Load()
			}
			b.ReportMetric(float64(requests)/float64(b.N), "calls/op")
			b.ReportMetric(float64(read)/float64(b.N), "read-B/op")
		})
	}
}

// Change the pin set immediately before the first publication attempt.
// Both attempts should publish the same immutable checkpoint.
type concurrentPins struct {
	objectStore
	change        func()
	before, after func()
	heads         []checkpoint.Pointer
}

func (s *concurrentPins) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	var root tableRoot
	if err := codec.Unpack(version.LiveRootTag, data, &root); err != nil {
		return "", false, err
	}
	s.heads = append(s.heads, root.Head)
	switch len(s.heads) {
	case 1:
		s.change()
	case 2:
		if s.before != nil {
			s.before()
		}
	}
	tag, ok, err := s.objectStore.Replace(ctx, key, etag, data)
	if len(s.heads) == 2 && ok && s.after != nil {
		s.after()
	}
	return tag, ok, err
}

func TestCheckpointPins(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	a := openShards(t, server.URL())
	empty := pin(t, a)
	b := openShards(t, server.URL())
	compact := func(change func()) {
		t.Helper()
		storage := &concurrentPins{objectStore: a.store.storage, change: change}
		a.store.storage = storage
		defer func() { a.store.storage = storage.objectStore }()
		require.NoError(t, a.compact(ctx))
		require.Len(t, storage.heads, 2)
		require.Equal(t, storage.heads[0], storage.heads[1])
	}
	row, _ := writeValues(t, a, ctx, "", map[string]any{scoreField: 1})
	require.NoError(t, a.store.Flush(ctx))
	var v Version
	compact(func() { v = pin(t, b) })
	require.Len(t, server.ListObjects(a.key("segments/")), 1)
	checkScores(ctx, t, historical(t, a, v), map[string]int64{row.ID(): 1})
	require.NoError(t, b.Unpin(ctx, empty))
	writeValues(t, a, ctx, row.ID(), map[string]any{scoreField: 2})
	require.NoError(t, a.store.Flush(ctx))
	compact(func() { require.NoError(t, b.Unpin(ctx, v)) })
	require.Empty(t, server.ListObjects(a.key("segments/")))
	peer := openShards(t, server.URL())
	checkScores(ctx, t, peer, map[string]int64{row.ID(): 2})
	require.Equal(t, v+1, pin(t, peer))
}

// A second competing pin can win either side of the retried CAS. The
// collector must not delete from a stale directory in either case.
func TestCheckpointIndexRace(t *testing.T) {
	for _, when := range []string{"before publication", "after publication"} {
		t.Run(when, func(t *testing.T) {
			ctx := t.Context()
			server, _ := testBucket(t)
			server.SetRequestLogging(false)
			a := openShards(t, server.URL())
			pin(t, a)
			b := openShards(t, server.URL())
			row, _ := writeValues(t, a, ctx, "", map[string]any{scoreField: 1})
			require.NoError(t, a.store.Flush(ctx))
			change := func() { pin(t, b) }
			storage := &concurrentPins{objectStore: a.store.storage, change: change}
			if when == "before publication" {
				storage.before = change
			} else {
				storage.after = change
			}
			a.store.storage = storage
			defer func() { a.store.storage = storage.objectStore }()
			require.NoError(t, a.compact(ctx))
			require.GreaterOrEqual(t, len(storage.heads), 2)
			require.Equal(t, storage.heads[0], storage.heads[1])
			peer := openShards(t, server.URL())
			checkScores(ctx, t, historical(t, peer, 1), nil)
			for _, v := range []Version{2, 3} {
				checkScores(ctx, t, historical(t, peer, v), map[string]int64{row.ID(): 1})
				require.NoError(t, peer.Unpin(ctx, v))
			}
			require.NoError(t, peer.compact(ctx))
			require.Empty(t, server.ListObjects(a.key("segments/")))
		})
	}
}

// BenchmarkReadTail compares point reads with and without a writer flushing
// and checkpointing a different row. Allocation counters include both workers.
func BenchmarkReadTail(b *testing.B) {
	ctx := b.Context()
	server, bucket := testBucket(b)
	server.SetRequestLogging(false)
	s := mustStore(b, "s3://table-test/latency", WithBucket(bucket), WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(b, s.Close(ctx)) }()
	t := mustOpen(ctx, b, s, "items", Schema{nameField: textType, scoreField: realType})
	ids := seedCatalog(b, t, 10000, 2)
	require.NoError(b, t.runActive(ctx, t.compact))
	for _, busy := range []bool{false, true} {
		b.Run(fmt.Sprintf("compact=%t", busy), func(b *testing.B) {
			if busy {
				stop := checkpointContinuously(b, t, ids[1])
				defer stop()
			}
			measureReadTail(b, t, ids[0])
		})
	}
}

func measureReadTail(b *testing.B, t *Table, id string) {
	ctx := b.Context()
	var samples [32768]int64
	for i := 0; b.Loop(); i++ {
		start := time.Now()
		_, err := t.Read(ctx, id)
		elapsed := time.Since(start).Nanoseconds()
		// Reservoir sampling covers the entire run with bounded memory.
		slot := i
		if i >= len(samples) {
			slot = rand.IntN(i + 1)
		}
		if slot < len(samples) {
			samples[slot] = elapsed
		}
		if err != nil {
			b.Fatal(err)
		}
	}
	reportLatency(b, samples[:min(b.N, len(samples))])
}

func checkpointContinuously(b *testing.B, t *Table, id string) func() {
	ctx := b.Context()
	var stop atomic.Bool
	var cycles int
	var err error
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stop.Load() {
			_, r := t.Write(ctx, id, func(row *Row) error { return row.Set(scoreField, -cycles-1) })
			if err = r.err; err != nil {
				return
			}
			if err = t.store.Flush(ctx); err != nil {
				return
			}
			if err = t.runActive(ctx, t.compact); err != nil {
				return
			}
			cycles++
		}
	}()
	return func() {
		stop.Store(true)
		<-done
		require.NoError(b, err)
		b.ReportMetric(float64(cycles), "cycles")
	}
}

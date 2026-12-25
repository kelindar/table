package table

import (
	"context"
	"io/fs"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func openShards(t *testing.T, url string) *Table {
	t.Helper()
	store, err := New("s3://table-test/sharded", WithBucket(testBucketAt(url)), WithMaxObjectBytes(512), WithRefreshInterval(time.Hour), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	items, err := store.Open(t.Context(), "items", testSchema())
	require.NoError(t, err)
	return items
}

func seedShards(t *testing.T, items *Table) map[string]int64 {
	t.Helper()
	ctx := t.Context()
	scores := make(map[string]int64)
	for i := range 48 {
		row, r := writeValues(t, items, ctx, "", map[string]any{"score": i})
		require.NoError(t, r.err)
		scores[row.ID()] = int64(i)
	}
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.writeCheckpoint(ctx))
	require.NoError(t, items.prune(ctx))
	return scores
}

func TestShardRefresh(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	before, _, _, err := writer.readCheckpointVersion(ctx)
	require.NoError(t, err)
	require.Greater(t, len(before.Shards), 1)
	head, _, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	require.Greater(t, head.Parts, uint32(1))
	require.NoError(t, writer.writeCheckpoint(ctx))
	same, _, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	assert.Equal(t, head, same, "no new segments or orphan objects")
	reader := openShards(t, server.URL())
	checkScores(t, ctx, reader, scores)
	calls := new(objectCalls)
	reader.store.storage = countedStore{reader.store.storage, calls}
	require.NoError(t, reader.Refresh(ctx))
	assert.EqualValues(t, 2, calls.requests.Load())

	var id string
	for id = range scores {
		break
	}
	_, r := writeValues(t, writer, ctx, id, map[string]any{"score": 100})
	require.NoError(t, r.err)
	scores[id] = 100
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	after, _, _, err := writer.readCheckpointVersion(ctx)
	require.NoError(t, err)
	touched := shardIndex(before.Shards, id)
	live := map[string]bool{}
	for _, s := range after.Shards {
		live[s.ID] = true
	}
	for i, s := range before.Shards {
		assert.Equal(t, i != touched, live[s.ID])
	}
	head, _, _, err = writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	objects := server.ListObjects("sharded/tables/items/checkpoints/")
	assert.Len(t, objects, len(after.Shards)+int(head.Parts))
	calls.requests.Store(0)
	require.NoError(t, reader.Refresh(ctx))
	assert.EqualValues(t, 2+int(head.Parts)+len(after.Shards)-len(before.Shards)+1, calls.requests.Load())
	checkScores(t, ctx, reader, scores)
	checkScores(t, ctx, openShards(t, server.URL()), scores)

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
		_, r := writeValues(t, first, ctx, id, map[string]any{"score": scores[id]})
		require.NoError(t, r.err)
		_, r = writeValues(t, second, ctx, id, map[string]any{"name": "second"})
		require.NoError(t, r.err)
	}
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
		case <-barrier.entered:
		case err := <-results:
			t.Fatalf("early checkpoint result: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(barrier.release)
	for range 2 {
		require.NoError(t, <-results)
	}
	require.NoError(t, first.prune(ctx))
	close(pause.release)
	require.NoError(t, <-refreshed)
	for _, items := range []*Table{reader, openShards(t, server.URL())} {
		checkScores(t, ctx, items, scores)
		for row, err := range items.Each(ctx) {
			require.NoError(t, err)
			name, ok := row.Get[string]("name")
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
	if url := os.Getenv("TABLE_SHARD_TEST_URL"); url != "" {
		items := openShards(t, url)
		items.store.storage = crashPointer{items.store.storage, os.Getenv("TABLE_SHARD_STAGE") == "after"}
		require.NoError(t, items.writeCheckpoint(t.Context()))
		t.Fatal("checkpoint did not reach publication")
	}
	for _, stage := range []string{"before", "after"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			server, _ := testBucket(t)
			server.SetRequestLogging(false)
			items := openShards(t, server.URL())
			scores := seedShards(t, items)
			old, _, _, err := items.readCheckpointPointer(ctx)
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
			head, _, _, err := items.readCheckpointPointer(ctx)
			require.NoError(t, err)
			assert.Equal(t, stage == "before", head == old)
			recovered := openShards(t, server.URL())
			checkScores(t, ctx, recovered, scores)
			require.NoError(t, recovered.writeCheckpoint(ctx))
			require.NoError(t, recovered.prune(ctx))
			checkScores(t, ctx, openShards(t, server.URL()), scores)
			head, _, _, err = recovered.readCheckpointPointer(ctx)
			require.NoError(t, err)
			m, err := recovered.readManifest(ctx, head, keepFrames)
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
	row, _ := writeValues(t, writer, ctx, "", map[string]any{"score": 7})
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, writer.writeCheckpoint(ctx))
	require.NoError(t, writer.prune(ctx))
	head, _, _, err := writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	require.Zero(t, head.Parts)
	reader := openShards(t, server.URL())

	// Force conversion from the single-object format, then interrupt cleanup.
	scores := seedShards(t, writer)
	scores[row.ID()] = 7
	require.NoError(t, reader.Refresh(ctx))
	checkScores(t, ctx, reader, scores)
	_, r := writeValues(t, writer, ctx, row.ID(), map[string]any{"score": 9})
	require.NoError(t, r.err)
	require.NoError(t, writer.store.Flush(ctx))
	scores[row.ID()] = 9
	original := writer.store.storage
	writer.store.storage = &failCheckpointDelete{objectStore: original, fail: true}
	assert.ErrorIs(t, writer.writeCheckpoint(ctx), errInjectedCheckpointCrash)
	writer.store.storage = original
	require.NoError(t, writer.prune(ctx))
	checkScores(t, ctx, openShards(t, server.URL()), scores)
	require.NoError(t, writer.writeCheckpoint(ctx))
	m, _, _, err := writer.readCheckpointVersion(ctx)
	require.NoError(t, err)
	head, _, _, err = writer.readCheckpointPointer(ctx)
	require.NoError(t, err)
	assert.Len(t, server.ListObjects("sharded/tables/items/checkpoints/"), len(m.Shards)+int(head.Parts))
	require.NoError(t, reader.Refresh(ctx))
	checkScores(t, ctx, reader, scores)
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
		row, r := writeValues(t, writer, ctx, "", map[string]any{"score": i})
		require.NoError(t, r.err)
		scores[row.ID()] = int64(i)
		require.NoError(t, writer.store.Flush(ctx))
		require.NoError(t, reader.Refresh(ctx))
		require.NoError(t, writer.writeCheckpoint(ctx))
		require.NoError(t, writer.prune(ctx))
		head, _, _, err := writer.readCheckpointPointer(ctx)
		require.NoError(t, err)
		calls := new(objectCalls)
		original := reader.store.storage
		reader.store.storage = countedStore{original, calls}
		require.NoError(t, reader.Refresh(ctx))
		reader.store.storage = original
		assert.EqualValues(t, 2+head.Parts, calls.requests.Load(), "only list, pointer and manifest")
		assert.Equal(t, head.ID, reader.checkpoint)
		checkScores(t, ctx, reader, scores)
	}
	require.NoError(t, behind.Refresh(ctx))
	checkScores(t, ctx, behind, scores)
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
		for peak := s.peak.Load(); n > peak && !s.peak.CompareAndSwap(peak, n); peak = s.peak.Load() {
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
	gate := &blockedShards{objectStore: reader.store.storage, started: make(chan struct{}, maxShardReads), release: make(chan struct{})}
	reader.store.storage = gate
	done := make(chan error, 1)
	go func() { done <- reader.Refresh(ctx) }()
	for range maxShardReads {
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
	assert.EqualValues(t, maxShardReads, gate.peak.Load())
	checkScores(t, ctx, reader, scores)
}

func TestManifestCompatibility(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	items := openShards(t, server.URL())
	type legacy struct {
		Meta   diskCheckpoint
		Shards []shard
	}
	original := legacy{Meta: diskCheckpoint{SchemaHash: items.hash}, Shards: []shard{{End: ^uint64(0), ID: "range"}}}
	data, err := codec.Pack(objectManifest, original)
	require.NoError(t, err)
	head := checkpointPointer{ID: "old", Parts: 1}
	require.NoError(t, items.createPart(ctx, head.part(0), data))
	m, err := items.readManifest(ctx, head, keepFrames)
	require.NoError(t, err)
	assert.False(t, items.coversCheckpoint(m))
	assert.Equal(t, original.Shards, m.Shards)
	m.ParentID = head.ID
	data, err = codec.Pack(objectManifest, m)
	require.NoError(t, err)
	var decoded legacy
	require.NoError(t, codec.Unpack(objectManifest, data, &decoded))
	assert.Equal(t, original.Shards, decoded.Shards)
	assert.Equal(t, items.hash, decoded.Meta.SchemaHash)
}

func TestManifestCorruption(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	const end = ^uint64(0)
	for _, tc := range []struct {
		name  string
		hash  uint64
		parts []shard
	}{
		{"partial range", items.hash, []shard{{End: 5, ID: "a"}}},
		{"wrong schema", items.hash + 1, []shard{{End: end, ID: "a"}}},
		{"repeated shard", items.hash, []shard{{End: 1, ID: "a"}, {End: end, ID: "a"}}},
		{"unordered", items.hash, []shard{{End: end, ID: "a"}, {End: end, ID: "b"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			head, _, err := items.writeManifest(ctx, manifest{Meta: diskCheckpoint{SchemaHash: tc.hash}, Shards: tc.parts})
			require.NoError(t, err)
			_, err = items.readManifest(ctx, head, keepFrames)
			assert.ErrorIs(t, err, ErrInvalidSegment)
		})
	}
	head := checkpointPointer{ID: "partial", Parts: 1}
	_, err := items.buildCheckpoint(ctx, head, 1)
	assert.ErrorIs(t, err, fs.ErrNotExist)
	require.NoError(t, items.createPart(ctx, head.part(0), []byte("truncated")))
	assert.ErrorIs(t, items.createPart(ctx, head.part(0), []byte("again")), errCheckpointConflict)
	_, err = items.readManifest(ctx, head, keepFrames)
	assert.ErrorContains(t, err, "decode checkpoint manifest")
}

func TestShardBounds(t *testing.T) {
	ctx := t.Context()
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	clock := stamp{Physical: 2, Actor: "w"}
	meta := diskCheckpoint{SchemaHash: items.hash, MaxClock: clock, Records: map[string]recordState{"item": {Existence: clock, Exists: true}}}
	head, _, err := items.writeManifest(ctx, manifest{Meta: meta})
	require.NoError(t, err)
	m := manifest{Shards: []shard{{End: 0, ID: "a"}, {End: ^uint64(0), ID: "b"}}}
	i := shardIndex(m.Shards, "item")
	m.Shards[i].ID = head.ID
	_, err = items.readShard(ctx, m, i, keepFrames)
	assert.ErrorIs(t, err, ErrInvalidSegment, "shard clock exceeds manifest clock")
	m.Meta.MaxClock = clock
	records, err := items.readShard(ctx, m, i, keepFrames)
	require.NoError(t, err)
	assert.True(t, records["item"].Exists)
	assert.Equal(t, clock, records["item"].Existence)

	// A cached immutable object still needs revalidation when its lower
	// bound changes. Leave both IDs and the last upper bound untouched.
	m.Meta.SchemaHash = items.hash
	empty, _, err := items.writeManifest(ctx, manifest{Meta: m.Meta})
	require.NoError(t, err)
	m.Shards[0].ID = empty.ID
	head, _, err = items.writeManifest(ctx, m)
	require.NoError(t, err)
	require.NoError(t, items.refreshCheckpoint(ctx, head))
	m.Shards[0].End = ^uint64(0) - 1
	head, _, err = items.writeManifest(ctx, m)
	require.NoError(t, err)
	require.ErrorIs(t, items.refreshCheckpoint(ctx, head), ErrInvalidSegment)
	m.Shards[0].End = 0

	m.Shards[0].ID, m.Shards[1].ID = m.Shards[1].ID, m.Shards[0].ID
	_, err = items.readShard(ctx, m, 1-i, keepFrames)
	assert.ErrorIs(t, err, ErrInvalidSegment, "record belongs in the other shard")
}

func TestShardPublication(t *testing.T) {
	server, _ := testBucket(t)
	items := openShards(t, server.URL())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	m := manifest{Meta: diskCheckpoint{SchemaHash: items.hash}}
	assert.ErrorIs(t, items.writeShard(ctx, &m, 0, nil, false), context.Canceled)
	_, _, err := items.writeManifest(ctx, m)
	assert.ErrorIs(t, err, context.Canceled)
	m.Shards = []shard{{End: ^uint64(0), ID: "piece"}}
	_, _, err = items.writeManifest(ctx, m)
	assert.ErrorIs(t, err, context.Canceled)
	records := map[string]recordState{"x": {Payload: make([]byte, 513)}, "y": {Payload: make([]byte, 513)}}
	assert.ErrorIs(t, items.writeShard(t.Context(), &m, ^uint64(0), records, false), ErrTooLarge)
	assert.Len(t, m.Shards, 1)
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
	checkScores(t, t.Context(), reader, scores)
}

func TestChangedShards(t *testing.T) {
	a := shard{End: 9, ID: "a"}
	b := shard{End: 19, ID: "b"}
	c := shard{End: ^uint64(0), ID: "c"}
	old := []shard{a, b, c}
	assert.Empty(t, changedShards(old, old))
	assert.Equal(t, []int{0, 1, 2}, changedShards(nil, old))
	assert.Equal(t, []int{0, 1}, changedShards(old, []shard{{End: 4, ID: "left"}, {End: 9, ID: "right"}, b, c}))
	assert.Equal(t, []int{0}, changedShards(old, []shard{{End: 19, ID: "merged"}, c}))
	assert.Equal(t, []int{0, 1}, changedShards(old, []shard{{End: 8, ID: "a"}, b, c}))
}

package persistence_test

import (
	"context"
	"io/fs"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/persistence"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	"github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/version"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	nameField  = "name"
	scoreField = "score"
	crashExit  = 77
)

type tableRoot = version.Root[table.Version]

// Use a public table for local edits and an independent checkpoint writer
// on the same bucket so a test can interrupt publication at any boundary.
type shards struct {
	*table.Table
	store *table.Store
	disk  persistence.Table[table.Version]
}

func newServer(t testing.TB) *mock.Server {
	t.Helper()
	server := mock.New("table-test", "us-east-1")
	t.Cleanup(server.Close)
	server.SetRequestLogging(false)
	return server
}

func openShards(t testing.TB, url string) *shards {
	t.Helper()
	key := aws.DeriveKey(url, "access", "secret", "us-east-1", "s3")
	return openBucket(t, s3.NewBucket(key, "table-test"), 512)
}

func openBucket(t testing.TB, bucket *s3.Bucket, limit int64) *shards {
	t.Helper()
	const prefix = "sharded"
	const maxValue = 1 << 20
	s, err := table.New("s3://table-test/"+prefix, table.WithBucket(bucket), table.WithMaxObjectBytes(limit), table.WithRefreshInterval(time.Hour), table.WithFlushInterval(time.Hour))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
	fields, defs, err := schema.Compile(table.Schema{nameField: "TEXT", scoreField: "REAL"})
	require.NoError(t, err)
	items, err := s.Open(t.Context(), "items", fields)
	require.NoError(t, err)
	disk := persistence.Table[table.Version]{
		Reader: segment.Reader{Objects: store.New(bucket, limit), Prefix: prefix, Table: items.ID(), Fields: defs, Hash: schema.Hash(fields), MaxValueBytes: maxValue},
		Limit:  limit, MaxRowBytes: schema.RowSizeLimit(fields, maxValue),
	}
	return &shards{Table: items, store: s, disk: disk}
}

func (s *shards) write(t testing.TB, id, field string, value any) table.Row {
	t.Helper()
	r, _ := s.Write(t.Context(), id, func(r *table.Row) error { return r.Set(field, value) })
	require.NotEmpty(t, r.ID())
	return r
}

func (s *shards) pin(t testing.TB) table.Version {
	t.Helper()
	v, err := s.Pin(t.Context())
	require.NoError(t, err)
	return v
}

func (s *shards) historical(t testing.TB, v table.Version) *table.Table {
	t.Helper()
	view, err := s.Version(t.Context(), v)
	require.NoError(t, err)
	return view
}

func (s *shards) publish(ctx context.Context) error {
	_, err := s.disk.CheckpointObjects(ctx)
	return err
}

func (s *shards) compact(ctx context.Context) error {
	plan, err := s.disk.CheckpointObjects(ctx)
	if err != nil {
		return err
	}
	return s.disk.Prune(ctx, plan.Prunable())
}

func (s *shards) manifest(ctx context.Context) (checkpoint.Manifest, checkpoint.Pointer, error) {
	root, _, err := s.disk.ReadRoot(ctx)
	if err != nil {
		return checkpoint.Manifest{}, root.Head, err
	}
	m, err := s.disk.ReadCurrent(ctx, root, row.KeepFrames)
	return m, root.Head, err
}

// Prune after interrupted publication, independently of the initial plan.
func (s *shards) prune(ctx context.Context) error {
	root, _, err := s.disk.ReadRoot(ctx)
	if err != nil || root.Head.ID == "" {
		return err
	}
	m, err := s.disk.ReadCurrent(ctx, root, row.KeepFrames)
	if err != nil {
		return err
	}
	plan := version.Retention[table.Version]{Names: m.Meta.Coverage}
	if err := plan.Retain(ctx, s.disk.Checkpoints(), root, m); err != nil {
		return err
	}
	names, err := s.disk.SegmentNames(ctx)
	if err != nil {
		return err
	}
	covered := plan.Prunable()
	return s.disk.Prune(ctx, slices.DeleteFunc(names, func(name string) bool {
		_, ok := slices.BinarySearch(covered, name)
		return !ok
	}))
}

func seedShards(t testing.TB, items *shards) map[string]int64 {
	t.Helper()
	scores := make(map[string]int64)
	for i := range 48 {
		r := items.write(t, "", scoreField, i)
		scores[r.ID()] = int64(i)
	}
	require.NoError(t, items.store.Flush(t.Context()))
	require.NoError(t, items.compact(t.Context()))
	return scores
}

func checkScores(ctx context.Context, t *testing.T, items *table.Table, want map[string]int64) {
	t.Helper()
	seen := 0
	for row, err := range items.Each(ctx) {
		require.NoError(t, err)
		expected, exists := want[row.ID()]
		require.True(t, exists, "unexpected row %s", row.ID())
		score, ok := row.Get[int64]("score")
		require.True(t, ok)
		require.Equal(t, expected, score, "row %s, differing bits %x", row.ID(), expected^score)
		seen++
	}
	require.Equal(t, len(want), seen)
}

func refreshRequests(t *testing.T, reader *shards) uint64 {
	t.Helper()
	before := reader.store.Stats()
	require.NoError(t, reader.Refresh(t.Context()))
	after := reader.store.Stats()
	return (after.Gets - before.Gets) + (after.Lists - before.Lists) + (after.Puts - before.Puts) + (after.Deletes - before.Deletes)
}

func TestShardRefresh(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	before, head, err := writer.manifest(ctx)
	require.NoError(t, err)
	require.Greater(t, len(before.Shards), 1)
	require.Greater(t, head.Parts, uint32(1))
	require.NoError(t, writer.publish(ctx))
	same, _, err := writer.disk.ReadRoot(ctx)
	require.NoError(t, err)
	assert.Equal(t, head, same.Head, "no new segments or orphan objects")
	reader := openShards(t, server.URL())
	checkScores(ctx, t, reader.Table, scores)
	assert.EqualValues(t, 2, refreshRequests(t, reader))

	var id string
	for id = range scores {
		break
	}
	writer.write(t, id, scoreField, 100)
	scores[id] = 100
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, writer.compact(ctx))
	after, head, err := writer.manifest(ctx)
	require.NoError(t, err)
	touched := checkpoint.Index(before.Shards, id)
	live := map[string]bool{}
	for _, s := range after.Shards {
		live[s.ID] = true
	}
	for i, s := range before.Shards {
		assert.Equal(t, i != touched, live[s.ID])
	}

	assert.Len(t, server.ListObjects(writer.disk.Key("checkpoints/")), len(after.Shards)+int(head.Parts))
	assert.EqualValues(t, 2+int(head.Parts)+len(after.Shards)-len(before.Shards)+1, refreshRequests(t, reader))
	checkScores(ctx, t, reader.Table, scores)
	checkScores(ctx, t, openShards(t, server.URL()).Table, scores)

	// Missing data in a stable generation is an error, not a reason to spin.
	key := writer.disk.Key("checkpoints/" + after.Shards[0].ID + ".bin")
	object, ok := server.GetObject(key)
	require.True(t, ok)
	server.DeleteObject(key)
	assert.ErrorIs(t, writer.Refresh(ctx), fs.ErrNotExist)
	server.PutObject(key, object.Content)
}

func raceWriters(ctx context.Context, t *testing.T, first, second *shards) {
	t.Helper()
	s := storetest.NewReplaceBarrier(first.disk.Reader.Objects, 2)
	first.disk.Reader.Objects, second.disk.Reader.Objects = s, s
	results := make(chan error, 2)
	for _, items := range []*shards{first, second} {
		go func() {
			if err := items.store.Flush(ctx); err != nil {
				results <- err
				return
			}
			results <- items.publish(ctx)
		}()
	}

	for range 2 {
		select {
		case <-s.Entered:
		case err := <-results:
			t.Fatalf("early checkpoint result: %v", err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	close(s.Release)
	for range 2 {
		require.NoError(t, <-results)
	}
}

func TestShardWriters(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	var paused atomic.Bool
	server, bucket := storetest.Bucket(t, func(_ *mock.Server, _ http.ResponseWriter, r *http.Request) bool {
		key := r.URL.Path
		if r.Method == http.MethodGet && strings.Contains(key, "/checkpoints/") && strings.Count(key, ".") == 1 && paused.CompareAndSwap(false, true) {
			close(entered)
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		return false
	})
	server.SetRequestLogging(false)
	reader := openBucket(t, bucket, 512)
	first := openShards(t, server.URL())
	scores := seedShards(t, first)
	second := openShards(t, server.URL())
	refreshed := make(chan error, 1)
	go func() { refreshed <- reader.Refresh(ctx) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	// Change every range so the reader's in-flight shard gets collected.
	for id := range scores {
		scores[id]++
		first.write(t, id, scoreField, scores[id])
		second.write(t, id, nameField, "second")
	}
	raceWriters(ctx, t, first, second)
	require.NoError(t, first.prune(ctx))
	close(release)
	require.NoError(t, <-refreshed)
	for _, items := range []*shards{reader, openShards(t, server.URL())} {
		checkScores(ctx, t, items.Table, scores)
		for r, err := range items.Each(ctx) {
			require.NoError(t, err)
			name, ok := r.Get[string](nameField)
			assert.True(t, ok)
			assert.Equal(t, "second", name)
		}
	}
}

// Terminate a real process after all parts are durable, on either side
// of the one conditional write that makes them visible.
type crashPointer struct {
	store.Objects
	after bool
}

func (s crashPointer) Replace(ctx context.Context, key, etag string, data []byte) (string, bool, error) {
	if s.after {
		version, ok, err := s.Objects.Replace(ctx, key, etag, data)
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
		items.disk.Reader.Objects = crashPointer{items.disk.Reader.Objects, os.Getenv("TABLE_SHARD_STAGE") == afterReplace}
		require.NoError(t, items.publish(t.Context()))
		t.Fatal("checkpoint did not reach publication")
	}
	for _, stage := range []string{beforeReplace, afterReplace} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
			defer cancel()
			server := newServer(t)
			items := openShards(t, server.URL())
			scores := seedShards(t, items)
			old, _, err := items.disk.ReadRoot(ctx)
			require.NoError(t, err)
			for id := range scores {
				receipt := items.Delete(ctx, id)
				require.NoError(t, items.store.Flush(ctx))
				require.NoError(t, receipt.Wait())
				delete(scores, id)
				break
			}
			cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestShardRecovery$")
			cmd.Env = append(os.Environ(), "TABLE_SHARD_TEST_URL="+server.URL(), "TABLE_SHARD_STAGE="+stage)
			out, err := cmd.CombinedOutput()
			require.Error(t, err)
			require.NotNil(t, cmd.ProcessState)
			require.Equal(t, crashExit, cmd.ProcessState.ExitCode(), "%s", out)
			require.NotContains(t, string(out), "DATA RACE")
			head, _, err := items.disk.ReadRoot(ctx)
			require.NoError(t, err)
			assert.Equal(t, stage == beforeReplace, head.Head == old.Head)
			recovered := openShards(t, server.URL())
			checkScores(ctx, t, recovered.Table, scores)
			require.NoError(t, recovered.publish(ctx))
			require.NoError(t, recovered.prune(ctx))
			checkScores(ctx, t, openShards(t, server.URL()).Table, scores)
			m, newHead, err := recovered.manifest(ctx)
			require.NoError(t, err)
			assert.Len(t, server.ListObjects("sharded/tables/items/checkpoints/"), len(m.Shards)+int(newHead.Parts))
		})
	}
}

func TestShardUpgrade(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	writer := openShards(t, server.URL())
	r := writer.write(t, "", scoreField, 7)
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, writer.compact(ctx))
	initial, _, err := writer.disk.ReadRoot(ctx)
	require.NoError(t, err)
	require.Zero(t, initial.Head.Parts)
	reader := openShards(t, server.URL())

	// Force conversion from the single-object format, then interrupt cleanup.
	scores := seedShards(t, writer)
	scores[r.ID()] = 7
	require.NoError(t, reader.Refresh(ctx))
	checkScores(ctx, t, reader.Table, scores)
	writer.write(t, r.ID(), scoreField, 9)
	require.NoError(t, writer.store.Flush(ctx))
	scores[r.ID()] = 9
	original := writer.disk.Reader.Objects
	writer.disk.Reader.Objects = &storetest.FailDelete{Objects: original, Fail: true}
	assert.ErrorIs(t, writer.publish(ctx), storetest.ErrCheckpointCrash)
	writer.disk.Reader.Objects = original
	require.NoError(t, writer.prune(ctx))
	checkScores(ctx, t, openShards(t, server.URL()).Table, scores)
	require.NoError(t, writer.publish(ctx))
	m, head, err := writer.manifest(ctx)
	require.NoError(t, err)
	assert.Len(t, server.ListObjects("sharded/tables/items/checkpoints/"), len(m.Shards)+int(head.Parts))
	require.NoError(t, reader.Refresh(ctx))
	checkScores(ctx, t, reader.Table, scores)
}

func TestShardCoverage(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	writer := openShards(t, server.URL())
	scores := seedShards(t, writer)
	reader := openShards(t, server.URL())
	behind := openShards(t, server.URL())
	for i := range 2 {
		r := writer.write(t, "", scoreField, i)
		scores[r.ID()] = int64(i)
		require.NoError(t, writer.store.Flush(ctx))
		require.NoError(t, reader.Refresh(ctx))
		require.NoError(t, writer.compact(ctx))
		root, _, err := writer.disk.ReadRoot(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 2+root.Head.Parts, refreshRequests(t, reader), "only list, pointer and manifest")
		assert.EqualValues(t, 2, refreshRequests(t, reader), "new head has been adopted")
		checkScores(ctx, t, reader.Table, scores)
	}
	require.NoError(t, behind.Refresh(ctx))
	checkScores(ctx, t, behind.Table, scores)
}

type blockedShards struct {
	store.Objects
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
	return s.Objects.Read(ctx, key)
}

func TestShardParallelism(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	server := newServer(t)
	reader := openShards(t, server.URL())
	scores := seedShards(t, openShards(t, server.URL()))
	gate := &blockedShards{Objects: reader.disk.Reader.Objects, started: make(chan struct{}, store.MaxShardReads), release: make(chan struct{})}
	reader.disk.Reader.Objects = gate
	m, _, err := reader.manifest(ctx)
	require.NoError(t, err)
	done := make(chan error, 1)
	var rows atomic.Int64
	go func() {
		done <- reader.disk.MergeShards(ctx, nil, m, func(_ context.Context, c codec.Checkpoint) error {
			rows.Add(int64(len(c.Records)))
			return nil
		})
	}()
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
	assert.EqualValues(t, len(scores), rows.Load())
	require.NoError(t, reader.Refresh(ctx))
	checkScores(ctx, t, reader.Table, scores)
}

func TestShardBounds(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	clock := codec.Stamp{Physical: 2, Actor: "w"}
	meta := codec.Checkpoint{SchemaHash: items.disk.Reader.Hash, MaxClock: clock, Records: map[string]codec.Record{"item": {Fields: codec.Fields{Existence: clock}, Exists: true}}}
	head, err := items.disk.Checkpoints().WriteManifest(ctx, checkpoint.Manifest{Meta: meta})
	require.NoError(t, err)
	m := checkpoint.Manifest{Shards: []checkpoint.Shard{{End: 0, ID: "a"}, {End: ^uint64(0), ID: "b"}}}
	i := checkpoint.Index(m.Shards, "item")
	m.Shards[i].ID = head.ID
	_, err = items.disk.Checkpoints().ReadShard(ctx, m, i, row.KeepFrames)
	assert.ErrorIs(t, err, table.ErrInvalidSegment, "shard clock exceeds manifest clock")
	m.Meta.MaxClock = clock
	records, err := items.disk.Checkpoints().ReadShard(ctx, m, i, row.KeepFrames)
	require.NoError(t, err)
	assert.True(t, records["item"].Exists)
	assert.Equal(t, clock, records["item"].Existence)

	// A cached immutable object still needs revalidation when its lower
	// bound changes. Leave both IDs and the last upper bound untouched.
	m.Meta.SchemaHash = items.disk.Reader.Hash
	empty, err := items.disk.Checkpoints().WriteManifest(ctx, checkpoint.Manifest{Meta: m.Meta})
	require.NoError(t, err)
	m.Shards[0].ID = empty.ID
	head, err = items.disk.Checkpoints().WriteManifest(ctx, m)
	require.NoError(t, err)
	ok, err := items.disk.PublishRoot(ctx, "", tableRoot{Head: head})
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, items.Refresh(ctx))
	_, tag, err := items.disk.ReadRoot(ctx)
	require.NoError(t, err)
	m.Shards[0].End = ^uint64(0) - 1
	head, err = items.disk.Checkpoints().WriteManifest(ctx, m)
	require.NoError(t, err)
	ok, err = items.disk.PublishRoot(ctx, tag, tableRoot{Head: head})
	require.NoError(t, err)
	require.True(t, ok)
	require.ErrorIs(t, items.Refresh(ctx), table.ErrInvalidSegment)
	m.Shards[0].End = 0

	m.Shards[0].ID, m.Shards[1].ID = m.Shards[1].ID, m.Shards[0].ID
	_, err = items.disk.Checkpoints().ReadShard(ctx, m, 1-i, row.KeepFrames)
	assert.ErrorIs(t, err, table.ErrInvalidSegment, "record belongs in the other shard")
}

func TestPagedCheckpoint(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	writer := openShards(t, server.URL())
	writer.disk.Paged = true
	scores := seedShards(t, writer)
	before, _, err := writer.manifest(ctx)
	require.NoError(t, err)
	require.Greater(t, len(before.Shards), 2)

	// Leave the first shard alone, delete one row and edit every other range.
	var deleted string
	var receipt table.Receipt
	for id, score := range scores {
		switch {
		case checkpoint.Index(before.Shards, id) == 0:
			continue
		case deleted == "":
			deleted = id
			receipt = writer.Delete(ctx, id)
			delete(scores, id)
		default:
			writer.write(t, id, scoreField, score+1000)
			scores[id] += 1000
		}
	}
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, receipt.Wait())
	require.NoError(t, writer.compact(ctx))
	after, _, err := writer.manifest(ctx)
	require.NoError(t, err)
	assert.Equal(t, before.Shards[0], after.Shards[0])
	assert.True(t, after.Meta.MaxClock.Newer(before.Meta.MaxClock))
	peer := openShards(t, server.URL())
	checkScores(ctx, t, peer.Table, scores)
	restore := peer.Restore(ctx, deleted)
	require.NoError(t, peer.store.Flush(ctx))
	require.NoError(t, restore.Wait())
}

package persistence_test

import (
	"context"
	"io/fs"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/checkpoint"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/segment"
	"github.com/kelindar/table/internal/store"
	"github.com/kelindar/table/internal/storetest"
	"github.com/kelindar/table/internal/version"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCheckpointPublishCrash(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	r := items.write(t, "", scoreField, 1)
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.publish(ctx))
	key := items.disk.Key("checkpoint.bin")
	pointerBefore, ok := server.GetObject(key)
	require.True(t, ok)
	oldPointer := append([]byte(nil), pointerBefore.Content...)
	items.write(t, r.ID(), scoreField, 2)
	require.NoError(t, items.store.Flush(ctx))

	items.disk.Reader.Objects = &storetest.FailReplace{Objects: items.disk.Reader.Objects, Fail: true}
	assert.ErrorIs(t, items.publish(ctx), storetest.ErrCheckpointCrash)
	pointerAfter, ok := server.GetObject(key)
	require.True(t, ok)
	assert.Equal(t, oldPointer, pointerAfter.Content)
	peer := openShards(t, server.URL())
	checkScores(ctx, t, peer.Table, map[string]int64{r.ID(): 2})
}

func TestCheckpointConcurrentRebase(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	server := newServer(t)
	first := openShards(t, server.URL())
	first.write(t, "", scoreField, 1)
	require.NoError(t, first.store.Flush(ctx))
	require.NoError(t, first.publish(ctx))
	second := openShards(t, server.URL())
	first.write(t, "", scoreField, 2)
	require.NoError(t, first.store.Flush(ctx))
	raceWriters(ctx, t, first, second)
	n, err := openShards(t, server.URL()).Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
}

func TestMissingManifest(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	ok, err := items.disk.PublishRoot(ctx, "", tableRoot{Head: checkpoint.Pointer{ID: "partial", Parts: 1}})
	require.NoError(t, err)
	require.True(t, ok)
	assert.ErrorIs(t, items.publish(ctx), fs.ErrNotExist)
}

func TestCheckpointInvalid(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	for _, head := range []checkpoint.Pointer{{Parts: 1}, {ID: "../outside", Parts: 1}} {
		data, err := (tableRoot{Head: head}).Encode()
		require.NoError(t, err)
		require.NoError(t, items.disk.Reader.Objects.Write(ctx, items.disk.Key("checkpoint.bin"), data))
		assert.ErrorIs(t, items.publish(ctx), table.ErrInvalidSegment)
		retry, err := items.disk.RetryCheckpoint(ctx, "old", fs.ErrNotExist)
		assert.False(t, retry)
		assert.ErrorIs(t, err, table.ErrInvalidSegment)
	}
}

type listing struct {
	store.Objects
	entries     []fs.DirEntry
	err         error
	checkpoints bool
}

func (s listing) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if !s.checkpoints && !strings.HasSuffix(key, "/segments") {
		return s.Objects.List(ctx, key)
	}
	return s.entries, s.err
}

func TestCheckpointLists(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	require.NoError(t, items.publish(ctx))
	root, _, err := items.disk.ReadRoot(ctx)
	require.NoError(t, err)
	require.Empty(t, root.Head.ID)
	items.write(t, "", scoreField, 1)
	require.NoError(t, items.store.Flush(ctx))
	require.NoError(t, items.publish(ctx))
	original := items.disk.Reader.Objects
	items.disk.Reader.Objects = listing{Objects: original, err: fs.ErrPermission, checkpoints: true}
	assert.ErrorIs(t, items.publish(ctx), fs.ErrPermission)
	items.disk.Reader.Objects = listing{Objects: original, err: fs.ErrPermission}
	assert.ErrorIs(t, items.publish(ctx), fs.ErrPermission)
	assert.ErrorIs(t, items.prune(ctx), fs.ErrPermission)
	items.disk.Reader.Objects = listing{Objects: original, err: fs.ErrNotExist}
	assert.NoError(t, items.prune(ctx))
	files := fstest.MapFS{"note.txt": {}, "archive/file": {}}
	entries, err := files.ReadDir(".")
	require.NoError(t, err)
	items.disk.Reader.Objects = listing{Objects: original, entries: entries}
	assert.NoError(t, items.prune(ctx))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = items.disk.SegmentNames(canceled)
	assert.ErrorIs(t, err, context.Canceled)
	assert.ErrorIs(t, items.publish(canceled), context.Canceled)
}

// Change the pin set immediately before the first publication attempt.
// Both attempts should publish the same immutable checkpoint.
type concurrentPins struct {
	store.Objects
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
	tag, ok, err := s.Objects.Replace(ctx, key, etag, data)
	if len(s.heads) == 2 && ok && s.after != nil {
		s.after()
	}
	return tag, ok, err
}

func TestCheckpointPins(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)

	a := openShards(t, server.URL())
	empty := a.pin(t)
	b := openShards(t, server.URL())
	compact := func(change func()) {
		t.Helper()
		storage := &concurrentPins{Objects: a.disk.Reader.Objects, change: change}
		a.disk.Reader.Objects = storage
		defer func() { a.disk.Reader.Objects = storage.Objects }()
		require.NoError(t, a.compact(ctx))
		require.Len(t, storage.heads, 2)
		require.Equal(t, storage.heads[0], storage.heads[1])
	}
	r := a.write(t, "", scoreField, 1)
	require.NoError(t, a.store.Flush(ctx))
	var v table.Version
	compact(func() { v = b.pin(t) })
	require.Len(t, server.ListObjects(a.disk.Key("segments/")), 1)
	checkScores(ctx, t, a.historical(t, v), map[string]int64{r.ID(): 1})
	require.NoError(t, b.Unpin(ctx, empty))
	a.write(t, r.ID(), scoreField, 2)
	require.NoError(t, a.store.Flush(ctx))
	compact(func() { require.NoError(t, b.Unpin(ctx, v)) })
	require.Empty(t, server.ListObjects(a.disk.Key("segments/")))
	peer := openShards(t, server.URL())
	checkScores(ctx, t, peer.Table, map[string]int64{r.ID(): 2})
	require.Equal(t, v+1, peer.pin(t))
}

// A second competing pin can win either side of the retried CAS. The
// collector must not delete from a stale directory in either case.
func TestCheckpointIndexRace(t *testing.T) {
	for _, when := range []string{"before publication", "after publication"} {
		t.Run(when, func(t *testing.T) {
			ctx := t.Context()
			server := newServer(t)

			a := openShards(t, server.URL())
			a.pin(t)
			b := openShards(t, server.URL())
			r := a.write(t, "", scoreField, 1)
			require.NoError(t, a.store.Flush(ctx))
			change := func() { b.pin(t) }
			storage := &concurrentPins{Objects: a.disk.Reader.Objects, change: change}
			if when == "before publication" {
				storage.before = change
			} else {
				storage.after = change
			}
			a.disk.Reader.Objects = storage
			defer func() { a.disk.Reader.Objects = storage.Objects }()
			require.NoError(t, a.compact(ctx))
			require.GreaterOrEqual(t, len(storage.heads), 2)
			require.Equal(t, storage.heads[0], storage.heads[1])
			peer := openShards(t, server.URL())
			checkScores(ctx, t, peer.historical(t, 1), nil)
			for _, v := range []table.Version{2, 3} {
				checkScores(ctx, t, peer.historical(t, v), map[string]int64{r.ID(): 1})
				require.NoError(t, peer.Unpin(ctx, v))
			}
			require.NoError(t, peer.compact(ctx))
			require.Empty(t, server.ListObjects(a.disk.Key("segments/")))
		})
	}
}

func TestFlushRefresh(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	writer, reader := openShards(t, server.URL()), openShards(t, server.URL())
	r, receipt := writer.Insert(ctx, func(*table.Row) error { return nil })
	require.NoError(t, writer.Refresh(ctx))
	require.Equal(t, 1, writer.Stats().PendingWrites)
	require.NoError(t, writer.store.Flush(ctx))
	require.NoError(t, receipt.Wait())
	require.NoError(t, reader.store.Flush(ctx))
	_, err := reader.Read(ctx, r.ID())
	require.ErrorIs(t, err, table.ErrNotFound)
	require.NoError(t, reader.Refresh(ctx))
	_, err = reader.Read(ctx, r.ID())
	require.NoError(t, err)
}

func TestStorageRefreshErrors(t *testing.T) {
	ctx := t.Context()
	server := newServer(t)
	items := openShards(t, server.URL())
	require.NoError(t, items.Refresh(ctx))
	dir := items.disk.Key("segments") + "/"
	server.PutObject(dir+"ignore.txt", []byte("ignore"))
	server.PutObject(dir+"nested/file.bin", []byte("ignore"))
	require.NoError(t, items.Refresh(ctx))
	hash := items.disk.Reader.Hash
	for _, tc := range []struct {
		name, id string
		schema   uint64
		corrupt  bool
	}{
		{"checksum", "wrong", hash, true},
		{"schema", "wrong", hash + 1, false},
		{"identity", "mismatched", hash, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wrong := segment.Segment[row.Mutation]{ID: tc.id, SchemaHash: tc.schema}
			data, err := codec.Pack(segment.Kind, wrong)
			require.NoError(t, err)
			if tc.corrupt {
				data[4]++
			}
			server.PutObject(dir+"wrong.bin", data)
			assert.Error(t, items.Refresh(ctx))
			server.DeleteObject(dir + "wrong.bin")
		})
	}
	server.PutObject(dir+"bad.bin", []byte("bad"))
	assert.Error(t, items.Refresh(ctx))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, items.Refresh(canceled), context.Canceled)
}

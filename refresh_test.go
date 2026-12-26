package table

import (
	"context"
	"io/fs"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type countRefreshList struct {
	objectStore
	mu           sync.Mutex
	segmentLists int
	fail         bool
}

func (s *countRefreshList) List(ctx context.Context, key string) ([]fs.DirEntry, error) {
	if strings.HasSuffix(key, "/segments") {
		s.mu.Lock()
		s.segmentLists++
		fail := s.fail
		s.mu.Unlock()
		if fail {
			return nil, errInjectedRefresh
		}
	}
	return s.objectStore.List(ctx, key)
}

func (s *countRefreshList) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.segmentLists
}

func TestFlushRefresh(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	open := func() (*Store, *Table) {
		store := mustStore(t, "s3://table-test/directions", WithBucket(bucket),
			WithFlushInterval(time.Hour), WithRefreshInterval(time.Hour))
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		items := mustOpen(ctx, t, store, "items", testSchema())
		return store, items
	}
	writerStore, writer := open()
	readerStore, reader := open()
	row, receipt := writeValues(t, writer, ctx, "", nil)

	require.NoError(t, writer.Refresh(ctx))
	require.Equal(t, 1, writer.Stats().PendingWrites)
	require.NoError(t, writerStore.Flush(ctx))
	require.NoError(t, receipt.Wait())

	require.NoError(t, readerStore.Flush(ctx))
	_, err := reader.Read(ctx, row.ID())
	require.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, reader.Refresh(ctx))
	mustRead(ctx, t, reader, row.ID())
}

func TestPeriodicRefreshStats(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	writerStore := mustStore(t, "s3://table-test/periodic-refresh", WithBucket(bucket))
	writer := mustOpen(ctx, t, writerStore, "items", testSchema())
	readerStore := mustStore(t, "s3://table-test/periodic-refresh", WithBucket(bucket), WithRefreshInterval(15*time.Millisecond))
	counting := &countRefreshList{objectStore: readerStore.storage}
	readerStore.storage = counting
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	row, receipt := writeValues(t, writer, ctx, "", map[string]any{nameField: "from writer"})
	require.NoError(t, receipt.Wait())

	require.EventuallyWithT(t, func(check *assert.CollectT) {
		_, err := reader.Read(ctx, row.ID())
		assert.NoError(check, err)
	}, 3*time.Second, 5*time.Millisecond)
	stats := reader.Stats()
	assert.False(t, stats.LastRefresh.IsZero())
	assert.NoError(t, stats.RefreshError)
	assert.Positive(t, counting.count())

	counting.mu.Lock()
	counting.fail = true
	counting.mu.Unlock()
	assert.ErrorIs(t, reader.Refresh(ctx), errInjectedRefresh)
	failed := reader.Stats()
	assert.False(t, failed.LastRefresh.Before(stats.LastRefresh))
	assert.ErrorIs(t, failed.RefreshError, errInjectedRefresh)
	counting.mu.Lock()
	counting.fail = false
	counting.mu.Unlock()
	require.NoError(t, reader.Refresh(ctx))
	stats = reader.Stats()
	assert.NoError(t, stats.RefreshError)

	require.NoError(t, readerStore.Close(ctx))
	reader.recordRefresh(context.Canceled) // Simulate the last worker exiting during shutdown.
	assert.NoError(t, reader.Stats().RefreshError)
	listCount := counting.count()
	time.Sleep(50 * time.Millisecond)
	assert.Equal(t, listCount, counting.count())
	require.NoError(t, writerStore.Close(ctx))
}

func TestStorageRefreshErrors(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/refresh-errors", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	assert.NoError(t, table.Refresh(ctx))

	server.PutObject("refresh-errors/tables/items/segments/ignore.txt", []byte("ignore"))
	server.PutObject("refresh-errors/tables/items/segments/nested/file.bin", []byte("ignore"))
	assert.NoError(t, table.Refresh(ctx))

	wrong := segment{ID: "wrong", SchemaHash: table.hash}
	data, err := codec.Pack(objectSegment, wrong)
	require.NoError(t, err)
	data[4]++
	server.PutObject("refresh-errors/tables/items/segments/wrong.bin", data)
	assert.Error(t, table.Refresh(ctx))
	server.DeleteObject("refresh-errors/tables/items/segments/wrong.bin")

	wrong = segment{ID: "wrong", SchemaHash: table.hash + 1}
	data, err = codec.Pack(objectSegment, wrong)
	require.NoError(t, err)
	server.PutObject("refresh-errors/tables/items/segments/wrong.bin", data)
	assert.Error(t, table.Refresh(ctx))
	server.DeleteObject("refresh-errors/tables/items/segments/wrong.bin")

	wrong = segment{ID: "mismatched", SchemaHash: table.hash}
	data, err = codec.Pack(objectSegment, wrong)
	require.NoError(t, err)
	server.PutObject("refresh-errors/tables/items/segments/wrong.bin", data)
	assert.Error(t, table.Refresh(ctx))
	server.DeleteObject("refresh-errors/tables/items/segments/wrong.bin")

	server.PutObject("refresh-errors/tables/items/segments/bad.bin", []byte("bad"))
	assert.Error(t, table.Refresh(ctx))

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, table.Refresh(canceled), context.Canceled)
	assert.NoError(t, store.Close(ctx))
}

func TestRefreshUpload(t *testing.T) {
	for mode, publish := range map[string]bool{"segment only": false, "peer checkpoint": true} {
		t.Run(mode, func(t *testing.T) {
			server, bucket := testBucket(t)
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			store := mustStore(t, "s3://table-test/overlap", WithBucket(bucket), WithRefreshInterval(time.Hour))
			defer func() { assert.NoError(t, store.Close(context.Background())) }()
			items := mustOpen(ctx, t, store, "items", testSchema())

			// Pause after the listing is captured, then finish a local upload.
			barrier := &checkpointListBarrier{objectStore: store.storage, entered: make(chan struct{}), release: make(chan struct{})}
			store.storage = barrier
			refreshed := make(chan error, 1)
			go func() { refreshed <- items.Refresh(ctx) }()
			select {
			case <-barrier.entered:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, receipt := writeValues(t, items, ctx, "", map[string]any{nameField: "new"})
			require.NoError(t, store.Flush(ctx))
			require.NoError(t, receipt.Wait())
			if publish {
				// A peer can publish the new segment in a checkpoint before
				// our refresh reads the head that follows the older listing.
				peer := mustStore(t, "s3://table-test/overlap", WithBucket(bucket), WithRefreshInterval(time.Hour))
				defer func() { assert.NoError(t, peer.Close(context.Background())) }()
				other := mustOpen(ctx, t, peer, "items", nil)
				require.NoError(t, other.writeCheckpoint(ctx))
			}
			close(barrier.release)
			require.NoError(t, <-refreshed)

			// The next refresh must not download the writer's own segment.
			start := len(server.GetRequestLog())
			require.NoError(t, items.Refresh(ctx))
			for _, req := range server.GetRequestLog()[start:] {
				if req.Method == "GET" {
					assert.NotContains(t, req.Path, "/segments/")
				}
			}
		})
	}
}

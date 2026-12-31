package integration

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStorageContext(t *testing.T) {
	ctx := t.Context()
	// The handler cancels the request only after it reaches the server.
	// A timeout before arrival must not count as in-flight cancellation.
	arrivals := make(chan context.CancelFunc, 1)
	_, bucket := storetest.Bucket(t, func(_ *mock.Server, _ http.ResponseWriter, req *http.Request) bool {
		select {
		case cancel := <-arrivals:
			cancel()
			<-req.Context().Done()
			return true
		default:
			return false
		}
	})
	store := mustStore(t, "s3://table-test/storage-context", api.WithBucket(bucket), api.WithRefreshInterval(time.Hour), api.WithFlushInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	for _, tc := range []struct {
		name    string
		request func(context.Context) error
	}{
		{"OpenContext", func(ctx context.Context) error {
			_, err := bucket.OpenContext(ctx, "storage-context/tables/items/schema.bin")
			return err
		}},
		{"List", func(ctx context.Context) error {
			var failures []error
			for entry, err := range bucket.List(ctx, "storage-context/tables/items/segments") {
				assert.Nil(t, entry)
				failures = append(failures, err)
			}
			require.Len(t, failures, 1)
			return failures[0]
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expired, cancel := context.WithDeadline(ctx, time.Now())
			assert.ErrorIs(t, tc.request(expired), context.DeadlineExceeded, tc.name)
			cancel()

			request, stop := context.WithTimeout(ctx, 3*time.Second)
			arrivals <- stop
			err := tc.request(request)
			stop()
			require.ErrorIs(t, err, context.Canceled, tc.name)
			require.Empty(t, arrivals)
		})
	}

	writeCtx, cancel := context.WithCancel(ctx)
	row, receipt := table.Write(writeCtx, "", func(*api.Row) error { return nil })
	require.NotEmpty(t, row.ID())
	cancel()
	assert.ErrorIs(t, receipt.Wait(), context.Canceled)
	waitCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	require.NoError(t, store.Flush(waitCtx))
	assert.NoError(t, receipt.Wait())
	cancel()
	require.NoError(t, store.Close(ctx))
}

func TestStorageTransportFailures(t *testing.T) {
	var fault requestFault
	_, bucket := storetest.Bucket(t, fault.handle)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/transport", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	readerStore := mustStore(t, "s3://table-test/transport", api.WithBucket(bucket), api.WithRefreshInterval(time.Hour))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	_, receipt := writeValues(ctx, t, table, "", nil)
	require.NoError(t, receipt.Wait())

	fault.fail("", "/segments/", -1)
	err := reader.Refresh(ctx)
	assert.Error(t, err)
	fault.fail("", "/segments/", 1)
	assert.Error(t, reader.Refresh(ctx))
	fault.current.Store(nil)

	_, receipt = writeValues(ctx, t, table, "", nil)
	require.NoError(t, receipt.Wait())
	cancelCtx, cancelRefresh := context.WithCancel(ctx)
	fault.current.Store(&failRequest{path: "/segments/", query: 1, cancel: cancelRefresh})
	err = reader.Refresh(cancelCtx)
	cancelRefresh()
	fault.current.Store(nil)
	assert.ErrorIs(t, err, context.Canceled)

	fault.fail("", "/schema.bin", -1)
	for _, schema := range []api.Schema{nil, testSchema()} {
		_, err = store.Open(ctx, "items", schema)
		assert.Error(t, err)
	}
	fault.current.Store(nil)

	assert.NoError(t, readerStore.Close(ctx))
	assert.NoError(t, store.Close(ctx))
}

func TestOpenFailures(t *testing.T) {
	var fault requestFault
	server, bucket := storetest.Bucket(t, fault.handle)
	ctx := t.Context()

	writeStore := mustStore(t, "s3://table-test/write-fail", api.WithBucket(bucket))
	fault.fail(http.MethodPut, "write-fail/", 0)
	_, err := writeStore.Open(ctx, "items", testSchema())
	assert.Error(t, err)
	fault.current.Store(nil)

	server.PutObject("read-fail/tables/items/schema.bin", storedSchema(t))
	readStore := mustStore(t, "s3://table-test/read-fail", api.WithBucket(bucket))
	fault.fail("", "/schema.bin", -1)
	_, err = readStore.Open(ctx, "items", nil)
	assert.Error(t, err)
	fault.current.Store(nil)

	server.PutObject("bad-list/tables/items/schema.bin", []byte("bad"))
	badList := mustStore(t, "s3://table-test/bad-list", api.WithBucket(bucket))
	_, err = badList.Open(ctx, "items", nil)
	assert.Error(t, err)

	assert.NoError(t, readStore.Close(ctx))
	assert.NoError(t, writeStore.Close(ctx))
	assert.NoError(t, badList.Close(ctx))

}

func TestStorageTimeout(t *testing.T) {
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/timeout", api.WithBucket(bucket))
	mustOpen(context.Background(), t, store, "items", testSchema())
	ctx, cancel := context.WithTimeout(context.Background(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	assert.ErrorIs(t, store.Flush(ctx), context.DeadlineExceeded)
	assert.NoError(t, store.Close(context.Background()))
}

func TestCloseDuringWrite(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := t.Context()
	store := mustStore(t, "s3://table-test/close-write", api.WithBucket(bucket))
	defer func() { assert.NoError(t, store.Close(context.Background())) }()
	items := mustOpen(ctx, t, store, "items", testSchema())
	entered, release := make(chan struct{}), make(chan struct{})
	written := make(chan api.Receipt, 1)
	go func() {
		_, r := items.Write(ctx, "", func(*api.Row) error {
			close(entered)
			<-release
			return nil
		})
		written <- r
	}()
	<-entered
	request, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- store.Close(request) }()
	select {
	case err := <-closed:
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(3 * time.Second):
		t.Error("Close waited for the write callback past its deadline")
	}
	close(release)
	receipt := <-written
	require.NoError(t, store.Close(ctx))
	require.NoError(t, receipt.Wait())
}

package integration

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func BenchmarkBatchIntervals(b *testing.B) {
	for _, interval := range []time.Duration{time.Millisecond, 10 * time.Millisecond, 50 * time.Millisecond} {
		b.Run(interval.String(), func(b *testing.B) {
			server, bucket := testBucket(b)
			store := mustStore(b, "s3://table-test/batch-interval", api.WithBucket(bucket), api.WithFlushInterval(interval))
			ctx := context.Background()
			table := mustOpen(ctx, b, store, "items", testSchema())
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				row, receipt := table.Write(ctx, "", func(row *api.Row) error { return row.Set(scoreField, i) })
				var err error
				switch {
				case row.ID() == "":
					err = receipt.Wait()
				case (i+1)%128 == 0:
					err = store.Flush(ctx)
				}
				if err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			require.NoError(b, store.Flush(ctx))
			b.ReportMetric(float64(len(server.ListObjects("batch-interval/tables/items/segments/")))/float64(b.N), "segments/write")
			require.NoError(b, store.Close(ctx))
		})
	}
}

func TestPendingLimits(t *testing.T) {
	for _, tc := range []struct {
		name         string
		table, store int
	}{
		{"one slot left", 2, 3},
		{"store full", 2, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, bucket := testBucket(t)
			ctx := context.Background()
			opts := []api.Option{api.WithBucket(bucket), api.WithFlushInterval(time.Hour), api.WithPending(tc.table, 0), api.WithStorePending(tc.store, 0)}
			store := mustStore(t, "s3://table-test/pending-limits", opts...)
			first := mustOpen(ctx, t, store, "first", testSchema())
			second := mustOpen(ctx, t, store, "second", testSchema())
			for range tc.table {
				writeValues(ctx, t, first, "", nil)
			}
			_, rejected := first.Write(ctx, "", func(*api.Row) error { return nil })
			assert.ErrorIs(t, rejected.Wait(), api.ErrBackpressure)
			for range tc.store - tc.table {
				writeValues(ctx, t, second, "", nil)
			}
			_, rejected = second.Write(ctx, "", func(*api.Row) error { return nil })
			assert.ErrorIs(t, rejected.Wait(), api.ErrBackpressure)
			require.NoError(t, store.Flush(ctx))
			require.NoError(t, store.Close(ctx))
		})
	}
}

// Opening an unrelated table can take several requests. Existing handles must
// still be able to flush while that handle is being initialized.
func TestFlushDuringOpen(t *testing.T) {
	barrier := newOpenBarrier()
	_, bucket := storetest.Bucket(t, barrier.handle)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	store := mustStore(t, "s3://table-test/flush-open", api.WithBucket(bucket), api.WithFlushInterval(time.Hour), api.WithRefreshInterval(time.Hour))
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items := mustOpen(ctx, t, store, "items", testSchema())

	opened := make(chan error, 1)
	go func() {
		_, err := store.Open(ctx, "more", testSchema())
		opened <- err
	}()
	select {
	case <-barrier.entered:
		defer func() {
			close(barrier.release)
			assert.NoError(t, <-opened)
		}()
	case err := <-opened:
		t.Fatalf("Open returned before loading: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, receipt := writeValues(ctx, t, items, "", nil)
	flush, stop := context.WithTimeout(ctx, time.Second)
	defer stop()
	require.NoError(t, store.Flush(flush))
	require.NoError(t, receipt.Wait())
}

func TestFlushError(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/tests", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	row, receipt := writeValues(ctx, t, table, "", nil)
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, waitReceipt(waitCtx, receipt), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Flush(waitCtx), context.DeadlineExceeded)
	cancel()
	id := row.ID()
	server.DisableErrorSimulation()
	require.NoError(t, receipt.Wait())
	require.NoError(t, store.Flush(ctx))

	other := mustStore(t, "s3://table-test/tests", api.WithBucket(bucket))
	reloaded := mustOpen(ctx, t, other, "items", nil)
	record := mustRead(ctx, t, reloaded, id)
	_, ok := record.Get[string](nameField)
	assert.False(t, ok)
	require.NoError(t, other.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestCloseRetry(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/close-retry", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	_, receipt := writeValues(ctx, t, table, "", nil)
	waitCtx, cancel := context.WithTimeout(ctx, 25*time.Millisecond)
	assert.ErrorIs(t, waitReceipt(waitCtx, receipt), context.DeadlineExceeded)
	assert.ErrorIs(t, store.Close(waitCtx), context.DeadlineExceeded)
	cancel()
	row, rejected := table.Insert(ctx, func(*api.Row) error { return nil })
	assert.Empty(t, row.ID())
	assert.ErrorIs(t, rejected.Wait(), api.ErrClosed)
	server.DisableErrorSimulation()
	require.NoError(t, receipt.Wait())
	assert.NoError(t, store.Close(ctx))
}

func TestPendingLimit(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/limit", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	server.EnableErrorSimulation(mock.ErrorSimulation{InternalErrors: true})
	for range 4096 {
		writeValues(ctx, t, table, "", nil)
	}
	_, rejected := table.Write(ctx, "", func(*api.Row) error { return nil })
	assert.ErrorIs(t, rejected.Wait(), api.ErrBackpressure)
	server.DisableErrorSimulation()
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, store.Close(ctx))
}

func TestReceiptDurable(t *testing.T) {
	lostResponse := storetest.NewLostResponse()
	server, bucket := storetest.Bucket(t, lostResponse.Handle)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/response-loss", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(ctx, t, table, "", nil)
	select {
	case <-lostResponse.Entered:
	case <-time.After(5 * time.Second):
		t.Fatal("upload did not start")
	}
	waitCtx, cancel := context.WithTimeout(ctx, time.Millisecond)
	assert.ErrorIs(t, waitReceipt(waitCtx, receipt), context.DeadlineExceeded)
	assert.Positive(t, table.Stats().PendingWrites)
	cancel()
	close(lostResponse.Release)
	select {
	case <-lostResponse.Lost:
	case <-time.After(5 * time.Second):
		t.Fatal("mock S3 response was not lost")
	}
	assert.Len(t, server.ListObjects("response-loss/tables/items/segments/"), 1)

	waitCtx, cancel = context.WithTimeout(ctx, 5*time.Second)
	require.NoError(t, waitReceipt(waitCtx, receipt))
	segmentWrites := 0
	for _, request := range server.GetRequestLog() {
		if request.Method == http.MethodPut && strings.Contains(request.Path, "/segments/") {
			segmentWrites++
		}
	}
	assert.Equal(t, 2, segmentWrites)
	require.NoError(t, store.Flush(waitCtx))
	cancel()
	readerStore := mustStore(t, "s3://table-test/response-loss", api.WithBucket(bucket))
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	mustRead(ctx, t, reader, row.ID())
	require.NoError(t, readerStore.Close(ctx))
	require.NoError(t, store.Close(ctx))
}

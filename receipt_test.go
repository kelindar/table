package table

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReceiptWait(t *testing.T) {
	receipt := newReceipt()
	close(receipt.done)

	assert.NoError(t, receipt.Wait())
	assert.NoError(t, receipt.Wait())
}

func TestReceiptZero(t *testing.T) {
	var receipt Receipt
	assert.NoError(t, receipt.Wait())
}

func TestReceiptTimeout(t *testing.T) {
	receipt := newReceipt()
	ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
	defer cancel()
	receipt.ctx = ctx

	assert.ErrorIs(t, receipt.Wait(), context.DeadlineExceeded)
	assert.ErrorIs(t, receipt.Wait(), context.DeadlineExceeded)
	select {
	case <-receipt.done:
		assert.Fail(t, "receipt completed before upload")
	default:
	}
	close(receipt.done)
	assert.NoError(t, receipt.Wait())
}

func TestReceiptConcurrent(t *testing.T) {
	receipt := newReceipt()
	var workers sync.WaitGroup
	for range 32 {
		workers.Go(func() {
			copied := receipt
			assert.NoError(t, copied.Wait())
		})
	}
	close(receipt.done)
	workers.Wait()
}

func TestReceiptErrors(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/receipt-errors", WithBucket(bucket), WithFlushInterval(time.Hour), WithMaxValueBytes(4), WithPending(1, 0))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	abort := errors.New("abort")
	for _, test := range []struct {
		name string
		id   string
		edit func(*Row) error
		err  error
	}{
		{name: "nil callback", err: ErrInvalidValue},
		{name: "invalid ID", id: "bad/id", edit: func(*Row) error { return nil }, err: ErrInvalidID},
		{name: "missing row", id: "missing", edit: func(*Row) error { return nil }, err: ErrNotFound},
		{name: "callback error", edit: func(*Row) error { return abort }, err: abort},
		{name: "field error", edit: func(row *Row) error { return row.Set("missing", "x") }, err: ErrInvalidValue},
		{name: "value limit", edit: func(row *Row) error { return row.Set("name", "oversized") }, err: ErrTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			row, receipt := table.Write(ctx, test.id, test.edit)
			assert.Empty(t, row.ID())
			assert.ErrorIs(t, receipt.Wait(), test.err)
			assert.ErrorIs(t, receipt.Wait(), test.err)
			assert.Zero(t, table.pending)
			assert.Empty(t, table.records)
		})
	}

	t.Run("error before canceled wait", func(t *testing.T) {
		request, cancel := context.WithCancel(ctx)
		_, receipt := table.Insert(request, func(*Row) error { return abort })
		cancel()
		assert.ErrorIs(t, receipt.Wait(), abort)
	})
	t.Run("canceled admission", func(t *testing.T) {
		request, cancel := context.WithCancel(ctx)
		cancel()
		_, receipt := table.Insert(request, func(*Row) error { t.Fatal("callback after cancellation"); return nil })
		assert.ErrorIs(t, receipt.Wait(), context.Canceled)
		assert.ErrorIs(t, table.Delete(request, "missing").Wait(), context.Canceled)
		assert.ErrorIs(t, table.Restore(request, "missing").Wait(), context.Canceled)
	})
	assert.ErrorIs(t, table.Delete(ctx, "missing").Wait(), ErrNotFound)
	assert.ErrorIs(t, table.Restore(ctx, "missing").Wait(), ErrNotFound)
	t.Run("backpressure", func(t *testing.T) {
		first, _ := table.Insert(ctx, func(row *Row) error { return row.Set("name", "ok") })
		require.NotEmpty(t, first.ID())
		row, receipt := table.Insert(ctx, func(*Row) error { t.Fatal("callback after queue filled"); return nil })
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, receipt.Wait(), ErrBackpressure)
		assert.Equal(t, 1, table.pending)
	})
}

func TestReceiptCancellation(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/receipt-cancellation", WithBucket(bucket), WithFlushInterval(time.Hour))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table, err := store.Open(ctx, "items", testSchema())
	require.NoError(t, err)
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	created, receipt := table.Insert(request, func(row *Row) error { return row.Set("name", "notebook") })
	require.NotEmpty(t, created.ID())
	cancel()
	assert.ErrorIs(t, receipt.Wait(), context.Canceled)
	row, err := table.Read(ctx, created.ID())
	require.NoError(t, err)
	name, ok := row.Get[string]("name")
	assert.True(t, ok)
	assert.Equal(t, "notebook", name)

	drain, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	require.NoError(t, store.Flush(drain))
	assert.NoError(t, receipt.Wait())
	_, unchanged := table.Write(ctx, created.ID(), func(*Row) error { return nil })
	assert.NoError(t, unchanged.Wait())
	assert.Zero(t, table.pending)
}

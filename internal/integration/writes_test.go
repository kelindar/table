package integration

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestWriteSnapshot(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/owned-row", api.WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", testSchema())
	var retained *api.Row
	created, receipt := table.Write(ctx, "", func(row *api.Row) error {
		retained = row
		if err := row.Set(nameField, "original"); err != nil {
			return err
		}
		return row.Set(scoreField, 1)
	})
	require.NotEmpty(t, created.ID())
	require.NoError(t, created.Set(nameField, "outside"))
	require.NoError(t, receipt.Wait())
	readerStore := mustStore(t, "s3://table-test/owned-row", api.WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, readerStore.Close(ctx)) })
	reader := mustOpen(ctx, t, readerStore, "items", nil)
	stored := mustRead(ctx, t, reader, created.ID())
	raw, err := stored.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":1}`, string(raw))
	require.NoError(t, created.Set(nameField, "original"))

	updated, receipt := table.Write(ctx, created.ID(), func(row *api.Row) error {
		name, ok := row.Get[string](nameField)
		if !ok || name != "original" {
			return api.ErrInvalidValue
		}
		return row.Set(scoreField, 4)
	})
	require.NoError(t, receipt.Wait())
	name, ok := updated.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "original", name)
	score, ok := updated.Get[int](scoreField)
	assert.True(t, ok)
	assert.Equal(t, 4, score)
	raw, err = updated.MarshalJSON()
	require.NoError(t, err)
	assert.JSONEq(t, `{"name":"original","score":4}`, string(raw))

	require.NoError(t, retained.Set(nameField, "outside"))
	name, ok = created.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "original", name)
	require.NoError(t, store.Close(ctx))
}

func TestConcurrentCreation(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := t.Context()
	open := func(schema api.Schema) *api.Table {
		t.Helper()
		store, err := api.New("s3://table-test/shared-id", api.WithBucket(bucket), api.WithRefreshInterval(time.Hour))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		items, err := store.Open(ctx, "items", schema)
		require.NoError(t, err)
		return items
	}
	left, right := open(testSchema()), open(nil)
	const id = "shared"
	var writers sync.WaitGroup
	for items, edit := range map[*api.Table]func(*api.Row) error{
		left:  func(row *api.Row) error { return row.Set(nameField, "book") },
		right: func(row *api.Row) error { return row.Set(scoreField, 42) },
	} {
		writers.Go(func() {
			row, receipt := items.Write(ctx, id, edit)
			assert.NoError(t, receipt.Wait())
			assert.Equal(t, id, row.ID())
		})
	}
	writers.Wait()

	for _, items := range []*api.Table{left, right} {
		require.NoError(t, items.Refresh(ctx))
		checkSharedWrite(ctx, t, items, id)
	}
	// Compact through a third store so both original writers stay open.
	compactor := mustStore(t, "s3://table-test/shared-id", api.WithBucket(bucket))
	mustOpen(ctx, t, compactor, "items", nil)
	require.NoError(t, compactor.Close(ctx))
	require.True(t, server.ObjectExists("shared-id/tables/items/checkpoint.bin"))
	checkSharedWrite(ctx, t, open(nil), id)

	// Retrying a visible row must only update fields, even if another
	// writer has deleted it since our last refresh.
	require.NoError(t, right.Delete(ctx, id).Wait())
	_, retry := writeValues(ctx, t, left, id, map[string]any{nameField: "book"})
	require.NoError(t, retry.Wait())
	require.NoError(t, left.Refresh(ctx))
	_, err := left.Read(ctx, id)
	assert.ErrorIs(t, err, api.ErrNotFound)
}

func TestReceiptErrors(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := api.New("s3://table-test/receipt-errors", api.WithBucket(bucket), api.WithFlushInterval(time.Hour), api.WithMaxValueBytes(4), api.WithPending(1, 0))
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	abort := errors.New("abort")
	for _, test := range []struct {
		name string
		id   string
		edit func(*api.Row) error
		err  error
	}{
		{name: "nil callback", err: api.ErrInvalidValue},
		{name: "invalid ID", id: "bad/id", edit: func(*api.Row) error { return nil }, err: api.ErrInvalidID},
		{name: "new ID callback error", id: "missing", edit: func(*api.Row) error { return abort }, err: abort},
		{name: "callback error", edit: func(*api.Row) error { return abort }, err: abort},
		{name: "field error", edit: func(row *api.Row) error { return row.Set("missing", "x") }, err: api.ErrInvalidValue},
		{name: "value limit", edit: func(row *api.Row) error { return row.Set(nameField, "oversized") }, err: api.ErrTooLarge},
	} {
		t.Run(test.name, func(t *testing.T) {
			row, receipt := table.Write(ctx, test.id, test.edit)
			assert.Empty(t, row.ID())
			assert.ErrorIs(t, receipt.Wait(), test.err)
			assert.ErrorIs(t, receipt.Wait(), test.err)
			assert.Zero(t, table.Stats().PendingWrites)
			assert.Zero(t, table.Stats().Rows)
		})
	}

	t.Run("error before canceled wait", func(t *testing.T) {
		request, cancel := context.WithCancel(ctx)
		_, receipt := table.Insert(request, func(*api.Row) error { return abort })
		cancel()
		assert.ErrorIs(t, receipt.Wait(), abort)
	})
	t.Run("canceled admission", func(t *testing.T) {
		request, cancel := context.WithCancel(ctx)
		cancel()
		_, receipt := table.Insert(request, func(*api.Row) error { t.Fatal("callback after cancellation"); return nil })
		assert.ErrorIs(t, receipt.Wait(), context.Canceled)
		assert.ErrorIs(t, table.Delete(request, "missing").Wait(), context.Canceled)
		assert.ErrorIs(t, table.Restore(request, "missing").Wait(), context.Canceled)
	})
	assert.ErrorIs(t, table.Delete(ctx, "missing").Wait(), api.ErrNotFound)
	assert.ErrorIs(t, table.Restore(ctx, "missing").Wait(), api.ErrNotFound)
	t.Run("backpressure", func(t *testing.T) {
		first, _ := table.Insert(ctx, func(row *api.Row) error { return row.Set(nameField, "ok") })
		require.NotEmpty(t, first.ID())
		row, receipt := table.Insert(ctx, func(*api.Row) error { t.Fatal("callback after queue filled"); return nil })
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, receipt.Wait(), api.ErrBackpressure)
		assert.Equal(t, 1, table.Stats().PendingWrites)
	})
}

func TestReceiptCancellation(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/receipt-cancellation", api.WithBucket(bucket), api.WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
	table := mustOpen(ctx, t, store, "items", testSchema())
	request, cancel := context.WithCancel(ctx)
	defer cancel()
	created, receipt := table.Insert(request, func(row *api.Row) error { return row.Set(nameField, "notebook") })
	require.NotEmpty(t, created.ID())
	cancel()
	assert.ErrorIs(t, receipt.Wait(), context.Canceled)
	row := mustRead(ctx, t, table, created.ID())
	name, ok := row.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "notebook", name)

	drain, stop := context.WithTimeout(ctx, 3*time.Second)
	defer stop()
	require.NoError(t, store.Flush(drain))
	assert.NoError(t, receipt.Wait())
	_, unchanged := table.Write(ctx, created.ID(), func(*api.Row) error { return nil })
	assert.NoError(t, unchanged.Wait())
	assert.Zero(t, table.Stats().PendingWrites)
}

func TestWriteNoop(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/noop", api.WithBucket(bucket), api.WithFlushInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	row, receipt := writeValues(ctx, t, table, "", map[string]any{nameField: "same"})
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, receipt.Wait())
	baseline := len(server.ListObjects("noop/tables/items/segments/"))

	unchanged, receipt := table.Write(ctx, row.ID(), func(*api.Row) error { return nil })
	require.NoError(t, receipt.Wait())
	assert.Zero(t, receipt)
	assert.Equal(t, row.ID(), unchanged.ID())
	value, ok := unchanged.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "same", value)
	require.NoError(t, store.Flush(ctx))
	assert.Equal(t, baseline, len(server.ListObjects("noop/tables/items/segments/")))

	var retained *api.Row
	unchanged, receipt = table.Write(ctx, row.ID(), func(row *api.Row) error {
		retained = row
		return row.UnmarshalJSON([]byte(`{"name":"same"}`))
	})
	require.NoError(t, receipt.Wait())
	assert.Zero(t, receipt)
	require.NoError(t, retained.Set(nameField, "outside"))
	value, ok = unchanged.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "same", value)

	for i, tc := range []struct {
		id   string
		edit func(*api.Row) error
	}{
		{row.ID(), func(row *api.Row) error { return row.Set(nameField, "same") }},
		{row.ID(), func(row *api.Row) error {
			if err := row.Set(nameField, "same"); err != nil {
				return err
			}
			return row.UnmarshalJSON([]byte(`{"name":"same"}`))
		}},
		{"", func(*api.Row) error { return nil }},
	} {
		written, receipt := table.Write(ctx, tc.id, tc.edit)
		require.NotEmpty(t, written.ID())
		require.NotZero(t, receipt)
		require.NoError(t, store.Flush(ctx))
		assert.Equal(t, baseline+i+1, len(server.ListObjects("noop/tables/items/segments/")))
	}
	require.NoError(t, store.Close(ctx))
}

func TestCoordinatorCancel(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	store := mustStore(t, "s3://table-test/coordinator-cancel", api.WithBucket(bucket), api.WithRefreshInterval(time.Hour))
	table := mustOpen(ctx, t, store, "items", testSchema())
	entered, release := make(chan struct{}), make(chan struct{})
	first := make(chan error, 1)
	go func() {
		_, receipt := table.Write(ctx, "", func(*api.Row) error {
			close(entered)
			<-release
			return nil
		})
		first <- receipt.Wait()
	}()
	<-entered
	request, cancelRequest := context.WithCancel(ctx)
	second := make(chan error, 1)
	called := make(chan struct{}, 1)
	go func() {
		_, receipt := table.Write(request, "", func(*api.Row) error {
			called <- struct{}{}
			return nil
		})
		second <- receipt.Wait()
	}()
	cancelRequest()
	select {
	case err := <-second:
		assert.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Error("canceled writer waited for the active callback")
	}
	close(release)
	require.NoError(t, <-first)
	assert.Empty(t, called)
	require.NoError(t, store.Close(ctx))
	assert.Zero(t, table.Stats().PendingWrites)
	assert.Zero(t, table.Stats().PendingBytes)
}

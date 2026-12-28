package table

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/kelindar/table/internal/column"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTableEach(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store := mustStore(t, "s3://table-test/query", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", Schema{
		nameField:  textType,
		scoreField: realType,
	})
	created, receipt := writeValues(t, table, ctx, "", map[string]any{nameField: "one", scoreField: 3.5})
	require.NoError(t, receipt.Wait())
	id := created.ID()

	var seen int
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
		assert.Equal(t, id, row.ID())
		name, ok := row.Get[string](nameField)
		assert.True(t, ok)
		assert.Equal(t, "one", name)
		require.NoError(t, row.Set(nameField, "changed"))
		name, ok = row.Get[string](nameField)
		assert.True(t, ok)
		assert.Equal(t, "changed", name)
	}
	assert.Equal(t, 1, seen)

	unchanged := mustRead(ctx, t, table, id)
	name, ok := unchanged.Get[string](nameField)
	assert.True(t, ok)
	assert.Equal(t, "one", name)

	checkCanceledScan(ctx, t, table)

	receipt = table.Delete(ctx, id)
	require.NoError(t, receipt.Wait())
	seen = 0
	for _, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
	}
	assert.Zero(t, seen)
	require.NoError(t, store.Close(ctx))
}

type scanStore struct {
	objectStore
	err error
}

func (s scanStore) ReadVersion(context.Context, string) ([]byte, string, error) {
	return nil, "", s.err
}

func TestEachWake(t *testing.T) {
	_, bucket := testBucket(t)
	ctx := context.Background()
	store, err := New("s3://table-test/scan-errors", WithBucket(bucket), WithRefreshInterval(time.Hour))
	require.NoError(t, err)
	original := store.storage
	t.Cleanup(func() {
		store.storage = original
		assert.NoError(t, store.Close(ctx))
	})
	table := mustOpen(ctx, t, store, "items", testSchema())
	_, receipt := writeValues(t, table, ctx, "", map[string]any{nameField: "present"})
	require.NoError(t, receipt.Wait())
	hibernateTable(ctx, t, table)

	failure := errors.New("storage unavailable")
	store.storage = scanStore{objectStore: original, err: failure}
	seen := 0
	for row, err := range table.Each(ctx) {
		seen++
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, err, failure)
	}
	assert.Equal(t, 1, seen)
	assert.NoError(t, ctx.Err())

	store.storage = original
	seen = 0
	for row, err := range table.Each(ctx) {
		require.NoError(t, err)
		assert.NotEmpty(t, row.ID())
		seen++
	}
	assert.Equal(t, 1, seen)
}

func TestEachCancellation(t *testing.T) {
	table := benchmarkReadTable()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	rows, failures := 0, 0
	for row, err := range table.Each(ctx) {
		if err != nil {
			failures++
			assert.Empty(t, row.ID())
			assert.ErrorIs(t, err, context.Canceled)
			continue
		}
		rows++
		cancel()
	}
	assert.Equal(t, 1, rows)
	assert.Equal(t, 1, failures)
}

func TestEachBreak(t *testing.T) {
	table := benchmarkReadTable()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	seen := 0
	for _, err := range table.Each(ctx) {
		require.NoError(t, err)
		seen++
		cancel()
		break
	}
	assert.Equal(t, 1, seen)
	_, err := table.Read(context.Background(), "row-0000")
	assert.NoError(t, err)
}

func checkCanceledScan(ctx context.Context, t *testing.T, table *Table) {
	t.Helper()
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	seen := 0
	for row, err := range table.Each(canceled) {
		assert.Empty(t, row.ID())
		assert.ErrorIs(t, err, context.Canceled)
		seen++
	}
	assert.Equal(t, 1, seen)
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

	canceled, cancel = context.WithCancel(ctx)
	for _, err := range table.Each(canceled) {
		if err != nil {
			assert.ErrorIs(t, err, context.Canceled)
			break
		}
		cancel()
	}
	cancel()
	assert.ErrorIs(t, canceled.Err(), context.Canceled)

}

func TestDirectScan(t *testing.T) {
	items := benchmarkReadTable()
	items.initColumns()
	reader := RowReader{doc: new(jsonField)}
	var scratch any
	q := &column.Seek{Reader: &reader, Scratch: &scratch}
	ctx := context.WithValue(t.Context(), column.SeekKey{}, q)
	for _, tc := range []struct {
		name string
		size int
	}{{"early close", 1}, {"reuse", 1024}} {
		t.Run(tc.name, func(t *testing.T) {
			next, release, err := items.Cursor(ctx)
			require.NoError(t, err)
			require.Nil(t, next)
			for range tc.size {
				require.True(t, q.NextDirect())
				require.Empty(t, reader.row.data)
				require.Empty(t, reader.doc.name)
				reader.doc.name = "prior"
				reader.row.data = []byte{1}
			}
			release()
			c, ok := scratch.(*directCursor)
			require.True(t, ok)
			require.Nil(t, c.reader)
			require.Zero(t, c.scan)
		})
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, _, err := items.Cursor(canceled)
	require.ErrorIs(t, err, context.Canceled)
}

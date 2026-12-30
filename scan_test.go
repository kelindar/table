package table

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table/internal/codec"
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
	q := &column.Seek{Context: t.Context(), Reader: &reader}
	for _, tc := range []struct {
		name string
		size int
	}{{"early close", 1}, {"reuse", 1024}} {
		t.Run(tc.name, func(t *testing.T) {
			next, release, err := items.Cursor(q)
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
			c, ok := q.Scratch.(*directCursor)
			require.True(t, ok)
			require.Nil(t, c.reader)
			require.Zero(t, c.scan)
		})
	}
	canceled, cancel := context.WithCancel(q.Context)
	cancel()
	q.Context = canceled
	_, _, err := items.Cursor(q)
	require.ErrorIs(t, err, context.Canceled)
}

const emptyNameID = "row-0001"

func TestTextCursor(t *testing.T) {
	items := benchmarkReadTable()
	set := func(id, doc string) {
		r := items.records[id]
		r.Payload = codec.Compress([]byte(doc))
		items.records[id] = r
	}
	set("row-0000", `{"score":0}`)
	set(emptyNameID, `{"name":""}`)
	items.initColumns()
	open := func() (*column.Seek, *RowReader, func()) {
		t.Helper()
		r := new(RowReader)
		q := &column.Seek{Context: t.Context(), Reader: r, AggregateText: nameField}
		_, finish, err := items.Cursor(q)
		require.NoError(t, err)
		return q, r, finish
	}
	_, _, cold := open()
	cold()
	first, _, stop := open()
	require.True(t, first.NextDirect())
	other, rr, release := open()
	require.True(t, other.NextDirect())
	require.Nil(t, rr.text)
	release()
	stop()
	require.Nil(t, first.Cache.Text[nameField].Ends)
	for range 2 {
		q, r, finish := open()
		checkTextScan(t, q, r)
		finish()
		require.NotNil(t, q.Cache.Text[nameField])
		require.Nil(t, r.text)
	}
	items.view.Store(nil)
	set("row-0000", `{"name":"`+strings.Repeat("x", 33000)+`"}`)
	_, _, cold = open()
	cold()
	q, _, finish := open()
	for q.NextDirect() {
	}
	finish()
	require.Contains(t, q.Cache.Text, nameField)
	require.Nil(t, q.Cache.Text[nameField])
}

func checkTextScan(t *testing.T, q *column.Seek, r *RowReader) {
	t.Helper()
	n := 0
	for q.NextDirect() {
		n++
		want := r.ID()
		valid := want != "row-0000"
		if !valid || want == emptyNameID {
			want = ""
		}
		v, ok := r.BorrowText(nameField)
		require.Equal(t, want, v)
		require.Equal(t, valid, ok)
		v, ok = r.Get[string](nameField)
		require.Equal(t, want, v)
		require.Equal(t, valid, ok)
	}

	require.Equal(t, 1024, n)
}

func TestTextCapacity(t *testing.T) {
	cache := &column.ScanCache{Rows: 1_000_000, Text: map[string]*column.Text{"first": nil, "nextColumn": nil}}
	require.Equal(t, 8<<20, textCapacity(cache))
	first := &column.Text{}
	first.Ends, first.Data = []uint32{}, make([]byte, 0, 4<<20)
	cache.Text["first"] = first
	require.Equal(t, 12<<20, textCapacity(cache))
	cache.Rows += 500_000
	require.Equal(t, (12<<20)-4_000_000, textCapacity(cache))
	cache.Text["first"] = nil
	require.Equal(t, (8<<20)-2_000_000, textCapacity(cache))
}

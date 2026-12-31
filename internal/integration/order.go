package integration

import (
	"context"
	"fmt"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/column"
	"github.com/kelindar/table/internal/row"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func orderedTable(t testing.TB) *api.Table {
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	s := mustStore(t, "s3://table-test/order", api.WithBucket(bucket), api.WithoutWAL(), api.WithPending(20000, 1<<28), api.WithRefreshInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
	return mustOpen(t.Context(), t, s, "items", api.Schema{"n": "INTEGER", nameField: textType})
}

// Read the order through each scan's private projection and reader.
func orderedIDs(ctx context.Context, table *api.Table, params *column.Seek) (func() (string, bool), func(), error) {
	var reader api.RowReader
	q := *params
	q.Context, q.Reader = ctx, &reader
	_, release, err := table.Cursor(&q)
	if err != nil || release == nil {
		return nil, nil, err
	}
	return func() (string, bool) {
		if !q.NextDirect() {
			return "", false
		}
		return reader.ID(), true
	}, release, nil
}

// Reopening a complete block tests order and projection against stored columns.
func packedTable(t *testing.T) *api.Table {
	server, bucket := testBucket(t)
	server.SetRequestLogging(false)
	ctx := t.Context()
	open := func() *api.Store {
		return mustStore(t, "s3://table-test/packed", api.WithBucket(bucket), api.WithoutWAL(), api.WithRefreshInterval(time.Hour))
	}
	writer := open()
	items := mustOpen(ctx, t, writer, "items", testSchema())
	for i := range row.BlockRows {
		id := fmt.Sprintf("row-%04d", i)
		writeValues(ctx, t, items, id, map[string]any{nameField: id, scoreField: i})
	}
	require.NoError(t, writer.Close(ctx))
	reader := open()
	t.Cleanup(func() { assert.NoError(t, reader.Close(context.Background())) })
	return mustOpen(ctx, t, reader, "items", testSchema())
}

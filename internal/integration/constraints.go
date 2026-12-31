package integration

import (
	"context"
	"testing"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func editableRow(t testing.TB, fields api.Schema) api.Row {
	t.Helper()
	_, bucket := testBucket(t)
	store := mustStore(t, "s3://table-test/edits", api.WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
	items := mustOpen(t.Context(), t, store, "items", fields)
	row, receipt := items.Insert(t.Context(), func(*api.Row) error { return nil })
	require.NoError(t, receipt.Wait())
	return row
}

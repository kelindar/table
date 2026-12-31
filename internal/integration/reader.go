package integration

import (
	"context"
	"testing"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	integerType = "INTEGER"
	booleanType = "BOOLEAN"
	jsonType    = "JSON"
	blobType    = "BLOB"
	blobField   = "data"
	valueField  = "value"
)

func limitedRow(t *testing.T, fields api.Schema, limit int) api.Row {
	t.Helper()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/limits", api.WithBucket(bucket), api.WithMaxValueBytes(limit))
	t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
	items := mustOpen(t.Context(), t, s, "items", fields)
	r, receipt := writeValues(t.Context(), t, items, "", nil)
	require.NoError(t, s.Flush(t.Context()))
	require.NoError(t, receipt.Wait())
	return r
}

package integration

import (
	"context"
	"testing"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Use the stored representation so reads exercise decoding rather than staged edits.
func storedRow(t *testing.T, fields api.Schema, doc string) api.Row {
	t.Helper()
	ctx := t.Context()
	_, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/reader", api.WithBucket(bucket))
	t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
	items := mustOpen(ctx, t, s, "items", fields)
	r, receipt := items.Insert(ctx, func(r *api.Row) error { return r.UnmarshalJSON([]byte(doc)) })
	require.NoError(t, s.Flush(ctx))
	require.NoError(t, receipt.Wait())
	return mustRead(ctx, t, items, r.ID())
}

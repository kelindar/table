package integration

import (
	"context"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	nameField  = "name"
	scoreField = "score"
	textType   = "TEXT"
	realType   = "REAL"
)

func testSchema() api.Schema {
	return api.Schema{nameField: textType, scoreField: realType}
}

func openShardStore(t *testing.T, url string) (*api.Store, *api.Table) {
	t.Helper()
	s := mustStore(t, "s3://table-test/sharded", api.WithBucket(testBucketAt(url)), api.WithMaxObjectBytes(512), api.WithRefreshInterval(time.Hour), api.WithFlushInterval(time.Hour))
	t.Cleanup(func() { assert.NoError(t, s.Close(context.Background())) })
	return s, mustOpen(t.Context(), t, s, "items", testSchema())
}

func openShards(t *testing.T, url string) *api.Table {
	t.Helper()
	_, items := openShardStore(t, url)
	return items
}

func checkScores(ctx context.Context, t *testing.T, items *api.Table, want map[string]int64) {
	t.Helper()
	seen := 0
	for row, err := range items.Each(ctx) {
		require.NoError(t, err)
		expected, exists := want[row.ID()]
		require.True(t, exists, "unexpected row %s", row.ID())
		score, ok := row.Get[int64]("score")
		require.True(t, ok)
		require.Equal(t, expected, score, "row %s, differing bits %x", row.ID(), expected^score)
		seen++
	}
	require.Equal(t, len(want), seen)
}

// Read back a real schema object so corruption tests follow the current wire format.
func storedSchema(t *testing.T) []byte {
	t.Helper()
	server, bucket := testBucket(t)
	s := mustStore(t, "s3://table-test/fixture", api.WithBucket(bucket))
	mustOpen(t.Context(), t, s, "items", testSchema())
	require.NoError(t, s.Close(t.Context()))
	obj, ok := server.GetObject("fixture/tables/items/schema.bin")
	require.True(t, ok)
	return obj.Content
}

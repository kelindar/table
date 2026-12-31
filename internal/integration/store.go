// Package integration exercises table through its public API against mock S3.
package integration

import (
	"context"
	"testing"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	api "github.com/kelindar/table"
	"github.com/stretchr/testify/require"
)

func mustStore(t testing.TB, location string, opts ...api.Option) *api.Store {
	t.Helper()
	store, err := api.New(location, opts...)
	require.NoError(t, err, "creating store %s", location)
	return store
}

func mustOpen(ctx context.Context, t testing.TB, store *api.Store, name string, schema api.Schema) *api.Table {
	t.Helper()
	table, err := store.Open(ctx, name, schema)
	require.NoError(t, err, "opening table %s", name)
	return table
}

func mustRead(ctx context.Context, t testing.TB, table *api.Table, id string) api.Row {
	t.Helper()
	row, err := table.Read(ctx, id)
	require.NoError(t, err, "reading row %s", id)
	return row
}

func testBucket(t testing.TB) (*mock.Server, *s3.Bucket) {
	t.Helper()
	server := mock.New("table-test", "us-east-1")
	t.Cleanup(server.Close)
	return server, testBucketAt(server.URL())
}

func testBucketAt(url string) *s3.Bucket {
	key := aws.DeriveKey(url, "access", "secret", "us-east-1", "s3")
	return s3.NewBucket(key, "table-test")
}

package table

import (
	"context"
	"io/fs"
	"path"
	"testing"

	"github.com/kelindar/table/internal/codec"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStorageSchemaObjects(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	schema := testSchema()
	valid, err := codec.Pack(objectSchema, schema)
	require.NoError(t, err)
	server.PutObject("legacy/tables/items/schema.bin", valid)
	store := mustStore(t, "s3://table-test/legacy", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", nil)
	assert.Equal(t, "items", table.ID())

	bad, err := codec.Pack(objectSchema, schema)
	require.NoError(t, err)
	bad[10]++
	server.PutObject("bad/tables/items/schema.bin", bad)
	badStore := mustStore(t, "s3://table-test/bad", WithBucket(bucket))
	_, err = badStore.Open(ctx, "items", schema)
	assert.Error(t, err)
	data, err := badStore.storage.Read(ctx, badStore.key("items", "schema.bin"))
	require.NoError(t, err)
	assert.Equal(t, bad, data)

	assert.NoError(t, store.Close(ctx))
}

func TestStorageSchemaPath(t *testing.T) {
	server, bucket := testBucket(t)
	ctx := context.Background()
	schema := testSchema()
	data, err := codec.Pack(objectSchema, schema)
	require.NoError(t, err)
	server.PutObject("listing/tables/items/schemas/schema.bin", data)
	server.PutObject("listing/tables/items/schemas/nested/file.bin", data)
	store := mustStore(t, "s3://table-test/listing", WithBucket(bucket))
	_, err = store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	server.PutObject("listing/tables/items/schema.bin", data)
	table := mustOpen(ctx, t, store, "items", nil)
	assert.Equal(t, schema, table.Schema())

	entries, err := fs.ReadDir(bucket, path.Join("listing", "tables", "items", "schemas"))
	require.NoError(t, err)
	assert.NotEmpty(t, entries)
	assert.NoError(t, store.Close(ctx))
}

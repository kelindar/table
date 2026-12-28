package table

import (
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"maps"
	"os"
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
	valid := mustPackSchema(t, schema)
	server.PutObject("schema/tables/items/schema.bin", valid)
	store := mustStore(t, "s3://table-test/schema", WithBucket(bucket))
	table := mustOpen(ctx, t, store, "items", nil)
	assert.Equal(t, "items", table.ID())

	bad := mustPackSchema(t, schema)
	bad[10]++
	server.PutObject("bad/tables/items/schema.bin", bad)
	badStore := mustStore(t, "s3://table-test/bad", WithBucket(bucket))
	_, err := badStore.Open(ctx, "items", schema)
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
	data := mustPackSchema(t, schema)
	server.PutObject("listing/tables/items/schemas/schema.bin", data)
	server.PutObject("listing/tables/items/schemas/nested/file.bin", data)
	store := mustStore(t, "s3://table-test/listing", WithBucket(bucket))
	_, err := store.Open(ctx, "items", nil)
	assert.ErrorIs(t, err, ErrNotFound)
	server.PutObject("listing/tables/items/schema.bin", data)
	table := mustOpen(ctx, t, store, "items", nil)
	assert.Equal(t, schema, table.Schema())

	entries, err := fs.ReadDir(bucket, path.Join("listing", "tables", "items", "schemas"))
	require.NoError(t, err)
	assert.NotEmpty(t, entries)
	assert.NoError(t, store.Close(ctx))
}

// Frozen S3 objects captured with the released writers. v0.7.0 upgraded a
// v0.1.0 dataset, while v0.7.1 created a new table.
func TestReleasedStorage(t *testing.T) {
	for _, release := range []string{"v0.7.0", "v0.7.1"} {
		t.Run(release, func(t *testing.T) {
			checkReleasedStorage(t, release)
		})
	}
}

func checkReleasedStorage(t *testing.T, release string) {
	t.Helper()
	var fixture struct {
		Objects map[string][]byte
		Scores  map[string]int64
		ID      string
	}
	data, err := os.ReadFile("testdata/" + release + ".json")
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(data, &fixture))
	ctx := t.Context()
	server, _ := testBucket(t)
	server.SetRequestLogging(false)
	for key, data := range fixture.Objects {
		server.PutObject(key, data)
	}
	deleted := maps.Clone(fixture.Scores)
	delete(deleted, fixture.ID)
	live := maps.Clone(fixture.Scores)
	live[fixture.ID] = 777
	check := func(items *Table) {
		t.Helper()
		checkScores(t, ctx, items, live)
		first := historical(t, items, 1)
		checkScores(t, ctx, first, fixture.Scores)
		// The migrated dataset includes a separate name edit before the first pin.
		for _, view := range []*Table{first, items} {
			row, err := view.Read(ctx, fixture.ID)
			require.NoError(t, err)
			name, ok := row.Get[string]("name")
			require.Equal(t, release == "v0.7.0", ok)
			if ok {
				require.Equal(t, "original", name)
			}
		}
		_, err := items.Version(ctx, 2)
		require.ErrorIs(t, err, ErrNotFound)
		checkScores(t, ctx, historical(t, items, 3), deleted)
	}
	items := openShards(t, server.URL())
	require.Zero(t, items.store.Stats().Puts)
	check(items)
	require.Equal(t, Version(4), pin(t, items))
	require.NoError(t, items.compact(ctx))
	reopened := openShards(t, server.URL())
	check(reopened)
	checkScores(t, ctx, historical(t, reopened, 4), live)
}

func TestOldMetadata(t *testing.T) {
	const schemaKey, rootKey = "schema.bin", "checkpoint.bin"
	for _, tc := range []struct {
		key string
		tag byte
	}{
		{schemaKey, 1}, {schemaKey, 6}, {schemaKey, 17},
		{rootKey, 4}, {rootKey, 6}, {rootKey, 8}, {rootKey, 11},
	} {
		t.Run(fmt.Sprintf("%s/%d", tc.key, tc.tag), func(t *testing.T) {
			server, bucket := testBucket(t)
			store := mustStore(t, "s3://table-test/old", WithBucket(bucket))
			defer func() { assert.NoError(t, store.Close(t.Context())) }()
			server.PutObject(store.key("items", schemaKey), mustPackSchema(t, testSchema()))
			data, err := codec.Pack(tc.tag, "old")
			require.NoError(t, err)
			key := store.key("items", tc.key)
			server.PutObject(key, data)
			_, err = store.Open(t.Context(), "items", nil)
			require.ErrorContains(t, err, "v0.7.1")
			data[len(data)-1]++
			server.PutObject(key, data)
			_, err = store.Open(t.Context(), "items", nil)
			require.Error(t, err)
			assert.NotContains(t, err.Error(), "v0.7.1")
			assert.Zero(t, store.Stats().Puts)
			assert.Zero(t, store.Stats().Deletes)
		})
	}
}

package table

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnection(t *testing.T) {
	t.Run("override", func(t *testing.T) {
		_, bucket := testBucket(t)
		for _, tc := range []struct {
			location string
			prefix   string
		}{
			{"s3://table-test", ""},
			{"s3://table-test/", ""},
			{"s3://table-test/inventory/items/", "inventory/items"},
		} {
			connected, prefix, err := connect(tc.location, bucket)
			require.NoError(t, err)
			assert.Same(t, bucket, connected)
			assert.Equal(t, tc.prefix, prefix)
		}
	})

	t.Run("invalid", func(t *testing.T) {
		for _, location := range []string{
			"", "table-test", "https://table-test/items", "s3:///items",
			"s3://table-test:9000/items", "s3://access:secret@table-test/items",
			"s3://table-test/items?region=us-east-1", "s3://table-test/items#fragment",
			"s3://table-test/a/../b", "s3://table-test/a//b", "s3://table-test/%ZZ",
		} {
			t.Run(location, func(t *testing.T) {
				_, _, err := connect(location, nil)
				assert.Error(t, err)
			})
		}
	})

	t.Run("ambient", func(t *testing.T) {
		server, _ := testBucket(t)
		t.Setenv("AWS_ACCESS_KEY_ID", "access")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
		t.Setenv("AWS_REGION", "us-east-1")
		t.Setenv("AWS_SESSION_TOKEN", "")
		t.Setenv("AWS_ROLE_ARN", "")
		t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
		t.Setenv("S3_ENDPOINT", server.URL())
		ctx := context.Background()
		store, err := New("s3://table-test/ambient")
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(ctx)) })
		table, err := store.Create(ctx, "items", Schema{"name": TypeText})
		require.NoError(t, err)
		row, receipt, err := table.Write(ctx, "", func(row *Row) error {
			return row.Set("name", "notebook")
		})
		require.NoError(t, err)
		require.NoError(t, receipt.Wait(ctx))

		other, err := New("s3://table-test/ambient")
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, other.Close(ctx)) })
		opened, err := other.Open(ctx, "items")
		require.NoError(t, err)
		loaded, found, err := opened.Read(ctx, row.ID())
		require.NoError(t, err)
		assert.True(t, found)
		name, ok := loaded.Get[string]("name")
		assert.True(t, ok)
		assert.Equal(t, "notebook", name)
	})
}

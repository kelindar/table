package store

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestConnection(t *testing.T) {
	t.Run("override", func(t *testing.T) {
		bucket := testStore(t, 1024).bucket
		for _, tc := range []struct {
			location string
			prefix   string
		}{
			{"s3://table-test", ""},
			{"s3://table-test/", ""},
			{"s3://table-test/.", ""},
			{"s3://table-test/inventory/items/", "inventory/items"},
		} {
			connected, prefix, err := Open(tc.location, bucket, 1024)
			require.NoError(t, err)
			assert.Same(t, bucket, connected.bucket)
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
				_, _, err := Open(location, nil, 1024)
				assert.Error(t, err)
			})
		}
	})
}

func TestAmbientBucket(t *testing.T) {
	server := mock.New("store-test", "us-east-1")
	t.Cleanup(server.Close)
	t.Setenv("AWS_ACCESS_KEY_ID", "access")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_ROLE_ARN", "")
	t.Setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "")
	t.Setenv("S3_ENDPOINT", server.URL())
	st, prefix, err := Open("s3://store-test/ambient/", nil, 1024)
	require.NoError(t, err)
	assert.Equal(t, "ambient", prefix)
	require.NoError(t, st.Write(t.Context(), prefix+"/item", []byte("data")))
}

func TestDestination(t *testing.T) {
	_, err := New(new(s3.Bucket), 1024).Destination()
	require.Error(t, err)
	key := aws.DeriveKey("https://example.test/", "access", "secret", "us-east-1", "s3")
	for _, name := range []string{"first", "second"} {
		st, _, err := Open("s3://alias/prefix", s3.NewBucket(key, name), 1024)
		require.NoError(t, err)
		destination, err := st.Destination()
		require.NoError(t, err)
		assert.Equal(t, "https://example.test/"+name, destination)
	}
}

func TestConnect(t *testing.T) {
	bucket := testStore(t, 1024).bucket
	c, err := Connect("s3://alias/path", bucket, 1024, true)
	require.NoError(t, err)
	assert.Equal(t, "path", c.Prefix)
	assert.NotEmpty(t, c.Destination)
	assert.NotNil(t, c.Requests)
	_, err = Connect("invalid", nil, 1024, false)
	assert.Error(t, err)
	file := filepath.Join(t.TempDir(), "file")
	require.NoError(t, os.WriteFile(file, nil, 0600))
	u := url.URL{Scheme: "file", Path: "/" + strings.TrimPrefix(filepath.ToSlash(file), "/")}
	_, err = Connect(u.String(), nil, 1024, false)
	assert.ErrorContains(t, err, "create database directory")
}

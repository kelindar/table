package store

import (
	"context"
	"io/fs"
	"testing"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testStore(t *testing.T, maxObjectBytes int64) *Store {
	t.Helper()
	server := mock.New("store-test", "us-east-1")
	t.Cleanup(server.Close)
	key := aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3")
	return New(s3.NewBucket(key, "store-test"), maxObjectBytes)
}

func TestStore(t *testing.T) {
	ctx := context.Background()
	tests := map[string]func(t *testing.T, s *Store){
		"write then read": func(t *testing.T, s *Store) {
			require.NoError(t, s.Write(ctx, "a/b.bin", []byte("hello")))
			data, err := s.Read(ctx, "a/b.bin")
			require.NoError(t, err)
			assert.Equal(t, []byte("hello"), data)
		},
		"read missing": func(t *testing.T, s *Store) {
			_, err := s.Read(ctx, "missing.bin")
			assert.ErrorIs(t, err, fs.ErrNotExist)
		},
		"write too large": func(t *testing.T, s *Store) {
			assert.ErrorIs(t, s.Write(ctx, "big.bin", make([]byte, 17)), ErrTooLarge)
			_, _, err := s.Create(ctx, "big.bin", make([]byte, 17))
			assert.ErrorIs(t, err, ErrTooLarge)
			_, _, err = s.Replace(ctx, "big.bin", "etag", make([]byte, 17))
			assert.ErrorIs(t, err, ErrTooLarge)
		},
		"read too large": func(t *testing.T, s *Store) {
			large := New(s.bucket, 32)
			require.NoError(t, large.Write(ctx, "big.bin", make([]byte, 17)))
			_, err := s.Read(ctx, "big.bin")
			assert.ErrorIs(t, err, ErrTooLarge)
		},
		"create only when absent": func(t *testing.T, s *Store) {
			_, created, err := s.Create(ctx, "once.bin", []byte("first"))
			require.NoError(t, err)
			assert.True(t, created)
			_, created, err = s.Create(ctx, "once.bin", []byte("second"))
			require.NoError(t, err)
			assert.False(t, created)
			data, err := s.Read(ctx, "once.bin")
			require.NoError(t, err)
			assert.Equal(t, []byte("first"), data)
		},
		"replace requires matching etag": func(t *testing.T, s *Store) {
			require.NoError(t, s.Write(ctx, "ptr.bin", []byte("v1")))
			_, etag, err := s.ReadVersion(ctx, "ptr.bin")
			require.NoError(t, err)
			require.NotEmpty(t, etag)

			_, replaced, err := s.Replace(ctx, "ptr.bin", etag, []byte("v2"))
			require.NoError(t, err)
			assert.True(t, replaced)
			_, replaced, err = s.Replace(ctx, "ptr.bin", etag, []byte("v3"))
			require.NoError(t, err)
			assert.False(t, replaced)

			data, err := s.Read(ctx, "ptr.bin")
			require.NoError(t, err)
			assert.Equal(t, []byte("v2"), data)
		},
		"list and delete": func(t *testing.T, s *Store) {
			require.NoError(t, s.Write(ctx, "dir/one.bin", []byte("1")))
			require.NoError(t, s.Write(ctx, "dir/two.bin", []byte("2")))
			entries, err := s.List(ctx, "dir")
			require.NoError(t, err)
			names := make([]string, 0, len(entries))
			for _, entry := range entries {
				names = append(names, entry.Name())
			}
			assert.ElementsMatch(t, []string{"one.bin", "two.bin"}, names)

			require.NoError(t, s.Delete(ctx, "dir/one.bin"))
			_, err = s.Read(ctx, "dir/one.bin")
			assert.ErrorIs(t, err, fs.ErrNotExist)
		},
	}
	for name, run := range tests {
		t.Run(name, func(t *testing.T) {
			run(t, testStore(t, 16))
		})
	}
}

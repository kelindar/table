package store

import (
	"context"
	"io/fs"
	"math"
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
			assert.NoError(t, s.Delete(ctx, "dir/one.bin"), "another writer already collected this object")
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

func TestReadVersionLimits(t *testing.T) {
	tests := []struct {
		name  string
		limit int64
	}{
		{name: "one byte", limit: 1},
		{name: "two bytes", limit: 2},
		{name: "max int minus one", limit: math.MaxInt64 - 1},
		{name: "max int", limit: math.MaxInt64},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()
			s := testStore(t, tt.limit)
			want := []byte("x")
			require.NoError(t, s.Write(ctx, "value.bin", want))

			got, etag, err := s.ReadVersion(ctx, "value.bin")
			require.NoError(t, err)
			assert.Equal(t, want, got)
			assert.NotEmpty(t, etag)
		})
	}
}

func TestMatches(t *testing.T) {
	ctx := t.Context()
	s := testStore(t, 16)
	tag, created, err := s.Create(ctx, "root", []byte("one"))
	require.NoError(t, err)
	require.True(t, created)
	require.True(t, s.Matches(ctx, "root", tag))
	require.False(t, s.Matches(ctx, "root", ""))
	require.False(t, s.bucket.Lazy)
	require.NoError(t, s.Write(ctx, "root", []byte("two")))
	require.False(t, s.Matches(ctx, "root", tag))
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.False(t, s.Matches(canceled, "root", tag))
	require.Zero(t, s.Gets.Load())
}

func TestList(t *testing.T) {
	ctx := t.Context()
	objects := testStore(t, 128)
	key := Key("data/", "items", "segments/one.bin")
	require.Equal(t, "data/tables/items/segments/one.bin", key)
	require.NoError(t, objects.Write(ctx, key, []byte("one")))
	entries, err := List(ctx, objects, "data", "items", "segments")
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, "one.bin", entries[0].Name())
	entries, err = List(ctx, objects, "data", "other", "segments")
	require.NoError(t, err)
	require.Empty(t, entries)
}

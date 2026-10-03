package table

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestOptions(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		_, bucket := testBucket(t)
		store, err := New("s3://table-test", Bucket(bucket), FlushInterval(0), MaxPendingWrites(0))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		assert.Equal(t, options{
			Bucket: bucket, FlushInterval: 10 * time.Millisecond, RefreshInterval: 5 * time.Second,
			MaxBatchBytes: 1 << 20, MaxPendingWrites: 4096, MaxPendingBytes: 64 << 20,
			MaxStorePendingWrites: 16384, MaxStorePendingBytes: 256 << 20,
			MaxValueBytes: 1 << 20, MaxObjectBytes: 64 << 20,
		}, store.options)
	})

	t.Run("composition", func(t *testing.T) {
		_, bucket := testBucket(t)
		dir := t.TempDir()
		opts := []Option{
			Bucket(bucket), FlushInterval(time.Second), WALDir(dir),
			MaxBatchBytes(512), MaxPendingWrites(3), MaxPendingBytes(2048),
			MaxStorePendingWrites(6), MaxStorePendingBytes(4096),
			MaxValueBytes(100), MaxObjectBytes(8192), RefreshInterval(time.Hour),
		}
		first, err := New("s3://table-test/first", opts...)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, first.Close(context.Background())) })
		assert.Equal(t, options{
			Bucket: bucket, FlushInterval: time.Second, WALDir: dir,
			MaxBatchBytes: 512, MaxPendingWrites: 3, MaxPendingBytes: 2048,
			MaxStorePendingWrites: 6, MaxStorePendingBytes: 4096,
			MaxValueBytes: 100, MaxObjectBytes: 8192, RefreshInterval: time.Hour,
		}, first.options)
		assert.NotEmpty(t, first.options.WALDir)

		overrides := append(opts, FlushInterval(25*time.Millisecond), MaxPendingWrites(0), WALDir(""))
		second, err := New("s3://table-test/second", overrides...)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, second.Close(context.Background())) })
		assert.Equal(t, 25*time.Millisecond, second.options.FlushInterval)
		assert.Equal(t, 4096, second.options.MaxPendingWrites)
		assert.Empty(t, second.options.WALDir)
		assert.Equal(t, time.Second, first.options.FlushInterval)
		assert.Equal(t, 3, first.options.MaxPendingWrites)
		assert.NotEmpty(t, first.options.WALDir)
	})

	t.Run("invalid", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			option Option
		}{
			{"flush", FlushInterval(-1)}, {"refresh", RefreshInterval(-1)},
			{"batch", MaxBatchBytes(-1)}, {"writes", MaxPendingWrites(-1)},
			{"bytes", MaxPendingBytes(-1)}, {"store writes", MaxStorePendingWrites(-1)},
			{"store bytes", MaxStorePendingBytes(-1)}, {"value", MaxValueBytes(-1)},
			{"object", MaxObjectBytes(-1)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				store, err := New("invalid", tc.option)
				assert.Nil(t, store)
				assert.ErrorContains(t, err, "options must not be negative")
			})
		}
		store, err := New("invalid", nil)
		assert.Nil(t, store)
		assert.ErrorContains(t, err, "nil option")
	})
}

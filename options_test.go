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
		store, err := New("s3://table-test", WithBucket(bucket), WithFlushInterval(0))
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
			WithBucket(bucket), WithFlushInterval(time.Second), WithWAL(dir),
			WithMaxBatchBytes(512), WithPending(3, 2048), WithStorePending(6, 4096),
			WithMaxValueBytes(100), WithMaxObjectBytes(8192), WithRefreshInterval(time.Hour),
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

		overrides := append(append([]Option(nil), opts...), WithFlushInterval(25*time.Millisecond), WithPending(0, 0), WithoutWAL())
		second, err := New("s3://table-test/second", overrides...)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, second.Close(context.Background())) })
		assert.Equal(t, 25*time.Millisecond, second.options.FlushInterval)
		assert.Equal(t, 4096, second.options.MaxPendingWrites)
		assert.Equal(t, int64(64<<20), second.options.MaxPendingBytes)
		assert.Empty(t, second.options.WALDir)
		assert.Equal(t, 6, second.options.MaxStorePendingWrites)
		assert.Equal(t, int64(4096), second.options.MaxStorePendingBytes)
		assert.Equal(t, time.Second, first.options.FlushInterval)
		assert.Equal(t, 3, first.options.MaxPendingWrites)
		assert.Equal(t, int64(2048), first.options.MaxPendingBytes)
		assert.NotEmpty(t, first.options.WALDir)
	})

	t.Run("paired zero values", func(t *testing.T) {
		_, bucket := testBucket(t)
		store, err := New("s3://table-test/zero-values", WithBucket(bucket), WithPending(23, 0), WithStorePending(0, 12345))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		assert.Equal(t, 23, store.options.MaxPendingWrites)
		assert.Equal(t, int64(64<<20), store.options.MaxPendingBytes)
		assert.Equal(t, 16384, store.options.MaxStorePendingWrites)
		assert.Equal(t, int64(12345), store.options.MaxStorePendingBytes)
	})

	t.Run("paired ordering", func(t *testing.T) {
		_, bucket := testBucket(t)
		store, err := New("s3://table-test/paired-ordering", WithBucket(bucket),
			WithPending(1, 2), WithPending(3, 0),
			WithStorePending(4, 5), WithStorePending(0, 6),
		)
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })
		assert.Equal(t, 3, store.options.MaxPendingWrites)
		assert.Equal(t, int64(64<<20), store.options.MaxPendingBytes)
		assert.Equal(t, 16384, store.options.MaxStorePendingWrites)
		assert.Equal(t, int64(6), store.options.MaxStorePendingBytes)
	})

	t.Run("WAL ordering", func(t *testing.T) {
		_, bucket := testBucket(t)
		disabledDir := t.TempDir()
		disabled, err := New("s3://table-test/wal-disabled", WithBucket(bucket), WithWAL(disabledDir), WithoutWAL())
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, disabled.Close(context.Background())) })
		assert.Empty(t, disabled.options.WALDir)

		enabledDir := t.TempDir()
		enabled, err := New("s3://table-test/wal-enabled", WithBucket(bucket), WithoutWAL(), WithWAL(enabledDir))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, enabled.Close(context.Background())) })
		assert.Equal(t, enabledDir, enabled.options.WALDir)

		empty, err := New("s3://table-test/wal-empty", WithBucket(bucket), WithWAL(enabledDir), WithWAL(""))
		require.NoError(t, err)
		t.Cleanup(func() { assert.NoError(t, empty.Close(context.Background())) })
		assert.Empty(t, empty.options.WALDir)
	})

	t.Run("invalid before connection", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			option Option
		}{
			{"flush", WithFlushInterval(-1)}, {"refresh", WithRefreshInterval(-1)},
			{"batch", WithMaxBatchBytes(-1)}, {"pending writes", WithPending(-1, 1)},
			{"pending bytes", WithPending(1, -1)}, {"store pending writes", WithStorePending(-1, 1)},
			{"store pending bytes", WithStorePending(1, -1)}, {"value", WithMaxValueBytes(-1)},
			{"object", WithMaxObjectBytes(-1)},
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

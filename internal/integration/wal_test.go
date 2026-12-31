package integration

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	api "github.com/kelindar/table"
	"github.com/kelindar/table/internal/storetest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// BenchmarkWALCommit measures local durable admission, excluding S3 uploads.
func BenchmarkWALCommit(b *testing.B) {
	for _, writers := range []int{1, 4, 16} {
		b.Run(fmt.Sprintf("writers%d", writers), func(b *testing.B) { benchmarkWALCommit(b, writers) })
	}
}

func benchmarkWALCommit(b *testing.B, writers int) {
	_, bucket := testBucket(b)
	ctx := b.Context()
	store, err := api.New("s3://table-test/commit", api.WithBucket(bucket), api.WithWAL(b.TempDir()),
		api.WithFlushInterval(time.Hour), api.WithRefreshInterval(time.Hour))
	require.NoError(b, err)
	defer func() { assert.NoError(b, store.Close(ctx)) }()
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(b, err)
	name := strings.Repeat("x", 256)
	edit := func(row *api.Row) error { return row.Set(nameField, name) }
	const count = 512
	for b.Loop() {
		var wg sync.WaitGroup
		for range writers {
			wg.Go(func() {
				for range count / writers {
					if row, r := items.Insert(ctx, edit); row.ID() == "" {
						b.Error(r.Wait())
						return
					}
				}
			})
		}
		wg.Wait()
		b.StopTimer()
		require.NoError(b, store.Flush(ctx))
		b.StartTimer()
	}
	b.ReportMetric(float64(b.N*count)/b.Elapsed().Seconds(), "writes/s")
}

func TestWALGrowth(t *testing.T) {
	delay := newUploadDelay()
	_, bucket := storetest.Bucket(t, delay.handle)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const limit = 512
	store := mustStore(t, "s3://table-test/wal-growth", api.WithBucket(bucket), api.WithWAL(t.TempDir()),
		api.WithPending(0, limit), api.WithFlushInterval(time.Millisecond))
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	items := mustOpen(ctx, t, store, "items", testSchema())
	release := sync.OnceFunc(func() { close(delay.release) })
	defer release()

	// Two records fit. The third would exceed the log limit even after the
	// second upload completes and frees its pending budget.
	name := strings.Repeat("x", 120)
	insert := func() api.Receipt {
		_, receipt := items.Insert(ctx, func(row *api.Row) error { return row.Set(nameField, name) })
		return receipt
	}
	first := insert()
	require.Eventually(t, delay.first.Load, time.Second, time.Millisecond)
	require.NoError(t, insert().Wait())
	require.ErrorIs(t, insert().Wait(), api.ErrBackpressure)
	assert.Positive(t, items.Stats().WALBytes)
	assert.LessOrEqual(t, items.Stats().WALBytes, int64(limit))
	release()
	require.NoError(t, first.Wait())
	require.NoError(t, insert().Wait())
}

// Each round includes concurrent admission, background uploads and a final drain.
// Latency samples cover Insert through local WAL sync.
func BenchmarkSustained(b *testing.B) {
	for _, writers := range []int{1, 8, 32, 128} {
		b.Run(fmt.Sprintf("writers%d", writers), func(b *testing.B) { benchmarkSustained(b, writers) })
	}
}

func benchmarkSustained(b *testing.B, writers int) {
	server, bucket := testBucket(b)
	server.SetRequestLogging(false)
	ctx := b.Context()
	store, err := api.New("s3://table-test/sustained", api.WithBucket(bucket), api.WithWAL(b.TempDir()), api.WithRefreshInterval(time.Hour))
	require.NoError(b, err)
	defer func() { assert.NoError(b, store.Close(ctx)) }()
	items, err := store.Open(ctx, "items", testSchema())
	require.NoError(b, err)
	name := strings.Repeat("x", 256)
	edit := func(row *api.Row) error { return row.Set(nameField, name) }
	const count = 2048
	b.ReportAllocs()
	var samples []time.Duration
	for b.Loop() {
		offset := len(samples)
		samples = append(samples, make([]time.Duration, count)...)
		var wg sync.WaitGroup
		for worker := range writers {
			wg.Go(func() {
				for i := worker; i < count; i += writers {
					start := time.Now()
					row, r := items.Insert(ctx, edit)
					samples[offset+i] = time.Since(start)
					if row.ID() == "" {
						b.Error(r.Wait())
						return
					}
				}
			})
		}
		wg.Wait()
		require.NoError(b, store.Flush(ctx))
	}
	slices.Sort(samples)
	for _, p := range []int{50, 95, 99} {
		b.ReportMetric(float64(samples[(len(samples)-1)*p/100])/1e3, fmt.Sprintf("p%d-us", p))
	}
	b.ReportMetric(float64(len(samples))/b.Elapsed().Seconds(), "writes/s")
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(len(samples)), "ns/write")
}

func TestTrimStatus(t *testing.T) {
	_, bucket := testBucket(t)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root := t.TempDir()
	store := mustStore(t, "s3://table-test/trim", api.WithBucket(bucket), api.WithWAL(root), api.WithFlushInterval(time.Hour))
	items := mustOpen(ctx, t, store, "items", testSchema())
	defer func() { assert.NoError(t, store.Close(ctx)) }()
	_, r := writeValues(ctx, t, items, "", nil)
	// Block the replacement's rename without interfering with the upload.
	dirs, err := os.ReadDir(root)
	require.NoError(t, err)
	require.Len(t, dirs, 1)
	marker := filepath.Join(root, dirs[0].Name(), "00000000000000000002.START")
	require.NoError(t, os.Mkdir(marker, 0700))
	require.NoError(t, store.Flush(ctx))
	require.NoError(t, r.Wait())
	stats := items.Stats()
	assert.Zero(t, stats.PendingWrites)
	assert.Positive(t, stats.WALBytes)
	assert.ErrorContains(t, stats.LastError, "truncate WAL")
	require.NoError(t, os.Remove(marker))
	writeValues(ctx, t, items, "", nil)
	require.NoError(t, store.Flush(ctx))
	assert.Zero(t, items.Stats().WALBytes)
}

// Keep the acknowledgment ledger and the mock bucket outside the doomed process.
func TestGroupCrash(t *testing.T) {
	if dir := os.Getenv("TABLE_CRASH_DIR"); dir != "" {
		runCrashWriter(t, dir)
		return
	}
	for _, mode := range []string{crashLocal, crashUploading} {
		t.Run(mode, func(t *testing.T) {
			server, bucket := testBucket(t)
			// The mock's streaming handler rejects interrupted PUTs. Its logging
			// adapter can expose a partial object when the client is killed.
			server.SetRequestLogging(false)
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			acks, remote := crashLedger(ctx, t, dir, server.URL(), mode)

			// Check remote receipts before replay can repair a missing upload.
			// Extra rows may have synced before the kill.
			check := func(root string, expected map[string]string) {
				t.Helper()
				store := mustStore(t, crashURI, api.WithBucket(bucket), api.WithWAL(root))
				items := mustOpen(ctx, t, store, "items", nil)
				for id, want := range expected {
					row, err := items.Read(ctx, id)
					require.NoError(t, err, id)
					got, ok := row.Get[string](nameField)
					require.True(t, ok, id)
					require.Equal(t, want, got, id)
				}
				require.NoError(t, store.Close(ctx))
			}
			if mode == crashUploading {
				require.NotEmpty(t, remote)
				check("", remote)
			}
			check(dir, acks)
			check("", acks)
			t.Logf("verified %d acknowledgments, %d completed receipts", len(acks), len(remote))
		})
	}
}

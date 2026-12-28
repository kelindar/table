package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"runtime"
	"testing"
	"time"

	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBenchmarkSchema(t *testing.T) {
	schema := benchmarkSchema()
	assert.Len(t, schema, 2)
	assert.Equal(t, "TEXT", schema["name"])
	assert.Equal(t, "REAL", schema["score"])
}

func serverFor(b *testing.B) *mock.Server {
	b.Helper()
	server := mock.New("table-bench", "us-east-1")
	server.SetRequestLogging(false)
	b.Cleanup(server.Close)
	return server
}

func storeFor(b *testing.B, server *mock.Server, opts ...table.Option) *table.Store {
	b.Helper()
	store, err := table.New("s3://table-bench/bench", append(opts, table.WithBucket(bucketFor(server)), table.WithRefreshInterval(time.Hour))...)
	require.NoError(b, err)
	b.Cleanup(func() { assert.NoError(b, store.Close(context.Background())) })
	return store
}

// BenchmarkDurable isolates one acknowledged update from background maintenance.
func BenchmarkDurable(b *testing.B) {
	for _, size := range []int{1, 32} {
		b.Run(fmt.Sprintf("batch-%d", size), func(b *testing.B) {
			ctx := b.Context()
			store := storeFor(b, serverFor(b))
			tbl, err := store.Open(ctx, "items", benchmarkSchema())
			require.NoError(b, err)
			row, receipt := tbl.Write(ctx, "", func(row *table.Row) error { return row.Set("score", 0) })
			require.NoError(b, receipt.Wait())
			b.ReportAllocs()
			receipts := make([]table.Receipt, size)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := range receipts {
					_, receipt := tbl.Write(ctx, row.ID(), func(row *table.Row) error { return row.Set("score", float64(i*size+j)) })
					receipts[j] = receipt
				}
				for _, receipt := range receipts {
					if err := receipt.Wait(); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*size), "ns/write")
		})
	}
}

// Measure an idle reader before and after pruning, and a single new segment.
func BenchmarkRefresh(b *testing.B) {
	ctx := b.Context()
	server := serverFor(b)
	writerStore := storeFor(b, server, table.WithFlushInterval(time.Nanosecond))
	writer, err := writerStore.Open(ctx, "items", benchmarkSchema())
	require.NoError(b, err)
	const history = 32
	for i := range history {
		write(ctx, writer, "", i)
	}
	reader, err := storeFor(b, server).Open(ctx, "items", nil)
	require.NoError(b, err)
	idle := func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			check(reader.Refresh(ctx))
		}
	}
	b.Run("idle", idle)
	b.Run("catch-up", func(b *testing.B) {
		b.ReportAllocs()
		for i := history; b.Loop(); i++ {
			b.StopTimer()
			write(ctx, writer, "", i)
			b.StartTimer()
			check(reader.Refresh(ctx))
		}
	})
	require.NoError(b, writerStore.Close(ctx))
	require.Empty(b, server.ListObjects("bench/tables/items/segments/"))
	require.NoError(b, reader.Refresh(ctx))
	b.Run("pruned", idle)
}

// Hold the checkpoint and row count fixed across iterations.
func BenchmarkCheckpointRefresh(b *testing.B) {
	ctx := b.Context()
	server := serverFor(b)
	writer := storeFor(b, server, table.WithFlushInterval(time.Hour))
	_, _, err := seedItems(ctx, writer, 1000)
	require.NoError(b, err)
	require.NoError(b, writer.Close(ctx))
	require.Empty(b, server.ListObjects("bench/tables/items/segments/"))
	reader, err := storeFor(b, server).Open(ctx, "items", nil)
	require.NoError(b, err)
	b.ReportAllocs()
	for b.Loop() {
		check(reader.Refresh(ctx))
	}
}

func BenchmarkPinOpen(b *testing.B) {
	ctx := b.Context()
	server := serverFor(b)
	items, id, err := seedItems(ctx, storeFor(b, server, table.WithFlushInterval(time.Hour)), 10000)
	require.NoError(b, err)
	v := must(items.Pin(ctx))
	for _, warm := range []bool{false, true} {
		b.Run(fmt.Sprintf("warm=%t", warm), func(b *testing.B) {
			var gets uint64
			if warm {
				s := storeFor(b, server)
				live := must(s.Open(ctx, "items", nil))
				held := must(live.Version(ctx, v))
				// Inspect one open outside the timer. Logging every request retains
				// headers and changes the allocation profile of the measured loop.
				server.SetRequestLogging(true)
				heads := len(server.GetRequestsWithMethod("HEAD"))
				require.Same(b, held, must(live.Version(ctx, v)))
				heads = len(server.GetRequestsWithMethod("HEAD")) - heads
				server.SetRequestLogging(false)
				before := s.Stats()
				for b.Loop() {
					must(live.Version(ctx, v))
				}
				gets = uint64(s.Stats().Gets - before.Gets)
				runtime.KeepAlive(held)
				b.ReportMetric(float64(heads), "heads/open")
			} else {
				for b.Loop() {
					b.StopTimer()
					s := must(table.New("s3://table-bench/bench", table.WithBucket(bucketFor(server)), table.WithRefreshInterval(time.Hour)))
					live := must(s.Open(ctx, "items", nil))
					before := s.Stats()
					b.StartTimer()
					view := must(live.Version(ctx, v))
					b.StopTimer()
					gets += uint64(s.Stats().Gets - before.Gets)
					must(view.Read(ctx, id))
					check(s.Close(ctx))
					b.StartTimer()
				}
			}
			b.ReportMetric(float64(gets)/float64(b.N), "gets/open")
		})
	}
}

func BenchmarkUpgrade(b *testing.B) {
	ctx := b.Context()
	var fixture struct {
		Objects map[string][]byte
		ID      string
	}
	check(json.Unmarshal(must(os.ReadFile("../testdata/v0.6.2.json")), &fixture))
	server := serverFor(b)
	var gets, puts uint64
	for b.Loop() {
		b.StopTimer()
		server.Clear()
		for key, data := range fixture.Objects {
			server.PutObject(key, data)
		}
		s := must(table.New("s3://table-bench/sharded", table.WithBucket(bucketFor(server)), table.WithMaxObjectBytes(512)))
		b.StartTimer()
		items := must(s.Open(ctx, "items", nil))
		b.StopTimer()
		stats := s.Stats()
		gets += uint64(stats.Gets)
		puts += uint64(stats.Puts)
		view := must(items.Version(ctx, 1))
		must(view.Read(ctx, fixture.ID))
		check(s.Close(ctx))
		b.StartTimer()
	}
	b.ReportMetric(float64(gets)/float64(b.N), "gets/open")
	b.ReportMetric(float64(puts)/float64(b.N), "puts/open")
}

// Include the local object server in process heap figures. Report its payload
// separately so storage growth is visible even when GC timing varies.
func heap() runtime.MemStats {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m
}

func storageBytes(server *mock.Server) int64 {
	var size int64
	for _, key := range server.ListObjects("") {
		obj, ok := server.GetObject(key)
		if ok {
			size += int64(len(obj.Content))
		}
	}
	return size
}

func BenchmarkChurn(b *testing.B) {
	ctx := b.Context()
	server := serverFor(b)
	store := storeFor(b, server)
	items, ids := seedEvents(ctx, store, 10000)
	size := storageBytes(server)
	before := heap()
	for i := 0; b.Loop(); i++ {
		receipts := make([]table.Receipt, 0, 200)
		for j := range 1000 {
			id := ids[(i*1000+j)%len(ids)]
			update(ctx, items, id, int64(10000+i*1000+j))
			if j%10 == 0 {
				receipts = append(receipts, items.Delete(ctx, id), items.Restore(ctx, id))
			}
		}
		check(store.Flush(ctx))
		for _, r := range receipts {
			check(r.Wait())
		}
	}
	var stats runtime.MemStats
	runtime.ReadMemStats(&stats)
	b.ReportMetric(float64(stats.NumGC-before.NumGC)/float64(b.N), "GC/round")
	b.ReportMetric(float64(int64(heap().HeapAlloc)-int64(before.HeapAlloc)), "heap-delta-B")
	b.ReportMetric(float64(storageBytes(server)-size), "stored-delta-B")
}

func BenchmarkWidth(b *testing.B) {
	for _, fields := range []int{8, 64} {
		for _, set := range []int{4, fields} {
			b.Run(fmt.Sprintf("%d-of-%d", set, fields), func(b *testing.B) {
				ctx := b.Context()
				server := serverFor(b)
				store := storeFor(b, server)
				schema := table.Schema{}
				names := make([]string, fields)
				for i := range names {
					names[i] = fmt.Sprintf("field%d", i)
					schema[names[i]] = "INTEGER"
				}
				t := must(store.Open(ctx, "wide", schema))
				before := heap()
				var row table.Row
				for i := range 1000 {
					var r table.Receipt
					row, r = t.Insert(ctx, func(row *table.Row) error {
						for _, name := range names[fields-set:] {
							check(row.Set(name, int64(i)))
						}
						return nil
					})
					if row.ID() == "" {
						check(r.Wait())
						b.Fatal("missing row")
					}
				}
				check(store.Flush(ctx))
				after := heap()
				for b.Loop() {
					value, ok := row.Get[int64](names[fields-1])
					if !ok || value != 999 {
						b.Fatal(value)
					}
				}
				b.ReportMetric(float64(int64(after.HeapAlloc)-int64(before.HeapAlloc))/1000, "heap-B/row")
				b.ReportMetric(float64(storageBytes(server))/1000, "stored-B/row")
			})
		}
	}
}

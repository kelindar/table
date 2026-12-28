package main

import (
	"context"
	"fmt"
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

package main

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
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

// BenchmarkDurable isolates one acknowledged update from background maintenance.
func BenchmarkDurable(b *testing.B) {
	for _, size := range []int{1, 32} {
		b.Run(fmt.Sprintf("batch-%d", size), func(b *testing.B) {
			ctx := context.Background()
			server := mock.New("table-durable-bench", "us-east-1")
			defer server.Close()
			bucket := s3.NewBucket(aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3"), "table-durable-bench")
			store, err := table.New("s3://table-durable-bench/durable-bench", table.WithBucket(bucket), table.WithRefreshInterval(time.Hour))
			require.NoError(b, err)
			defer func() { require.NoError(b, store.Close(ctx)) }()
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

// BenchmarkRefresh separates no-op refresh from one-segment catch-up; history grows only in the latter.
func BenchmarkRefresh(b *testing.B) {
	ctx := context.Background()
	server := mock.New("table-refresh-bench", "us-east-1")
	defer server.Close()
	bucket := s3.NewBucket(aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3"), "table-refresh-bench")
	options := []table.Option{table.WithBucket(bucket), table.WithFlushInterval(time.Nanosecond), table.WithRefreshInterval(time.Hour)}

	writerStore, err := table.New("s3://table-refresh-bench/refresh-bench", options...)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := writerStore.Close(ctx); err != nil {
			b.Error(err)
		}
	}()
	writer, err := writerStore.Open(ctx, "items", benchmarkSchema())
	if err != nil {
		b.Fatal(err)
	}

	const history = 32
	for i := 0; i < history; i++ {
		_, receipt := writer.Write(ctx, "", func(row *table.Row) error {
			return row.Set("score", float64(i))
		})
		if err := receipt.Wait(); err != nil {
			b.Fatal(err)
		}
	}

	readerStore, err := table.New("s3://table-refresh-bench/refresh-bench", options...)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := readerStore.Close(ctx); err != nil {
			b.Error(err)
		}
	}()
	reader, err := readerStore.Open(ctx, "items", nil)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("steady-32-segments", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if err := reader.Refresh(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("catchup-one-segment", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			_, receipt := writer.Write(ctx, "", func(row *table.Row) error {
				return row.Set("score", float64(history+i))
			})
			if err := receipt.Wait(); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			if err := reader.Refresh(ctx); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("steady-pruned", func(b *testing.B) {
		b.StopTimer()
		require.NoError(b, writerStore.Close(ctx))
		require.Empty(b, server.ListObjects("refresh-bench/tables/items/segments/"))
		require.NoError(b, reader.Refresh(ctx))
		b.ReportAllocs()
		b.ResetTimer()
		b.StartTimer()
		for i := 0; i < b.N; i++ {
			if err := reader.Refresh(ctx); err != nil {
				b.Fatal(err)
			}
		}
		b.StopTimer()
	})
}

// BenchmarkCheckpointRefresh holds the checkpoint and row count fixed across iterations.
func BenchmarkCheckpointRefresh(b *testing.B) {
	b.StopTimer()
	ctx := context.Background()
	server := mock.New("table-checkpoint-bench", "us-east-1")
	defer server.Close()
	bucket := s3.NewBucket(aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3"), "table-checkpoint-bench")
	options := []table.Option{table.WithBucket(bucket), table.WithFlushInterval(time.Hour), table.WithRefreshInterval(time.Hour)}
	writerStore, err := table.New("s3://table-checkpoint-bench/checkpoint-bench", options...)
	require.NoError(b, err)
	defer func() { require.NoError(b, writerStore.Close(ctx)) }()
	writer, err := writerStore.Open(ctx, "items", benchmarkSchema())
	require.NoError(b, err)
	for i := 0; i < 1000; i++ {
		admitted, receipt := writer.Write(ctx, "", func(row *table.Row) error {
			if err := row.Set("name", "row"); err != nil {
				return err
			}
			return row.Set("score", float64(i))
		})
		if admitted.ID() == "" {
			b.Fatal(receipt.Wait())
		}
	}
	require.NoError(b, writerStore.Close(ctx))
	require.Empty(b, server.ListObjects("checkpoint-bench/tables/items/segments/"))
	readerStore, err := table.New("s3://table-checkpoint-bench/checkpoint-bench", options...)
	require.NoError(b, err)
	defer func() { require.NoError(b, readerStore.Close(ctx)) }()
	reader, err := readerStore.Open(ctx, "items", nil)
	require.NoError(b, err)
	b.ReportAllocs()
	b.ResetTimer()
	b.StartTimer()
	for i := 0; i < b.N; i++ {
		if err := reader.Refresh(ctx); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
}

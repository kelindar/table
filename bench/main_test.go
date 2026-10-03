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
	assert.Equal(t, table.TypeText, schema["name"])
	assert.Equal(t, table.TypeNumber, schema["score"])
}

// BenchmarkDurable isolates one acknowledged update from background maintenance.
func BenchmarkDurable(b *testing.B) {
	for _, size := range []int{1, 32} {
		b.Run(fmt.Sprintf("batch-%d", size), func(b *testing.B) {
			ctx := context.Background()
			server := mock.New("table-durable-bench", "us-east-1")
			defer server.Close()
			bucket := s3.NewBucket(aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3"), "table-durable-bench")
			store, err := table.New("s3://table-durable-bench/durable-bench", table.Bucket(bucket), table.RefreshInterval(time.Hour))
			require.NoError(b, err)
			defer func() { require.NoError(b, store.Close(ctx)) }()
			tbl, err := store.Create(ctx, "items", benchmarkSchema())
			require.NoError(b, err)
			row, receipt, err := tbl.Write(ctx, "", func(row *table.Row) error { return row.Set("score", 0) })
			require.NoError(b, err)
			require.NoError(b, receipt.Wait(ctx))
			b.ReportAllocs()
			receipts := make([]*table.Receipt, size)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				for j := range receipts {
					_, receipt, err := tbl.Write(ctx, row.ID(), func(row *table.Row) error { return row.Set("score", float64(i*size+j)) })
					if err != nil {
						b.Fatal(err)
					}
					receipts[j] = receipt
				}
				for _, receipt := range receipts {
					if err := receipt.Wait(ctx); err != nil {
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
	options := []table.Option{table.Bucket(bucket), table.FlushInterval(time.Nanosecond), table.RefreshInterval(time.Hour)}

	writerStore, err := table.New("s3://table-refresh-bench/refresh-bench", options...)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := writerStore.Close(ctx); err != nil {
			b.Error(err)
		}
	}()
	writer, err := writerStore.Create(ctx, "items", benchmarkSchema())
	if err != nil {
		b.Fatal(err)
	}

	const history = 32
	for i := 0; i < history; i++ {
		_, receipt, err := writer.Write(ctx, "", func(row *table.Row) error {
			return row.Set("score", float64(i))
		})
		if err != nil {
			b.Fatal(err)
		}
		if err := receipt.Wait(ctx); err != nil {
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
	reader, err := readerStore.Open(ctx, "items")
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
			_, receipt, err := writer.Write(ctx, "", func(row *table.Row) error {
				return row.Set("score", float64(history+i))
			})
			if err != nil {
				b.Fatal(err)
			}
			if err := receipt.Wait(ctx); err != nil {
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
		require.NoError(b, writer.Checkpoint(ctx))
		require.NoError(b, writer.Prune(ctx))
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
	options := []table.Option{table.Bucket(bucket), table.FlushInterval(time.Hour), table.RefreshInterval(time.Hour)}
	writerStore, err := table.New("s3://table-checkpoint-bench/checkpoint-bench", options...)
	require.NoError(b, err)
	defer func() { require.NoError(b, writerStore.Close(ctx)) }()
	writer, err := writerStore.Create(ctx, "items", benchmarkSchema())
	require.NoError(b, err)
	for i := 0; i < 1000; i++ {
		_, _, err := writer.Write(ctx, "", func(row *table.Row) error {
			if err := row.Set("name", "row"); err != nil {
				return err
			}
			return row.Set("score", float64(i))
		})
		require.NoError(b, err)
	}
	require.NoError(b, writerStore.Sync(ctx))
	require.NoError(b, writer.Checkpoint(ctx))
	require.NoError(b, writer.Prune(ctx))
	readerStore, err := table.New("s3://table-checkpoint-bench/checkpoint-bench", options...)
	require.NoError(b, err)
	defer func() { require.NoError(b, readerStore.Close(ctx)) }()
	reader, err := readerStore.Open(ctx, "items")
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

package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/kelindar/table"
	tablesql "github.com/kelindar/table/sql"
	"github.com/stretchr/testify/require"
)

// A round contains 800 random reads, 100 admissions and 100 indexed reads.
// Keep the most recent complete rounds so sampling space stays bounded.
func BenchmarkMixed(b *testing.B) {
	for _, workers := range []int{1, 8} {
		b.Run(fmt.Sprintf("workers-%d", workers), func(b *testing.B) {
			ctx := b.Context()
			store := storeFor(b, serverFor(b))
			items, ids := seedEvents(ctx, store, 10000)
			v := must(items.Pin(ctx))
			db := tablesql.Open(store)
			defer db.Close()
			top := must(db.Prepare("SELECT n FROM events ORDER BY n DESC LIMIT 1"))
			defer top.Close()
			verify(top.QueryRow(), 9999)
			const rounds = 32
			var reads [rounds * 800]time.Duration
			var writes, queries [rounds * 100]time.Duration
			random := make([]*rand.Rand, workers)
			for i := range random {
				random[i] = rand.New(rand.NewPCG(42, uint64(i)))
			}
			for round := 0; b.Loop(); round++ {
				parallel(workers, func(worker int) {
					rng := random[worker]
					for group := worker; group < 100; group += workers {
						slot := round%rounds*100 + group
						id := ids[rng.IntN(len(ids))]
						rank := int64(len(ids) + round*100 + group)
						start := time.Now()
						update(ctx, items, id, rank)
						writes[slot] = time.Since(start)
						var got int64
						start = time.Now()
						check(top.QueryRow().Scan(&got))
						queries[slot] = time.Since(start)
						if got < int64(len(ids)+round*100) || workers == 1 && got != rank {
							panic("stale index")
						}
						for j := range 8 {
							id := ids[rng.IntN(len(ids))]
							start = time.Now()
							must(items.Read(ctx, id))
							reads[slot*8+j] = time.Since(start)
						}
					}
				})
				check(store.Flush(ctx))
			}
			n := min(b.N, rounds) * 100
			for name, samples := range map[string][]time.Duration{"read": reads[:n*8], "write": writes[:n], "query": queries[:n]} {
				slices.Sort(samples)
				for _, p := range []int{50, 95, 99} {
					b.ReportMetric(float64(samples[len(samples)*p/100-1])/1000, fmt.Sprintf("%s-p%d-us", name, p))
				}
			}
			b.ReportMetric(float64(b.N*1000)/b.Elapsed().Seconds(), "ops/s")
			view := must(items.Version(ctx, v))
			row := must(view.Read(ctx, ids[9999]))
			got, ok := row.Get[int64]("n")
			require.True(b, ok)
			require.EqualValues(b, 9999, got)
		})
	}
}

func BenchmarkConverge(b *testing.B) {
	ctx := b.Context()
	server := serverFor(b)
	a, peer := storeFor(b, server), storeFor(b, server)
	x, id, err := seedItems(ctx, a, 1)
	require.NoError(b, err)
	y := must(peer.Open(ctx, "items", nil))
	for i := 1; b.Loop(); i++ {
		converge(ctx, a, peer, x, y, id, i)
	}
}

func BenchmarkVisibility(b *testing.B) {
	for _, name := range []string{"delete", "restore"} {
		b.Run(name, func(b *testing.B) {
			ctx := b.Context()
			s := storeFor(b, serverFor(b))
			t, ids := seedEvents(ctx, s, 128)
			op, undo := t.Delete, t.Restore
			if name == "restore" {
				op, undo = undo, op
			}
			batch := func(change func(context.Context, string) table.Receipt) {
				var receipts [128]table.Receipt
				for i, id := range ids {
					receipts[i] = change(ctx, id)
				}
				check(s.Flush(ctx))
				for _, r := range receipts {
					check(r.Wait())
				}
			}
			for i := 0; b.Loop(); i++ {
				if i > 0 || name == "restore" {
					b.StopTimer()
					batch(undo)
					b.StartTimer()
				}
				batch(op)
			}
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*len(ids)), "ns/row")
		})
	}
}

func BenchmarkEmbedding(b *testing.B) {
	for _, dim := range []int{768, 1536} {
		b.Run(fmt.Sprint(dim), func(b *testing.B) {
			ctx := b.Context()
			t := must(seedVectors(ctx, storeFor(b, serverFor(b)), dim))
			query := make([]float32, dim)
			query[0] = 1
			for b.Loop() {
				n := 0
				for _, err := range t.Find(ctx, "embedding", query) {
					check(err)
					n++
					if n == 10 {
						break
					}
				}
				if n != 10 {
					b.Fatal(n)
				}
			}
		})
	}
}

func measure(b *testing.B, op func(int)) {
	op(0) // Build lazy indexes and bind the statement outside the timer.
	for i := 0; b.Loop(); i++ {
		op(i)
	}
}

func BenchmarkDirectory(b *testing.B) { measure(b, directoryRead()) }

func BenchmarkCachedPage(b *testing.B) {
	events, ids := seedEvents(b.Context(), storeFor(b, serverFor(b)), 10000)
	db := pinnedDB(b.Context(), events)
	defer db.Close()
	measure(b, cachedPage(db, ids))
}

func BenchmarkEqualitySeek(b *testing.B) {
	events, ids := seedEvents(b.Context(), storeFor(b, serverFor(b)), 10000)
	db := pinnedDB(b.Context(), events)
	defer db.Close()
	var id string
	lookup := func(i int) {
		n := i % len(ids)
		drain(must(db.Query("SELECT _id FROM events WHERE n=?", n)), 1, &id)
		if id != ids[n] {
			panic(id)
		}
	}
	lookup(0) // First execution scans. The warmup in measure builds the index.
	measure(b, lookup)
}

func BenchmarkPageAfterWrite(b *testing.B) {
	ctx := b.Context()
	store := storeFor(b, serverFor(b), table.WithoutWAL(), table.WithFlushInterval(time.Hour))
	items, ids := seedEvents(ctx, store, 10000)
	db := tablesql.OpenTable(items)
	defer db.Close()
	const query = "SELECT n FROM events ORDER BY n DESC, _id DESC LIMIT 20"
	var n int64
	read := func() { drain(must(db.Query(query)), 20, &n) }
	read()
	read()
	measure(b, func(i int) {
		if i > 0 && i%1024 == 0 {
			b.StopTimer()
			check(store.Flush(ctx))
			b.StartTimer()
		}
		update(ctx, items, ids[0], int64(10000+i))
		read()
		if n != 9981 {
			b.Fatal("unexpected page boundary", n)
		}
	})
}

func BenchmarkGroupedFilter(b *testing.B) {
	db := tablesql.Open(storeFor(b, serverFor(b)))
	defer db.Close()
	measure(b, groupedFilter(db))
}

func BenchmarkBlobDecode(b *testing.B) {
	items, _ := seedEvents(b.Context(), storeFor(b, serverFor(b)), 1000)
	db := pinnedDB(b.Context(), items)
	defer db.Close()
	b.Run("owned", func(b *testing.B) { measure(b, blobDecode(db, false)) })
	b.Run("borrowed", func(b *testing.B) { measure(b, blobDecode(db, true)) })
}

func BenchmarkExperiment(b *testing.B) {
	items, _ := seedEvents(b.Context(), storeFor(b, serverFor(b)), 1000)
	db := pinnedDB(b.Context(), items)
	defer db.Close()
	for _, size := range []int{20, 1000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) { measure(b, experiment(db, size)) })
	}
}

func BenchmarkArmBucket(b *testing.B) {
	db := tablesql.Open(storeFor(b, serverFor(b)))
	defer db.Close()
	measure(b, armBucket(db, 2))
}

func BenchmarkArmBucketWide(b *testing.B) {
	db := tablesql.Open(storeFor(b, serverFor(b)))
	defer db.Close()
	measure(b, armBucket(db, 50))
}

func BenchmarkDirect(b *testing.B) {
	items, _ := seedEvents(b.Context(), storeFor(b, serverFor(b)), 1000)
	db := pinnedDB(b.Context(), items)
	defer db.Close()
	b.Run("native", func(b *testing.B) { measure(b, nativePage(db)) })
	b.Run("multi-blob", func(b *testing.B) { measure(b, multiBlob(db)) })
	b.Run("filter-share", func(b *testing.B) { measure(b, sharedFilter(db)) })
}

// Measure the first page on a new connection pool sharing a prepared plan.
func BenchmarkRebindPage(b *testing.B) {
	ctx := b.Context()
	items, ids := seedEvents(ctx, storeFor(b, serverFor(b)), 1000)
	view := must(items.Version(ctx, must(items.Pin(ctx))))
	measure(b, func(i int) {
		db := tablesql.OpenTable(view)
		cachedPage(db, ids)(i)
		check(db.Close())
	})
}

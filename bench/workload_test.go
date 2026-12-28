package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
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

func BenchmarkCachedPage(b *testing.B) {
	ctx := b.Context()
	store := storeFor(b, serverFor(b))
	events, ids := seedEvents(ctx, store, 10000)
	view := must(events.Version(ctx, must(events.Pin(ctx))))
	db := tablesql.OpenTable(view)
	defer db.Close()
	const query = "SELECT n FROM events WHERE (n,_id)>(?,?) ORDER BY n,_id LIMIT 20"
	var score int64
	drain(must(db.Query(query, 500, ids[500])), 20, &score)
	for i := 0; b.Loop(); i++ {
		rows, err := db.Query(query, 500+i%100, ids[500+i%100])
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for rows.Next() {
			if err := rows.Scan(&score); err != nil {
				b.Fatal(err)
			}
			n++
		}
		if rows.Err() != nil || n != 20 || score != int64(520+i%100) {
			b.Fatal(n, score, rows.Err())
		}
	}
}

func BenchmarkGroupedFilter(b *testing.B) {
	db := tablesql.Open(storeFor(b, serverFor(b)))
	defer db.Close()
	must(db.Exec("CREATE TABLE samples(k INTEGER, n INTEGER)"))
	must(db.Exec("INSERT INTO samples(k,n) VALUES " + strings.Repeat("(1,0),(1,2),(2,0),(2,3),", 249) + "(1,0),(1,2),(2,0),(2,3)"))
	const query = "SELECT k,count(*),sum(n),avg(n) FILTER(WHERE n>1) FROM samples GROUP BY k"
	var k, count, total int64
	var avg float64
	for b.Loop() {
		rows, err := db.Query(query)
		if err != nil {
			b.Fatal(err)
		}
		n := 0
		for rows.Next() {
			if err := rows.Scan(&k, &count, &total, &avg); err != nil || count != 500 || total != (k+1)*250 || avg != float64(k+1) {
				b.Fatal(err, k, count, total, avg)
			}
			n++
		}
		if rows.Err() != nil || n != 2 {
			b.Fatal(n, rows.Err())
		}
	}
}

// Scan 1,000 indexed 128-byte records and decode their first uint64.
// RawBytes borrows the driver's buffer. []byte keeps an owned copy.
func BenchmarkBlobDecode(b *testing.B) {
	ctx := b.Context()
	items, _ := seedEvents(ctx, storeFor(b, serverFor(b)), 1000)
	db := tablesql.OpenTable(must(items.Version(ctx, must(items.Pin(ctx)))))
	defer db.Close()
	const query = "SELECT payload FROM events WHERE n>=? AND n<? ORDER BY n"
	var owned []byte
	var borrowed sql.RawBytes
	for _, name := range []string{"owned", "borrowed"} {
		b.Run(name, func(b *testing.B) {
			var dest any = &owned
			if name == "borrowed" {
				dest = &borrowed
			}
			drain(must(db.Query(query, 0, 1000)), 1000, dest)
			for b.Loop() {
				rows := must(db.Query(query, 0, 1000))
				n := 0
				var sum uint64
				for rows.Next() {
					check(rows.Scan(dest))
					data := owned
					if name == "borrowed" {
						data = borrowed
					}
					sum += binary.LittleEndian.Uint64(data)
					n++
				}
				if rows.Err() != nil || n != 1000 || sum != 0 {
					b.Fatal(n, sum, rows.Err())
				}
			}
		})
	}
}

// Compare a small result page and a full trial scan on the same pinned data.
func BenchmarkExperiment(b *testing.B) {
	ctx := b.Context()
	events, _ := seedEvents(ctx, storeFor(b, serverFor(b)), 1000)
	db := tablesql.OpenTable(must(events.Version(ctx, must(events.Pin(ctx)))))
	defer db.Close()
	for _, size := range []int{20, 1000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			query := "SELECT n,payload FROM events WHERE n>=? ORDER BY n LIMIT ?"
			var n int64
			var payload sql.RawBytes
			args := []any{&n, &payload}
			if size == 20 {
				query = "SELECT n,payload,_id,active FROM events WHERE n>=? ORDER BY n LIMIT ?"
				args = append(args, new(string), new(bool))
			}
			warm := must(db.Query(query, 0, size))
			for warm.Next() {
				check(warm.Scan(args...))
			}
			check(warm.Err())
			for b.Loop() {
				rows := must(db.Query(query, 0, size))
				count := 0
				for rows.Next() {
					check(rows.Scan(args...))
					if n != int64(count) || binary.LittleEndian.Uint64(payload) != 0 {
						b.Fatal(n)
					}
					count++
				}
				check(rows.Err())
				if count != size {
					b.Fatal(count)
				}
			}
		})
	}
}

func BenchmarkArmBucket(b *testing.B) {
	db := tablesql.Open(storeFor(b, serverFor(b)))
	defer db.Close()
	must(db.Exec("CREATE TABLE trials(arm INTEGER,bucket INTEGER,n INTEGER)"))
	must(db.Exec("INSERT INTO trials(arm,bucket,n) VALUES " + strings.TrimSuffix(strings.Repeat("(0,0,1),(0,1,2),(1,0,3),(1,1,4),", 250), ",")))
	var arm, bucket, count, sum int64
	var avg float64
	for b.Loop() {
		rows := must(db.Query("SELECT arm,bucket,count(*),sum(n),avg(n) FILTER(WHERE n>0) FROM trials GROUP BY arm,bucket"))
		groups := 0
		for rows.Next() {
			check(rows.Scan(&arm, &bucket, &count, &sum, &avg))
			if count != 250 || sum != 250*(2*arm+bucket+1) || avg != float64(sum)/250 {
				b.Fatal(arm, bucket, count, sum, avg)
			}
			groups++
		}
		check(rows.Err())
		if groups != 4 {
			b.Fatal(groups)
		}
	}
}

package main

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	tablesql "github.com/kelindar/table/sql"
	"github.com/stretchr/testify/require"
)

// BenchmarkSQL uses one warm store for all paths. Each operation consumes
// the result, including database/sql conversion and cursor cleanup.
func BenchmarkSQL(b *testing.B) {
	ctx := context.Background()
	server := mock.New("table-sql-bench", "us-east-1")
	defer server.Close()
	key := aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3")
	store, err := table.New("s3://table-sql-bench/bench",
		table.WithBucket(s3.NewBucket(key, "table-sql-bench")), table.WithRefreshInterval(time.Hour))
	require.NoError(b, err)
	defer func() { require.NoError(b, store.Close(ctx)) }()
	db := tablesql.Open(store)
	defer func() { require.NoError(b, db.Close()) }()

	items, id, err := seedItems(ctx, store)
	require.NoError(b, err)

	b.Run("lookup", func(b *testing.B) {
		compareQueries(b, db, "SELECT name, score FROM items WHERE _id = ?", id,
			func(b *testing.B) {
				row, err := items.Read(ctx, id)
				if err != nil {
					b.Fatal(err)
				}
				name, _ := row.Get[string]("name")
				score, _ := row.Get[float64]("score")
				if name != "row-999" || score != 999 {
					b.Fatal(name, score)
				}
			},
			func(b *testing.B, rows *sql.Rows) {
				var name string
				var score float64
				if !rows.Next() {
					b.Fatal("missing row", rows.Err())
				}
				if err := rows.Scan(&name, &score); err != nil {
					b.Fatal(err)
				}
				if name != "row-999" || score != 999 {
					b.Fatal(name, score)
				}
			})
	})

	// These predicates select the same 100 rows. CASE keeps the VM in
	// the loop even when the arithmetic predicate can run directly.
	for _, tc := range []struct {
		name, query      string
		scale, threshold int
	}{
		{"count-1000", "SELECT COUNT(*) FROM items WHERE score >= ?", 1, 900},
		{"expr-1000", "SELECT COUNT(*) FROM items WHERE score * 2 >= ?", 2, 1800},
		{"case-1000", "SELECT COUNT(*) FROM items WHERE CASE WHEN score * 2 >= ? THEN TRUE ELSE FALSE END", 2, 1800},
	} {
		b.Run(tc.name, func(b *testing.B) {
			// RowReader reuses the decompression buffer just as SQL does.
			b.Run("reader", func(b *testing.B) {
				var reader table.RowReader
				b.ReportAllocs()
				for b.Loop() {
					count := 0
					for row, err := range items.Each(ctx) {
						if err != nil {
							b.Fatal(err)
						}
						reader.Reset(row)
						score, ok := reader.Get[float64]("score")
						if ok && score*float64(tc.scale) >= float64(tc.threshold) {
							count++
						}
					}
					if count != 100 {
						b.Fatal(count)
					}
				}
			})
			compareQueries(b, db, tc.query, tc.threshold,
				func(b *testing.B) {
					count := 0
					for row, err := range items.Each(ctx) {
						if err != nil {
							b.Fatal(err)
						}
						score, ok := row.Get[float64]("score")
						if ok && score*float64(tc.scale) >= float64(tc.threshold) {
							count++
						}
					}
					if count != 100 {
						b.Fatal(count)
					}
				},
				func(b *testing.B, rows *sql.Rows) {
					var count int
					if !rows.Next() {
						b.Fatal("missing count", rows.Err())
					}
					if err := rows.Scan(&count); err != nil {
						b.Fatal(err)
					}
					if count != 100 {
						b.Fatal(count)
					}
				})
		})
	}

	b.Run("sum-1000", func(b *testing.B) {
		compareQueries(b, db, "SELECT SUM(score * ?) FROM items", 2, func(b *testing.B) {
			var reader table.RowReader
			var sum float64
			for row, err := range items.Each(ctx) {
				if err != nil {
					b.Fatal(err)
				}
				reader.Reset(row)
				v, _ := reader.Get[float64]("score")
				sum += 2 * v
			}
			if sum != 999000 {
				b.Fatal(sum)
			}
		}, func(b *testing.B, rows *sql.Rows) {
			var sum float64
			if !rows.Next() {
				b.Fatal("missing sum", rows.Err())
			}
			if err := rows.Scan(&sum); err != nil {
				b.Fatal(err)
			}
			if sum != 999000 {
				b.Fatal(sum)
			}
		})
	})
	b.Run("aggregate-1000", func(b *testing.B) {
		compareQueries(b, db, "SELECT COUNT(*), SUM(score), AVG(score), MIN(score), MAX(score) FROM items", nil, func(b *testing.B) {
			var reader table.RowReader
			var sum, lo, hi float64
			count := 0
			for row, err := range items.Each(ctx) {
				if err != nil {
					b.Fatal(err)
				}
				reader.Reset(row)
				v, ok := reader.Get[float64]("score")
				if !ok {
					continue
				}
				if count == 0 || v < lo {
					lo = v
				}
				if count == 0 || v > hi {
					hi = v
				}
				count++
				sum += v
			}
			if count != 1000 || sum != 499500 || sum/float64(count) != 499.5 || lo != 0 || hi != 999 {
				b.Fatal(count, sum, lo, hi)
			}
		}, func(b *testing.B, rows *sql.Rows) {
			var count int
			var sum, avg, lo, hi float64
			if !rows.Next() {
				b.Fatal("missing aggregates", rows.Err())
			}
			if err := rows.Scan(&count, &sum, &avg, &lo, &hi); err != nil {
				b.Fatal(err)
			}
			if count != 1000 || sum != 499500 || avg != 499.5 || lo != 0 || hi != 999 {
				b.Fatal(count, sum, avg, lo, hi)
			}
		})
	})
	for _, tc := range []struct {
		name, query string
		grouped     bool
	}{
		{"group-1000", "SELECT score >= ? AS high, COUNT(*) AS n FROM items GROUP BY high HAVING n >= 500", true},
		{"distinct-1000", "SELECT DISTINCT score >= ? FROM items", false},
	} {
		b.Run(tc.name, func(b *testing.B) {
			compareQueries(b, db, tc.query, 500, func(b *testing.B) {
				var reader table.RowReader
				counts := make(map[bool]int)
				for row, err := range items.Each(ctx) {
					if err != nil {
						b.Fatal(err)
					}
					reader.Reset(row)
					v, _ := reader.Get[float64]("score")
					if tc.grouped {
						counts[v >= 500]++
					} else {
						counts[v >= 500] = 1
					}
				}
				if len(counts) != 2 || tc.grouped && (counts[true] != 500 || counts[false] != 500) {
					b.Fatal(counts)
				}
			}, func(b *testing.B, rows *sql.Rows) {
				var high bool
				var count int
				seen := 0
				for rows.Next() {
					if tc.grouped {
						if err := rows.Scan(&high, &count); err != nil {
							b.Fatal(err)
						}
						if count != 500 {
							b.Fatal(count)
						}
					} else if err := rows.Scan(&high); err != nil {
						b.Fatal(err)
					}
					if high {
						seen += 2
					} else {
						seen++
					}
				}
				if seen != 3 {
					b.Fatal(seen)
				}
			})
		})
	}

	b.Run("filter-1000", func(b *testing.B) {
		const wantSum = float64((900+999)*100/2 + 100*len("row-900"))
		compareQueries(b, db, "SELECT name, score FROM items WHERE score >= ?", 900,
			func(b *testing.B) {
				var sum float64
				for row, err := range items.Each(ctx) {
					if err != nil {
						b.Fatal(err)
					}
					score, ok := row.Get[float64]("score")
					if !ok || score < 900 {
						continue
					}
					name, _ := row.Get[string]("name")
					sum += score + float64(len(name))
				}
				if sum != wantSum {
					b.Fatal(sum)
				}
			},
			func(b *testing.B, rows *sql.Rows) {
				var sum, score float64
				var name string
				for rows.Next() {
					if err := rows.Scan(&name, &score); err != nil {
						b.Fatal(err)
					}
					sum += score + float64(len(name))
				}
				if sum != wantSum {
					b.Fatal(sum)
				}
			})
	})

	b.Run("top10-1000", func(b *testing.B) {
		vectors, err := seedVectors(ctx, store)
		require.NoError(b, err)
		query := make([]float32, 64)
		query[0] = 1
		native := func(b *testing.B) (out [10]float64) {
			i := 0
			for match, err := range vectors.Find(ctx, "embedding", query) {
				if err != nil {
					b.Fatal(err)
				}
				out[i] = match.Distance
				i++
				if i == len(out) {
					break
				}
			}
			if i != len(out) {
				b.Fatal(i)
			}
			return out
		}
		expected := native(b)
		compareQueries(b, db, "SELECT cosine_distance(embedding, ?) AS d FROM vectors ORDER BY d LIMIT 10", query,
			func(b *testing.B) {
				if native(b) != expected {
					b.Fatal("unexpected distances")
				}
			},
			func(b *testing.B, rows *sql.Rows) {
				var got [10]float64
				i := 0
				for rows.Next() {
					if i == len(got) {
						b.Fatal("too many rows")
					}
					if err := rows.Scan(&got[i]); err != nil {
						b.Fatal(err)
					}
					i++
				}
				if i != len(got) || got != expected {
					b.Fatal(got)
				}
			})
	})
}

func compareQueries(b *testing.B, db *sql.DB, query string, arg any, native func(*testing.B), scan func(*testing.B, *sql.Rows)) {
	ctx := context.Background()
	b.Run("native", func(b *testing.B) {
		native(b)
		b.ReportAllocs()
		for b.Loop() {
			native(b)
		}
	})
	for _, mode := range []string{"prepared", "sql"} {
		b.Run(mode, func(b *testing.B) {
			var args []any
			if arg != nil {
				args = []any{arg}
			}
			run := func() (*sql.Rows, error) { return db.QueryContext(ctx, query, args...) }
			if mode == "prepared" {
				stmt, err := db.PrepareContext(ctx, query)
				require.NoError(b, err)
				defer func() { require.NoError(b, stmt.Close()) }()
				run = func() (*sql.Rows, error) { return stmt.QueryContext(ctx, args...) }
			}
			read := func() {
				rows, err := run()
				if err != nil {
					b.Fatal(err)
				}
				scan(b, rows)
				if err := rows.Close(); err != nil {
					b.Fatal(err)
				}
				if err := rows.Err(); err != nil {
					b.Fatal(err)
				}
			}
			read()
			b.ReportAllocs()
			for b.Loop() {
				read()
			}
		})
	}
}

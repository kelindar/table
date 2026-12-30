package main

import (
	"context"
	"database/sql"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/kelindar/table"
	engine "github.com/kelindar/table/internal/sql"
	tablesql "github.com/kelindar/table/sql"
	"github.com/stretchr/testify/require"
)

// BenchmarkSQL uses one warm store for all paths. Each operation consumes
// the result, including database/sql conversion and cursor cleanup.
func BenchmarkSQL(b *testing.B) {
	ctx := b.Context()
	store := storeFor(b, serverFor(b))
	db := tablesql.Open(store)
	defer func() { require.NoError(b, db.Close()) }()

	items, id, err := seedItems(ctx, store, 1000)
	require.NoError(b, err)

	_, err = db.Exec("CREATE TABLE events (label TEXT CHECK (label IN ('A','B','C')),doc JSON)")
	require.NoError(b, err)
	events := make([]string, 1000)
	for i := range events {
		events[i] = fmt.Sprintf(`('%c','{"x":%d,"y":%d}')`, 'A'+i%3, i, i)
	}
	_, err = db.Exec("INSERT INTO events(label,doc) VALUES " + strings.Join(events, ","))
	require.NoError(b, err)
	list := make([]string, 256)
	for i := range list {
		list[i] = fmt.Sprint(i)
	}
	for _, tc := range []struct {
		name, query string
		want        int
	}{
		{"enum-group", "SELECT count(*) AS k FROM events GROUP BY label ORDER BY k DESC LIMIT 1", 334},
		{"json-edit", "SELECT sum(CAST(json_extract(json_set(doc,'$.x',7),'$.x') AS INTEGER)) FROM events", 7000},
		{"json-contains", `SELECT count(*) FROM events WHERE json_contains(doc,'{"x":42}')`, 1},
		{"json-doc", "SELECT sum(CAST(json_extract(doc,'$.x') AS REAL)+CAST(json_extract(doc,'$.y') AS REAL)) FROM events", 999000},
		{"json-math", "SELECT sum(CAST(json_extract(doc,'$.x') + json_extract(doc,'$.y') AS REAL)) FROM events", 999000},
		{"filter-sum", "SELECT SUM(score) FROM items WHERE score >= 100", 494550},
		{"filtered-real", "SELECT sum(score) FILTER(WHERE score>=100) FROM items", 494550},
		{"extrema", "SELECT max(score)-min(score) FROM items", 999},
		{"text-extrema", "SELECT length(min(name))+length(max(name)) FROM items", 12},
		{"date-diff", "SELECT sum(date_diff('day','1970-01-01',CAST(score AS INTEGER)*86400)) FROM items", 499500},
		{"strftime", "SELECT count(*) FROM items WHERE strftime('%Y-%m-%d %H:%M:%S', CAST(score AS INTEGER)) < '1970-01-01 00:10:00'", 600},
		{"window-sum", "SELECT sum(score) OVER (ORDER BY score ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) FROM items ORDER BY score DESC LIMIT 1", 4985},
		{"window", "SELECT row_number() OVER(ORDER BY score) AS rn FROM items ORDER BY score DESC LIMIT 1", 1000},
		{"union", "SELECT count(*) FROM (SELECT score FROM items WHERE score<750 UNION SELECT score FROM items WHERE score>=250)", 1000},
		{"intersect", "SELECT count(*) FROM (SELECT score FROM items WHERE score<750 INTERSECT SELECT score FROM items WHERE score>=250)", 500},
		{"except", "SELECT count(*) FROM (SELECT score FROM items WHERE score<750 EXCEPT SELECT score FROM items WHERE score>=250)", 250},
		{"cte", "WITH x AS (SELECT score FROM items WHERE score>=500) SELECT SUM(score) FROM x", 374750},
		{"group-param", "SELECT score FROM items WHERE score>=? GROUP BY score ORDER BY score DESC LIMIT 1", 999},
		{"shared", "SELECT sum(abs(score)+abs(score)) FROM items", 999000},
		{"math", "SELECT SUM(round(sqrt(pow(score,2)),1)) FROM items", 499500},
		{"json-fields", `SELECT sum(CAST(json_extract(json_object('s',score),'$.s') AS REAL)+CAST(json_extract(json_object('s',score),'$.s') AS REAL)) FROM items`, 999000},
		{"percentiles", "SELECT round(median(score)+percentile(score,90)+percentile(score,99)) FROM items", 2388},
		{"mixed-aggregate", "SELECT count(*)+sum(score)+avg(score)+min(score)+max(score)+median(score) FROM items", 502498},
		{"pattern", "SELECT COUNT(*) FROM items WHERE name REGEXP ?", 100},
		{"text-eq", "SELECT COUNT(*) FROM items WHERE name='row-42'", 1},
		{"int-group", "SELECT CAST(score AS INTEGER) FROM items GROUP BY 1 ORDER BY 1 DESC LIMIT 1", 999},
		{"top-name", "SELECT score FROM items ORDER BY name DESC LIMIT 1", 999},
		{"moments", "SELECT round(var_pop(score)+stddev_pop(score)+var_samp(score)+covar_pop(score,score)+covar_samp(score,score)+corr(score,score)) FROM items", 333790},
		{"analytics", "SELECT round(weighted_avg(score,score)+corr(score,score)) FROM items", 667},
		{"in-pairs", "SELECT count(*) FROM items WHERE (score,name) IN ((1,'row-1'),(42,'row-42'),(999,'row-998'))", 2},
		{"in256", "SELECT COUNT(*) FROM items WHERE score IN (" + strings.Join(list, ",") + ")", 256},
		{"in-subquery", "SELECT count(*) FROM items WHERE score IN (SELECT score FROM items WHERE score>=100)", 900},
		{"id-intersect", "SELECT COUNT(*) FROM items WHERE _id=? AND _id IN ('" + strings.Join(list, "','") + "',?)", 1},
		{"fold", "SELECT SUM(score+(2+3)*(7-4)) FROM items", 514500},
		{"strings", "SELECT length(lower(?))", 5},
		{"keyset-or", "SELECT score FROM items WHERE (name>'row-899') OR ((name='row-899') AND (_id>'')) ORDER BY name,_id LIMIT 1", 899},
		{"keyset", "SELECT COUNT(*) FROM items WHERE (score,_id) > (899,'')", 101},
		{"like-escape", "SELECT COUNT(*) FROM items WHERE name LIKE 'row-9%' ESCAPE '!'", 111},
		{"glob", "SELECT COUNT(*) FROM items WHERE name GLOB 'row-9[0-9][0-9]'", 100},
		{"stats", "SELECT variance(score)+median(score)-499.75 FROM items", 83333},
		{"ordered", "SELECT length(group_concat(name ORDER BY score DESC)) FROM items", 7889},
		{"visible", "SELECT COUNT(*) FROM items", 1000},
		{"changing", "SELECT COUNT(*) FROM items WHERE score * 2 >= ?", 100},
		{"group-top", "SELECT score FROM items GROUP BY score ORDER BY score DESC LIMIT 1", 999},
		{"repeated", "SELECT SUM(score*score + score*score) FROM items", 665667000},
		{"self-divide", "SELECT SUM(score/score) FROM items", 999},
		{"conditional", "SELECT COUNT(*) FILTER (WHERE score >= 900) FROM items", 100},
		{"json", "SELECT json_extract(json_set('{}', '$.n', 42),'$.n')", 42},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := db.Prepare(tc.query)
			require.NoError(b, err)
			defer stmt.Close()
			var got float64
			toggle := 0
			b.ReportAllocs()
			for b.Loop() {
				var row *sql.Row
				if tc.name == "group-param" {
					row = stmt.QueryRow(500)
				} else if tc.name == "id-intersect" {
					row = stmt.QueryRow(id, id)
				} else if tc.name == "pattern" {
					row = stmt.QueryRow("^row-9[0-9]{2}$")
				} else if tc.name == "strings" {
					toggle ^= 1
					row = stmt.QueryRow([]string{"Hello", "TEST"}[toggle])
				} else if tc.name == "changing" {
					toggle ^= 1
					row = stmt.QueryRow(1800 + toggle*2)
				} else {
					row = stmt.QueryRow()
				}
				if err := row.Scan(&got); err != nil || math.Abs(got-float64(tc.want-toggle)) > 1e-6 {
					b.Fatal(got, err)
				}
			}
		})
	}
	b.Run("bind-aggregates", func(b *testing.B) {
		// Parse once, skip Prepare to bind fresh reducers on each point query.
		e := &engine.Engine{Store: store}
		stmt, err := engine.Parse("SELECT count(*),sum(score),avg(score) FROM items WHERE _id='" + id + "'")
		require.NoError(b, err)
		b.ReportAllocs()
		for b.Loop() {
			out, err := stmt.Run(ctx, e, nil, true)
			if err != nil || len(out.Values) != 3 || out.Values[0] != int64(1) || out.Values[1] != 999.0 || out.Values[2] != 999.0 {
				b.Fatal(out.Values, err)
			}
		}
	})
	b.Run("adhoc", func(b *testing.B) {
		b.ReportAllocs()
		var count int
		for b.Loop() {
			if err := db.QueryRow("SELECT COUNT(*) FROM items WHERE _id=?", id).Scan(&count); err != nil || count != 1 {
				b.Fatal(err, count)
			}
		}
	})
	b.Run("id-union", func(b *testing.B) {
		stmt, err := db.Prepare("SELECT COUNT(*) FROM items WHERE _id=? OR _id=?")
		require.NoError(b, err)
		defer stmt.Close()
		var got int
		b.ReportAllocs()
		for b.Loop() {
			if err := stmt.QueryRow(id, id).Scan(&got); err != nil || got != 1 {
				b.Fatal(got, err)
			}
		}
	})
	// Include receipt durability in the cost. Adding zero preserves the seed.
	b.Run("update", func(b *testing.B) {
		stmt, err := db.Prepare("UPDATE items SET score=score+? WHERE _id=? RETURNING score")
		require.NoError(b, err)
		defer stmt.Close()
		var got float64
		b.ReportAllocs()
		for b.Loop() {
			if err := stmt.QueryRow(0.0, id).Scan(&got); err != nil || got != 999 {
				b.Fatal(got, err)
			}
		}
	})
	b.Run("wide", func(b *testing.B) {
		schema := table.Schema{}
		for i := range 16 {
			schema[fmt.Sprintf("f%02d", i)] = "INTEGER"
		}
		wide, err := store.Open(ctx, "wide", schema)
		require.NoError(b, err)
		for i := wide.Stats().Rows; i < 1000; i++ {
			row, receipt := wide.Insert(ctx, func(row *table.Row) error {
				for field := range schema {
					if err := row.Set(field, i%100); err != nil {
						return err
					}
				}
				return nil
			})
			if row.ID() == "" {
				b.Fatal(receipt.Wait())
			}
		}
		require.NoError(b, store.Flush(ctx))
		stmt, err := db.Prepare("SELECT * FROM wide")
		require.NoError(b, err)
		defer stmt.Close()
		var dest [17]any
		var vals [17]any
		for i := range dest {
			dest[i] = &vals[i]
		}
		b.ReportAllocs()
		for b.Loop() {
			rows, err := stmt.Query()
			if err != nil {
				b.Fatal(err)
			}
			total := int64(0)
			for rows.Next() {
				if err := rows.Scan(dest[:]...); err != nil {
					b.Fatal(err)
				}
				total += vals[16].(int64)
			}
			if rows.Err() != nil || total != 49500 {
				b.Fatal(total, rows.Err())
			}
		}
	})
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

	// These predicates select the same 100 rows. CASE keeps conditional evaluation in
	// the loop even when the arithmetic predicate can run directly.
	for _, tc := range []struct {
		name, query      string
		scale, threshold int
	}{
		{"count", "SELECT COUNT(*) FROM items WHERE score >= ?", 1, 900},
		{"expr", "SELECT COUNT(*) FROM items WHERE score * 2 >= ?", 2, 1800},
		{"case", "SELECT COUNT(*) FROM items WHERE CASE WHEN score * 2 >= ? THEN TRUE ELSE FALSE END", 2, 1800},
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

	b.Run("sum", func(b *testing.B) {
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
	b.Run("aggregate", func(b *testing.B) {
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
		{"group", "SELECT score >= ? AS high, COUNT(*) AS n FROM items GROUP BY high HAVING n >= 500", true},
		{"distinct", "SELECT DISTINCT score >= ? FROM items", false},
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

	b.Run("filter", func(b *testing.B) {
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

	b.Run("order", func(b *testing.B) {
		items, err := store.Open(ctx, "ordering", table.Schema{"bucket": "INTEGER", "score": "REAL"})
		require.NoError(b, err)
		for i := range 1000 {
			row, receipt := items.Insert(ctx, func(r *table.Row) error {
				if i%10 != 9 {
					if err := r.Set("bucket", i%10); err != nil {
						return err
					}
				}
				return r.Set("score", i)
			})
			if row.ID() == "" {
				b.Fatal(receipt.Wait())
			}
		}
		require.NoError(b, store.Flush(ctx))
		for _, tc := range []struct {
			name, order string
			first, step int
		}{
			{"single", "score DESC", 999, 1},
			{"multi", "bucket ASC NULLS LAST, score DESC", 990, 10},
			{"nulls-first", "bucket ASC NULLS FIRST, score DESC", 999, 10},
		} {
			b.Run(tc.name, func(b *testing.B) {
				query := "SELECT score FROM ordering ORDER BY " + tc.order + " LIMIT ?"
				check := func(b *testing.B, i int, v float64) {
					if i >= 10 || v != float64(tc.first-i*tc.step) {
						b.Fatal(i, v)
					}
				}
				compareQueries(b, db, query, 10, func(b *testing.B) {
					var reader table.RowReader
					type item struct {
						bucket int64
						score  float64
					}
					var top [10]item
					count := 0
					for row, err := range items.Each(ctx) {
						if err != nil {
							b.Fatal(err)
						}
						reader.Reset(row)
						var v item
						if tc.name != "single" {
							bucket, ok := reader.Get[int64]("bucket")
							if !ok {
								bucket = 10
								if tc.name == "nulls-first" {
									bucket = -1
								}
							}
							v.bucket = bucket
						}
						v.score, _ = reader.Get[float64]("score")
						pos := count
						for pos > 0 && (v.bucket < top[pos-1].bucket || v.bucket == top[pos-1].bucket && v.score > top[pos-1].score) {
							if pos < len(top) {
								top[pos] = top[pos-1]
							}
							pos--
						}
						if pos < len(top) {
							top[pos] = v
							count = min(count+1, len(top))
						}
					}
					for i, v := range top {
						check(b, i, v.score)
					}
				}, func(b *testing.B, rows *sql.Rows) {
					var score float64
					i := 0
					for rows.Next() {
						if err := rows.Scan(&score); err != nil {
							b.Fatal(err)
						}
						check(b, i, score)
						i++
					}
					if i != 10 {
						b.Fatal(i)
					}
				})
			})
		}
	})

	b.Run("vector-metrics", func(b *testing.B) {
		_, err := seedVectors(ctx, store, 64)
		require.NoError(b, err)
		stmt, err := db.Prepare("SELECT SUM(dot_product(embedding,?)),SUM(vector_norm(embedding)) FROM vectors")
		require.NoError(b, err)
		defer stmt.Close()
		query := make([]float32, 64)
		query[0] = 1
		var dot, norm float64
		b.ReportAllocs()
		for b.Loop() {
			if err := stmt.QueryRow(query).Scan(&dot, &norm); err != nil || norm < 5000 || norm > 6000 {
				b.Fatal(dot, norm, err)
			}
		}
	})
	b.Run("vector-top10", func(b *testing.B) {
		vectors, err := seedVectors(ctx, store, 64)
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

// BenchmarkSQLScale separates indexed reads, full scans, and bounded vs
// unbounded sorting. Setup and statement preparation are outside b.Loop.
func BenchmarkSQLScale(b *testing.B) {
	n := 1000
	value := os.Getenv("TABLE_BENCH_ROWS")
	if value == "all" {
		for _, size := range []int{1000, 100000, 1000000} {
			b.Run(strconv.Itoa(size), func(b *testing.B) { benchScale(b, size) })
		}
		return
	}
	if value != "" {
		size, err := strconv.Atoi(value)
		require.NoError(b, err)
		require.GreaterOrEqual(b, size, 10)
		n = size
	}
	benchScale(b, n)
}

func benchScale(b *testing.B, n int) {
	ctx := b.Context()
	store := storeFor(b, serverFor(b), table.WithFlushInterval(time.Hour))
	db := tablesql.Open(store)
	defer db.Close()
	items, id, err := seedItems(ctx, store, n)
	require.NoError(b, err)
	b.Run("random", func(b *testing.B) {
		ids := make([]string, 0, n)
		for row, err := range items.Each(ctx) {
			check(err)
			ids = append(ids, row.ID())
		}
		require.Len(b, ids, n)
		rng := rand.New(rand.NewPCG(1, 2))
		for b.Loop() {
			must(items.Read(ctx, ids[rng.IntN(n)]))
		}
	})
	for _, tc := range []struct {
		name, query string
		args        []any
		want        float64
	}{
		{"id", "SELECT score FROM items WHERE _id=?", []any{id}, float64(n - 1)},
		{"sum", "SELECT SUM(score) FROM items", nil, float64(n) * float64(n-1) / 2},
		{"filter", "SELECT COUNT(*) FROM items WHERE score>=?", []any{n - 10}, 10},
		{"top", "SELECT score FROM items ORDER BY name LIMIT 1", nil, 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			stmt, err := db.PrepareContext(ctx, tc.query)
			require.NoError(b, err)
			defer stmt.Close()
			var got float64
			for b.Loop() {
				if err := stmt.QueryRowContext(ctx, tc.args...).Scan(&got); err != nil || got != tc.want {
					b.Fatal(got, err)
				}
			}
		})
	}
	b.Run("sort", func(b *testing.B) {
		stmt, err := db.PrepareContext(ctx, "SELECT name FROM items ORDER BY name")
		require.NoError(b, err)
		defer stmt.Close()
		for b.Loop() {
			scanNames(ctx, stmt, n)
		}
	})
}

// Use two full blocks so reads exercise the boolean masks, including NULLs.
func BenchmarkSQLBooleans(b *testing.B) {
	db := tablesql.Open(storeFor(b, serverFor(b)))
	defer db.Close()
	must(db.Exec("CREATE TABLE flags(n INTEGER,active BOOLEAN)"))
	must(db.Exec("INSERT INTO flags(n,active) VALUES " + strings.TrimSuffix(strings.Repeat("(1,true),(2,false),(3,true),", 512), ",")))
	must(db.Exec("INSERT INTO flags(n) VALUES " + strings.TrimSuffix(strings.Repeat("(4),", 512), ",")))
	stmt := must(db.Prepare("SELECT count_if(active),bool_and(active),bool_or(active) FROM flags"))
	defer stmt.Close()
	var count int
	var all, anyTrue bool
	b.ReportAllocs()
	for b.Loop() {
		check(stmt.QueryRow().Scan(&count, &all, &anyTrue))
		if count != 1024 || all || !anyTrue {
			b.Fatal(count, all, anyTrue)
		}
	}
}

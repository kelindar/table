package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"fmt"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/row"
	"github.com/kelindar/table/internal/schema"
	tablesql "github.com/kelindar/table/sql"
)

type hotCases struct {
	directory, pinned, results, trials, owned, raw, aggregate, pairs func(int)
	native, multiBlob, sharedFilter                                  func(int)
}

// Build a compact directory explicitly so a change in checkpoint timing
// cannot silently turn this into a regular map lookup.
func directoryRead() func(int) {
	defs := map[string]schema.Definition{"n": {Kind: schema.Integer}}
	ids := make([]string, row.BlockRows)
	records := make(map[string]codec.Record, len(ids))
	for i := range ids {
		ids[i] = fmt.Sprintf("%026d", i)
		var fields codec.Fields
		fields.Advance("n", codec.Stamp{})
		records[ids[i]] = codec.Record{Exists: true, Payload: []byte(`{"n":1}`), Fields: fields}
	}
	index := row.NewIndex(records, defs)
	batch := index.Freeze(records, defs)
	check(batch.Build(defs))
	batch.Install(records, &index)
	index.Compact(defs)
	if len(index.Packed) != 0 || index.PackedLen() != len(ids) {
		panic("expected compact directory")
	}
	return func(i int) {
		id := ids[i%len(ids)]
		if ref := index.Location(id); ref.ID != id {
			panic("incorrect directory lookup")
		}
	}
}

func pinnedDB(ctx context.Context, items *table.Table) *sql.DB {
	return tablesql.OpenTable(must(items.Version(ctx, must(items.Pin(ctx)))))
}

func scanNames(ctx context.Context, stmt *sql.Stmt, want int) {
	rows := must(stmt.QueryContext(ctx))
	var prev, name string
	count := 0
	for rows.Next() {
		check(rows.Scan(&name))
		if name <= prev {
			panic("unexpected text order")
		}
		prev = name
		count++
	}
	check(rows.Err())
	if count != want {
		panic(count)
	}
}

func cachedPage(db *sql.DB, ids []string) func(int) {
	const query = "SELECT n FROM events WHERE (n,_id)>(?,?) ORDER BY n,_id LIMIT 20"
	var n int64
	return func(i int) {
		pos := 500 + i%100
		drain(must(db.Query(query, pos, ids[pos])), 20, &n)
		if n != int64(pos+20) {
			panic(n)
		}
	}
}

func groupedFilter(db *sql.DB) func(int) {
	must(db.Exec("CREATE TABLE samples(k INTEGER, n INTEGER)"))
	must(db.Exec("INSERT INTO samples(k,n) VALUES " + strings.TrimSuffix(strings.Repeat("(1,0),(1,2),(2,0),(2,3),", 250), ",")))
	const query = "SELECT k,count(*),sum(n),avg(n) FILTER(WHERE n>1) FROM samples GROUP BY k"
	var k, count, total int64
	var avg float64
	return func(int) {
		rows := must(db.Query(query))
		groups := 0
		for rows.Next() {
			check(rows.Scan(&k, &count, &total, &avg))
			if count != 500 || total != (k+1)*250 || avg != float64(k+1) {
				panic(k)
			}
			groups++
		}
		check(rows.Err())
		if groups != 2 {
			panic(groups)
		}
	}
}

func blobDecode(db *sql.DB, borrow bool) func(int) {
	const query = "SELECT payload FROM events WHERE n>=? AND n<? ORDER BY n"
	var owned []byte
	var raw sql.RawBytes
	var dest any = &owned
	if borrow {
		dest = &raw
	}
	return func(int) {
		rows := must(db.Query(query, 0, 1000))
		n := 0
		var sum uint64
		for rows.Next() {
			check(rows.Scan(dest))
			data := owned
			if borrow {
				data = raw
			}
			sum += binary.LittleEndian.Uint64(data)
			n++
		}
		check(rows.Err())
		if n != 1000 || sum != 0 {
			panic("invalid BLOB scan")
		}
	}
}

func experiment(db *sql.DB, size int) func(int) {
	query := "SELECT n,payload FROM events WHERE n>=? ORDER BY n LIMIT ?"
	var n int64
	var payload sql.RawBytes
	args := []any{&n, &payload}
	if size == 20 {
		query = "SELECT n,payload,_id,active FROM events WHERE n>=? ORDER BY n LIMIT ?"
		args = append(args, new(string), new(bool))
	}
	return func(int) {
		rows := must(db.Query(query, 0, size))
		count := 0
		for rows.Next() {
			check(rows.Scan(args...))
			if n != int64(count) || binary.LittleEndian.Uint64(payload) != 0 {
				panic(n)
			}
			count++
		}
		check(rows.Err())
		if count != size {
			panic(count)
		}
	}
}

func armBucket(db *sql.DB, buckets int) func(int) {
	must(db.Exec("CREATE TABLE trials(arm INTEGER,bucket INTEGER,n INTEGER)"))
	// Keep 1,000 rows for both the small linear search and the hash index.
	size := 2 * buckets
	values := make([]string, size)
	for i := range values {
		values[i] = fmt.Sprintf("(%d,%d,%d)", i/buckets, i%buckets, i+1)
	}
	repeats := 1000 / size
	tuples := strings.Repeat(strings.Join(values, ",")+",", repeats)
	must(db.Exec("INSERT INTO trials(arm,bucket,n) VALUES " + strings.TrimSuffix(tuples, ",")))
	var arm, bucket, count, sum int64
	var avg float64
	return func(int) {
		rows := must(db.Query("SELECT arm,bucket,count(*),sum(n),avg(n) FILTER(WHERE n>0) FROM trials GROUP BY arm,bucket"))
		groups := 0
		for rows.Next() {
			check(rows.Scan(&arm, &bucket, &count, &sum, &avg))
			n := int64(buckets)*arm + bucket + 1
			if count != int64(repeats) || sum != count*n || avg != float64(n) {
				panic(arm)
			}
			groups++
		}
		check(rows.Err())
		if groups != size {
			panic(groups)
		}
	}
}

func nativePage(db *sql.DB) func(int) {
	var n int
	var copyN uint32
	return func(int) {
		rows := must(db.Query("SELECT n,n FROM events WHERE n>=500 ORDER BY n LIMIT 20"))
		i := 500
		for rows.Next() {
			check(rows.Scan(&n, &copyN))
			if n != i || int(copyN) != i {
				panic(n)
			}
			i++
		}
		check(rows.Err())
		if i != 520 {
			panic(i)
		}
	}
}

func multiBlob(db *sql.DB) func(int) {
	var a, b sql.RawBytes
	return func(int) {
		rows := must(db.Query("SELECT payload,payload FROM events ORDER BY n"))
		count := 0
		for rows.Next() {
			check(rows.Scan(&a, &b))
			if len(a) != 128 || len(b) != 128 || &a[0] == &b[0] {
				panic(count)
			}
			count++
		}
		check(rows.Err())
		if count != 1000 {
			panic(count)
		}
	}
}

func sharedFilter(db *sql.DB) func(int) {
	const q = "SELECT count(*) FILTER(WHERE active),sum(n) FILTER(WHERE active),avg(n) FILTER(WHERE active) FROM events"
	var count, sum int64
	var avg float64
	return func(int) {
		check(db.QueryRow(q).Scan(&count, &sum, &avg))
		if count != 100 || sum != 49500 || avg != 495 {
			panic(count)
		}
	}
}

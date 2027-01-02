//go:build ignore

// Run from the SQL reference module to reuse its SQLite driver.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"flag"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"github.com/kelindar/table"
	_ "modernc.org/sqlite"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func must[T any](v T, err error) T { check(err); return v }

func median(times []time.Duration) time.Duration {
	slices.Sort(times)
	n := len(times)
	return (times[(n-1)/2] + times[n/2]) / 2
}

func main() {
	n := flag.Int("rows", 32768, "number of embeddings")
	count := flag.Int("reads", 3179, "random point reads per pass")
	budget := flag.Int64("memory", 16, "Table memory budget (MiB)")
	runs := flag.Int("runs", 3, "paired first and warm passes")
	batch := flag.Int("batch", 128, "SQLite IN batch size")
	flag.Parse()
	if *n < *count || *count < 1 || *runs < 1 || *batch < 1 || *budget < 1 {
		panic("expected rows >= reads and positive flags")
	}
	dir := must(os.MkdirTemp("", "table-embeddings-"))
	defer os.RemoveAll(dir)
	path := filepath.ToSlash(dir)
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	location := (&url.URL{Scheme: "file", Path: path + "/store"}).String()
	ctx := context.Background()
	db := must(sql.Open("sqlite", filepath.Join(dir, "ref.db")))

	db.SetMaxOpenConns(1)
	must(db.Exec("CREATE TABLE embeddings(id TEXT PRIMARY KEY, data BLOB NOT NULL)"))
	tx := must(db.Begin())
	insert := must(tx.Prepare("INSERT INTO embeddings VALUES(?,?)"))
	writer := must(table.New(location))
	t := must(writer.Open(ctx, "embeddings", table.Schema{"data": "BLOB"}))
	// Use the same random keys and opaque 512-component FP32 payloads in both stores.
	rnd := rand.New(rand.NewPCG(42, 17))
	sample := rand.New(rand.NewPCG(29, 13))
	ids := make([]string, *count)
	want := make(map[string][]byte, *count)
	for i := range *n {
		key := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(i))))
		data := make([]byte, 2048)
		for j := 0; j < len(data); j += 4 {
			binary.LittleEndian.PutUint32(data[j:], math.Float32bits(rnd.Float32()*2-1))
		}
		must(insert.Exec(key, data))
		r, receipt := t.Write(ctx, key, func(r *table.Row) error { return r.Set("data", data) })
		if r.ID() == "" {
			check(receipt.Wait())
		}
		if i%2048 == 2047 {
			check(writer.Flush(ctx))
		}
		if i < *count {
			ids[i] = key
			want[key] = data
		} else if j := sample.IntN(i + 1); j < *count {
			delete(want, ids[j])
			ids[j] = key
			want[key] = data
		}
	}
	check(tx.Commit())
	check(writer.Close(ctx))
	sample.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	check(db.Close())
	fmt.Printf("%d rows, %d random keys, %d MiB, %d paired runs\n", *n, *count, *budget, *runs)
	var stored int64
	check(filepath.Walk(filepath.Join(dir, "store"), func(_ string, info fs.FileInfo, err error) error {
		if err == nil && info.Mode().IsRegular() {
			stored += info.Size()
		}
		return err
	}))
	fmt.Printf("Disk MiB        SQLite %.1f  Table %.1f\n", float64(must(os.Stat(filepath.Join(dir, "ref.db"))).Size())/(1<<20), float64(stored)/(1<<20))
	args := make([]any, len(ids))
	for i, id := range ids {
		args[i] = id
	}
	type timing struct{ first, warm []time.Duration }
	var sqliteTimes, tableTimes timing
	got := make(map[string][]byte, *count)
	measure := func(times *timing, run func()) {
		runtime.GC()
		for _, sample := range []*[]time.Duration{&times.first, &times.warm} {
			clear(got)
			start := time.Now()
			run()
			*sample = append(*sample, time.Since(start))
			for id, b := range want {
				if !bytes.Equal(got[id], b) {
					panic("incorrect result for " + id)
				}
			}
		}
	}
	sqlitePass := func() {
		db := must(sql.Open("sqlite", filepath.Join(dir, "ref.db")))
		defer db.Close()
		db.SetMaxOpenConns(1)
		stmts := make(map[int]*sql.Stmt)
		for chunk := range slices.Chunk(args, *batch) {
			if stmts[len(chunk)] == nil {
				q := "SELECT id,data FROM embeddings WHERE id IN (?" + strings.Repeat(",?", len(chunk)-1) + ")"
				stmts[len(chunk)] = must(db.Prepare(q))
				defer stmts[len(chunk)].Close()
			}
		}
		measure(&sqliteTimes, func() {
			for chunk := range slices.Chunk(args, *batch) {
				rows := must(stmts[len(chunk)].Query(chunk...))
				for rows.Next() {
					var key string
					var b []byte
					check(rows.Scan(&key, &b))
					got[key] = b
				}
				check(rows.Err())
				check(rows.Close())
			}
		})
	}
	open := func() (*table.Store, *table.Table) {
		s := must(table.New(location, table.WithMaxMemory(*budget<<20), table.WithRefreshInterval(time.Hour)))
		return s, must(s.Open(ctx, "embeddings", nil))
	}
	tablePass := func() {
		s, t := open()
		defer func() { check(s.Close(ctx)) }()
		measure(&tableTimes, func() {
			for _, key := range ids {
				r := must(t.Read(ctx, key))
				got[key], _ = r.Get[[]byte]("data")
			}
		})
	}
	for i := range *runs {
		if i%2 == 0 {
			sqlitePass()
			tablePass()
		} else {
			tablePass()
			sqlitePass()
		}
	}
	fmt.Printf("SQLite batch    first %s  warm %s\n", median(sqliteTimes.first), median(sqliteTimes.warm))
	fmt.Printf("Table           first %s  warm %s\n", median(tableTimes.first), median(tableTimes.warm))
	s, t := open()
	defer func() { check(s.Close(ctx)) }()
	scans := make([]time.Duration, *runs+1)
	for i := range scans {
		start := time.Now()
		total := 0
		for r, err := range t.Each(ctx) {
			check(err)
			b, _ := r.Get[[]byte]("data")
			total += len(b)
		}
		if total != *n*2048 {
			panic("incomplete scan")
		}
		scans[i] = time.Since(start)
	}
	fmt.Printf("Table scan      first %s  warm %s\n", scans[0], median(scans[1:]))
}

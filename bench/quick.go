package main

import (
	"context"
	"database/sql"
	"encoding/json/jsontext"
	"fmt"
	"sync"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	tablesql "github.com/kelindar/table/sql"
)

func check(err error) {
	if err != nil {
		panic(err)
	}
}

func must[T any](v T, err error) T { check(err); return v }

func benchmarkSchema() table.Schema { return table.Schema{"name": "TEXT", "score": "REAL"} }

type fixture struct {
	ctx                                 context.Context
	store                               *table.Store
	items, inserts, peer, vectors, view *table.Table
	tables                              [24]*table.Table
	version                             table.Version
	id                                  string
	row                                 table.Row
	lookup, sum, page                   *sql.Stmt
}

func bucketFor(server *mock.Server) *s3.Bucket {
	return s3.NewBucket(aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3"), "table-bench")
}

func withFixture(run func(*fixture)) {
	ctx := context.Background()
	server := mock.New("table-bench", "us-east-1")
	defer server.Close()
	server.SetRequestLogging(false)
	bucket := bucketFor(server)
	open := func(prefix string) *table.Store {
		return must(table.New("s3://table-bench/"+prefix, table.WithBucket(bucket)))
	}
	store, peer, multi := open("bench"), open("bench"), open("multi")
	defer func() { check(store.Close(ctx)) }()
	defer func() { check(peer.Close(ctx)) }()
	defer func() { check(multi.Close(ctx)) }()

	f := &fixture{ctx: ctx, store: store}
	items, id, err := seedItems(ctx, store, 1000)
	check(err)
	f.items, f.id, f.row = items, id, must(items.Read(ctx, id))
	f.inserts = must(store.Open(ctx, "inserts", benchmarkSchema()))
	f.peer = must(peer.Open(ctx, "items", nil))
	for i := range f.tables {
		f.tables[i] = must(multi.Open(ctx, fmt.Sprintf("items-%02d", i), benchmarkSchema()))
	}
	f.vectors = must(seedVectors(ctx, store))
	f.version = must(items.Pin(ctx))
	f.view = must(items.Version(ctx, f.version))
	db := tablesql.OpenTable(f.view)
	defer func() { check(db.Close()) }()
	prepare := func(q string) *sql.Stmt { return must(db.Prepare(q)) }
	f.lookup = prepare("SELECT score FROM items WHERE _id=?")
	f.sum = prepare("SELECT SUM(score) FROM items")
	f.page = prepare("SELECT score FROM items ORDER BY name DESC LIMIT 1")
	defer f.lookup.Close()
	defer f.sum.Close()
	defer f.page.Close()
	run(f)
}

// Listing walks the same registrations without opening a store.
func cases(f *fixture, run func(string, func(int), ...int)) {
	ctx := context.Background()
	run("read/row", func(int) { must(f.items.Read(ctx, f.id)) })
	run("read/score", func(int) {
		if score, ok := f.row.Get[float64]("score"); !ok || score != 999 {
			panic(score)
		}
	})
	run("read/fields", func(int) {
		name, _ := f.row.Get[string]("name")
		score, _ := f.row.Get[float64]("score")
		if name != "row-999" || score != 999 {
			panic("wrong row")
		}
	})
	run("scan/rows", func(int) {
		n := 0
		for _, err := range f.items.Each(ctx) {
			check(err)
			n++
		}
		if n != 1000 {
			panic(n)
		}
	})
	run("scan/fields", func(int) {
		var total float64
		for row, err := range f.items.Each(ctx) {
			check(err)
			name, _ := row.Get[string]("name")
			score, ok := row.Get[float64]("score")
			if name == "" || !ok {
				panic("missing field")
			}
			total += score
		}
		if total != 499500 {
			panic(total)
		}
	})
	number := jsontext.Value("12.5")
	data := []byte(`{"score":12.5}`)
	run("json/set", func(int) { row := f.row; check(row.Set("score", number)) })
	run("json/decode", func(int) { row := f.row; check(row.UnmarshalJSON(data)) })
	run("pin/open", func(int) { must(f.items.Version(ctx, f.version)) })
	run("pin/read", func(int) { must(f.view.Read(ctx, f.id)) })
	run("sql/lookup", func(int) { verify(f.lookup.QueryRow(f.id), 999) })
	run("sql/first", func(int) { verify(f.page.QueryRow(), 999) })
	run("sql/sum", func(int) { verify(f.sum.QueryRow(), 499500) })
	query := make([]float32, 64)
	query[0] = 1
	run("vector/top10", func(int) {
		n := 0
		for _, err := range f.vectors.Find(ctx, "embedding", query) {
			check(err)
			n++
			if n == 10 {
				return
			}
		}
		panic(n)
	})
	run("write/insert", func(i int) { f.admit(f.inserts, "", i) })
	run("write/update", func(i int) { f.admit(f.items, f.id, i) })
	run("write/wait", func(i int) { write(ctx, f.items, f.id, i) })
	run("sync/refresh", func(i int) { write(ctx, f.items, f.id, i); check(f.peer.Refresh(ctx)) })
	run("parallel/read", func(int) {
		parallel(8, func(int) { must(f.items.Read(ctx, f.id)) })
	})
	run("parallel/batch", func(int) {
		parallel(8, func(int) {
			for range 256 {
				must(f.items.Read(ctx, f.id))
			}
		})
	}, 8*256)
	run("parallel/write", func(i int) { parallel(4, func(int) { write(ctx, f.items, f.id, i) }) })
	run("parallel/tables", func(i int) { parallel(len(f.tables), func(j int) { write(ctx, f.tables[j], "", i) }) })
}

func verify(row *sql.Row, want float64) {
	var got float64
	check(row.Scan(&got))
	if got != want {
		panic(got)
	}
}

func parallel(n int, fn func(int)) {
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { fn(i) })
	}
	wg.Wait()
}

func write(ctx context.Context, t *table.Table, id string, i int) {
	_, r := t.Write(ctx, id, func(row *table.Row) error { return row.Set("score", float64(i)) })
	check(r.Wait())
}

func (f *fixture) admit(t *table.Table, id string, i int) {
	row, r := t.Write(f.ctx, id, func(row *table.Row) error { return row.Set("score", float64(i)) })
	if row.ID() == "" {
		check(r.Wait())
		panic("missing row ID")
	}
	if (i+1)%128 == 0 {
		check(f.store.Flush(f.ctx))
	}
}

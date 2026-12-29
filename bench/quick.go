package main

import (
	"context"
	"database/sql"
	"encoding/json/jsontext"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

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
	hotCases
	live                                *sql.DB
	ctx                                 context.Context
	store, remote, multi                *table.Store
	events                              *table.Table
	ids                                 []string
	batch, keyset, group, top, filtered *sql.Stmt
	items, inserts, peer, vectors, view *table.Table
	tables                              [24]*table.Table
	version                             table.Version
	id                                  string
	row                                 table.Row
	lookup, sum, page, textSort         *sql.Stmt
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
		return must(table.New("s3://table-bench/"+prefix, table.WithBucket(bucket), table.WithRefreshInterval(time.Hour)))
	}
	store, peer, multi := open("bench"), open("bench"), open("multi")
	defer func() { check(store.Close(ctx)) }()
	defer func() { check(peer.Close(ctx)) }()
	defer func() { check(multi.Close(ctx)) }()

	f := &fixture{ctx: ctx, store: store, remote: peer, multi: multi}
	items, id, err := seedItems(ctx, store, 1000)
	check(err)
	f.items, f.id, f.row = items, id, must(items.Read(ctx, id))
	f.inserts = must(store.Open(ctx, "inserts", benchmarkSchema()))
	f.peer = must(peer.Open(ctx, "items", nil))
	for i := range f.tables {
		f.tables[i] = must(multi.Open(ctx, fmt.Sprintf("items-%02d", i), benchmarkSchema()))
	}
	f.vectors = must(seedVectors(ctx, store, 64))
	f.version = must(items.Pin(ctx))
	f.view = must(items.Version(ctx, f.version))
	db := tablesql.OpenTable(f.view)
	defer func() { check(db.Close()) }()
	prepare := func(q string) *sql.Stmt { return must(db.Prepare(q)) }
	f.lookup = prepare("SELECT score FROM items WHERE _id=?")
	f.sum = prepare("SELECT SUM(score) FROM items")
	f.page = prepare("SELECT score FROM items ORDER BY name DESC LIMIT 1")
	f.textSort = prepare("SELECT name FROM items ORDER BY name")
	defer f.textSort.Close()
	defer f.lookup.Close()
	defer f.sum.Close()
	defer f.page.Close()
	f.events, f.ids = seedEvents(ctx, store, 10000)
	live := tablesql.Open(store)
	f.live = live
	defer live.Close()
	f.batch = must(live.Prepare("SELECT payload FROM events WHERE n>=5000 AND n<5150 ORDER BY n"))
	f.keyset = must(live.Prepare("SELECT n FROM events WHERE (n,_id)<(5000,?) ORDER BY n DESC,_id DESC LIMIT 20"))
	f.group = must(live.Prepare("SELECT count(*) FROM events GROUP BY active ORDER BY count(*) DESC LIMIT 1"))
	f.top = must(live.Prepare("SELECT n FROM events ORDER BY n DESC LIMIT 1"))
	f.filtered = must(live.Prepare("SELECT cosine_distance(embedding,?) AS d FROM vectors WHERE active=true ORDER BY d LIMIT 10"))
	defer f.batch.Close()
	defer f.keyset.Close()
	defer f.group.Close()
	defer f.top.Close()
	defer f.filtered.Close()
	f.directory = directoryRead()
	pages := pinnedDB(ctx, f.events)
	defer pages.Close()
	f.pinned = cachedPage(pages, f.ids)
	small, _ := seedEvents(ctx, multi, 1000)
	scans := pinnedDB(ctx, small)
	defer scans.Close()
	f.results, f.trials = experiment(scans, 20), experiment(scans, 1000)
	f.native, f.multiBlob, f.sharedFilter = nativePage(scans), multiBlob(scans), sharedFilter(scans)
	f.owned, f.raw = blobDecode(scans, false), blobDecode(scans, true)
	f.aggregate, f.pairs = groupedFilter(live), armBucket(live, 2)
	run(f)
}

// Listing walks the same registrations without opening a store.
func cases(f *fixture, run func(string, func(int), ...int)) {
	ctx := context.Background()
	var hot hotCases
	if f != nil {
		hot = f.hotCases
	}
	run("read/directory", hot.directory)
	run("read/row", func(int) { must(f.items.Read(ctx, f.id)) })
	rng := rand.New(rand.NewPCG(1, 2))
	run("read/random", func(int) { must(f.events.Read(ctx, f.ids[rng.IntN(len(f.ids))])) })
	run("read/missing", func(int) {
		if _, err := f.items.Read(ctx, "missing"); err != table.ErrNotFound {
			panic("expected missing row")
		}
	})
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
	run("scan/filter", func(int) {
		n := 0
		for row, err := range f.events.Each(ctx) {
			check(err)
			if v, ok := row.Get[int64]("n"); ok && v%10 == 0 {
				n++
			}
		}
		if n != 1000 {
			panic(n)
		}
	})
	run("scan/bitmap", func(int) {
		n := 0
		for _, err := range f.events.Find(ctx, "active", true) {
			check(err)
			n++
		}
		if n != 1000 {
			panic(n)
		}
	})
	number := jsontext.Value("12.5")
	data := []byte(`{"score":12.5}`)
	run("json/set", func(int) { row := f.row; check(row.Set("score", number)) })
	run("json/decode", func(int) { row := f.row; check(row.UnmarshalJSON(data)) })
	run("pin/create", func(int) { must(f.items.Pin(ctx)) })
	run("pin/open", func(int) { must(f.items.Version(ctx, f.version)) })
	run("pin/read", func(int) { must(f.view.Read(ctx, f.id)) })
	run("sql/lookup", func(int) { verify(f.lookup.QueryRow(f.id), 999) })
	run("sql/first", func(int) { verify(f.page.QueryRow(), 999) })
	run("sql/text-sort", func(int) { scanNames(ctx, f.textSort, 1000) })
	run("sql/sum", func(int) { verify(f.sum.QueryRow(), 499500) })
	run("sql/page", func(int) {
		var v int64
		drain(must(f.keyset.Query(f.ids[5000])), 20, &v)
		if v != 4980 {
			panic(v)
		}
	})
	run("sql/batch", func(int) {
		var data []byte
		drain(must(f.batch.Query()), 150, &data)
		if len(data) != 128 {
			panic(len(data))
		}
	})
	run("sql/cached", func(i int) {
		var v int64
		pos := 5000 + i%100
		drain(must(f.live.Query("SELECT n FROM events WHERE (n,_id)<(?,?) ORDER BY n DESC,_id DESC LIMIT 20", pos, f.ids[pos])), 20, &v)
		if v != int64(pos-20) {
			panic(v)
		}
	})
	run("sql/group", func(int) { verify(f.group.QueryRow(), 9000) })
	run("sql/pinned", hot.pinned)
	run("sql/results", hot.results)
	run("sql/native", hot.native)
	run("sql/multi-blob", hot.multiBlob)
	run("sql/filter-share", hot.sharedFilter)
	run("sql/trials", hot.trials)
	run("sql/blob", hot.owned)
	run("sql/raw", hot.raw)
	run("sql/filter-avg", hot.aggregate)
	run("sql/arm-bucket", hot.pairs)
	run("sql/update", func(i int) {
		rank := int64(10000 + i)
		update(ctx, f.events, f.ids[9999], rank)
		verify(f.top.QueryRow(), float64(rank))
		if (i+1)%128 == 0 {
			check(f.store.Flush(ctx))
		}
	})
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
	run("vector/filter", func(int) { var d float64; drain(must(f.filtered.Query(query)), 10, &d) })
	run("write/insert", func(i int) { f.admit(f.inserts, "", i) })
	run("write/update", func(i int) { f.admit(f.items, f.id, i) })
	run("write/batch", func(i int) {
		for j := range 128 {
			update(ctx, f.events, f.ids[j], int64(i+j))
		}
		check(f.store.Flush(ctx))
	}, 128)
	run("write/recycle", func(int) {
		d := f.items.Delete(ctx, f.id)
		r := f.items.Restore(ctx, f.id)
		check(f.store.Flush(ctx))
		check(d.Wait())
		check(r.Wait())
	})
	run("write/wait", func(i int) { write(ctx, f.items, f.id, i) })
	run("sync/flush", func(i int) { publish(ctx, f.store, f.items, f.id, i) })
	checkPeer := func() { check(f.peer.Refresh(ctx)) }
	if f != nil {
		checkPeer()
	}
	run("sync/idle", func(int) { checkPeer() })
	run("sync/pull", func(i int) { publish(ctx, f.store, f.items, f.id, i); checkPeer() })
	generation := 0
	run("crdt/merge", func(int) {
		generation++
		converge(ctx, f.store, f.remote, f.items, f.peer, f.id, generation)
	})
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
	run("parallel/updates", func(i int) {
		parallel(4, func(j int) { admit(ctx, f.items, f.id, i+j) })
		check(f.store.Flush(ctx))
	}, 4)
	run("parallel/inserts", func(i int) {
		parallel(len(f.tables), func(j int) { admit(ctx, f.tables[j], "", i) })
		check(f.multi.Flush(ctx))
	}, 24)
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
	check(admit(ctx, t, id, i).Wait())
}

func admit(ctx context.Context, t *table.Table, id string, i int) table.Receipt {
	row, r := t.Write(ctx, id, func(row *table.Row) error { return row.Set("score", float64(i)) })
	if row.ID() == "" {
		check(r.Wait())
		panic("missing row ID")
	}
	return r
}

func (f *fixture) admit(t *table.Table, id string, i int) {
	admit(f.ctx, t, id, i)
	if (i+1)%128 == 0 {
		check(f.store.Flush(f.ctx))
	}
}

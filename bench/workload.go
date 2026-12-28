package main

import (
	"context"
	"database/sql"
	"strconv"

	"github.com/kelindar/table"
)

func seedEvents(ctx context.Context, store *table.Store, count int) (*table.Table, []string) {
	t := must(store.Open(ctx, "events", table.Schema{"n": "INTEGER", "active": "BOOLEAN", "payload": "BLOB"}))
	ids := make([]string, count)
	payload := make([]byte, 128)
	for i := range ids {
		row, r := t.Insert(ctx, func(row *table.Row) error {
			check(row.Set("n", int64(i)))
			check(row.Set("active", i%10 == 0))
			return row.Set("payload", payload)
		})
		ids[i] = row.ID()
		if ids[i] == "" {
			check(r.Wait())
			panic("missing event ID")
		}
		if (i+1)%1024 == 0 {
			check(store.Flush(ctx))
		}
	}
	check(store.Flush(ctx))
	return t, ids
}

func update(ctx context.Context, t *table.Table, id string, rank int64) {
	row, r := t.Write(ctx, id, func(row *table.Row) error { return row.Set("n", rank) })
	if row.ID() == "" {
		check(r.Wait())
		panic("missing event ID")
	}
}

func drain(rows *sql.Rows, want int, dest any) {
	defer rows.Close()
	n := 0
	for rows.Next() {
		check(rows.Scan(dest))
		n++
	}
	check(rows.Err())
	if n != want {
		panic(n)
	}
}

func publish(ctx context.Context, s *table.Store, t *table.Table, id string, i int) {
	r := admit(ctx, t, id, i)
	check(s.Flush(ctx))
	check(r.Wait())
}

// Both writers start from the same row and change disjoint fields.
func converge(ctx context.Context, a, b *table.Store, x, y *table.Table, id string, i int) {
	name := strconv.Itoa(i)
	parallel(2, func(j int) {
		if j == 0 {
			publish(ctx, a, x, id, i)
			return
		}
		_, r := y.Write(ctx, id, func(row *table.Row) error { return row.Set("name", name) })
		check(b.Flush(ctx))
		check(r.Wait())
	})
	for _, t := range []*table.Table{x, y} {
		check(t.Refresh(ctx))
		row := must(t.Read(ctx, id))
		got, ok := row.Get[string]("name")
		score, found := row.Get[float64]("score")
		if !ok || !found || got != name || score != float64(i) {
			panic("writers did not converge")
		}
	}
}

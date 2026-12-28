package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"encoding/json/jsontext"
	"io"
	"runtime"
	"time"

	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
	tablesql "github.com/kelindar/table/sql"
)

// One request per execution. Keep loading, IPC and JSON outside the timer.
func clickbench(src io.Reader, dst io.Writer) {
	ctx := context.Background()
	server := mock.New("table-bench", "us-east-1")
	defer server.Close()
	server.SetRequestLogging(false)
	store := must(table.New("s3://table-bench/clickbench", table.WithBucket(bucketFor(server)), table.WithRefreshInterval(time.Hour)))
	defer func() { check(store.Close(ctx)) }()
	in, out := json.NewDecoder(src), json.NewEncoder(dst)
	var input struct {
		Schema table.Schema
		Rows   int
	}
	check(in.Decode(&input))
	hits := must(store.Open(ctx, "hits", input.Schema))
	fields := make(map[string]jsontext.Value)
	for i := range input.Rows {
		clear(fields)
		check(in.Decode(&fields))
		row, receipt := hits.Insert(ctx, func(row *table.Row) error {
			for name, value := range fields {
				check(row.Set(name, value))
			}
			return nil
		})
		if row.ID() == "" {
			check(receipt.Wait())
		}
		if (i+1)%4096 == 0 {
			check(store.Flush(ctx))
		}
	}
	check(store.Flush(ctx))
	db := tablesql.OpenTable(hits)
	defer db.Close()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	runtime.GC()
	var before, after runtime.MemStats
	for {
		var query string
		err := in.Decode(&query)
		if err == io.EOF {
			return
		}
		check(err)
		runtime.ReadMemStats(&before)
		start := time.Now()
		result := clickRows(must(db.Query(query)))
		elapsed := time.Since(start)
		runtime.ReadMemStats(&after)
		check(out.Encode([]any{result, elapsed, after.TotalAlloc - before.TotalAlloc, after.Mallocs - before.Mallocs}))
	}
}

func clickRows(rows *sql.Rows) [][]any {
	defer rows.Close()
	result := [][]any{}
	dest := make([]any, len(must(rows.Columns())))
	for rows.Next() {
		values := make([]any, len(dest))
		for i := range values {
			dest[i] = &values[i]
		}
		check(rows.Scan(dest...))
		result = append(result, values)
	}
	check(rows.Err())
	return result
}

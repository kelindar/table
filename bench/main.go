package main

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"log"
	"sync"

	"github.com/kelindar/bench"
	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
)

func main() {
	server := mock.New("table-bench", "us-east-1")
	defer server.Close()
	key := aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3")
	bucket := s3.NewBucket(key, "table-bench")
	ctx := context.Background()
	store, err := table.New("s3://table-bench/bench", table.Bucket(bucket))
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := store.Close(ctx); err != nil {
			log.Print(err)
		}
	}()
	insertTable, err := store.Create(ctx, "inserts", benchmarkSchema())
	if err != nil {
		log.Fatal(err)
	}
	multiStore, err := table.New("s3://table-bench/bench-multi", table.Bucket(bucket))
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := multiStore.Close(ctx); err != nil {
			log.Print(err)
		}
	}()
	const tableCount = 24
	multiTables := make([]*table.Table, tableCount)
	for i := range multiTables {
		multiTables[i], err = multiStore.Create(ctx, fmt.Sprintf("items-%02d", i), benchmarkSchema())
		if err != nil {
			log.Fatal(err)
		}
	}
	t, err := store.Create(ctx, "items", benchmarkSchema())
	if err != nil {
		log.Fatal(err)
	}
	for i := 0; i < 1000; i++ {
		_, _, err := t.Write(ctx, "", func(row *table.Row) error {
			if err := row.Set("name", fmt.Sprintf("row-%d", i)); err != nil {
				return err
			}
			return row.Set("score", float64(i))
		})
		if err != nil {
			log.Fatal(err)
		}
	}
	if err := store.Sync(ctx); err != nil {
		log.Fatal(err)
	}
	id := ""
	for row, err := range t.Each(ctx) {
		if err != nil {
			log.Fatal(err)
		}
		id = row.ID()
		break
	}
	if id == "" {
		log.Fatal("seed table: no rows")
	}
	jsonRow, found, err := t.Read(ctx, id)
	if err != nil || !found {
		log.Fatal("seed JSON row: ", err)
	}
	jsonName, nameOK := jsonRow.Get[string]("name")
	jsonScore, scoreOK := jsonRow.Get[float64]("score")
	if !nameOK || !scoreOK {
		log.Fatal("seed JSON row: missing fields")
	}
	jsonNumber := jsontext.Value(`12.5`)
	jsonValue := []byte(`{"score":12.5}`)
	otherStore, err := table.New("s3://table-bench/bench", table.Bucket(bucket))
	if err != nil {
		log.Fatal(err)
	}
	other, err := otherStore.Open(ctx, "items")
	if err != nil {
		log.Fatal(err)
	}
	defer func() {
		if err := otherStore.Close(ctx); err != nil {
			log.Print(err)
		}
	}()

	drain := func() {
		if err := store.Sync(ctx); err != nil {
			panic(err)
		}
	}
	drainMulti := func() {
		if err := multiStore.Sync(ctx); err != nil {
			panic(err)
		}
	}
	bench.Run(func(b *bench.B) {
		drain()
		b.Run("read/hot", func(int) {
			if _, ok, err := t.Read(ctx, id); err != nil || !ok {
				panic(err)
			}
		})
		b.Run("read/field", func(int) {
			score, ok := jsonRow.Get[float64]("score")
			if !ok || score != jsonScore {
				panic(score)
			}
		})
		b.Run("read/two", func(int) {
			name, nameOK := jsonRow.Get[string]("name")
			score, scoreOK := jsonRow.Get[float64]("score")
			if !nameOK || !scoreOK || name != jsonName || score != jsonScore {
				panic("row fields changed")
			}
		})
		drain()
		b.Run("each/1000", func(int) {
			count := 0
			for _, err := range t.Each(ctx) {
				if err != nil {
					panic(err)
				}
				count++
			}
			if count != 1000 {
				panic(count)
			}
		})
		b.Run("each/values", func(int) {
			count := 0
			var total float64
			for row, err := range t.Each(ctx) {
				if err != nil {
					panic(err)
				}
				name, nameOK := row.Get[string]("name")
				score, scoreOK := row.Get[float64]("score")
				if !nameOK || !scoreOK || name == "" || score < 0 || score >= 1000 {
					panic("invalid row fields")
				}
				count++
				total += score
			}
			if count != 1000 || total != 499500 {
				panic("row values changed")
			}
		})
		b.Run("json/number", func(int) {
			row := jsonRow
			if err := row.Set("score", jsonNumber); err != nil {
				panic(err)
			}
		})
		b.Run("json/unmarshal", func(int) {
			row := jsonRow
			if err := row.UnmarshalJSON(jsonValue); err != nil {
				panic(err)
			}
		})
		drain()
		b.Run("insert/admit", func(i int) {
			_, _, err := insertTable.Write(ctx, "", func(row *table.Row) error {
				return row.Set("score", float64(i))
			})
			if err != nil {
				panic(err)
			}
			if (i+1)%128 == 0 {
				drain()
			}
		})
		drain()
		b.Run("update/admit", func(i int) {
			_, _, err := t.Write(ctx, id, func(row *table.Row) error {
				return row.Set("score", float64(i))
			})
			if err != nil {
				panic(err)
			}
			if (i+1)%128 == 0 {
				drain()
			}
		})
		drain()
		b.Run("update/durable", func(i int) {
			_, receipt, err := t.Write(ctx, id, func(row *table.Row) error {
				return row.Set("score", float64(i))
			})
			if err != nil {
				panic(err)
			}
			if err := receipt.Wait(context.Background()); err != nil {
				panic(err)
			}
		})
		drain()
		b.Run("writers/refresh", func(i int) {
			_, receipt, err := t.Write(ctx, id, func(row *table.Row) error {
				return row.Set("score", float64(i))
			})
			if err != nil {
				panic(err)
			}
			if err := receipt.Wait(context.Background()); err != nil {
				panic(err)
			}
			if err := other.Refresh(ctx); err != nil {
				panic(err)
			}
		})
		drain()
		b.Run("parallel/readers", func(int) {
			var wg sync.WaitGroup
			for worker := 0; worker < 8; worker++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					if _, _, err := t.Read(ctx, id); err != nil {
						panic(err)
					}
				}()
			}
			wg.Wait()
		})
		b.RunN("parallel/read-batch", func(int) int {
			const workers, reads = 8, 256
			var wg sync.WaitGroup
			for range workers {
				wg.Go(func() {
					for range reads {
						if _, _, err := t.Read(ctx, id); err != nil {
							panic(err)
						}
					}
				})
			}
			wg.Wait()
			return workers * reads
		})
		drain()
		b.Run("parallel/writers", func(i int) {
			var wg sync.WaitGroup
			for worker := 0; worker < 4; worker++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, receipt, err := t.Write(ctx, id, func(row *table.Row) error {
						return row.Set("score", float64(i))
					})
					if err != nil {
						panic(err)
					}
					if err := receipt.Wait(context.Background()); err != nil {
						panic(err)
					}
				}()
			}
			wg.Wait()
		})
		drain()
		b.Run("parallel/tables", func(i int) {
			var wg sync.WaitGroup
			for _, tbl := range multiTables {
				tbl := tbl
				wg.Add(1)
				go func() {
					defer wg.Done()
					_, receipt, err := tbl.Write(ctx, "", func(row *table.Row) error {
						return row.Set("score", float64(i))
					})
					if err != nil {
						panic(err)
					}
					if err := receipt.Wait(context.Background()); err != nil {
						panic(err)
					}
				}()
			}
			wg.Wait()
		})
		drainMulti()
		drain()

		// This measures the full checkpoint operation, including S3 I/O.
		b.Run("checkpoint/1000", func(int) {
			if err := t.Checkpoint(ctx); err != nil {
				panic(err)
			}
		})
	}, bench.WithConfidence(95))
}

func benchmarkSchema() table.Schema {
	return table.Schema{
		"name":  table.TypeText,
		"score": table.TypeNumber,
	}
}

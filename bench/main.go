package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"time"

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
	store, err := table.New(bucket, "bench")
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
	multiStore, err := table.New(bucket, "bench-multi")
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
	for row := range t.Each(ctx) {
		id = row.ID()
		break
	}
	if id == "" {
		log.Fatal("seed table: no rows")
	}
	otherStore, err := table.New(bucket, "bench")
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
		drain()
		b.Run("each/1000", func(int) {
			count := 0
			for range t.Each(ctx) {
				count++
			}
			if count != 1000 {
				panic(count)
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
	}, bench.WithSamples(5), bench.WithDuration(20*time.Millisecond), bench.WithDryRun())
}

func benchmarkSchema() table.Schema {
	return table.Schema{
		"name":  {Type: table.TypeText},
		"score": {Type: table.TypeNumber},
	}
}

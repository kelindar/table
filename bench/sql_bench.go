package main

import (
	"context"
	"fmt"
	"math"

	"github.com/kelindar/table"
)

// seedItems returns the last ID for a repeatable point lookup.
func seedItems(ctx context.Context, store *table.Store, count int) (*table.Table, string, error) {
	items, err := store.Open(ctx, "items", benchmarkSchema())
	if err != nil {
		return nil, "", err
	}
	var id string
	for i := range count {
		row, receipt := items.Insert(ctx, func(r *table.Row) error {
			if err := r.Set("name", fmt.Sprintf("row-%d", i)); err != nil {
				return err
			}
			return r.Set("score", i)
		})
		if row.ID() == "" {
			return nil, "", receipt.Wait()
		}
		id = row.ID()
		if (i+1)%1024 == 0 {
			if err := store.Flush(ctx); err != nil {
				return nil, "", err
			}
		}
	}
	return items, id, store.Flush(ctx)
}

func seedVectors(ctx context.Context, store *table.Store) (*table.Table, error) {
	vectors, err := store.Open(ctx, "vectors", table.Schema{"embedding": "VECTOR16(64)"})
	if err != nil {
		return nil, err
	}
	var v [64]float32
	for i := vectors.Stats().Rows; i < 1000; i++ {
		for j := range v {
			v[j] = float32(math.Sin(float64(i*len(v) + j)))
		}
		row, receipt := vectors.Insert(ctx, func(r *table.Row) error { return r.Set("embedding", v[:]) })
		if row.ID() == "" {
			return nil, receipt.Wait()
		}
	}
	return vectors, store.Flush(ctx)
}

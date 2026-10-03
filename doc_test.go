package table_test

import (
	"context"
	"fmt"

	"github.com/kelindar/s3"
	"github.com/kelindar/s3/aws"
	"github.com/kelindar/s3/mock"
	"github.com/kelindar/table"
)

func Example() {
	server := mock.New("example", "us-east-1")
	defer server.Close()
	key := aws.DeriveKey(server.URL(), "access", "secret", "us-east-1", "s3")
	bucket := s3.NewBucket(key, "example")
	if err := writeItem(context.Background(), bucket); err != nil {
		fmt.Println(err)
	}
	// Output:
	// notebook
	// rows: 1
}

func writeItem(ctx context.Context, bucket *s3.Bucket) (err error) {
	store, err := table.New("s3://example/inventory", table.Bucket(bucket))
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := store.Close(context.Background()); closeErr != nil && err == nil {
			err = closeErr
		}
	}()
	items, err := store.Create(ctx, "items", table.Schema{
		"name": table.TypeText,
	})
	if err != nil {
		return err
	}
	created, receipt, err := items.Insert(ctx, func(row *table.Row) error {
		return row.Set("name", "notebook")
	})
	if err != nil {
		return err
	}
	if err := receipt.Wait(ctx); err != nil {
		return err
	}
	row, found, err := items.Read(ctx, created.ID())
	if err != nil {
		return err
	}
	if !found {
		return table.ErrNotFound
	}
	name, _ := row.Get[string]("name")
	fmt.Println(name)
	count := 0
	for _, err := range items.Each(ctx) {
		if err != nil {
			return err
		}
		count++
	}
	fmt.Println("rows:", count)
	return nil
}

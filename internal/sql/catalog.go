package sql

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/record"
)

// Catalog rows are small and rebuilt on each query, so prepared statements
// observe newly created tables. They use the same filters, groups and sorts.
type catalog struct {
	rows    []map[string]any
	current int
}

func (b *binder) loadCatalog(ctx context.Context, name string) error {
	schemas, err := b.store.Schemas(ctx)
	if err != nil {
		return err
	}
	ids := slices.Sorted(maps.Keys(schemas))
	b.schema = table.Schema{"table_schema": "TEXT", "table_name": "TEXT"}
	c := &catalog{}
	b.catalog = c
	if name == "tables" {
		b.schema["table_type"] = "TEXT"
		for _, id := range ids {
			c.rows = append(c.rows, map[string]any{"table_schema": "main", "table_name": id, "table_type": "BASE TABLE"})
		}
		return nil
	}
	b.schema["column_name"] = "TEXT"
	b.schema["data_type"] = "TEXT"
	b.schema["ordinal_position"] = "INTEGER"
	b.schema["is_nullable"] = "TEXT"
	for _, id := range ids {
		schema := schemas[id]
		names := append([]string{"_id"}, slices.Sorted(maps.Keys(schema))...)
		for i, col := range names {
			typ, _, _ := strings.Cut(schema[col], " CHECK (")
			nullable := "YES"
			if i == 0 {
				typ = "TEXT"
				nullable = "NO"
			}
			c.rows = append(c.rows, map[string]any{"table_schema": "main", "table_name": id, "column_name": col, "ordinal_position": int64(i + 1), "data_type": typ, "is_nullable": nullable})
		}
	}
	return nil
}

func (c *catalog) field(name, typ string) (record.Expression, error) {
	switch typ {
	case "INTEGER":
		return record.Expression{Kind: "integer", Integer: func(*table.RowReader) (int64, bool) { return c.rows[c.current][name].(int64), true }}, nil
	case "TEXT":
		return record.Expression{Kind: "text", Read: func(*table.RowReader) any { return c.rows[c.current][name] }}, nil
	}
	return record.Expression{}, fmt.Errorf("unknown catalog column %q", name)
}

package sql

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
)

// Catalog rows are small and rebuilt on each query, so prepared statements
// observe newly created tables. They use the same filters, groups and sorts.
type catalog struct {
	data    *record.Result
	extra   map[string]record.Result
	rows    []map[string]any
	current int
}

func (b *binder) loadCatalog(ctx context.Context, name string) error {
	if name == functionsTable {
		out, err := (Statement{Statement: plan.Statement{Show: signatures}}).inspect(ctx, nil)
		if err != nil {
			return err
		}
		b.useResult(&out)
		return nil
	}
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
	if x, ok := c.extra[name]; ok {
		return record.Expression{Kind: x.Kinds[0], Read: func(*table.RowReader) any { return x.Values[c.current] }}, nil
	}
	if c.data != nil {
		d := c.data
		i := slices.Index(d.Columns, name)
		if i < 0 {
			return record.Expression{}, Failure("column", fmt.Errorf("unknown result column %q", name))
		}
		return record.Expression{Kind: d.Kinds[i], Read: func(*table.RowReader) any { return d.Values[c.current*len(d.Columns)+i] }}, nil
	}
	switch typ {
	case "INTEGER":
		return record.Expression{Kind: kindInteger, Integer: func(*table.RowReader) (int64, bool) { n, ok := c.rows[c.current][name].(int64); return n, ok }}, nil
	case "TEXT":
		return record.Expression{Kind: "text", Read: func(*table.RowReader) any { return c.rows[c.current][name] }}, nil
	}
	return record.Expression{}, fmt.Errorf("unknown catalog column %q", name)
}

func (b *binder) useResult(d *record.Result) {
	b.schema = make(table.Schema, len(d.Columns))
	for i, name := range d.Columns {
		b.schema[name] = d.Kinds[i]
	}
	b.catalog = &catalog{data: d}
}

const (
	kindText    = "text"
	kindVector  = "vector"
	planColumn  = "plan"
	tableColumn = "table"

	kindJSON       = "json"
	kindBool       = "boolean"
	kindInteger    = "integer"
	kindNumber     = "number"
	kindValue      = "value"
	functionsTable = "functions"
	signatures     = "signatures"
)

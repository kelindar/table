package sql

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/function"
	"github.com/kelindar/table/internal/sql/record"
)

// Catalog rows are small and rebuilt on each query, so prepared statements
// observe newly created tables. They use the same filters, groups and sorts.
type catalog struct {
	data     *record.Result
	extra    map[string]record.Result
	metadata bool
	current  int
}

func (c *catalog) visit(ctx context.Context, yield func(table.Row, error) bool) {
	d := c.data
	for i := range len(d.Values) / len(d.Columns) {
		c.current = i
		if ctx.Err() != nil || !yield(table.Row{}, nil) {
			return
		}
	}
}

func (b *binder) loadCatalog(ctx context.Context, name string) error {
	if name == functionsTable {
		out := functionCatalog(true)
		b.useResult(&out)
		return nil
	}
	schemas, err := b.engine.schemas(ctx)
	if err != nil {
		return err
	}
	// Match the alphabetical SELECT * order of physical schemas.
	var out Result
	if name == catalogTables {
		out.Columns = []string{"table_name", "table_schema", "table_type"}
		out.Kinds = []string{kindText, kindText, kindText}
	} else {
		out.Columns = []string{"column_name", "data_type", "is_nullable", "ordinal_position", "table_name", "table_schema"}
		out.Kinds = []string{kindText, kindText, kindText, kindInteger, kindText, kindText}
	}
	for _, id := range slices.Sorted(maps.Keys(schemas)) {
		if name == catalogTables {
			out.Values = append(out.Values, id, "main", "BASE TABLE")
			continue
		}
		schema := schemas[id]
		out.Values = append(out.Values, "_id", plainText, "NO", int64(1), id, "main")
		for i, col := range slices.Sorted(maps.Keys(schema)) {
			typ, _, _ := strings.Cut(schema[col], " CHECK (")
			out.Values = append(out.Values, col, typ, "YES", int64(i+2), id, "main")
		}
	}
	b.useResult(&out)
	b.catalog.metadata = true
	return nil
}

// SHOW FUNCTIONS and information_schema.functions share the same column order.
func functionCatalog(full bool) Result {
	out := Result{Columns: []string{"name", "kind"}}
	if full {
		out.Columns = append(out.Columns, "signature", "returns")
		out.Kinds = []string{kindText, kindText, kindText, kindText}
	}
	add := func(f function.Signature, kind string) {
		out.Values = append(out.Values, f.Name, kind)
		if full {
			out.Values = append(out.Values, f.Name+"("+f.Args+")", f.Returns)
		}
	}
	for f := range expr.ScalarFunctions() {
		add(f, "scalar")
	}
	for f := range aggregate.Functions() {
		add(f, "aggregate")
	}
	for _, name := range []string{"row_number", "rank", "dense_rank", "lag", "lead", "first_value", "last_value"} {
		args, ret := "", kindInteger
		switch name {
		case "lag", "lead":
			args, ret = "value [, offset [, default]]", kindValue
		case "first_value", "last_value":
			args, ret = kindValue, kindValue
		}
		add(function.Signature{Name: name, Args: args, Returns: ret}, "window")
	}
	return out
}

func (c *catalog) field(name string) (record.Expression, error) {
	if x, ok := c.extra[name]; ok {
		return record.Expression{Kind: x.Kinds[0], Read: func(*table.RowReader) any { return x.Values[c.current] }}, nil
	}
	d := c.data
	i := slices.Index(d.Columns, name)
	if i < 0 {
		if c.metadata {
			return record.Expression{}, fmt.Errorf("unknown catalog column %q", name)
		}
		return record.Expression{}, Failure("column", fmt.Errorf("unknown result column %q", name))
	}
	return c.column(i), nil
}

func (c *catalog) column(i int) record.Expression {
	d := c.data
	return record.Expression{Kind: d.Kinds[i], Read: func(*table.RowReader) any { return d.Values[c.current*len(d.Columns)+i] }}
}

func (b *binder) Source() *record.Result {
	if b.catalog != nil {
		return b.catalog.data
	}
	return nil
}

func (b *binder) useResult(d *record.Result) {
	b.schema, b.catalog = nil, &catalog{data: d}
}

const (
	plainText     = "TEXT" // Excludes dictionary columns with a CHECK constraint.
	plainInteger  = "INTEGER"
	plainReal     = "REAL"
	catalogTables = "tables"
	kindText      = "text"
	kindVector    = "vector"
	planColumn    = "plan"
	tableColumn   = "table"

	kindJSON       = "json"
	kindBool       = "boolean"
	kindInteger    = "integer"
	kindNumber     = "number"
	kindValue      = "value"
	functionsTable = "functions"
	signatures     = "signatures"
)

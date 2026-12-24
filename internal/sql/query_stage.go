package sql

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/plan"
	ast "github.com/rqlite/sql"
)

func (b binder) stage(ctx context.Context, n *ast.SelectStatement, input *Result, params map[int]driver.NamedValue) (Result, error) {

	b.args = nil
	b.buffer = true
	b.params = params
	if err := plan.Qualify(n); err != nil {
		return Result{}, err
	}
	t, err := b.source(ctx, n, input)
	if err != nil {
		return Result{}, err
	}
	if hasWindows(n) {
		return b.windows(ctx, t, n)
	}
	return b.plain(ctx, t, n)
}

func (b *binder) source(ctx context.Context, n *ast.SelectStatement, input *Result) (*table.Table, error) {
	if input != nil {
		b.useResult(input)
		return nil, nil
	}
	src, ok := n.Source.(*ast.QualifiedTableName)
	if !ok {
		return nil, nil
	}
	if src.Schema != nil {
		name := strings.ToLower(src.Name.Name)
		if !strings.EqualFold(src.Schema.Name, "information_schema") || name != "tables" && name != "columns" && name != functionsTable {
			return nil, fmt.Errorf("unknown catalog table")
		}
		return nil, b.loadCatalog(ctx, name)
	}
	t, err := b.store.Open(ctx, src.Name.Name, nil)
	if err != nil {
		return nil, err
	}
	b.schema = t.Schema()
	return t, nil
}

func (b *binder) plain(ctx context.Context, t *table.Table, n *ast.SelectStatement) (Result, error) {
	p, err := plan.Select(n, b.catalog != nil)
	if err != nil {
		return Result{}, err
	}
	return b.selectRows(ctx, t, n, &Statement{Statement: p})
}

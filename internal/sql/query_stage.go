package sql

import (
	"context"
	"database/sql/driver"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/plan"
	ast "github.com/rqlite/sql"
)

// Each stage materializes its result before the next one binds.
func (b *binder) stage(ctx context.Context, n *ast.SelectStatement, input *Result, params []driver.NamedValue) (Result, error) {
	*b = binder{engine: b.engine, meter: b.meter, validate: b.validate, staged: b.staged, reader: b.reader, args: params, mode: nestedSelect}
	p, err := plan.Select(n, input != nil)
	if err != nil {
		return Result{}, err
	}
	var t *table.Table
	if input != nil {
		b.useResult(input)
	} else if t, err = b.openSource(ctx, &p); err != nil {
		return Result{}, err
	}
	if p.Complex {
		return b.windows(ctx, t, n)
	}
	return b.selectRows(ctx, t, n, &Statement{Statement: p})
}

func (b *binder) plain(ctx context.Context, t *table.Table, n *ast.SelectStatement) (Result, error) {
	p, err := plan.Select(n, b.catalog != nil)
	if err != nil {
		return Result{}, err
	}
	return b.selectRows(ctx, t, n, &Statement{Statement: p})
}

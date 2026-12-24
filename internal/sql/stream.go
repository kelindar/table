package sql

import (
	"context"
	"database/sql/driver"
	"io"
	"math"

	"github.com/kelindar/table"
)

// Pull exactly one projected row at a time. Never suspend Table.Each
// across a driver call, since that would hold a read lock on the table.
func (b *binder) stream(ctx context.Context, t *table.Table, out Result, fields []expression, match predicate, limit, offset int) (Result, error) {
	size := 0
	if match == nil {
		size = offset + min(limit, math.MaxInt-offset)
	}
	next, err := t.Snapshot(ctx, size)
	if err != nil {
		return Result{}, err
	}
	return streamRows(ctx, next, out, fields, match, limit, offset, b.evalErr), nil
}

func streamRows(ctx context.Context, next func() (table.Row, bool), out Result, fields []expression, match predicate, limit, offset int, failure *error) Result {
	var reader table.RowReader
	out.Next = func(dest []driver.Value) error {
		for limit > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			row, ok := next()
			if !ok {
				break
			}
			reader.Reset(row)
			keep := match == nil || match(&reader)
			if failure != nil && *failure != nil {
				return *failure
			}
			if !keep {
				continue
			}
			if offset > 0 {
				offset--
				continue
			}
			for i, f := range fields {
				dest[i] = f.value(&reader)
			}
			if failure != nil && *failure != nil {
				return *failure
			}
			limit--
			return nil
		}
		return io.EOF
	}
	return out
}

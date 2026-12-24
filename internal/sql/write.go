package sql

import (
	"context"
	"errors"
	"fmt"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// Bound outstanding receipts so a bulk statement can share uploads
// without retaining one receipt for every row in the table.
type batch struct {
	out       Result
	returning []record.Expression
	reader    table.RowReader
	pending   []table.Receipt
}

func (b *binder) batch(ctx context.Context, c *ast.ReturningClause) (batch, error) {
	var w batch
	if c != nil {
		fields, err := b.Project(ctx, c.Columns, &w.out)
		if err != nil {
			return w, err
		}
		w.returning = fields
	}
	return w, b.done()
}

func (w *batch) project(b *binder, r table.Row) error {
	if w.returning == nil {
		return nil
	}
	w.reader.Reset(r)
	w.out.AppendRow(&w.reader, w.returning)
	w.reader.Reset(table.Row{})
	return b.err()
}

func (w *batch) flush() error {
	var first error
	for _, r := range w.pending {
		if err := r.Wait(); err != nil {
			if first == nil {
				first = err
			}
		} else {
			w.out.Affected++
		}
	}
	w.pending = w.pending[:0]
	return first
}

func (w *batch) add(receipt table.Receipt) error {
	w.pending = append(w.pending, receipt)
	if len(w.pending) == 128 {
		return w.flush()
	}
	return nil
}

func (w *batch) finish(err error) (Result, error) {
	if wait := w.flush(); err == nil {
		err = wait
	}
	if err != nil {
		if w.out.Affected > 0 {
			err = fmt.Errorf("bulk write failed (confirmed rows: %d): %w", w.out.Affected, err)
		}
		return Result{}, err
	}
	return w.out, nil
}

func (b *binder) insert(ctx context.Context, t *table.Table, n *ast.InsertStatement, source *plan.Statement) (Result, error) {
	if source == nil {
		if err := b.checkWrites(len(n.ValueLists), n.ReturningClause); err != nil {
			return Result{}, err
		}
	}
	var edits []func(*table.Row) error
	var selected Result
	if source == nil {
		edits = make([]func(*table.Row) error, len(n.ValueLists))
		for i, list := range n.ValueLists {
			edit, err := b.values(ctx, n.Columns, list.Exprs, false)
			if err != nil {
				return Result{}, err
			}
			edits[i] = edit
		}
	} else {
		var from *table.Table
		var err error
		input := binder{validate: b.validate, store: b.store, args: b.args, buffer: true}
		if source.Catalog {
			if err = input.loadCatalog(ctx, source.Name); err != nil {
				return Result{}, err
			}
		} else if source.Name != "" {
			from, err = b.store.Open(ctx, source.Name, nil)
			if err != nil {
				return Result{}, err
			}
			input.schema = from.Schema()
		}
		// Evaluate the source before writing, including for a self-insert.
		selected, err = input.selectRows(ctx, from, source.Node.(*ast.SelectStatement), &Statement{Statement: *source})
		if err != nil {
			return Result{}, err
		}
		b.args, b.now = input.args, input.now
		if len(selected.Columns) != len(n.Columns) {
			return Result{}, fmt.Errorf("column and value counts differ")
		}
		seen := make(map[string]bool)
		for _, c := range n.Columns {
			if b.schema[c.Name] == "" || seen[c.Name] {
				return Result{}, fmt.Errorf("invalid or duplicate column %q", c.Name)
			}
			seen[c.Name] = true
		}
	}
	w, err := b.batch(ctx, n.ReturningClause)
	if err != nil {
		return Result{}, err
	}
	size := len(edits)
	if source != nil {
		size = len(selected.Values) / len(n.Columns)
	}
	if err := b.checkWrites(size, n.ReturningClause); err != nil || b.validate {
		return Result{}, err
	}
	for i := range size {
		row, r := t.Insert(ctx, func(row *table.Row) error {
			if source == nil {
				if err := edits[i](row); err != nil {
					return err
				}
			} else {
				for j, c := range n.Columns {
					v := selected.Values[i*len(n.Columns)+j]
					if v == nil {
						return table.ErrInvalidValue
					}
					if text, ok := v.(string); ok && b.schema[c.Name] == "JSON" {
						v = []byte(text)
					}
					if err := row.Set(c.Name, v); err != nil {
						return err
					}
				}
			}
			return w.project(b, *row)
		})
		if row.ID() == "" {
			return w.finish(r.Wait())
		}
		if err := w.add(r); err != nil {
			return w.finish(err)
		}
	}
	return w.finish(nil)
}

var errSkip = errors.New("row no longer matches")

func (b *binder) change(ctx context.Context, t *table.Table, access plan.Access, set *plan.Assignments, returning *ast.ReturningClause, window *ast.SelectStatement) (Result, error) {
	var edit func(*table.Row) error
	if set != nil {
		var err error
		edit, err = b.values(ctx, set.Cols, set.Values, true)
		if err != nil {
			return Result{}, err
		}
	}
	scan, err := b.bindAccess(ctx, access)
	if err != nil {
		return Result{}, err
	}
	if window != nil {
		// Reuse SELECT ranking and limits, then recheck the bound predicate under the writer lock.
		input := *b
		input.selection = &scan
		input.buffer = true
		selected, err := input.selectRows(ctx, t, window, &Statement{})
		if err != nil {
			return Result{}, err
		}
		b.args = input.args
		scan.lookup = true
		scan.one = ""
		scan.ids = make([]string, len(selected.Values))
		for i, id := range selected.Values {
			scan.ids[i] = id.(string)
		}
	}
	w, err := b.batch(ctx, returning)
	if err != nil {
		return Result{}, err
	}
	if b.validate {
		return Result{}, nil
	}
	matches := func(row table.Row) bool {
		if scan.match == nil {
			return true
		}
		w.reader.Reset(row)
		keep := scan.match(&w.reader)
		w.reader.Reset(table.Row{})
		return keep
	}
	ids := scan.ids
	if scan.one != "" {
		ids = []string{scan.one}
	}
	if !scan.lookup {
		// Each holds a read lock. Collect only IDs and release it before writes.
		for row, err := range t.Each(ctx) {
			if err != nil {
				return Result{}, err
			}
			if matches(row) {
				if err := b.checkWrites(len(ids)+1, returning); err != nil {
					return Result{}, err
				}
				ids = append(ids, row.ID())
			}
			if err := b.err(); err != nil {
				return Result{}, err
			}
		}
	}
	if err := b.checkWrites(len(ids), returning); err != nil {
		return Result{}, err
	}
	apply := func(row *table.Row) error {
		ok := matches(*row)
		if err := b.err(); err != nil {
			return err
		}
		if !ok {
			return errSkip
		}
		if edit != nil {
			if err := edit(row); err != nil {
				return err
			}
		}
		return w.project(b, *row)
	}
	for _, id := range ids {
		var receipt table.Receipt
		var admitted bool
		if edit == nil {
			receipt = t.DeleteIf(ctx, id, func(row table.Row) error {
				if err := apply(&row); err != nil {
					return err
				}
				admitted = true
				return nil
			})
		} else {
			var row table.Row
			row, receipt = t.Write(ctx, id, apply)
			admitted = row.ID() != ""
		}
		if !admitted {
			err := receipt.Wait()
			if table.IsNotFound(err) || errors.Is(err, errSkip) {
				continue
			}
			return w.finish(err)
		}
		if err := w.add(receipt); err != nil {
			return w.finish(err)
		}
	}
	return w.finish(nil)
}

func (s *Statement) write(ctx context.Context, b *binder, t *table.Table) (Result, error) {
	switch n := s.Node.(type) {
	case *ast.InsertStatement:
		return b.insert(ctx, t, n, s.Source)
	case *ast.UpdateStatement:
		return b.change(ctx, t, s.Access, s.Edits, n.ReturningClause, s.Window)
	case *ast.DeleteStatement:
		return b.change(ctx, t, s.Access, nil, n.ReturningClause, s.Window)
	}
	return Result{}, fmt.Errorf("expected write statement")
}

// Check candidates before issuing the first receipt, even for direct ID lists.
func (b *binder) checkWrites(rows int, returning *ast.ReturningClause) error {
	if b.options == nil {
		return nil
	}
	if n := b.options.MaxAffectedRows; n > 0 && rows > n {
		return Failure("limit", fmt.Errorf("write exceeds %d candidate rows", n))
	}
	if n := b.options.MaxReturningRows; returning != nil && n > 0 && rows > n {
		return Failure("limit", fmt.Errorf("RETURNING exceeds %d rows", n))
	}
	return nil
}

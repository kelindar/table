package sql

import (
	"cmp"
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
	b         *binder
	edit      edits
	out       Result
	returning []record.Expression
	reader    *table.RowReader
}

func (b *binder) batch(ctx context.Context, c *ast.ReturningClause, edit edits) (batch, error) {
	w := batch{b: b, edit: edit, reader: b.execution.rowReader()}
	if c != nil {
		fields, err := b.Project(ctx, c.Columns, &w.out)
		if err != nil {
			return w, err
		}
		w.returning = fields
	}
	return w, b.done()
}

// Drain every receipt, even when admission failed partway through a batch.
func (w *batch) flush(pending []table.Receipt, cause error) (Result, error) {
	for _, r := range pending {
		if err := r.Wait(); err != nil {
			cause = cmp.Or(cause, err)
		} else {
			w.out.Affected++
		}
	}
	if cause == nil {
		return w.out, nil
	}
	if w.out.Affected > 0 {
		cause = fmt.Errorf("bulk write failed (confirmed rows: %d): %w", w.out.Affected, cause)
	}
	return Result{}, cause
}

// Assignments and the predicate see the same row before any edits.
// DELETE has no assignments and returns that original row.
func (w *batch) apply(row *table.Row, tuple int) error {
	defer w.reader.Reset(table.Row{}) // Release the borrowed row before the callback returns.
	w.reader.Reset(*row)
	if keep, err := w.b.accept(w.reader); !keep {
		return cmp.Or(err, errSkip)
	}
	if err := w.edit.apply(w.b, w.reader, row, tuple); err != nil {
		return err
	}
	if w.returning != nil {
		w.reader.Reset(*row)
		w.out.AppendRow(w.reader, w.returning)
	}
	return w.b.err()
}

// INSERT consumes one tuple per row. UPDATE reuses one list for every ID.
func (w *batch) submit(ctx context.Context, t *table.Table, ids []string, i int) (table.Receipt, bool) {
	if w.edit.columns == nil {
		var admitted bool
		r := t.DeleteIf(ctx, ids[i], func(row table.Row) error {
			err := w.apply(&row, 0)
			admitted = err == nil
			return err
		})
		return r, admitted
	}
	id := ""
	if ids != nil {
		id, i = ids[i], 0
	}
	row, r := t.Write(ctx, id, func(row *table.Row) error { return w.apply(row, i) })
	return r, row.ID() != ""
}

func (w *batch) write(ctx context.Context, t *table.Table, ids []string, count int) (Result, error) {
	pending := make([]table.Receipt, 0, min(count, 128))
	for i := range count {
		receipt, admitted := w.submit(ctx, t, ids, i)
		if !admitted {
			failure := receipt.Wait()
			if ids != nil && (table.IsNotFound(failure) || errors.Is(failure, errSkip)) {
				continue
			}
			return w.flush(pending, failure)
		}
		pending = append(pending, receipt)
		if len(pending) == cap(pending) && i+1 < count {
			if _, err := w.flush(pending, nil); err != nil {
				return Result{}, err
			}
			pending = pending[:0]
		}
	}
	return w.flush(pending, nil)
}

// A single row-major buffer holds INSERT tuples or one UPDATE assignment list.
// Expressions overwrite their slots before any edits are applied to the row.
type edits struct {
	columns  []*ast.Ident
	values   []any
	computed []record.Expression
}

func (b *binder) edits(cols []*ast.Ident) (edits, error) {
	seen := make(map[string]bool, len(cols))
	for _, c := range cols {
		if b.schema[c.Name] == "" || seen[c.Name] {
			return edits{}, fmt.Errorf("invalid or duplicate column %q", c.Name)
		}
		seen[c.Name] = true
	}
	return edits{columns: cols}, nil
}

func (e *edits) bind(ctx context.Context, b *binder, lists []*ast.ExprList) error {
	width := len(e.columns)
	for _, list := range lists {
		if len(list.Exprs) != width {
			return fmt.Errorf("column and value counts differ")
		}
	}
	e.values = make([]any, width*len(lists))
	for i, list := range lists {
		if err := e.bindRow(ctx, b, i*width, list.Exprs); err != nil {
			return err
		}
	}
	return nil
}

func (e *edits) bindRow(ctx context.Context, b *binder, start int, xs []ast.Expr) error {
	for j, x := range xs {
		k := start + j
		if plan.IsValue(x) {
			v, err := b.Value(x)
			if err != nil {
				return err
			}
			if v == nil {
				return nullField(e.columns[j].Name)
			}
			e.values[k] = v
			continue
		}
		if e.computed == nil {
			e.computed = make([]record.Expression, len(e.values))
		}
		f, err := b.Expr(ctx, x)
		if err != nil {
			return err
		}
		e.computed[k] = f
	}
	return nil
}

func nullField(name string) error {
	return fmt.Errorf("cannot store SQL NULL in %q: %w", name, table.ErrInvalidValue)
}

// Evaluate all expressions against the pre-update image. Abort before any
// values are staged if one expression fails or produces NULL.
func (e *edits) evaluate(b *binder, reader *table.RowReader, start int) error {
	for j, f := range e.computed[start : start+len(e.columns)] {
		if f.Kind == "" {
			continue
		}
		v := f.Value(reader)
		if err := b.err(); err != nil {
			return err
		}
		if v == nil {
			return nullField(e.columns[j].Name)
		}
		e.values[start+j] = v
	}
	return nil
}

func (e *edits) apply(b *binder, reader *table.RowReader, row *table.Row, i int) error {
	start := i * len(e.columns)
	if e.computed != nil {
		if err := e.evaluate(b, reader, start); err != nil {
			return err
		}
	}
	values := e.values[start:]
	for j, c := range e.columns {
		v := values[j]
		if v == nil {
			return nullField(c.Name)
		}
		if text, ok := v.(string); ok && b.schema[c.Name] == "JSON" {
			v = []byte(text)
		}
		if err := row.Set(c.Name, v); err != nil {
			return err
		}
	}
	return nil
}

func (b *binder) insert(ctx context.Context, t *table.Table, n *ast.InsertStatement, source *plan.Statement) (Result, error) {
	if err := b.checkWrites(len(n.ValueLists), n.ReturningClause); err != nil {
		return Result{}, err
	}
	edits, err := b.edits(n.Columns)
	if err != nil {
		return Result{}, err
	}
	if source != nil {
		err = edits.selectFrom(ctx, b, n, source)
	} else {
		schema := b.schema
		b.schema = nil // VALUES expressions cannot reference the destination row.
		err = edits.bind(ctx, b, n.ValueLists)
		b.schema = schema
	}
	if err != nil {
		return Result{}, err
	}
	w, err := b.batch(ctx, n.ReturningClause, edits)
	if err != nil || b.validate {
		return Result{}, err
	}
	return w.write(ctx, t, nil, len(edits.values)/len(n.Columns))
}

// Materialize the source before writing, including for a self-insert.
func (e *edits) selectFrom(ctx context.Context, b *binder, n *ast.InsertStatement, source *plan.Statement) error {
	input := binder{validate: b.validate, engine: b.engine, args: b.args, mode: nestedSelect}
	from, err := input.openSource(ctx, source)
	if err != nil {
		return err
	}
	selected, err := input.selectRows(ctx, from, n.Select, &Statement{Statement: *source})
	if err != nil {
		return err
	}
	b.args, b.now = input.args, input.now
	if len(selected.Columns) != len(e.columns) {
		return fmt.Errorf("column and value counts differ")
	}
	e.values = selected.Values
	return b.checkWrites(len(e.values)/len(e.columns), n.ReturningClause)
}

// An ordered write binds WHERE during SELECT. Keep the predicate for
// rechecking candidates after the read lock has been released.
func (b *binder) writeIDs(ctx context.Context, t *table.Table, access plan.Access, window *ast.SelectStatement, scratch *[1]string) ([]string, error) {
	if window == nil {
		return b.bindAccess(ctx, access, scratch)
	}
	b.mode = writeCandidates
	selected, err := b.selectRows(ctx, t, window, &Statement{Statement: plan.Statement{Access: access}})
	if err != nil {
		return nil, err
	}
	ids := make([]string, len(selected.Values))
	for i, id := range selected.Values {
		var ok bool
		if ids[i], ok = id.(string); !ok {
			return nil, table.ErrInvalidID
		}
	}
	return ids, nil
}

var errSkip = errors.New("row no longer matches")

func (b *binder) change(ctx context.Context, t *table.Table, access plan.Access, set *plan.Assignments, returning *ast.ReturningClause, window *ast.SelectStatement) (Result, error) {
	var edit edits
	if set != nil {
		var err error
		edit, err = b.edits(set.Cols)
		if err != nil {
			return Result{}, err
		}
		if err := edit.bind(ctx, b, []*ast.ExprList{{Exprs: set.Values}}); err != nil {
			return Result{}, err
		}
	}
	ids, err := b.writeIDs(ctx, t, access, window, new([1]string))
	if err != nil {
		return Result{}, err
	}
	w, err := b.batch(ctx, returning, edit)
	if err != nil || b.validate {
		return Result{}, err
	}
	if ids == nil {
		// Each holds a read lock. Collect only IDs and release it before writes.
		for row, err := range t.Each(ctx) {
			if err != nil {
				return Result{}, err
			}
			w.reader.Reset(row)
			keep, err := b.accept(w.reader)
			switch {
			case err != nil:
				return Result{}, err
			case !keep:
				continue
			}
			if err := b.checkWrites(len(ids)+1, returning); err != nil {
				return Result{}, err
			}
			ids = append(ids, row.ID())
		}
	}
	if err := b.checkWrites(len(ids), returning); err != nil {
		return Result{}, err
	}
	return w.write(ctx, t, ids, len(ids))
}

// Check candidates before issuing the first receipt, even for direct ID lists.
func (b *binder) checkWrites(rows int, returning *ast.ReturningClause) error {
	if b.engine == nil {
		return nil
	}
	if n := b.engine.Options.MaxAffectedRows; n > 0 && rows > n {
		return Failure("limit", fmt.Errorf("write exceeds %d candidate rows", n))
	}
	if n := b.engine.Options.MaxReturningRows; returning != nil && n > 0 && rows > n {
		return Failure("limit", fmt.Errorf("RETURNING exceeds %d rows", n))
	}
	return nil
}

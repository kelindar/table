package sql

import (
	"cmp"
	"context"
	"errors"
	"fmt"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/sql/compound"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// Bound outstanding receipts so a bulk statement can share uploads
// without retaining one receipt for every row in the table.
type batch struct {
	b         *binder
	out       Result
	returning []record.Expression
	reader    *table.RowReader
	insert    bool

	// One row-major buffer holds INSERT tuples or a single UPDATE list.
	columns  []*ast.Ident
	values   []any
	computed []record.Expression
}

// Bind predicates and limits before RETURNING. Finish validation before
// submitting a write, even for statements with no matching candidates.
func (w *batch) run(ctx context.Context, t *table.Table, s *Statement, returning *ast.ReturningClause) (Result, error) {
	var ids []string
	var err error
	if !w.insert {
		access := s.Access
		if s.Predicate != nil {
			stages := binder{engine: w.b.engine, meter: &limit.Meter{Options: w.b.engine.Options}, validate: w.b.validate}
			q := compound.Query{Meter: stages.meter, Select: stages.stage}
			where, args, e := q.Predicate(ctx, s.Predicate, w.b.args)
			if e != nil {
				return Result{}, e
			}
			w.b.args = args
			access = plan.AccessFor(where)
		}
		ids, err = w.b.writeIDs(ctx, t, access, s.Window, returning)
		if err != nil {
			return Result{}, err
		}
	}
	if returning != nil {
		w.returning, err = w.b.Project(ctx, returning.Columns, &w.out)
		if err != nil {
			return Result{}, err
		}
	}
	if w.b.validate {
		return Result{}, nil
	}
	w.reader = w.b.rowReader()
	if w.insert {
		return w.write(ctx, t, nil, len(w.values)/len(w.columns))
	}
	return w.write(ctx, t, ids, len(ids))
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
	if keep, err := w.b.accept(w.reader, row); !keep {
		return cmp.Or(err, errSkip)
	}
	start := tuple * len(w.columns)
	if w.computed != nil {
		if err := w.evaluate(start); err != nil {
			return err
		}
	}
	values := w.values[start:]
	for j, c := range w.columns {
		v := values[j]
		if v == nil {
			return nullField(c.Name)
		}
		if text, ok := v.(string); ok && w.b.schema[c.Name] == "JSON" {
			v = []byte(text)
		}
		if err := row.Set(c.Name, v); err != nil {
			return err
		}
	}
	if w.returning != nil {
		w.reader.Reset(*row)
		w.out.AppendRow(w.reader, w.returning)
	}
	return w.b.evalErr
}

// INSERT consumes one tuple per row. UPDATE reuses one list for every ID.
func (w *batch) submit(ctx context.Context, t *table.Table, ids []string, i int) (table.Receipt, bool) {
	if w.columns == nil {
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
		// A direct ID predicate can include absent rows. UPDATE must
		// skip them because Write would create them.
		if ids != nil && w.columns != nil {
			_, err := t.Read(ctx, ids[i])
			switch {
			case table.IsNotFound(err):
				continue
			case err != nil:
				return w.flush(pending, err)
			}
		}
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

func (w *batch) bind(ctx context.Context, cols []*ast.Ident, lists []*ast.ExprList) error {
	seen := make(map[string]bool, len(cols))
	for _, c := range cols {
		if w.b.schema[c.Name] == "" || seen[c.Name] {
			return fmt.Errorf("invalid or duplicate column %q", c.Name)
		}
		seen[c.Name] = true
	}
	w.columns = cols
	if w.insert {
		schema := w.b.schema
		w.b.schema = nil // VALUES cannot reference the destination row.
		defer func() { w.b.schema = schema }()
	}
	for _, list := range lists {
		if len(list.Exprs) != len(cols) {
			return fmt.Errorf("column and value counts differ")
		}
	}
	w.values = make([]any, len(cols)*len(lists))
	for i, list := range lists {
		if err := w.bindRow(ctx, i*len(cols), list.Exprs); err != nil {
			return err
		}
	}
	return nil
}

func (w *batch) bindRow(ctx context.Context, start int, xs []ast.Expr) error {
	for j, x := range xs {
		k := start + j
		if plan.IsValue(x) {
			v, err := w.b.Value(x)
			if err != nil {
				return err
			}
			if v == nil {
				return nullField(w.columns[j].Name)
			}
			w.values[k] = v
			continue
		}
		if w.computed == nil {
			w.computed = make([]record.Expression, len(w.values))
		}
		f, err := w.b.Expr(ctx, x)
		if err != nil {
			return err
		}
		w.computed[k] = f
	}
	return nil
}

func nullField(name string) error {
	return fmt.Errorf("cannot store SQL NULL in %q: %w", name, table.ErrInvalidValue)
}

// Evaluate all expressions against the pre-update image. Abort before any
// values are staged if one expression fails or produces NULL.
func (w *batch) evaluate(start int) error {
	for j, f := range w.computed[start : start+len(w.columns)] {
		if f.Kind == "" {
			continue
		}
		v := f.Value(w.reader)
		if err := w.b.evalErr; err != nil {
			return err
		}
		if v == nil {
			return nullField(w.columns[j].Name)
		}
		w.values[start+j] = v
	}
	return nil
}

func (w *batch) bindInsert(ctx context.Context, n *ast.InsertStatement, source *plan.Statement) error {
	if err := w.b.checkWrites(len(n.ValueLists), n.ReturningClause); err != nil {
		return err
	}
	if err := w.bind(ctx, n.Columns, n.ValueLists); err != nil || source == nil {
		return err
	}
	// Materialize the source before writing, including for a self-insert.
	b := w.b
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
	if len(selected.Columns) != len(w.columns) {
		return fmt.Errorf("column and value counts differ")
	}
	w.values = selected.Values
	return b.checkWrites(len(w.values)/len(w.columns), n.ReturningClause)
}

var errSkip = errors.New("row no longer matches")

// A point write checks the predicate under the write lock. All other
// writes select IDs with the regular scan and recheck before applying.
func (b *binder) writeIDs(ctx context.Context, t *table.Table, access plan.Access, window *ast.SelectStatement, returning *ast.ReturningClause) ([]string, error) {
	if window == nil && access.IDs != nil {
		ids, err := b.bindAccess(ctx, access, new([1]string))
		if err == nil && !b.validate {
			err = b.checkWrites(len(ids), returning)
		}
		return ids, err
	}
	if window == nil {
		window = &ast.SelectStatement{}
	}
	b.mode = writeCandidates
	s := selection{returning: returning}
	_, err := s.run(ctx, b, t, window, &Statement{Statement: plan.Statement{Access: access}})
	return s.candidates, err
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

package aggregate

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// Bind GROUP BY, HAVING and ORDER BY after WHERE, in parameter order.
func (p *Plan) Bind(ctx context.Context, b Binder, n *ast.SelectStatement) error {
	for i := range p.keyRefs {
		if err := p.bindKey(ctx, b, i); err != nil {
			return err
		}
	}
	if n.HavingExpr != nil {
		h, err := p.output(ctx, b, n.HavingExpr, true)
		if err != nil {
			return err
		}
		if h.Kind != kindBoolean && h.Kind != kindNull {
			return fmt.Errorf("HAVING requires a boolean expression")
		}
		p.having = h
	}
	p.order = make([]groupOrder, len(n.OrderingTerms))
	for i, term := range n.OrderingTerms {
		var order groupField
		var dir record.Direction
		x, idx, err := dir.Resolve(term, p.Columns, p.Collations, b.Source())
		if err != nil {
			return err
		}
		if id, ok := x.(*ast.Ident); idx < 0 && ok && len(p.keyRefs) == 0 {
			// DISTINCT can order a projected column by its original name.
			idx = slices.IndexFunc(p.keys, func(f record.Expression) bool { return f.Name == id.Name })
		} else if idx < 0 && !ok {
			if text := x.String(); !strings.Contains(text, "?") {
				idx = slices.Index(p.Columns, text)
			}
		}
		if idx >= 0 {
			order = p.fields[idx]
		} else {
			if n.Distinct.IsValid() {
				return fmt.Errorf("ORDER BY must reference a selected expression with DISTINCT")
			}
			var err error
			order, err = p.output(ctx, b, x, true)
			if err != nil {
				return err
			}
		}
		if order.Kind == "vector" {
			return fmt.Errorf("cannot sort vectors directly")
		}
		o := groupOrder{key: order.slot - 1, Direction: dir}
		if order.slot == 0 {
			o.computed, o.key = true, len(p.sortReads)
			p.sortReads = append(p.sortReads, order.Read)
		}
		p.order[i] = o
	}
	if len(p.keys) == 0 {
		if len(p.aggregates) == 0 {
			return fmt.Errorf("HAVING requires grouping or an aggregate")
		}
		p.Rows = 1
		p.states = make([]accumulator, len(p.aggregates))
	}
	p.scratch = make([]record.Value, len(p.keys)+len(p.inputs))
	if len(p.filters) > 0 {
		p.loaded = make([]bool, len(p.inputs))
	}
	return nil
}

// Resolve whole group keys before descending into their expressions.
func (p *Plan) resolve(ctx context.Context, b Binder, x ast.Expr, aliases bool) (groupField, error) {
	switch n := x.(type) {
	case *ast.Ident:
		if aliases {
			if i := slices.Index(p.Columns, n.Name); i >= 0 {
				return p.fields[i], nil
			}
		}
	case *ast.Call:
		if Name(n.Name.Name) != "" {
			return p.aggregate(ctx, b, n)
		}
	}
	i := p.keyIndex(x)
	if i < 0 {
		return groupField{}, nil
	}
	if err := p.bindKey(ctx, b, i); err != nil {
		return groupField{}, err
	}
	return p.key(i), nil
}

func (p *Plan) bindKey(ctx context.Context, b Binder, i int) error {
	if p.keys[i].Kind != "" {
		return nil
	}
	f, err := b.Expr(ctx, p.keyRefs[i].node)
	p.keys[i] = f
	return err
}

func (p *Plan) output(ctx context.Context, b Binder, x ast.Expr, aliases bool) (groupField, error) {
	if f, err := p.resolve(ctx, b, x, aliases); err != nil || f.Read != nil {
		return f, err
	}
	program, err := expr.CompileGroup(x, func(leaf ast.Expr) (expr.Input, error) {
		if stamp, ok := leaf.(*ast.TimestampLit); ok {
			return b.Timestamp(stamp)
		}
		if _, ok := leaf.(*ast.BindExpr); !ok {
			return expr.Input{}, fmt.Errorf("%s must be grouped or aggregated", leaf)
		}
		v, err := b.Value(leaf)
		if err != nil {
			return expr.Input{}, err
		}
		return expr.Constant(v)
	}, func(node ast.Expr) (expr.Input, error) {
		f, err := p.resolve(ctx, b, node, aliases)
		in := expr.Input{Kind: f.Kind, Read: f.Read}
		if f.slot != 0 {
			in.Collation = b.Source().ColumnCollation(p.keyRefs[f.slot-1].node)
		}
		return in, err
	})
	if err != nil {
		return groupField{}, err
	}
	run := program.Runner()
	return groupField{Kind: program.Kind, Read: func() any {
		if p.err != nil {
			return nil
		}
		var v any
		v, p.err = run(nil)
		return v
	}}, nil
}

// The syntax pass represents an aggregate ORDER BY as a trailing window call.
// Bind its ordering terms only after the ordinary arguments have consumed their parameters.
func (a *aggregate) bindCall(ctx context.Context, b Binder, p *Plan, c *ast.Call) ([]*ast.OrderingTerm, error) {
	switch {
	case c.Schema != nil || c.Over != nil:
		return nil, fmt.Errorf("unsupported aggregate clause")
	case c.Star.IsValid():
		if a.op != "count" || a.distinct {
			return nil, fmt.Errorf("only COUNT(*) accepts *")
		}
		return nil, nil
	}
	args := c.Args
	var terms []*ast.OrderingTerm
	if n := len(args); n > 0 {
		if marker, ok := args[n-1].(*ast.Call); ok && marker.Name.Name == "__table_order" && marker.Over != nil && marker.Over.Definition != nil {
			args, terms = args[:n-1], marker.Over.Definition.OrderingTerms
		}
	}
	return terms, a.bind(ctx, b, p, args)
}

func (p *Plan) aggregate(ctx context.Context, b Binder, c *ast.Call) (groupField, error) {
	a := aggregate{reducer: reducers.Lookup(c.Name.Name), kind: kindInteger, input: -1, key: -1, distinct: c.Distinct.IsValid()}
	terms, err := a.bindCall(ctx, b, p, c)
	if err != nil {
		return groupField{}, err
	}
	if len(terms) > 0 {
		if a.reducer.input != concatInput && a.reducer.input != jsonInput {
			return groupField{}, fmt.Errorf("unsupported ordered aggregate %s", a.op)
		}
		fields, err := SortFields(ctx, b, nil, terms)
		if err != nil {
			return groupField{}, err
		}
		p.orders = append(p.orders, fields)
		a.order = len(p.orders)
	}
	if c.Filter != nil {
		match, err := b.Where(ctx, c.Filter.X)
		if err != nil {
			return groupField{}, err
		}
		p.filters = append(p.filters, match)
		a.filter = len(p.filters)
	}
	i := p.accumulator(a)
	return groupField{Kind: a.kind, Read: func() any { return p.states[p.current*len(p.aggregates)+i].result(a) }}, nil
}

// Percentiles over the same input share one sample set and sort.
func (p *Plan) accumulator(slot aggregate) int {
	if slot.reducer.input == quantileInput {
		slot.reducer = reducers.Lookup("median")
		slot.quantile = 0
	}
	i := slices.Index(p.aggregates, slot)
	if i < 0 {
		i = len(p.aggregates)
		p.aggregates = append(p.aggregates, slot)
	}
	return i
}

// SortFields binds partition keys first, then ordering terms. The returned
// fields belong to one execution and share its row cursor.
func SortFields(ctx context.Context, b Binder, partitions []ast.Expr, terms []*ast.OrderingTerm) ([]record.SortField, error) {
	fields := make([]record.SortField, len(partitions)+len(terms))
	for i := range fields {
		var x ast.Expr
		if i < len(partitions) {
			x = partitions[i]
		} else {
			term := terms[i-len(partitions)]
			x = term.X
			fields[i].Direction = record.Ordering(term)
		}
		x, fold, err := record.SortExpr(x, b.Source())
		if err != nil {
			return nil, err
		}
		fields[i].NoCase = fold == expr.NoCase
		fields[i].Expression, err = b.Expr(ctx, x)
		if err != nil {
			return nil, err
		}
		if fields[i].Kind == vectorKind {
			return nil, fmt.Errorf("cannot order vectors")
		}
	}
	return fields, nil
}

// Only named inputs without placeholders can share a reader. Keys of
// two-argument reducers always bind independently in SQL argument order.
func (p *Plan) slot(ctx context.Context, b Binder, x ast.Expr, name string) (int, error) {
	if name != "" && !strings.Contains(name, "?") {
		if i := slices.Index(p.inputNames, name); i >= 0 {
			return i, nil
		}
	}
	f, err := b.Expr(ctx, x)
	if err != nil {
		return -1, err
	}
	p.inputNames = append(p.inputNames, name)
	p.inputs = append(p.inputs, f)
	return len(p.inputs) - 1, nil
}

func (a *aggregate) bind(ctx context.Context, b Binder, p *Plan, args []ast.Expr) error {
	if err := a.arguments(len(args)); err != nil {
		return err
	}
	if a.op == objectOp {
		key, err := p.slot(ctx, b, args[0], "")
		if err != nil {
			return err
		}
		if p.inputs[key].Kind != textKind {
			return fmt.Errorf("json_group_object expects text keys")
		}
		a.key = key
		args = args[1:]
	}
	arg, fold, err := record.SortExpr(args[0], b.Source())
	if err != nil {
		return err
	}
	a.nocase = fold == expr.NoCase
	a.input, err = p.slot(ctx, b, arg, arg.String())
	if err != nil {
		return err
	}
	a.source = p.inputs[a.input].Kind
	var keyKind string
	if a.reducer.input == pairInput {
		// Paired reducers compare the second argument, never the payload.
		key, collation, err := record.SortExpr(args[1], b.Source())
		if err != nil {
			return err
		}
		a.nocase = collation == expr.NoCase
		a.key, err = p.slot(ctx, b, key, "")
		if err != nil {
			return err
		}
		keyKind = p.inputs[a.key].Kind
	}
	a.kind, err = a.resultKind(a.source, keyKind)
	if err != nil {
		return err
	}
	if a.reducer.input == quantileInput || a.reducer.input == concatInput {
		return a.option(b, args)
	}
	return nil
}

func (a *aggregate) option(b Binder, args []ast.Expr) error {
	if len(args) == 1 {
		if a.reducer.input == quantileInput {
			a.quantile = 0.5
		}
		return nil
	}
	v, err := b.Value(args[1])
	if err != nil {
		return err
	}
	if a.reducer.input == concatInput {
		var ok bool
		a.separator, ok = v.(string)
		if !ok && v != nil {
			return fmt.Errorf("group_concat separator must be text")
		}
		return nil
	}
	switch q := v.(type) {
	case float64:
		a.quantile = q
	case int64:
		a.quantile = float64(q)
	default:
		return fmt.Errorf("expected numeric percentile")
	}
	if a.op == "percentile" {
		a.quantile /= 100
	}
	if a.quantile < 0 || a.quantile > 1 {
		return fmt.Errorf("percentile out of range")
	}
	return nil
}

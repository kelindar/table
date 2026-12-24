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
	for i, x := range n.GroupByExprs {
		if p.keys[i].Kind == "" {
			f, err := b.Expr(ctx, x)
			if err != nil {
				return err
			}
			p.keys[i] = f
		}
	}
	if n.HavingExpr != nil {
		h, err := p.output(ctx, b, n.HavingExpr, true)
		if err != nil {
			return err
		}
		if h.Kind != "boolean" && h.Kind != "null" {
			return fmt.Errorf("HAVING requires a boolean expression")
		}
		p.having = h
	}
	p.order = make([]groupOrder, len(n.OrderingTerms))
	for i, term := range n.OrderingTerms {
		var order expr.Input
		x, fold, err := record.SortExpr(term.X)
		if err != nil {
			return err
		}
		dir := record.Ordering(term)
		dir.NoCase = fold
		idx, err := record.Position(x, len(p.fields))
		if err != nil {
			return err
		}
		if idx >= 0 {
			order = p.fields[idx]
		} else if id, ok := x.(*ast.Ident); ok {
			order = p.aliases[id.Name]
		} else if text := x.String(); !strings.Contains(text, "?") {
			order = p.aliases[text]
		}
		if order.Read == nil {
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
		key := -1
		if idx >= 0 && idx < len(n.Columns) && n.Columns[idx].Expr != nil {
			x = n.Columns[idx].Expr
		}
		if len(p.keyNames) > 0 {
			text := x.String()
			if !strings.Contains(text, "?") {
				key = slices.Index(p.keyNames, text)
				if key >= 0 {
					if id, ok := x.(*ast.Ident); ok {
						for _, col := range n.Columns {
							if col.Alias != nil && col.Alias.Name == id.Name && col.Expr.String() != text {
								key = -1
								break
							}
						}
					}
				}
			}
		}
		p.order[i] = groupOrder{order.Read, key, dir}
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

func (p *Plan) output(ctx context.Context, b Binder, x ast.Expr, aliases bool) (expr.Input, error) {
	resolve := func(node ast.Expr) (expr.Input, error) {
		if id, ok := node.(*ast.Ident); ok && aliases {
			if f, ok := p.aliases[id.Name]; ok {
				return f, nil
			}
		}
		if c, ok := node.(*ast.Call); ok && Name(c.Name.Name) != "" {
			return p.aggregate(ctx, b, c)
		}
		if len(p.keyNames) > 0 {
			if i := slices.Index(p.keyNames, node.String()); i >= 0 {
				if p.keys[i].Kind == "" {
					f, err := b.Expr(ctx, node)
					if err != nil {
						return expr.Input{}, err
					}
					p.keys[i] = f
				}
				return p.key(i), nil
			}
		}
		return expr.Input{}, nil
	}
	if f, err := resolve(x); err != nil || f.Read != nil {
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
	}, resolve)
	if err != nil {
		return expr.Input{}, err
	}
	run := program.Runner()
	return expr.Input{Kind: program.Kind, Read: func() any {
		if p.err != nil {
			return nil
		}
		v, err := run(nil)
		if err != nil {
			p.err = err
		}
		return v
	}}, nil
}

func (p *Plan) aggregate(ctx context.Context, b Binder, c *ast.Call) (expr.Input, error) {
	var terms []*ast.OrderingTerm
	if n := len(c.Args); n > 0 {
		if marker, ok := c.Args[n-1].(*ast.Call); ok && marker.Name.Name == "__table_order" && marker.Over != nil && marker.Over.Definition != nil {
			terms = marker.Over.Definition.OrderingTerms
			copyCall := *c
			copyCall.Args = c.Args[:n-1]
			c = &copyCall
		}
	}
	a := aggregate{reducer: reducers.Lookup(c.Name.Name), kind: "integer", input: -1, distinct: c.Distinct.IsValid()}
	if c.Schema != nil || c.Over != nil {
		return expr.Input{}, fmt.Errorf("unsupported aggregate clause")
	}
	if c.Star.IsValid() {
		if a.op != "count" || a.distinct {
			return expr.Input{}, fmt.Errorf("only COUNT(*) accepts *")
		}
	} else {
		if a.reducer.input == concatInput {
			a.separator = ","
			if len(c.Args) > 2 || len(c.Args) == 0 || a.distinct && len(c.Args) == 2 {
				return expr.Input{}, fmt.Errorf("invalid group_concat arguments")
			}
		} else if a.op == "json_group_object" {
			if len(c.Args) != 2 || a.distinct {
				return expr.Input{}, fmt.Errorf("json_group_object expects key and value")
			}
			key, err := b.Expr(ctx, c.Args[0])
			if err != nil {
				return expr.Input{}, err
			}
			if key.Kind != "text" {
				return expr.Input{}, fmt.Errorf("json_group_object expects text keys")
			}
			a.key = len(p.inputs)
			p.inputs = append(p.inputs, key)
			p.inputNames = append(p.inputNames, "")
		} else if a.reducer.input == pairInput {
			if len(c.Args) != 2 || a.distinct {
				return expr.Input{}, fmt.Errorf("%s expects two arguments", a.op)
			}
		} else if a.reducer.input == quantileInput && a.op != "median" {
			if len(c.Args) != 2 {
				return expr.Input{}, fmt.Errorf("%s expects a value and percentile", a.op)
			}
		} else if len(c.Args) != 1 {
			return expr.Input{}, fmt.Errorf("%s expects one argument", a.op)
		}
		arg := c.Args[0]
		if a.op == "json_group_object" {
			arg = c.Args[1]
		}
		inner, fold, err := record.SortExpr(arg)
		if err != nil {
			return expr.Input{}, err
		}
		a.nocase = fold
		arg = inner
		name := arg.String()
		a.input = slices.Index(p.inputNames, name)
		if a.input < 0 || strings.Contains(name, "?") {
			f, err := b.Expr(ctx, arg)
			if err != nil {
				return expr.Input{}, err
			}
			a.input = len(p.inputs)
			p.inputNames = append(p.inputNames, name)
			p.inputs = append(p.inputs, f)
		}
		kind := p.inputs[a.input].Kind
		switch a.reducer.input {
		case concatInput:
			a.kind = "text"
			a.source = kind
			if len(c.Args) == 2 {
				v, err := b.Value(c.Args[1])
				if err != nil {
					return expr.Input{}, err
				}
				var ok bool
				a.separator, ok = v.(string)
				if !ok {
					return expr.Input{}, fmt.Errorf("group_concat separator must be text")
				}
			}
		case jsonInput:
			a.kind = "json"
			a.source = kind
		case pairInput:
			second, err := b.Expr(ctx, c.Args[1])
			if err != nil {
				return expr.Input{}, err
			}
			a.key = len(p.inputs)
			p.inputs = append(p.inputs, second)
			p.inputNames = append(p.inputNames, "")
			if a.op == "arg_min" || a.op == "arg_max" {
				if second.Kind == "vector" {
					return expr.Input{}, fmt.Errorf("cannot order vectors")
				}
				a.kind = kind
			} else {
				if !numberKind(kind) || !numberKind(second.Kind) {
					return expr.Input{}, fmt.Errorf("%s expects numbers", a.op)
				}
				a.kind = "number"
			}
		case anyInput:
			if a.returns == "value" {
				a.kind = kind
			}
		case orderedInput:
			if kind == "vector" {
				return expr.Input{}, fmt.Errorf("cannot order vectors")
			}
			a.kind = kind
		case boolInput:
			if kind != "boolean" && kind != "null" {
				return expr.Input{}, fmt.Errorf("%s expects booleans", a.op)
			}
			if a.returns == "boolean" {
				a.kind = "boolean"
			}
		case numericInput, quantileInput:
			if !numberKind(kind) {
				return expr.Input{}, fmt.Errorf("%s expects numbers", a.op)
			}
			a.kind = kind
			if a.op == "median" {
				a.quantile = 0.5
			}
			if a.reducer.input == quantileInput && a.op != "median" {
				v, err := b.Value(c.Args[1])
				if err != nil {
					return expr.Input{}, err
				}
				switch q := v.(type) {
				case float64:
					a.quantile = q
				case int64:
					a.quantile = float64(q)
				default:
					return expr.Input{}, fmt.Errorf("expected numeric percentile")
				}
				if a.op == "percentile" {
					a.quantile /= 100
				}
				if a.quantile < 0 || a.quantile > 1 {
					return expr.Input{}, fmt.Errorf("percentile out of range")
				}
			}
			if a.returns == "real" {
				a.kind = "number"
			}
		}
	}
	if len(terms) > 0 {
		if a.reducer.input != concatInput && a.reducer.input != jsonInput {
			return expr.Input{}, fmt.Errorf("unsupported ordered aggregate %s", a.op)
		}
		fields := make([]record.SortField, len(terms))
		for i, term := range terms {
			x, fold, err := record.SortExpr(term.X)
			if err != nil {
				return expr.Input{}, err
			}
			field, err := b.Expr(ctx, x)
			if err != nil {
				return expr.Input{}, err
			}
			if field.Kind == "vector" {
				return expr.Input{}, fmt.Errorf("cannot order vectors")
			}
			d := record.Ordering(term)
			d.NoCase = fold
			fields[i] = record.SortField{Expression: field, Direction: d}
		}
		p.orders = append(p.orders, fields)
		a.order = len(p.orders)
	}
	if c.Filter != nil {
		match, err := b.Where(ctx, c.Filter.X)
		if err != nil {
			return expr.Input{}, err
		}
		p.filters = append(p.filters, match)
		a.filter = len(p.filters)
	}
	// Percentiles over the same input share one sample set and sort.
	slot := a
	if a.reducer.input == quantileInput {
		slot.reducer = reducers.Lookup("median")
		slot.quantile = 0
	}
	i := slices.Index(p.aggregates, slot)
	if i < 0 {
		i = len(p.aggregates)
		p.aggregates = append(p.aggregates, slot)
	}
	return expr.Input{Kind: a.kind, Read: func() any { return p.states[p.current*len(p.aggregates)+i].result(a) }}, nil
}

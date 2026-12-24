package sql

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	ast "github.com/rqlite/sql"
)

func aggregateName(c *ast.Call) string {
	switch name := strings.ToLower(c.Name.Name); name {
	case "count", "sum", "avg", "min", "max":
		return name
	}
	return ""
}

// Inspect once during parsing. Walk writes children back into the AST,
// so it must not run while prepared statements are being executed.
func grouped(n *ast.SelectStatement) bool {
	if len(n.GroupByExprs) > 0 || n.HavingExpr != nil {
		return true
	}
	if len(n.Columns) == 1 && !n.Distinct.IsValid() && len(n.OrderingTerms) == 0 {
		if c, ok := n.Columns[0].Expr.(*ast.Call); ok && strings.EqualFold(c.Name.Name, "count") && c.Star.IsValid() && c.Schema == nil && c.Filter == nil && c.Over == nil && !c.Distinct.IsValid() {
			return false
		}
	}
	found := false
	visit := ast.VisitFunc(func(node ast.Node) (ast.Node, error) {
		if c, ok := node.(*ast.Call); ok && aggregateName(c) != "" {
			found = true
		}
		return node, nil
	})
	for _, col := range n.Columns {
		ast.Walk(visit, col)
	}
	for _, order := range n.OrderingTerms {
		ast.Walk(visit, order.X)
	}
	return found
}

// A plan belongs to one execution. Reads in the result expressions refer
// to the current group, never to an arbitrary input row.
type groupPlan struct {
	keys, inputs         []expression
	keyNames, inputNames []string
	aggregates           []aggregate
	fields               []expr.Input
	aliases              map[string]expr.Input
	having               expr.Input
	order                []groupOrder
	distinct             bool

	index   groupIndex
	scratch []value
	// Store keys and accumulators in flat slices indexed by group number.
	rows    int
	keyData []value
	states  []accumulator
	current int
	err     error
}

func (p *groupPlan) key(i int) expr.Input {
	return expr.Input{Kind: p.keys[i].kind, Read: func() any { return p.keyData[p.current*len(p.keys)+i].result(p.keys[i].kind) }}
}

func (b *binder) groupPlan(ctx context.Context, n *ast.SelectStatement, grouped bool, out *Result) (*groupPlan, error) {
	p := &groupPlan{aliases: make(map[string]expr.Input)}
	if !grouped { // SELECT DISTINCT uses the projected tuple as its group key.
		fields, err := b.project(ctx, n.Columns, out)
		if err != nil {
			return nil, err
		}
		p.keys = fields
		for i, name := range out.Columns {
			f := p.key(i)
			p.fields = append(p.fields, f)
			p.aliases[name] = f
			if fields[i].name != "" {
				p.aliases[fields[i].name] = f
			}
		}
		return p, nil
	}
	p.distinct = n.Distinct.IsValid()
	p.keys = make([]expression, len(n.GroupByExprs))
	for _, x := range n.GroupByExprs {
		if id, ok := x.(*ast.Ident); ok && b.schema[id.Name] == "" && id.Name != "_id" {
			for _, col := range n.Columns {
				if col.Alias != nil && col.Alias.Name == id.Name {
					x = col.Expr
					break
				}
			}
		}
		p.keyNames = append(p.keyNames, x.String())
	}
	for _, col := range n.Columns {
		if col.Star.IsValid() {
			return nil, fmt.Errorf("expected a group key or aggregate")
		}
		f, err := p.output(ctx, b, col.Expr, false)
		if err != nil {
			return nil, err
		}
		name := col.Expr.String()
		if id, ok := col.Expr.(*ast.Ident); ok {
			name = id.Name
		}
		if col.Alias != nil {
			name = col.Alias.Name
		}
		out.Columns = append(out.Columns, name)
		out.Kinds = append(out.Kinds, f.Kind)
		p.fields = append(p.fields, f)
		p.aliases[name] = f
	}
	return p, nil
}

type groupOrder struct {
	read func() any
	direction
}

// Bind GROUP BY, HAVING and ORDER BY after WHERE, in parameter order.
func (p *groupPlan) bind(ctx context.Context, b *binder, n *ast.SelectStatement) error {
	for i, x := range n.GroupByExprs {
		if p.keys[i].kind == "" {
			f, err := b.expr(ctx, x)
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
		if id, ok := term.X.(*ast.Ident); ok {
			order = p.aliases[id.Name]
		} else if text := term.X.String(); !strings.Contains(text, "?") {
			order = p.aliases[text]
		}
		if order.Read == nil {
			if n.Distinct.IsValid() {
				return fmt.Errorf("ORDER BY must reference a selected expression with DISTINCT")
			}
			var err error
			order, err = p.output(ctx, b, term.X, true)
			if err != nil {
				return err
			}
		}
		if order.Kind == "vector" {
			return fmt.Errorf("cannot sort vectors directly")
		}
		p.order[i] = groupOrder{order.Read, ordering(term)}
	}
	if len(p.keys) == 0 {
		if len(p.aggregates) == 0 {
			return fmt.Errorf("HAVING requires grouping or an aggregate")
		}
		p.rows = 1
		p.states = make([]accumulator, len(p.aggregates))
	}
	p.scratch = make([]value, len(p.keys)+len(p.inputs))
	return nil
}

func (p *groupPlan) output(ctx context.Context, source *binder, x ast.Expr, aliases bool) (expr.Input, error) {
	// Only group plans need a binder captured by the resolver.
	local := *source
	b := &local
	defer func() { source.args, source.evalErr, source.now = local.args, local.evalErr, local.now }()
	resolve := func(node ast.Expr) (expr.Input, error) {
		if id, ok := node.(*ast.Ident); ok && aliases {
			if f, ok := p.aliases[id.Name]; ok {
				return f, nil
			}
		}
		if c, ok := node.(*ast.Call); ok && aggregateName(c) != "" {
			return p.aggregate(ctx, b, c)
		}
		if len(p.keyNames) > 0 {
			if i := slices.Index(p.keyNames, node.String()); i >= 0 {
				if p.keys[i].kind == "" {
					f, err := b.expr(ctx, node)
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
			return b.timestamp(stamp)
		}
		if _, ok := leaf.(*ast.BindExpr); !ok {
			return expr.Input{}, fmt.Errorf("%s must be grouped or aggregated", leaf)
		}
		v, err := b.value(leaf)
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

func (p *groupPlan) aggregate(ctx context.Context, b *binder, c *ast.Call) (expr.Input, error) {
	a := aggregate{op: aggregateName(c), kind: "integer", input: -1, distinct: c.Distinct.IsValid()}
	if c.Schema != nil || c.Filter != nil || c.Over != nil {
		return expr.Input{}, fmt.Errorf("unsupported aggregate clause")
	}
	if c.Star.IsValid() {
		if a.op != "count" || a.distinct {
			return expr.Input{}, fmt.Errorf("only COUNT(*) accepts *")
		}
	} else {
		if len(c.Args) != 1 {
			return expr.Input{}, fmt.Errorf("%s expects one argument", a.op)
		}
		arg := c.Args[0]
		name := arg.String()
		a.input = slices.Index(p.inputNames, name)
		if a.input < 0 || strings.Contains(name, "?") {
			f, err := b.expr(ctx, arg)
			if err != nil {
				return expr.Input{}, err
			}
			a.input = len(p.inputs)
			p.inputNames = append(p.inputNames, name)
			p.inputs = append(p.inputs, f)
		}
		kind := p.inputs[a.input].kind
		switch a.op {
		case "min", "max":
			if kind == "vector" {
				return expr.Input{}, fmt.Errorf("cannot order vectors")
			}
			a.kind = kind
		case "sum", "avg":
			if kind != "integer" && kind != "number" && kind != "null" {
				return expr.Input{}, fmt.Errorf("%s expects numbers", a.op)
			}
			a.kind = kind
			if a.op == "avg" {
				a.kind = "number"
			}
		}
	}
	i := slices.Index(p.aggregates, a)
	if i < 0 {
		i = len(p.aggregates)
		p.aggregates = append(p.aggregates, a)
	}
	return expr.Input{Kind: a.kind, Read: func() any { return p.states[p.current*len(p.aggregates)+i].result(a) }}, nil
}

func (p *groupPlan) add(row *table.RowReader) error {
	key, args := p.scratch[:len(p.keys)], p.scratch[len(p.keys):]
	index := 0
	if len(key) > 0 {
		for i, f := range p.keys {
			key[i] = readValue(f, row)
		}
		var fresh bool
		index, fresh = p.index.find(key)
		if fresh {
			p.rows++
			p.keyData = append(p.keyData, key...)
			p.states = append(p.states, make([]accumulator, len(p.aggregates))...)
		}
	}
	for i, f := range p.inputs {
		args[i] = readValue(f, row)
	}
	for i, a := range p.aggregates {
		v := value{valid: true}
		if a.input >= 0 {
			v = args[a.input]
		}
		if err := p.states[index*len(p.aggregates)+i].add(a, v); err != nil {
			return err
		}
	}
	return nil
}

func (p *groupPlan) finish(ctx context.Context, out Result, offset, limit int) (Result, error) {
	var sorted []int
	var keys []value
	var seen groupIndex
	var key []value
	width := len(p.fields)
	if p.distinct {
		key = make([]value, width)
	}
	out.Values = make([]any, 0, min(p.rows, limit)*width)
	for i := range p.rows {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		p.current = i
		if p.having.Read != nil && p.having.Read() != true {
			if p.err != nil {
				return Result{}, p.err
			}
			continue
		}
		start := len(out.Values)
		for i, f := range p.fields {
			v := f.Read()
			out.Values = append(out.Values, v)
			if p.distinct {
				key[i] = scalarValue(v)
			}
		}
		if p.err != nil {
			return Result{}, p.err
		}
		if p.distinct {
			if _, fresh := seen.find(key); !fresh {
				out.Values = out.Values[:start]
				continue
			}
		}
		if len(p.order) > 0 {
			sorted = append(sorted, start/width)
			for _, term := range p.order {
				keys = append(keys, scalarValue(term.read()))
			}
			if p.err != nil {
				return Result{}, p.err
			}
		}
	}
	size := len(out.Values) / width
	if offset >= size {
		out.Values = nil
		return out, nil
	}
	end := offset + min(limit, size-offset)
	if sorted == nil {
		out.Values = out.Values[offset*width : end*width]
		return out, nil
	}
	slices.SortFunc(sorted, func(a, b int) int {
		for i, term := range p.order {
			if c := term.compare(keys[a*len(p.order)+i], keys[b*len(p.order)+i]); c != 0 {
				return c
			}
		}
		return 0
	})
	result := make([]any, 0, (end-offset)*width)
	for _, i := range sorted[offset:end] {
		result = append(result, out.Values[i*width:(i+1)*width]...)
	}
	out.Values = result
	return out, ctx.Err()
}

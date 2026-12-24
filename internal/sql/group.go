package sql

import (
	"cmp"
	"container/heap"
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
	case "bool_and", "bool_or", "count_if", "median", "percentile", "percentile_cont", "stddev", "stddev_pop", "stddev_samp", "variance", "var_pop", "var_samp", "count", "sum", "avg", "min", "max", "group_concat", "json_group_array", "json_group_object":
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
	orders               [][]sortField
	text                 strings.Builder
	filters              []predicate
	loaded               []bool
	fields               []expr.Input
	aliases              map[string]expr.Input
	having               expr.Input
	order                []groupOrder
	distinct             bool

	fold    []bool
	folded  []value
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
		index := 0
		for _, col := range n.Columns {
			if col.Star.IsValid() {
				index += len(b.schema)
				if b.catalog == nil {
					index++
				}
				continue
			}
			if _, nocase, err := sortExpr(col.Expr); err != nil {
				return nil, err
			} else if nocase {
				p.foldKey(index)
			}
			index++
		}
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
		pos, err := position(x, len(n.Columns))
		if err != nil {
			return nil, err
		}
		if pos >= 0 {
			col := n.Columns[pos]
			if col.Expr == nil {
				return nil, fmt.Errorf("GROUP BY position requires explicit columns")
			}
			x = col.Expr
		}
		if id, ok := x.(*ast.Ident); ok && b.schema[id.Name] == "" && id.Name != "_id" {
			for _, col := range n.Columns {
				if col.Alias != nil && col.Alias.Name == id.Name {
					x = col.Expr
					break
				}
			}
		}
		inner, nocase, err := sortExpr(x)
		if err != nil {
			return nil, err
		}
		if nocase {
			p.foldKey(len(p.keyNames))
		}
		p.keyNames = append(p.keyNames, inner.String())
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
	key  int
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
		x, fold, err := sortExpr(term.X)
		if err != nil {
			return err
		}
		dir := ordering(term)
		dir.nocase = fold
		idx, err := position(x, len(p.fields))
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
		p.rows = 1
		p.states = make([]accumulator, len(p.aggregates))
	}
	p.scratch = make([]value, len(p.keys)+len(p.inputs))
	if len(p.filters) > 0 {
		p.loaded = make([]bool, len(p.inputs))
	}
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
	var terms []*ast.OrderingTerm
	if n := len(c.Args); n > 0 {
		if marker, ok := c.Args[n-1].(*ast.Call); ok && marker.Name.Name == "__table_order" && marker.Over != nil && marker.Over.Definition != nil {
			terms = marker.Over.Definition.OrderingTerms
			copyCall := *c
			copyCall.Args = c.Args[:n-1]
			c = &copyCall
		}
	}
	a := aggregate{op: aggregateName(c), kind: "integer", input: -1, distinct: c.Distinct.IsValid()}
	if c.Schema != nil || c.Over != nil {
		return expr.Input{}, fmt.Errorf("unsupported aggregate clause")
	}
	if c.Star.IsValid() {
		if a.op != "count" || a.distinct {
			return expr.Input{}, fmt.Errorf("only COUNT(*) accepts *")
		}
	} else {
		if a.op == "group_concat" {
			a.separator = ","
			if len(c.Args) > 2 || len(c.Args) == 0 || a.distinct && len(c.Args) == 2 {
				return expr.Input{}, fmt.Errorf("invalid group_concat arguments")
			}
		} else if a.op == "json_group_object" {
			if len(c.Args) != 2 || a.distinct {
				return expr.Input{}, fmt.Errorf("json_group_object expects key and value")
			}
			key, err := b.expr(ctx, c.Args[0])
			if err != nil {
				return expr.Input{}, err
			}
			if key.kind != "text" {
				return expr.Input{}, fmt.Errorf("json_group_object expects text keys")
			}
			a.key = len(p.inputs)
			p.inputs = append(p.inputs, key)
			p.inputNames = append(p.inputNames, "")
		} else if a.op == "percentile" || a.op == "percentile_cont" {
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
		inner, fold, err := sortExpr(arg)
		if err != nil {
			return expr.Input{}, err
		}
		a.nocase = fold
		arg = inner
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
		case "group_concat":
			a.kind = "text"
			a.source = kind
			if len(c.Args) == 2 {
				v, err := b.value(c.Args[1])
				if err != nil {
					return expr.Input{}, err
				}
				var ok bool
				a.separator, ok = v.(string)
				if !ok {
					return expr.Input{}, fmt.Errorf("group_concat separator must be text")
				}
			}
		case "json_group_array", "json_group_object":
			a.kind = "json"
			a.source = kind
		case "min", "max":
			if kind == "vector" {
				return expr.Input{}, fmt.Errorf("cannot order vectors")
			}
			a.kind = kind
		case "count_if", "bool_and", "bool_or":
			if kind != "boolean" && kind != "null" {
				return expr.Input{}, fmt.Errorf("%s expects booleans", a.op)
			}
			if a.op != "count_if" {
				a.kind = "boolean"
			}
		case "sum", "avg", "variance", "var_pop", "var_samp", "stddev", "stddev_pop", "stddev_samp", "median", "percentile", "percentile_cont":
			if kind != "integer" && kind != "number" && kind != "null" {
				return expr.Input{}, fmt.Errorf("%s expects numbers", a.op)
			}
			a.kind = kind
			if a.op == "median" {
				a.quantile = 0.5
			}
			if a.op == "percentile" || a.op == "percentile_cont" {
				v, err := b.value(c.Args[1])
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
			if a.op != "sum" {
				a.kind = "number"
			}
		}
	}
	if len(terms) > 0 {
		if a.op != "group_concat" && a.op != "json_group_array" && a.op != "json_group_object" {
			return expr.Input{}, fmt.Errorf("unsupported ordered aggregate %s", a.op)
		}
		fields := make([]sortField, len(terms))
		for i, term := range terms {
			x, fold, err := sortExpr(term.X)
			if err != nil {
				return expr.Input{}, err
			}
			field, err := b.expr(ctx, x)
			if err != nil {
				return expr.Input{}, err
			}
			if field.kind == "vector" {
				return expr.Input{}, fmt.Errorf("cannot order vectors")
			}
			d := ordering(term)
			d.nocase = fold
			fields[i] = sortField{field, d}
		}
		p.orders = append(p.orders, fields)
		a.order = len(p.orders)
	}
	if c.Filter != nil {
		match, err := b.where(ctx, c.Filter.X)
		if err != nil {
			return expr.Input{}, err
		}
		p.filters = append(p.filters, match)
		a.filter = len(p.filters)
	}
	i := slices.Index(p.aggregates, a)
	if i < 0 {
		i = len(p.aggregates)
		p.aggregates = append(p.aggregates, a)
	}
	return expr.Input{Kind: a.kind, Read: func() any { return p.states[p.current*len(p.aggregates)+i].result(a) }}, nil
}

func (p *groupPlan) foldKey(index int) {
	if p.fold == nil {
		p.fold = make([]bool, len(p.keys))
		p.folded = make([]value, len(p.keys))
	}
	p.fold[index] = true
}

// Ordered groups retain their text inputs until sorting. Pack the strings
// into growing blocks instead of allocating a copy for every row.
func (p *groupPlan) input(f expression, row *table.RowReader) value {
	if len(p.orders) == 0 || f.kind != "text" || f.name == "" || f.name == "_id" {
		return readValue(f, row)
	}
	s, ok := row.BorrowText(f.name)
	start := p.text.Len()
	p.text.WriteString(s)
	return value{valid: ok, s: p.text.String()[start:]}
}

func (p *groupPlan) add(row *table.RowReader) error {
	key, args := p.scratch[:len(p.keys)], p.scratch[len(p.keys):]
	index := 0
	if len(key) > 0 {
		for i, f := range p.keys {
			key[i] = readValue(f, row)
		}
		var fresh bool
		lookup := key
		if p.fold != nil {
			copy(p.folded, key)
			for i, fold := range p.fold {
				if fold {
					p.folded[i].s = strings.ToLower(key[i].s)
				}
			}
			lookup = p.folded
		}
		index, fresh = p.index.find(lookup)
		if fresh {
			p.rows++
			p.keyData = append(p.keyData, key...)
			p.states = slices.Grow(p.states, len(p.aggregates))[:len(p.states)+len(p.aggregates)]
		}
	}
	if p.loaded == nil {
		for i, f := range p.inputs {
			args[i] = p.input(f, row)
		}
	} else {
		clear(p.loaded)
	}
	for i, a := range p.aggregates {
		if a.filter > 0 && !p.filters[a.filter-1](row) {
			continue
		}
		v := value{valid: true}
		if a.input >= 0 {
			if p.loaded != nil && !p.loaded[a.input] {
				args[a.input] = p.input(p.inputs[a.input], row)
				p.loaded[a.input] = true
			}
			v = args[a.input]
		}
		state := &p.states[index*len(p.aggregates)+i]
		if a.op == "json_group_object" {
			if p.loaded != nil {
				args[a.key] = p.input(p.inputs[a.key], row)
			}
			key := args[a.key]
			if !key.valid {
				continue
			}
			a.separator = key.s
		}
		if a.order > 0 {
			state.enqueue(row, p.orders[a.order-1], v, a.separator)
			continue
		}
		if err := state.add(a, v); err != nil {
			return err
		}
	}
	return nil
}

func (p *groupPlan) finish(ctx context.Context, out Result, offset, limit int) (Result, error) {
	width := len(p.fields)
	keep := min(p.rows, offset) + min(limit, max(0, p.rows-offset))
	var ranks *groupRanks
	if len(p.order) > 0 {
		ranks = &groupRanks{order: p.order, ids: make([]int, 0, keep), slots: make([]int, keep+1), keys: make([]value, (keep+1)*len(p.order))}
	}
	var seen groupIndex
	var key []value
	if p.distinct {
		key = make([]value, width)
	}
	out.Values = make([]any, 0, min(p.rows, limit)*width)
	for i := range p.rows {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		p.current = i
		if len(p.orders) > 0 {
			for j, a := range p.aggregates {
				if a.order > 0 {
					if err := p.states[i*len(p.aggregates)+j].flush(a, p.orders[a.order-1]); err != nil {
						return Result{}, err
					}
				}
			}
		}
		if p.having.Read != nil && p.having.Read() != true {
			if p.err != nil {
				return Result{}, p.err
			}
			continue
		}
		if p.distinct {
			for j, f := range p.fields {
				key[j] = scalarValue(f.Read())
			}
			if p.err != nil {
				return Result{}, p.err
			}
			if _, fresh := seen.find(key); !fresh {
				continue
			}
		}
		if ranks != nil {
			ranks.add(p, i, keep)
			if p.err != nil {
				return Result{}, p.err
			}
			continue
		}
		if offset > 0 {
			offset--
			continue
		}
		if err := p.emit(&out); err != nil {
			return Result{}, err
		}
		limit--
		if limit == 0 {
			break
		}
	}
	if ranks != nil && len(ranks.ids) > offset {
		slices.SortFunc(ranks.ids, ranks.compare)
		for _, slot := range ranks.ids[offset:] {
			if err := ctx.Err(); err != nil {
				return Result{}, err
			}
			p.current = ranks.slots[slot]
			if err := p.emit(&out); err != nil {
				return Result{}, err
			}
		}
	}
	return out, ctx.Err()
}

func (p *groupPlan) emit(out *Result) error {
	for _, f := range p.fields {
		out.Values = append(out.Values, f.Read())
	}
	return p.err
}

// Heap indices point into fixed slots. The final slot holds the incoming
// candidate. Only the winning groups need their output columns evaluated.
type groupRanks struct {
	order      []groupOrder
	ids, slots []int
	keys       []value
}

func (r *groupRanks) add(p *groupPlan, index, keep int) {
	pos := len(r.ids)
	width := len(r.order)
	r.slots[pos] = index
	for i, term := range r.order {
		if term.key >= 0 {
			r.keys[pos*width+i] = p.keyData[index*len(p.keys)+term.key]
		} else {
			r.keys[pos*width+i] = scalarValue(term.read())
		}
	}
	if pos < keep {
		r.ids = append(r.ids, pos)
		if len(r.ids) == keep && keep < p.rows {
			heap.Init(r)
		}
	} else if r.compare(pos, r.ids[0]) < 0 {
		slot := r.ids[0]
		r.slots[slot] = index
		copy(r.keys[slot*width:], r.keys[pos*width:])
		heap.Fix(r, 0)
	}
}
func (r *groupRanks) compare(a, b int) int {
	for i, term := range r.order {
		if c := term.compare(r.keys[a*len(r.order)+i], r.keys[b*len(r.order)+i]); c != 0 {
			return c
		}
	}
	return cmp.Compare(r.slots[a], r.slots[b])
}
func (r *groupRanks) Len() int           { return len(r.ids) }
func (r *groupRanks) Less(i, j int) bool { return r.compare(r.ids[i], r.ids[j]) > 0 }
func (r *groupRanks) Swap(i, j int)      { r.ids[i], r.ids[j] = r.ids[j], r.ids[i] }
func (r *groupRanks) Push(v any)         { r.ids = append(r.ids, v.(int)) }
func (r *groupRanks) Pop() any {
	last := len(r.ids) - 1
	v := r.ids[last]
	r.ids = r.ids[:last]
	return v
}

package aggregate

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/kelindar/table"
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
			if text := x.String(); record.Reusable(text) {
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
	if len(p.keys) == 0 && len(p.aggregates) == 0 {
		return fmt.Errorf("HAVING requires grouping or an aggregate")
	}
	p.bindInputs()
	return nil
}

// NewFrame binds a single window aggregate without constructing a SELECT.
func NewFrame(ctx context.Context, b Binder, c ast.Call) (*Plan, string, error) {
	p := new(Plan)
	c.Over = nil
	f, err := p.aggregate(ctx, b, &c)
	if err != nil {
		return nil, "", err
	}
	p.fields = []groupField{f}
	p.bindInputs()
	p.block = nil // Window frames consume each result before the scan finishes.
	return p, f.Kind, nil
}

func (p *Plan) bindInputs() {
	if len(p.keys) == 0 {
		p.Rows = 1
		p.states = make([]accumulator, len(p.aggregates))
	}
	p.scratch = make([]record.Value, len(p.keys))
	p.integerFields = p.integerColumns()
	// Only extrema and counts can share the block scan. Keep numeric
	// sums in input order and respect non-binary text collations.
	var low, high, scalar bool
	for i := range p.aggregates {
		a := &p.aggregates[i]
		if a.filter != nil && a.filter.first == i {
			a.filter.bind(p)
		}
		if a.distinct && a.op == countOp && a.source == kindInteger {
			a.direct = distinctInput
		} else if !a.distinct && slices.Contains([]inputKind{orderedInput, countInput, sumInput, countIfInput}, a.reducer.input) {
			a.direct = a.reducer.input
		}
		low = low || a.op == "min"
		high = high || a.op == "max"
		scalar = scalar || a.nocase || a.direct != orderedInput && a.direct != countInput
	}
	if !scalar && len(p.keys) == 0 && !p.filtered && len(p.inputs) == 1 {
		in := &p.inputs[0]
		if (low || high) && in.DirectText() || low && high && in.Number != nil && in.Name != "" {
			p.block = &extremaBlock{read: in.Number}
		}
	}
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
func (a *aggregate) bindCall(ctx context.Context, b Binder, p *Plan, c *ast.Call) (*ast.WindowDefinition, error) {
	switch {
	case c.Schema != nil || c.Over != nil:
		return nil, fmt.Errorf("unsupported aggregate clause")
	case c.Star.IsValid():
		if a.op != countOp || a.distinct {
			return nil, fmt.Errorf("only COUNT(*) accepts *")
		}
		return nil, nil
	}
	args := c.Args
	var order *ast.WindowDefinition
	if n := len(args); n > 0 {
		if marker, ok := args[n-1].(*ast.Call); ok && marker.Name.Name == "__table_order" && marker.Over != nil && marker.Over.Definition != nil {
			args, order = args[:n-1], marker.Over.Definition
		}
	}
	return order, a.bind(ctx, b, p, args)
}

// Record the accumulator slot so finishing a group visits only ordered reducers.
type orderedAggregate struct {
	slot int
	keys record.Order
}

func (p *Plan) aggregate(ctx context.Context, b Binder, c *ast.Call) (groupField, error) {
	a := aggregate{resultSpec: resultSpec{reducer: reducers.Lookup(c.Name.Name), kind: kindInteger}, input: -1, key: -1, distinct: c.Distinct.IsValid()}
	order, err := a.bindCall(ctx, b, p, c)
	if err != nil {
		return groupField{}, err
	}
	if order != nil && len(order.OrderingTerms) > 0 {
		if a.reducer.input != concatInput && a.reducer.input != jsonInput {
			return groupField{}, fmt.Errorf("unsupported ordered aggregate %s", a.op)
		}
		var fields record.Order
		if _, err := fields.Bind(ctx, b, order, &record.Result{}, nil); err != nil {
			return groupField{}, err
		}
		p.orders = append(p.orders, orderedAggregate{slot: len(p.aggregates), keys: fields})
		a.order = len(p.orders)
	}
	if c.Filter != nil {
		a.filter, err = p.filter(ctx, b, c.Filter.X)
		if err != nil {
			return groupField{}, err
		}
	}
	i := p.accumulator(a)
	result := a.resultSpec
	return groupField{Kind: a.kind, Read: func() any {
		if p.counts != nil {
			return p.counts[p.current]
		}
		return p.states[p.current*len(p.aggregates)+i].result(result)
	}}, nil
}

// Each positional placeholder has its own argument, even if the printed
// predicates look identical. The first reducer evaluates the shared test.
func (p *Plan) filter(ctx context.Context, b Binder, x ast.Expr) (*inputFilter, error) {
	name := x.String()
	for i := range p.aggregates {
		if f := p.aggregates[i].filter; f != nil && f.name == name && record.Reusable(name) {
			return f, nil
		}
	}
	match, err := b.Where(ctx, x)
	p.filtered = true
	return &inputFilter{x: x, name: name, match: match, first: len(p.aggregates)}, err
}

func (f *inputFilter) accepts(p *Plan, row *table.RowReader, i int) bool {
	if i != f.first {
		return f.keep
	}
	if f.op == 0 {
		f.keep = f.match(row)
	} else {
		v := p.value(row, f.slot)
		f.keep = v.Valid && expr.Compare(f.op, v.Int, f.target)
	}
	return f.keep
}

// Bind after all aggregate inputs are known. Even COUNT(*) can reuse
// a column decoded for a later SUM or AVG. Only convert the literal if the
// input type can represent it exactly. Otherwise keep the SQL comparator.
type inputFilter struct {
	op     ast.Token
	slot   int
	target int64
	x      ast.Expr
	name   string
	match  record.Predicate
	first  int
	keep   bool
}

func (f *inputFilter) bind(p *Plan) {
	test, ok := f.x.(*ast.BinaryExpr)
	if !ok || !slices.Contains([]ast.Token{ast.EQ, ast.NE, ast.GT, ast.GE, ast.LT, ast.LE}, test.Op) {
		return
	}
	field, ok := test.X.(*ast.Ident)
	if !ok {
		return
	}
	slot := slices.IndexFunc(p.inputs, func(in inputSlot) bool { return in.Name == field.Name })
	if slot < 0 {
		return
	}
	value, err := expr.Literal(test.Y)
	if err != nil {
		return
	}
	i, threshold, exact := p.inputs[slot].NumericTarget(value)
	switch {
	case p.inputs[slot].Integer != nil && exact:
		f.op, f.slot, f.target = test.Op, slot, i
	case p.inputs[slot].Number != nil && exact:
		f.match = func(row *table.RowReader) bool {
			v := p.value(row, slot)
			return v.Valid && expr.Compare(test.Op, v.Real, threshold)
		}
	}
}

// Share the running state, but keep each output's finalizer. The result kind
// keeps integer SUM (with overflow checks) separate from AVG and TOTAL.
func (p *Plan) accumulator(slot aggregate) int {
	for i, prev := range p.aggregates {
		if prev.family == slot.family {
			prev.reducer, prev.quantile = slot.reducer, slot.quantile
			if prev == slot {
				return i
			}
		}
	}
	p.aggregates = append(p.aggregates, slot)
	return len(p.aggregates) - 1
}

// Bind placeholders in SQL argument order, even for identical expressions.
func (p *Plan) slot(ctx context.Context, b Binder, x ast.Expr, name string) (int, error) {
	i := slices.IndexFunc(p.inputs, func(f inputSlot) bool { return f.sql == name })
	if i >= 0 && name != "" && record.Reusable(name) {
		return i, nil
	}
	f, err := b.Expr(ctx, x)
	if err != nil {
		return -1, err
	}
	p.inputs = append(p.inputs, inputSlot{Expression: f, sql: name})
	return len(p.inputs) - 1, nil
}

// SUM(integer_column + constant) can share its input with other sums.
func (a *aggregate) sumColumn(ctx context.Context, b Binder, x ast.Expr) ast.Expr {
	n, ok := x.(*ast.BinaryExpr)
	if !ok || n.Op != ast.PLUS || a.op != "sum" || a.distinct {
		return x
	}
	id, ok := expr.Unparen(n.X).(*ast.Ident)
	if !ok {
		return x
	}
	v, err := expr.Literal(expr.Unparen(n.Y))
	d, ok := v.(int64)
	if err != nil || !ok {
		return x
	}
	f, err := b.Expr(ctx, id)
	if err != nil || f.Integer == nil || f.Name == "" {
		return x
	}
	a.shift = d
	return id
}

func (a *aggregate) bind(ctx context.Context, b Binder, p *Plan, args []ast.Expr) error {
	key, err := a.arguments(len(args))
	if err != nil {
		return err
	}
	// A separator or percentile is constant across all rows.
	var option ast.Expr
	if len(args) == 2 && key < 0 {
		args, option = args[:1], args[1]
	}
	var keyKind string
	for i, x := range args {
		arg, fold, err := record.SortExpr(x, b.Source())
		if err != nil {
			return err
		}
		arg = a.sumColumn(ctx, b, arg)
		var name string
		if _, column := arg.(*ast.Ident); column || i != key {
			name = arg.String()
		}
		slot, err := p.slot(ctx, b, arg, name)
		if err != nil {
			return err
		}
		// The comparison collation always comes from the last input.
		a.nocase = fold == expr.NoCase
		if i == key {
			a.key, keyKind = slot, p.inputs[slot].Kind
			if a.op == objectOp && keyKind != textKind {
				return fmt.Errorf("json_group_object expects text keys")
			}
		} else {
			a.input, a.source = slot, p.inputs[slot].Kind
		}
	}
	a.kind, err = a.resultKind(a.source, keyKind)
	if a.op == "median" {
		a.quantile = 0.5
	} else if err == nil && option != nil {
		err = a.option(b, option)
	}
	return err
}

func (a *aggregate) option(b Binder, x ast.Expr) error {
	v, err := b.Value(x)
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

// A filtered input must stay lazy unless another reducer always uses it.
func (p *Plan) integerColumns() []string {
	if len(p.keys) == 0 || len(p.keys) > 2 || len(p.inputs) != 1 || !slices.ContainsFunc(p.aggregates, func(a aggregate) bool {
		return a.input == 0 && a.filter == nil
	}) {
		return nil
	}
	fields := make([]string, len(p.keys)+1)
	for i := range fields {
		f := p.integerField(i)
		if f.Integer == nil || f.Name == "" || strings.ContainsAny(f.Name, `"\`) {
			return nil
		}
		fields[i] = `"` + f.Name + `":`
	}
	return fields
}

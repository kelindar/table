package aggregate

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// A plan belongs to one execution. Reads in the result expressions refer
// to the current group, never to an arbitrary input row.
type Plan struct {
	numeric        bool
	block          *extremaBlock
	Columns, Kinds []string
	Collations     record.Collations
	meter          *limit.Meter
	keys, inputs   []record.Expression
	keyRefs        []groupRef
	inputNames     []string
	aggregates     []aggregate
	orders         []orderedAggregate
	filters        []inputFilter
	loaded         []bool
	fields         []groupField
	having         groupField
	order          []groupOrder
	sortReads      []func() any
	ranks          record.Top[groupRank]
	sortKeys       []record.Value
	distinct       bool

	fold    record.Collations
	index   groupIndex
	scratch []record.Value
	// Store keys and accumulators in flat slices indexed by group number.
	Rows    int
	keyData []record.Value
	states  []accumulator
	current int
	err     error
}

// A grouped output either reads a key directly or computes a result.
type groupField struct {
	Kind string
	Read func() any
	slot int // one-based key position, zero for a computed result
}

func (p *Plan) key(i int) groupField {
	return groupField{slot: i + 1, Kind: p.keys[i].Kind, Read: func() any { return p.keyData[p.current*len(p.keys)+i].Result(p.keys[i].Kind) }}
}

func New(ctx context.Context, b Binder, n *ast.SelectStatement, grouped bool) (*Plan, error) {
	p := &Plan{}
	if !grouped { // SELECT DISTINCT uses the projected tuple as its group key.
		var out record.Result
		fields, err := b.Project(ctx, n.Columns, &out)
		if err != nil {
			return nil, err
		}
		p.keys = fields
		p.fold, p.Collations = out.Collations, out.Collations
		p.Columns, p.Kinds = out.Columns, out.Kinds
		p.fields = make([]groupField, len(fields))
		for i := range fields {
			p.fields[i] = p.key(i)
		}
		return p, nil
	}
	p.Columns, p.Kinds = record.Columns(len(n.Columns))
	p.fields = make([]groupField, 0, len(n.Columns))
	p.distinct = n.Distinct.IsValid() && len(n.GroupByExprs) > 0
	p.keys = make([]record.Expression, len(n.GroupByExprs))
	p.keyRefs = make([]groupRef, 0, len(n.GroupByExprs))
	for _, x := range n.GroupByExprs {
		pos, err := record.Position(x, len(n.Columns))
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
		if id, ok := x.(*ast.Ident); ok && !b.Has(id.Name) {
			for _, col := range n.Columns {
				if col.Alias != nil && col.Alias.Name == id.Name {
					x = col.Expr
					break
				}
			}
		}
		inner, c, err := record.SortExpr(x, b.Source())
		if err != nil {
			return nil, err
		}
		ref := groupRef{inner, inner.String()}
		if strings.Contains(ref.name, "?") && slices.Contains(p.keyRefs, ref) {
			continue // The same projected parameter was referenced twice.
		}
		p.fold.Set(len(p.keyRefs), len(p.keys), c)
		p.keyRefs = append(p.keyRefs, ref)
	}
	p.keys = p.keys[:len(p.keyRefs)]
	for i, col := range n.Columns {
		if col.Star.IsValid() {
			return nil, fmt.Errorf("expected a group key or aggregate")
		}
		x, c, err := record.SortExpr(col.Expr, b.Source())
		if err != nil {
			return nil, err
		}
		p.Collations.Set(i, len(n.Columns), c)
		f, err := p.output(ctx, b, x, false)
		if err != nil {
			return nil, err
		}
		name := record.ColumnName(col, "")
		p.Columns = append(p.Columns, name)
		p.Kinds = append(p.Kinds, f.Kind)
		p.fields = append(p.fields, f)
	}
	return p, nil
}

// GROUP BY positions and aliases refer to the projected node itself.
// Separate occurrences of a positional parameter never share a key.
type groupRef struct {
	node ast.Expr
	name string
}

// Match a position or alias by identity before formatting SQL. Scan only
// when two different nodes have identical text containing a question mark.
func (p *Plan) keyIndex(x ast.Expr) int {
	if len(p.keyRefs) == 0 {
		return -1
	}
	if i := slices.IndexFunc(p.keyRefs, func(ref groupRef) bool { return ref.node == x }); i >= 0 {
		return i
	}
	name := x.String()
	i := slices.IndexFunc(p.keyRefs, func(ref groupRef) bool { return ref.name == name })
	if i < 0 {
		return -1
	}
	if strings.Contains(name, "?") {
		scanner := ast.NewScanner(strings.NewReader(name))
		for _, tok, _ := scanner.Scan(); tok != ast.EOF && tok != ast.ILLEGAL; _, tok, _ = scanner.Scan() {
			if tok == ast.BIND {
				return -1
			}
		}
	}
	return i
}

type groupOrder struct {
	computed bool
	key      int
	record.Direction
}

// Ordered groups retain their text inputs until sorting. Pack the strings
// into growing blocks instead of allocating a copy for every row.
func (p *Plan) input(f record.Expression, row *table.RowReader) record.Value {
	if len(p.orders) == 0 || !f.DirectText() {
		return record.ReadValue(f, row)
	}
	s, ok := row.BorrowText(f.Name)
	return record.Value{Valid: ok, Text: p.index.save([]byte(s))}
}

func (p *Plan) lookup(row *table.RowReader, key []record.Value) (int, bool) {
	if len(key) == 1 {
		f := &p.keys[0]
		switch {
		case f.Integer != nil:
			key[0].Int, key[0].Valid = f.Integer(row)
			return p.index.number(key[0])
		case f.Number != nil:
			key[0].Real, key[0].Valid = f.Number(row)
			return p.index.number(key[0])
		case f.Kind == textKind:
			return p.index.text(row, *f, &key[0], p.fold.At(0) == expr.NoCase)
		case f.Kind == kindInteger, f.Kind == kindNumber, f.Kind == kindNull, f.Kind == kindBoolean:
			key[0] = record.ReadValue(*f, row)
			return p.index.number(key[0])
		}
	}
	if len(key) == 2 && p.keys[0].Integer != nil && p.keys[1].Integer != nil {
		var k integerPair
		k.left, k.hasLeft = p.keys[0].Integer(row)
		k.right, k.hasRight = p.keys[1].Integer(row)
		if i, ok := p.index.pairs[k]; ok {
			return i, false
		}
		key[0] = record.Value{Int: k.left, Valid: k.hasLeft}
		key[1] = record.Value{Int: k.right, Valid: k.hasRight}
		return p.index.add(&p.index.pairs, k)
	}
	for i := range p.keys {
		key[i] = p.keys[i].Borrow(row)
	}
	index, fresh := p.index.find(key, p.fold)
	if fresh {
		for i, f := range p.keys {
			if f.BorrowedKey() {
				key[i].Text = p.index.save([]byte(key[i].Text))
			}
		}
	}
	return index, fresh
}

func (p *Plan) Add(row *table.RowReader) error {
	if p.block != nil {
		p.addReal(row)
		return nil
	}
	key, args := p.scratch[:len(p.keys)], p.scratch[len(p.keys):]
	index := 0
	if len(key) > 0 {
		var fresh bool
		index, fresh = p.lookup(row, key)
		if fresh {
			p.Rows++
			if p.meter != nil {
				size := int64(96*len(p.aggregates)) + record.KeyBytes(key)
				if err := p.meter.Group(p.Rows, size); err != nil {
					return err
				}
			}
			p.keyData = append(p.keyData, key...)
			p.states = slices.Grow(p.states, len(p.aggregates))[:len(p.states)+len(p.aggregates)]
		}
	}
	if p.numeric {
		p.prepareNumbers(row, args)
		return p.addNumeric(row, args, index*len(p.aggregates))
	}
	if len(p.aggregates) == 0 {
		return nil
	} // DISTINCT needs only the key.
	if p.loaded == nil {
		for i, f := range p.inputs {
			args[i] = p.input(f, row)
		}
	} else {
		clear(p.loaded)
	}
	for i := range p.aggregates {
		a := &p.aggregates[i]
		if a.filter > 0 && !p.filters[a.filter-1].accepts(row, i) {
			continue
		}

		// Filtered aggregates share inputs, but only read them after a match.
		if p.loaded != nil {
			for _, slot := range [...]int{a.input, a.key} {
				if slot >= 0 && !p.loaded[slot] {
					args[slot] = p.input(p.inputs[slot], row)
					p.loaded[slot] = true
				}
			}
		}
		v := input{Value: record.Value{Valid: true}, key: a.separator}
		if a.input >= 0 {
			v.Value = args[a.input]
		}
		state := &p.states[index*len(p.aggregates)+i]
		if a.op == objectOp {
			key := args[a.key]
			if !key.Valid {
				continue
			}
			v.key = key.Text
		}
		var err error
		switch {
		case a.reducer.input == pairInput:
			err = state.pair(a, v.Value, args[a.key])
		case a.order > 0:
			err = state.enqueue(row, p.orders[a.order-1].keys, v, p.meter)
		default:
			err = state.add(a, v, p.meter)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// Release row references on every exit, including cancellation. Retain
// bounded scratch for a subsequent execution of this prepared statement.
func (p *Plan) Reset() {
	if p.block != nil {
		p.block.n = 0
	}
	p.err = nil
	p.meter = nil
	p.current = 0
	p.index.stored.Reset()
	clear(p.sortKeys)
	clear(p.scratch)
	if len(p.keys) == 0 {
		for i := range p.states {
			s := &p.states[i]
			b := s.buffer
			data := s.data
			*s = accumulator{}
			if cap(data) <= 65536 {
				s.data = data[:0]
			}
			if b != nil && b.frequencies == nil && cap(b.samples) <= 8192 && cap(b.rows) <= 2048 && cap(b.keys) <= 4096 {
				clear(b.rows)
				clear(b.keys)
				*b = aggregateBuffer{samples: b.samples[:0], rows: b.rows[:0], keys: b.keys[:0]}
				s.buffer = b
			}
		}
		return
	}
	if p.Rows > 4096 || cap(p.states) > 8192 || cap(p.keyData) > 8192 || cap(p.index.buf) > 65536 || cap(p.sortKeys) > 4096 {
		p.ranks = record.Top[groupRank]{}
		p.sortKeys = nil
		p.index = groupIndex{}
		p.states = nil
		p.keyData = nil
	} else {
		clear(p.index.pairs)
		clear(p.index.numeric)
		clear(p.index.multi)
		p.index.missing = 0
		clear(p.keyData)
		clear(p.states)
		p.keyData = p.keyData[:0]
		p.states = p.states[:0]
	}
	p.Rows = 0
}

// Binder resolves row expressions in SQL argument order. Plans own the
// resulting readers, never the binder or the caller's context.
type Binder interface {
	record.Binder
	Has(string) bool
	Project(context.Context, []*ast.ResultColumn, *record.Result) ([]record.Expression, error)
	Value(ast.Expr) (any, error)
	Where(context.Context, ast.Expr) (record.Predicate, error)
	Timestamp(*ast.TimestampLit) (expr.Input, error)
}

func (p *Plan) Init(m *limit.Meter) error {
	p.meter = m
	if p.block == nil && p.canBatch() {
		p.block = new(extremaBlock)
	}
	p.numeric = p.block == nil && p.canReduceNumeric()
	if p.Rows > 0 {
		return m.Group(p.Rows, int64(96*len(p.aggregates)))
	}
	return nil
}

// FrameValue reads a single ungrouped reducer without materializing a result row.
func (p *Plan) FrameValue() any { return p.fields[0].Read() }

// Decode each referenced numeric column once per row, even when
// several aggregates share it. Keep the existing reducers for overflow and rounding semantics.
func (p *Plan) canReduceNumeric() bool {
	if len(p.aggregates) == 0 {
		return false
	}
	for i := range p.inputs {
		f := &p.inputs[i]
		if f.Name == "" || f.Integer == nil && f.Number == nil {
			return false
		}
	}
	for _, a := range p.aggregates {
		if a.distinct || a.order != 0 {
			return false
		}
		switch a.op {
		case "sum", "avg", "total", "count", "min", "max":
		default:
			return false
		}
	}
	return true
}

func (p *Plan) prepareNumbers(row *table.RowReader, args []record.Value) {
	if p.loaded != nil {
		clear(p.loaded)
		return
	}
	for i := range p.inputs {
		f, v := &p.inputs[i], &args[i]
		if f.Integer != nil {
			v.Int, v.Valid = f.Integer(row)
		} else {
			v.Real, v.Valid = f.Number(row)
		}
	}
}

// Only filtered plans with conditional inputs need a per-row cache.
func (p *Plan) loadNumber(row *table.RowReader, slot int) {
	if !p.loaded[slot] {
		p.scratch[len(p.keys)+slot] = p.inputs[slot].Borrow(row)
		p.loaded[slot] = true
	}
}

func (p *Plan) addNumeric(row *table.RowReader, args []record.Value, base int) error {
	for i := range p.aggregates {
		s, a := &p.states[base+i], &p.aggregates[i]
		switch {
		case a.filter > 0 && !p.filters[a.filter-1].accepts(row, i):
			continue
		case a.input < 0: // COUNT(*)
			s.count++
			continue
		case p.loaded != nil:
			p.loadNumber(row, a.input)
		}
		v := &args[a.input]
		if !v.Valid {
			continue
		}
		s.count++
		switch {
		case a.step == nil: // COUNT(column)
			continue
		case a.reducer.input == numericInput: // SUM, TOTAL and AVG
			if err := s.sum(a, v); err != nil {
				return err
			}
		default: // MIN and MAX
			if err := addExtremum(s, a, input{Value: *v}); err != nil {
				return err
			}
		}
	}
	return nil
}

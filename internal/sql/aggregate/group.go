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
	block                *extremaBlock
	Columns, Kinds       []string
	meter                *limit.Meter
	keys, inputs         []record.Expression
	keyNames, inputNames []string
	aggregates           []aggregate
	orders               [][]record.SortField
	text                 strings.Builder
	filters              []record.Predicate
	loaded               []bool
	fields               []expr.Input
	aliases              map[string]expr.Input
	having               expr.Input
	order                []groupOrder
	distinct             bool

	fold    []bool
	folded  []record.Value
	index   groupIndex
	scratch []record.Value
	// Store keys and accumulators in flat slices indexed by group number.
	Rows    int
	keyData []record.Value
	states  []accumulator
	current int
	err     error
}

func (p *Plan) key(i int) expr.Input {
	return expr.Input{Kind: p.keys[i].Kind, Read: func() any { return p.keyData[p.current*len(p.keys)+i].Result(p.keys[i].Kind) }}
}

func New(ctx context.Context, b Binder, n *ast.SelectStatement, grouped bool) (*Plan, error) {
	p := &Plan{aliases: make(map[string]expr.Input)}
	if !grouped { // SELECT DISTINCT uses the projected tuple as its group key.
		var out record.Result
		fields, err := b.Project(ctx, n.Columns, &out)
		if err != nil {
			return nil, err
		}
		p.keys = fields
		index := 0
		for _, col := range n.Columns {
			if col.Star.IsValid() {
				index += b.Width()
				continue
			}
			if _, nocase, err := record.SortExpr(col.Expr); err != nil {
				return nil, err
			} else if nocase {
				p.foldKey(index)
			}
			index++
		}
		p.Columns, p.Kinds = out.Columns, out.Kinds
		for i, name := range p.Columns {
			f := p.key(i)
			p.fields = append(p.fields, f)
			p.aliases[name] = f
			if fields[i].Name != "" {
				p.aliases[fields[i].Name] = f
			}
		}
		return p, nil
	}
	p.distinct = n.Distinct.IsValid()
	p.keys = make([]record.Expression, len(n.GroupByExprs))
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
		inner, nocase, err := record.SortExpr(x)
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
		p.Columns = append(p.Columns, name)
		p.Kinds = append(p.Kinds, f.Kind)
		p.fields = append(p.fields, f)
		p.aliases[name] = f
	}
	return p, nil
}

type groupOrder struct {
	read func() any
	key  int
	record.Direction
}

func (p *Plan) foldKey(index int) {
	if p.fold == nil {
		p.fold = make([]bool, len(p.keys))
		p.folded = make([]record.Value, len(p.keys))
	}
	p.fold[index] = true
}

// Ordered groups retain their text inputs until sorting. Pack the strings
// into growing blocks instead of allocating a copy for every row.
func (p *Plan) input(f record.Expression, row *table.RowReader) record.Value {
	if len(p.orders) == 0 || f.Kind != "text" || f.Name == "" || f.Name == "_id" {
		return record.ReadValue(f, row)
	}
	s, ok := row.BorrowText(f.Name)
	start := p.text.Len()
	p.text.WriteString(s)
	return record.Value{Valid: ok, Text: p.text.String()[start:]}
}

func (p *Plan) Add(row *table.RowReader) error {
	if p.block != nil {
		p.addReal(row)
		return nil
	}
	key, args := p.scratch[:len(p.keys)], p.scratch[len(p.keys):]
	index := 0
	if len(key) > 0 {
		for i, f := range p.keys {
			if len(key) == 1 && f.Kind == "text" && f.Name != "" && f.Name != "_id" {
				key[i].Text, key[i].Int, key[i].Valid = row.BorrowTextKey(f.Name)
			} else {
				key[i] = record.ReadValue(f, row)
			}
		}
		var fresh bool
		lookup := key
		if p.fold != nil {
			copy(p.folded, key)
			for i, fold := range p.fold {
				if fold {
					p.folded[i].Text = strings.ToLower(key[i].Text)
				}
			}
			lookup = p.folded
		}
		if len(key) == 1 && p.keys[0].Kind == "text" {
			if p.fold == nil && key[0].Int > 0 {
				index, fresh = p.index.number(key[0])
				key[0].Int = 0
			} else {
				index, fresh = p.index.text(lookup[0], &key[0])
			}
		} else if len(key) == 1 && (numberKind(p.keys[0].Kind) || p.keys[0].Kind == "boolean" || p.keys[0].Kind == "date") {
			index, fresh = p.index.number(lookup[0])
		} else {
			index, fresh = p.index.find(lookup)
		}
		if fresh {
			p.Rows++
			if p.meter != nil {
				size := int64(96*len(p.aggregates) + 40*len(key))
				for _, v := range key {
					size += int64(len(v.Text))
				}
				if err := p.meter.Group(p.Rows, size); err != nil {
					return err
				}
			}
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
		v := record.Value{Valid: true}
		if a.input >= 0 {
			if p.loaded != nil && !p.loaded[a.input] {
				args[a.input] = p.input(p.inputs[a.input], row)
				p.loaded[a.input] = true
			}
			v = args[a.input]
		}
		state := &p.states[index*len(p.aggregates)+i]
		if a.reducer.input == pairInput {
			if p.loaded != nil && !p.loaded[a.key] {
				args[a.key] = p.input(p.inputs[a.key], row)
				p.loaded[a.key] = true
			}
			if err := state.pair(a, v, args[a.key]); err != nil {
				return err
			}
			continue
		}
		if a.op == "json_group_object" {
			if p.loaded != nil {
				args[a.key] = p.input(p.inputs[a.key], row)
			}
			key := args[a.key]
			if !key.Valid {
				continue
			}
			a.separator = key.Text
		}
		if a.order > 0 {
			order := p.orders[a.order-1]
			state.enqueue(row, order, v, a.separator)
			if p.meter != nil {
				size := int64(64 + len(v.Text) + len(a.separator) + len(order)*40)
				keys := state.buffer.keys
				for _, k := range keys[len(keys)-len(order):] {
					size += int64(len(k.Text))
				}
				if err := p.meter.Reserve(size); err != nil {
					return err
				}
			}
			continue
		}
		before := len(state.data)
		old := state.count
		if err := state.add(a, v); err != nil {
			return err
		}
		if p.meter != nil && old != state.count {
			size := len(state.data) - before
			if a.reducer.input == quantileInput {
				size += 8
			}
			if a.distinct || a.op == "mode" {
				size += 48 + len(v.Text)
			}
			if size > 0 {
				if err := p.meter.Reserve(int64(size)); err != nil {
					return err
				}
			}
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
	p.text.Reset()
	clear(p.scratch)
	clear(p.folded)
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
	if p.Rows > 4096 || cap(p.states) > 8192 || cap(p.keyData) > 8192 {
		p.index = groupIndex{}
		p.states = nil
		p.keyData = nil
	} else {
		clear(p.index.single)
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
	Width() int
	Has(string) bool
	Expr(context.Context, ast.Expr) (record.Expression, error)
	Project(context.Context, []*ast.ResultColumn, *record.Result) ([]record.Expression, error)
	Value(ast.Expr) (any, error)
	Where(context.Context, ast.Expr) (record.Predicate, error)
	Timestamp(*ast.TimestampLit) (expr.Input, error)
}

func (p *Plan) Ordered() bool { return len(p.order) > 0 }
func (p *Plan) Init(m *limit.Meter) error {
	p.meter = m
	if p.block == nil && p.canBatch() {
		p.block = new(extremaBlock)
	}
	if m != nil && p.Rows > 0 {
		return m.Group(p.Rows, int64(96*len(p.aggregates)))
	}
	return nil
}

// FrameValue reads a single ungrouped reducer without materializing a result row.
func (p *Plan) FrameValue() any { return p.fields[0].Read() }

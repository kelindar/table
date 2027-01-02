package aggregate

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/expr"
	"github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

// A plan belongs to one execution. Reads in the result expressions refer
// to the current group, never to an arbitrary input row.
type Plan struct {
	Shared         *record.ScanKey // Plain text already read by WHERE on this row.
	integerFields  []string
	block          *extremaBlock
	Columns, Kinds []string
	Collations     record.Collations
	meter          *limit.Meter
	keys           []record.Expression
	inputs         []inputSlot
	keyRefs        []groupRef
	aggregates     []aggregate
	orders         []orderedAggregate
	filtered       bool
	rowNumber      uint64
	fields         []groupField
	having         groupField
	order          []groupOrder
	sortReads      []func() any
	ranks          record.Top[groupRank]
	sortKeys       []record.Value
	distinct       bool

	fold    record.Collations
	index   groupIndex
	scratch []record.Value // Current group key.
	// Store keys and accumulators in flat slices indexed by group number.
	Rows         int
	keyData      []record.Value
	states       []accumulator
	counts       []int64 // One grouped count needs no full accumulator per key.
	distinctInts distinctSet[int64]
	distinctText distinctSet[string]
	current      int
	err          error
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
	i := slices.IndexFunc(p.keyRefs, func(ref groupRef) bool { return ref.node == x })
	if i >= 0 || len(p.keyRefs) == 0 {
		return i
	}
	name := x.String()
	return slices.IndexFunc(p.keyRefs, func(ref groupRef) bool {
		return ref.name == name && record.Reusable(name)
	})
}

type groupOrder struct {
	computed bool
	key      int
	record.Direction
}

func (p *Plan) lookup(row *table.RowReader, key []record.Value) (int, bool) {
	if p.integerFields != nil && row != nil {
		var nums [3]int64
		if raw, ok := row.Get[codec.IntegerRow](""); ok && raw.Decode(p.integerFields, &nums) {
			// Decode keys first, then the single shared input.
			in := &p.inputs[0]
			in.cached.Int, in.cached.Valid, in.rowNumber = nums[len(key)], true, p.rowNumber
			if len(key) == 2 {
				return p.pair(key, integerPair{nums[0], nums[1], true, true})
			}
			key[0].Int, key[0].Valid = nums[0], true
			return p.index.number(key[0])
		}
	}
	return p.lookupFields(row, key)
}

func (p *Plan) lookupFields(row *table.RowReader, key []record.Value) (int, bool) {
	switch {
	case len(key) == 1:
		f := &p.keys[0]
		switch f.Kind {
		case textKind:
			return p.index.text(row, p.Shared, *f, &key[0], p.fold.At(0) == expr.NoCase)
		case kindInteger, kindNumber, kindNull, kindBoolean:
			key[0] = f.Borrow(row)
			return p.index.number(key[0])
		}
	case len(key) == 2 && p.keys[0].Integer != nil && p.keys[1].Integer != nil:
		var k integerPair
		k.left, k.hasLeft = p.keys[0].Integer(row)
		k.right, k.hasRight = p.keys[1].Integer(row)
		return p.pair(key, k)
	}
	buf := p.index.buf[:0]
	for i := range p.keys {
		key[i] = p.Shared.Borrow(&p.keys[i], row)
		buf = key[i].AppendKey(buf, p.fold.At(i) == expr.NoCase)
	}
	return p.insert(buf, key)
}

func (p *Plan) newGroup(key []record.Value) error {
	p.Rows++
	if p.meter != nil {
		size := int64(96*len(p.aggregates)) + record.KeyBytes(key)
		if err := p.meter.Group(p.Rows, size); err != nil {
			return err
		}
	}
	// Double large key buffers to avoid repeatedly copying wide groups.
	if n := len(p.keyData); n >= 1024 && n+len(key) > cap(p.keyData) {
		p.keyData = slices.Grow(p.keyData, n+len(key))
	}
	p.keyData = append(p.keyData, key...)
	if p.counts != nil {
		p.counts = append(p.counts, 0)
	} else {
		p.states = slices.Grow(p.states, len(p.aggregates))[:len(p.states)+len(p.aggregates)]
	}
	return nil
}

// Share one set across groups. The accumulator slot separates both
// groups and DISTINCT expressions, including differently filtered counts.
type distinctKey[T comparable] struct {
	slot  int
	value T
}

// Limit initial capacity estimates, never the number of groups.
const maxHint = 1 << 17
const maxStates = 8192

type distinctSet[T comparable] struct {
	shared bool
	first  map[T]int
	plain  map[T]struct{}
	keys   map[distinctKey[T]]struct{}
	hint   int
}

// Retain only a bounded size estimate for large sets. Clear small maps
// before reuse so no text or counts survive a change of arguments.
func (s *distinctSet[T]) reset() {
	if n := len(s.first) + len(s.plain) + len(s.keys); n > 4096 || s.hint > 4096 {
		*s = distinctSet[T]{hint: min(n, maxHint), shared: s.shared}
		return
	}
	clear(s.first)
	clear(s.plain)
	clear(s.keys)
}

func mark[K comparable](set *map[K]struct{}, hint int, key K) bool {
	if *set == nil {
		*set = make(map[K]struct{}, hint)
	}
	n := len(*set)
	(*set)[key] = struct{}{}
	return len(*set) != n
}

// Associate each value with its first group. Switch to a single pair
// set if the exception set reaches an eighth of the primary index.
func (s *distinctSet[T]) grouped(slot int, value T) bool {
	if s.shared {
		return mark(&s.keys, s.hint, distinctKey[T]{slot, value})
	}
	owner, ok := s.first[value]
	switch {
	case !ok:
		if s.first == nil {
			s.first = make(map[T]int, s.hint)
		}
		s.first[value] = slot
		return true
	case owner == slot:
		return false
	}
	fresh := mark(&s.keys, 0, distinctKey[T]{slot, value})
	if len(s.keys)*8 >= len(s.first) {
		for v, i := range s.first {
			s.keys[distinctKey[T]{i, v}] = struct{}{}
		}
		s.first = nil
		s.shared = true
	}
	return fresh
}

func (p *Plan) countDistinct[T comparable](set *distinctSet[T], slot int, value T, size int) error {
	var fresh bool
	if len(p.keys) == 0 && len(p.aggregates) == 1 {
		fresh = mark(&set.plain, set.hint, value)
	} else {
		fresh = set.grouped(slot, value)
	}
	if !fresh {
		return nil
	}
	p.states[slot].count++
	return p.meter.Key(int(p.states[slot].count), int64(48+size))
}

func (p *Plan) countAll() bool { return p.counts != nil && len(p.inputs) == 0 }

// TextInput identifies an unfiltered scan of one stored text input.
func (p *Plan) TextInput() string {
	if n := len(p.keys); p.countAll() && (n == 1 || n == 2 && p.keys[0].Integer != nil && p.keys[0].Name != "") && p.keys[n-1].DirectText() {
		return p.keys[n-1].Name
	}
	if len(p.inputs) == 1 && len(p.keys) == 0 && !p.filtered && p.inputs[0].DirectText() {
		return p.inputs[0].Name
	}
	return ""
}

func (p *Plan) Add(row *table.RowReader) error {
	if p.block != nil {
		p.addExtrema(row)
		return nil
	}
	p.rowNumber++
	if len(p.scratch) == 0 {
		return p.reduce(row, 0)
	}
	index, fresh := p.lookup(row, p.scratch)
	return p.addGroup(row, index, fresh)
}

func (p *Plan) addGroup(row *table.RowReader, index int, fresh bool) error {
	if fresh {
		if err := p.newGroup(p.scratch); err != nil {
			return err
		}
	}
	if p.counts == nil {
		return p.reduce(row, index*len(p.aggregates))
	}
	if len(p.inputs) == 0 {
		p.counts[index]++
		return nil
	}
	v := p.value(row, 0)
	if !v.Valid || !p.inputs[0].unique && !p.distinctInts.grouped(index, v.Int) {
		return nil
	}
	p.counts[index]++
	return p.meter.Key(int(p.counts[index]), 48)
}

func (p *Plan) reduce(row *table.RowReader, base int) error {
	for i := range p.aggregates {
		a := &p.aggregates[i]
		if a.filter != nil && !a.filter.accepts(p, row, i) {
			continue
		}
		state := &p.states[base+i]
		if a.input < 0 { // COUNT(*)
			state.count++
			continue
		}
		v := p.value(row, a.input)
		switch {
		case a.direct == anyInput:
			if err := p.addValue(row, base+i, a, v); err != nil {
				return err
			}
			continue
		case !v.Valid:
			continue
		case a.direct == distinctInput && !p.inputs[a.input].unique:
			if err := p.countDistinct(&p.distinctInts, base+i, v.Int, 0); err != nil {
				return err
			}
			continue
		case a.direct == sumInput:
			if err := state.sum(a, v.Int, v.Real); err != nil {
				return err
			}
		case a.direct == orderedInput:
			state.extremum(a, *v)
		case a.direct == countIfInput:
			state.count += v.Int
			continue
		}
		state.count++
	}
	return nil
}

// Release row references on every exit, including cancellation. Retain
// bounded scratch for a subsequent execution of this prepared statement.
func (p *Plan) Reset() {
	if p.block != nil {
		p.block.n, p.block.rows = 0, 0
		p.block.low, p.block.high, p.block.bounds = nil, nil, nil
	}
	p.err = nil
	p.distinctInts.reset()
	p.distinctText.reset()
	p.meter = nil
	p.current = 0
	p.index.stored.Reset()
	clear(p.sortKeys)
	clear(p.scratch)
	for i := range p.inputs {
		p.inputs[i].cached = record.Value{}
		p.inputs[i].unique = false
	}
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
	p.index.fullPairs = len(p.index.mixed) > len(p.index.numeric)
	if p.Rows > 4096 || cap(p.states) > maxStates || cap(p.keyData) > 8192 || cap(p.index.buf) > 65536 || cap(p.sortKeys) > 4096 {
		p.ranks = record.Top[groupRank]{}
		p.sortKeys = nil
		// Reserve at most maxHint groups and twice as many key values.
		hint := min(p.Rows, maxHint, 2*maxHint/len(p.keys))
		p.index = groupIndex{hint: hint, fullPairs: p.index.fullPairs}
		p.states = nil
		p.counts = nil
		p.keyData = nil
	} else {
		clear(p.index.mixed)
		clear(p.index.pairs)
		clear(p.index.numeric)
		clear(p.index.multi)
		p.index.missing, p.index.hint = 0, 0
		clear(p.keyData)
		clear(p.states)
		p.keyData = p.keyData[:0]
		p.states = p.states[:0]
		p.counts = p.counts[:0]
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
	// A limited execution must grow under the current budget.
	if m != nil {
		p.index.hint, p.distinctInts.hint, p.distinctText.hint = 0, 0, 0
	}
	if len(p.keys) > 0 && len(p.aggregates) == 1 && p.counts == nil {
		a := &p.aggregates[0]
		if a.filter == nil && (a.input < 0 || a.direct == distinctInput) {
			p.counts = make([]int64, 0, p.index.hint)
		}
	}
	if n := p.index.hint; n > 0 {
		p.keyData = make([]record.Value, 0, n*len(p.keys))
		if p.counts == nil {
			p.states = make([]accumulator, 0, min(n*len(p.aggregates), maxStates))
		}
	}
	if p.Rows > 0 {
		return m.Group(p.Rows, int64(96*len(p.aggregates)))
	}
	return nil
}

// FrameValue reads a single ungrouped reducer without materializing a result row.
func (p *Plan) FrameValue() any { return p.fields[0].Read() }

// A row number invalidates all cached inputs in one step, even for wide
// projections where most FILTER predicates reject the row.
type inputSlot struct {
	unique bool
	record.Expression
	sql       string
	rowNumber uint64
	cached    record.Value
}

func (p *Plan) value(row *table.RowReader, slot int) *record.Value {
	in := &p.inputs[slot]
	if in.rowNumber != p.rowNumber {
		p.load(row, in)
	}
	return &in.cached
}

func (p *Plan) load(row *table.RowReader, in *inputSlot) {
	in.rowNumber = p.rowNumber
	switch {
	case in.Number != nil:
		in.cached.Real, in.cached.Valid = in.Number(row)
	case in.Integer != nil:
		in.cached.Int, in.cached.Valid = in.Integer(row)
	case len(p.orders) > 0 && in.DirectText():
		// Ordered groups retain their text until sorting.
		s, ok := row.BorrowText(in.Name)
		in.cached = record.Value{Valid: ok, Text: p.index.save([]byte(s))}
	default:
		in.cached = record.ReadValue(in.Expression, row)
	}
}

func (p *Plan) addValue(row *table.RowReader, slot int, a *aggregate, value *record.Value) error {
	state := &p.states[slot]
	if a.distinct && a.op == countOp && value.Valid && a.source == textKind {
		text := value.Key(a.nocase).Text
		return p.countDistinct(&p.distinctText, slot, text, len(text))
	}
	v := input{Value: *value, key: a.separator}
	if a.op == objectOp {
		key := p.value(row, a.key)
		if !key.Valid {
			return nil
		}
		v.key = key.Text
	}

	switch {
	case a.reducer.input == pairInput:
		return state.pair(a, v.Value, *p.value(row, a.key))
	case a.order > 0:
		return state.enqueue(row, p.orders[a.order-1].keys, v, p.meter)
	default:
		return state.add(a, v, p.meter)
	}
}

func (p *Plan) pair(key []record.Value, k integerPair) (int, bool) {
	// Search small groups in place, then index the retained keys once
	// when a ninth distinct pair arrives.
	const small = 8
	if p.Rows <= small {
		for i := 0; i < len(p.keyData); i += 2 {
			x, y := &p.keyData[i], &p.keyData[i+1]
			if x.Int == k.left && y.Int == k.right && x.Valid == k.hasLeft && y.Valid == k.hasRight {
				return i / 2, false
			}
		}
	}
	if p.Rows == small {
		p.index.hint = max(small+1, p.index.hint)
		for i := range p.Rows {
			x, y := &p.keyData[2*i], &p.keyData[2*i+1]
			p.indexPair(integerPair{x.Int, y.Int, x.Valid, y.Valid})
		}
	}
	i, fresh := p.Rows, true
	if i >= small {
		i, fresh = p.indexPair(k)
	}
	if fresh {
		key[0] = record.Value{Int: k.left, Valid: k.hasLeft}
		key[1] = record.Value{Int: k.right, Valid: k.hasRight}
	}
	return i, fresh
}

// Use the first pair as origin so nearby timestamps also fit in 32 bits.
func (p *Plan) indexPair(k integerPair) (int, bool) {
	x, y := k.left-p.keyData[0].Int, k.right-p.keyData[1].Int
	if k.hasLeft && k.hasRight && int64(int32(x)) == x && int64(int32(y)) == y {
		return p.index.lookup(&p.index.numeric, uint64(x)<<32|uint64(uint32(y)))
	}
	return p.index.lookup(&p.index.pairs, k)
}

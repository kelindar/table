package sql

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/heap"
	"github.com/kelindar/table/internal/sql/aggregate"
	"github.com/kelindar/table/internal/sql/plan"
	"github.com/kelindar/table/internal/sql/record"
	ast "github.com/rqlite/sql"
)

func (b *binder) Project(ctx context.Context, cols []*ast.ResultColumn, out *Result) ([]record.Expression, error) {
	width := len(cols)
	for _, col := range cols {
		if col.Star.IsValid() {
			width += b.Width() - 1
		}
	}
	fields := make([]record.Expression, 0, width)
	out.Columns, out.Kinds = record.Columns(width)
	for _, col := range cols {
		switch {
		case col.Star.IsValid() && b.catalog != nil:
			// A derived result can contain duplicate names. Preserve every slot.
			d := b.catalog.data
			out.Columns = append(out.Columns, d.Columns...)
			out.Kinds = append(out.Kinds, d.Kinds...)
			for i := range d.Columns {
				out.Collations.Set(len(fields), width, d.Collations.At(i))
				fields = append(fields, b.catalog.column(i))
			}
			continue
		case col.Star.IsValid():
			for _, name := range append([]string{"_id"}, slices.Sorted(maps.Keys(b.schema))...) {
				f, err := b.field(name)
				if err != nil {
					return nil, err
				}
				fields = append(fields, f)
				out.Columns = append(out.Columns, name)
				out.Kinds = append(out.Kinds, f.Kind)
			}
			continue
		}
		x, c, err := record.SortExpr(col.Expr)
		if err != nil {
			return nil, err
		}
		if id, ok := x.(*ast.Ident); ok && b.catalog != nil && c == 0 {
			if i := slices.Index(b.catalog.data.Columns, id.Name); i >= 0 {
				c = b.catalog.data.Collations.At(i)
			}
		}
		out.Collations.Set(len(fields), width, c)
		f, err := b.Expr(ctx, x)
		if err != nil {
			return nil, err
		}
		out.Columns = append(out.Columns, record.ColumnName(col, f.Name))
		fields = append(fields, f)
		out.Kinds = append(out.Kinds, f.Kind)
	}
	return fields, nil
}

type hit struct {
	row        table.Row
	key        record.Value
	catalogRow int
	slot       int
}

// A single sort key stays inline. Multiple keys use one flat buffer
// indexed by slot so heap swaps never have to move tuples.
type ranking struct {
	hits        []hit
	first       record.SortField
	keep, index int
	borrow      bool
	multi       *tupleOrder
}

type tupleOrder struct {
	fields record.Order
	keys   []record.Value
}

func (r *ranking) order(a, b hit) int { return r.compare(&a, &b) }

func (r *ranking) compare(a, b *hit) int {
	return r.compareKey(&a.key, a.slot, a.row.ID(), b)
}

// A candidate only needs a key and a tie-breaker until it wins a slot.
func (r *ranking) compareKey(key *record.Value, slot int, id string, b *hit) int {
	if m := r.multi; m != nil {
		if c := m.fields.Compare(m.keys, slot, b.slot); c != 0 {
			return c
		}
	} else if c := r.first.Compare(key, &b.key); c != 0 {
		return c
	}
	return strings.Compare(id, b.row.ID())
}

// Keep one scratch tuple beyond the heap for incoming candidates.
func (m *tupleOrder) read(reader *table.RowReader) int {
	slot := len(m.keys)
	m.keys = m.fields.Append(m.keys, reader)
	return slot
}

// Reuse the evicted slot on replacement and release the scratch space.
func (m *tupleOrder) finish(candidate, root int, keep bool) {
	if m == nil {
		return
	}
	if keep {
		copy(m.keys[root:], m.keys[candidate:])
	}
	m.keys = m.keys[:candidate]
}

func (r *ranking) worse(i, j int) bool { return r.compare(&r.hits[i], &r.hits[j]) > 0 }

// One execution owns its output, counters and page bounds.
type selection struct {
	out                 Result
	fields              []record.Expression
	groups              *aggregate.Plan
	ranked              *ranking
	counting, distinct  bool
	count               int64
	limit, offset, keep int
}

func (b *binder) selectRows(ctx context.Context, t *table.Table, n *ast.SelectStatement, stmt *Statement) (Result, error) {
	b.shareDistance = b.mode == writeCandidates || n.WhereExpr != nil || len(n.Columns) > 1 || len(n.OrderingTerms) > 1
	var s selection
	ids, err := s.bind(ctx, b, n, stmt, new([1]string))
	if err != nil {
		return s.out, err
	}
	if err = s.page(b, n); err != nil || b.validate || s.limit == 0 {
		return s.out, err
	}
	if s.counting && t != nil && ids == nil && b.match == nil {
		total, err := t.Count(ctx)
		if s.offset == 0 {
			s.out.Values = []any{int64(total)}
		}
		return s.out, err
	}
	reader := b.execution.rowReader()
	if t != nil && ids == nil && s.fields != nil && s.ranked == nil && b.mode == directSelect {
		// The driver owns the bound readers until Close. Release the input
		// arguments and vector search cache once binding is complete.
		b.args, b.distance = nil, nil
		stream := rowStream{reader: reader, binder: b, fields: s.fields, limit: s.limit, offset: s.offset}
		return stream.open(ctx, t, s.out, stmt.projection, s.keep)
	}
	if s.ranked != nil {
		if err := s.ranked.init(ctx, b, t, ids != nil, s.keep); err != nil {
			return s.out, err
		}
	}
	start := b.meter.Start()
	err = s.scan(ctx, b, t, ids, reader)
	if !start.IsZero() {
		b.meter.ScanTime += time.Since(start)
	}
	if canceled := ctx.Err(); canceled != nil {
		return s.out, canceled
	}
	if failure := b.evalErr; failure != nil {
		return Result{}, failure
	}
	if err != nil {
		return Result{}, err
	}
	return s.finish(ctx, b, reader)
}

// Keep parameter binding in SQL order: projection, filter, grouping and order.
func (s *selection) bind(ctx context.Context, b *binder, n *ast.SelectStatement, stmt *Statement, scratch *[1]string) ([]string, error) {
	var cache *execution
	if stmt.CacheGroup && b.catalog == nil {
		cache = b.execution
	}
	if err := s.project(ctx, b, n, stmt, cache); err != nil {
		return nil, err
	}
	ids, err := b.bindAccess(ctx, stmt.Access, scratch)
	if err != nil {
		return nil, err
	}
	if s.groups == nil {
		if len(n.OrderingTerms) > 0 {
			s.ranked, err = b.bindOrder(ctx, n.OrderingTerms, s.fields, &s.out)
		}
		return ids, err
	}
	s.distinct = !stmt.Grouped && len(n.OrderingTerms) == 0
	s.out.Columns, s.out.Kinds, s.out.Collations = s.groups.Columns, s.groups.Kinds, s.groups.Collations
	if cache == nil || cache.group == nil {
		if err := s.groups.Bind(ctx, b, n); err != nil {
			return nil, err
		}
		if cache != nil {
			cache.group = s.groups
		}
	}
	return ids, s.groups.Init(b.meter)
}

func (s *selection) project(ctx context.Context, b *binder, n *ast.SelectStatement, stmt *Statement, cache *execution) error {
	var err error
	switch {
	case cache != nil && cache.group != nil:
		s.groups = cache.group
	case stmt.Grouped || n.Distinct.IsValid():
		s.groups, err = aggregate.New(ctx, b, n, stmt.Grouped)
	case plan.CountAll(n):
		s.counting = true
		// Set operators can widen the result type. Keep both slices local.
		meta := []string{"COUNT(*)", kindInteger}
		s.out.Columns, s.out.Kinds = meta[:1:1], meta[1:]
		if alias := n.Columns[0].Alias; alias != nil {
			s.out.Columns[0] = alias.Name
		}
	default:
		s.fields, err = stmt.projection.bind(ctx, b, n, &s.out)
	}
	return err
}

func (s *selection) page(b *binder, n *ast.SelectStatement) error {
	var err error
	s.limit, err = b.bound(n.LimitExpr, math.MaxInt)
	if err != nil {
		return err
	}
	s.offset, err = b.bound(n.OffsetExpr, 0)
	if err != nil {
		return err
	}
	if n.OffsetComma.IsValid() {
		s.limit, s.offset = s.offset, s.limit
	}
	s.keep = s.offset + min(s.limit, math.MaxInt-s.offset)
	if b.mode == directSelect {
		return b.done()
	}
	return nil
}

func (s *selection) scan(ctx context.Context, b *binder, t *table.Table, ids []string, reader *table.RowReader) error {
	for row, err := range rows(ctx, t, b.catalog, ids) {
		if err != nil {
			return err
		}
		reader.Reset(row)
		matched, err := b.accept(reader)
		if err != nil {
			return err
		}
		if !matched {
			continue
		}
		if err := s.add(b, &row, reader); err != nil {
			return err
		}
		// Unordered DISTINCT needs only enough groups to fill the page.
		if s.limit == 0 || b.evalErr != nil || s.distinct && s.groups.Rows >= s.keep {
			break
		}
	}
	return nil
}

func (s *selection) add(b *binder, row *table.Row, reader *table.RowReader) error {
	switch {
	case s.groups != nil:
		if b.meter == nil {
			return s.groups.Add(reader)
		}
		start := b.meter.Start()
		err := s.groups.Add(reader)
		if !start.IsZero() {
			b.meter.GroupTime += time.Since(start)
		}
		if err != nil {
			return err
		}
		return b.meter.Buffer(s.groups.Rows)
	case s.counting:
		s.count++
	case s.ranked != nil:
		return s.ranked.add(b, row, reader)
	case s.offset > 0:
		s.offset--
	default:
		if b.meter != nil {
			if err := b.meter.Buffer(len(s.out.Values)/len(s.fields) + 1); err != nil {
				return err
			}
		}
		s.out.AppendRow(reader, s.fields)
		s.limit--
		return b.meter.Retain(s.out.Values, len(s.fields))
	}
	return nil
}

func (s *selection) finish(ctx context.Context, b *binder, reader *table.RowReader) (Result, error) {
	switch {
	case s.groups != nil:
		return s.groups.Finish(ctx, s.out, s.offset, s.limit)
	case s.counting && s.offset == 0:
		s.out.Values = []any{s.count}
	case s.ranked != nil && len(s.ranked.hits) > s.offset:
		return s.sorted(ctx, b, reader)
	}
	return s.out, ctx.Err()
}

func (s *selection) sorted(ctx context.Context, b *binder, reader *table.RowReader) (Result, error) {
	record.Sort(b.meter, s.ranked.hits, s.ranked.order)
	hits := s.ranked.hits[s.offset:]
	hits = hits[:min(s.limit, len(hits))]
	s.out.Values = make([]any, 0, len(hits)*len(s.fields))
	for i := range hits {
		h := &hits[i]
		if err := ctx.Err(); err != nil {
			return s.out, err
		}
		if b.catalog != nil {
			b.catalog.current = h.catalogRow
		}
		reader.Reset(h.row)
		// Reuse a projected sort key, except when the key would lose the time zone.
		fields := s.fields
		if j := s.ranked.index; j >= 0 && h.key.Tag != record.DateTag {
			s.out.AppendRow(reader, fields[:j])
			s.out.Values = append(s.out.Values, h.key.Result(fields[j].Kind))
			fields = fields[j+1:]
		}
		s.out.AppendRow(reader, fields)
		if err := b.meter.Retain(s.out.Values, len(s.fields)); err != nil {
			return Result{}, err
		}
		if err := b.evalErr; err != nil {
			return Result{}, err
		}
	}
	return s.out, ctx.Err()
}

func (b *binder) bindOrder(ctx context.Context, terms []*ast.OrderingTerm, fields []record.Expression, out *Result) (*ranking, error) {
	ranked := b.execution.ordering(len(terms))
	for i, term := range terms {
		field, idx, err := b.sortField(ctx, term, fields, out)
		if err != nil {
			return nil, err
		}
		if ranked.multi != nil {
			ranked.multi.fields[i] = field
			continue
		}
		ranked.first, ranked.index = field, idx
		ranked.borrow = field.DirectText()
	}
	return ranked, nil
}

// Resolve column positions and output aliases before binding a new expression.
func (b *binder) sortField(ctx context.Context, term *ast.OrderingTerm, fields []record.Expression, out *Result) (record.SortField, int, error) {
	var field record.SortField
	x, idx, err := field.Resolve(term, out.Columns, out.Collations)
	if err != nil {
		return field, -1, err
	}
	if idx >= 0 {
		field.Expression = fields[idx]
	} else if field.Expression, err = b.Expr(ctx, x); err != nil {
		return field, -1, err
	}
	switch {
	case field.NoCase && field.Kind != kindText:
		return field, -1, fmt.Errorf("NOCASE requires text")
	case field.Kind == kindVector:
		return field, -1, fmt.Errorf("cannot sort vectors directly")
	}
	return field, idx, nil
}

// Avoid heap maintenance when most of a known input will survive. With
// an active budget retain at most LIMIT + OFFSET candidates.
func (r *ranking) init(ctx context.Context, b *binder, t *table.Table, lookup bool, keep int) error {
	r.keep = keep
	size := keep
	if keep > 64 {
		if b.meter != nil || lookup {
			return nil
		}
		switch {
		case b.catalog != nil:
			size = len(b.catalog.data.Values) / len(b.catalog.data.Columns)
		case t != nil:
			var err error
			if size, err = t.Count(ctx); err != nil {
				return err
			}
		default:
			return nil
		}
		if size <= 0 || size > 65536 || keep < size/2 {
			return nil
		}
		r.keep = math.MaxInt
	}
	r.hits = slices.Grow(r.hits, size)
	if m := r.multi; m != nil {
		m.keys = slices.Grow(m.keys, (size+1)*len(m.fields))
	}
	return nil
}

// Compare borrowed keys before copying the row or text into the heap.
func (r *ranking) add(b *binder, row *table.Row, reader *table.RowReader) error {
	var key record.Value
	var slot int
	m := r.multi
	switch {
	case m != nil:
		slot = m.read(reader)
	case r.first.Number != nil:
		key.Real, key.Valid = r.first.Number(reader)
	case r.borrow:
		key.Text, key.Valid = reader.BorrowText(r.first.Name)
	default:
		key = record.ReadValue(r.first.Expression, reader)
	}
	full := len(r.hits) == r.keep
	if full && r.compareKey(&key, slot, row.ID(), &r.hits[0]) >= 0 {
		m.finish(slot, r.hits[0].slot, false)
		return nil
	}
	h := hit{key: key, slot: slot}
	if b.catalog != nil {
		h.catalogRow = b.catalog.current
	}
	if err := r.reserve(b.meter, &h); err != nil {
		return err
	}
	if r.borrow {
		h.key.Text = strings.Clone(h.key.Text)
	}
	h.row = row.Clone()
	if full {
		m.finish(h.slot, r.hits[0].slot, true)
		h.slot = r.hits[0].slot
		r.hits[0] = h
		heap.Down(r.hits, 0, r.worse)
	} else {
		r.hits = append(r.hits, h)
		if len(r.hits) == r.keep {
			heap.Init(r.hits, r.worse)
		}
	}
	return nil
}

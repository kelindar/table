package sql

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/column"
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
		x, c, err := record.SortExpr(col.Expr, b.Source())
		if err != nil {
			return nil, err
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
	catalogRow int
}

// Both the heap and the final sort move positions, leaving rows and keys
// in place. Once full, reuse the last evicted slot for the next candidate.
type ranking struct {
	keep, index int
	next        int
	hits        []hit
	ranks       []int
	terms       record.Order
	keys        []record.Value
}

// Only scratch arrays are shared between queries. Drop large sorts and
// clear every bound expression and borrowed row before returning to the pool.
var rankings sync.Pool

func acquireRanking() *ranking {
	if r, ok := rankings.Get().(*ranking); ok {
		return r
	}
	return new(ranking)
}

func (r *ranking) reset() bool {
	if cap(r.hits) > 1280 || cap(r.keys) > 4096 || cap(r.terms) > 64 {
		return false
	}
	clear(r.hits)
	clear(r.terms)
	clear(r.keys)
	*r = ranking{hits: r.hits[:0], ranks: r.ranks[:0], terms: r.terms[:0], keys: r.keys[:0]}
	return true
}

func (r *ranking) compare(a, b int) int {
	order := r.terms.Compare(r.keys, a*len(r.terms), b*len(r.terms))
	return r.breakTie(order, r.hits[a].row.ID(), b)
}

func (r *ranking) breakTie(order int, id string, other int) int {
	if order != 0 {
		return order
	}
	return strings.Compare(id, r.hits[other].row.ID())
}

func (r *ranking) worse(i, j int) bool { return r.compare(r.ranks[i], r.ranks[j]) > 0 }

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
	if len(n.OrderingTerms) > 0 {
		s.ranked = acquireRanking()
		defer func() {
			if s.ranked.reset() {
				rankings.Put(s.ranked)
			}
		}()
	}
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
	if t != nil && ids == nil && b.meter == nil && n.WhereExpr != nil {
		var filters []column.Filter
		b.bitmapFilters(n.WhereExpr, &filters)
		if len(filters) > 0 {
			ctx = context.WithValue(ctx, column.Filters{}, filters)
		}
	}
	reader := b.rowReader()
	if t != nil && ids == nil && s.fields != nil && len(n.OrderingTerms) == 0 && b.mode == directSelect {
		// The driver owns the bound readers until Close. Release the input
		// arguments and vector search cache once binding is complete.
		b.args, b.distance = nil, nil
		stream := rowStream{reader: reader, binder: b, fields: s.fields, limit: s.limit, offset: s.offset}
		return stream.open(ctx, t, s.out, stmt.projection, s.keep)
	}
	if s.groups == nil && s.ranked != nil {
		if err := s.ranked.init(ctx, b, t, ids != nil, s.keep); err != nil {
			return s.out, err
		}
	}
	err = s.scan(ctx, b, t, reader, ids)
	if canceled := ctx.Err(); canceled != nil {
		return s.out, canceled
	}
	if err != nil {
		return Result{}, err
	}
	return s.finish(ctx, b, reader)
}

// Use the same decoded row for filtering, ordering and projection.
func (s *selection) scan(ctx context.Context, b *binder, t *table.Table, reader *table.RowReader, ids []string) error {
	if start := b.meter.Start(); !start.IsZero() {
		defer func() { b.meter.ScanTime += time.Since(start) }()
	}
	for row, err := range rows(ctx, t, b.catalog, ids) {
		if err != nil {
			return err
		}
		keep, err := b.accept(reader, &row)
		if err != nil {
			return err
		}
		if !keep {
			continue
		}
		err = s.add(b, &row, reader)
		if err != nil || b.evalErr != nil {
			return cmp.Or(b.evalErr, err)
		}
		// Unordered DISTINCT needs only enough groups to fill the page.
		if s.limit == 0 || s.distinct && s.groups.Rows >= s.keep {
			break
		}
	}
	return nil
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
			err = s.bindOrder(ctx, b, n.OrderingTerms)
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
	case s.ranked != nil && len(s.ranked.ranks) > s.offset:
		return s.sorted(ctx, b, reader)
	}
	return s.out, ctx.Err()
}

func (s *selection) sorted(ctx context.Context, b *binder, reader *table.RowReader) (Result, error) {
	record.Sort(b.meter, s.ranked.ranks, s.ranked.compare)
	hits := s.ranked.ranks[s.offset:]
	hits = hits[:min(s.limit, len(hits))]
	s.out.Values = make([]any, 0, len(hits)*len(s.fields))
	for _, slot := range hits {
		h := &s.ranked.hits[slot]
		if err := ctx.Err(); err != nil {
			return s.out, err
		}
		if b.catalog != nil {
			b.catalog.current = h.catalogRow
		}
		reader.Reset(h.row)
		// Reuse a projected sort key, except when the key would lose the time zone.
		fields := s.fields
		if j := s.ranked.index; j >= 0 && s.ranked.keys[slot].Tag != record.DateTag {
			s.out.AppendRow(reader, fields[:j])
			s.out.Values = append(s.out.Values, s.ranked.keys[slot].Result(fields[j].Kind))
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

func (s *selection) bindOrder(ctx context.Context, b *binder, terms []*ast.OrderingTerm) error {
	r := s.ranked
	r.terms = slices.Grow(r.terms[:0], len(terms))[:len(terms)]
	r.index = -1
	for i, term := range terms {
		field, idx, err := b.sortField(ctx, term, s.fields, &s.out)
		if err != nil {
			return err
		}
		r.terms[i] = field
		if len(terms) == 1 {
			r.index = idx
		}
	}
	return nil
}

// Resolve column positions and output aliases before binding a new expression.
func (b *binder) sortField(ctx context.Context, term *ast.OrderingTerm, fields []record.Expression, out *Result) (record.SortField, int, error) {
	var field record.SortField
	x, idx, err := field.Resolve(term, out.Columns, out.Collations, b.Source())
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
		if size <= 0 || size > 65536 {
			return nil
		}
		if keep < size/2 {
			size = min(keep, 1024)
		} else {
			r.keep = math.MaxInt
		}
	}
	r.hits = slices.Grow(r.hits, size+1)
	r.ranks = slices.Grow(r.ranks, size)
	r.keys = slices.Grow(r.keys, (size+1)*len(r.terms))
	return nil
}

func (r *ranking) slot() []record.Value {
	i := r.next
	if i == len(r.hits) {
		r.hits = append(r.hits, hit{})
		r.keys = slices.Grow(r.keys, len(r.terms))[:len(r.keys)+len(r.terms)]
	}
	base := i * len(r.terms)
	return r.keys[base : base+len(r.terms)]
}

func (r *ranking) read(reader *table.RowReader) []record.Value {
	keys := r.slot()
	for j := range r.terms {
		f := &r.terms[j]
		if f.DirectText() {
			keys[j].Text, keys[j].Valid = reader.BorrowText(f.Name)
		} else {
			keys[j] = record.ReadValue(f.Expression, reader)
		}
	}
	return keys
}

// Compare against the heap cutoff before retaining the row. A single
// numeric key can stay on the stack until it wins a slot.
func (r *ranking) candidate(row *table.Row, reader *table.RowReader) []record.Value {
	if len(r.ranks) < r.keep {
		return r.read(reader)
	}
	top := r.ranks[0]
	var key record.Value
	var keys []record.Value
	var order int
	if len(r.terms) == 1 && r.terms[0].Number != nil {
		key.Real, key.Valid = r.terms[0].Number(reader)
		order = r.terms[0].Compare(&key, &r.keys[top])
	} else {
		keys = r.read(reader)
		order = r.terms.Compare(r.keys, r.next*len(keys), top*len(keys))
	}
	if r.breakTie(order, row.ID(), top) >= 0 {
		return nil
	}
	if keys == nil {
		keys = r.slot()
		keys[0] = key
	}
	return keys
}

// Only winners need to own borrowed text beyond Reset.
func (r *ranking) add(b *binder, row *table.Row, reader *table.RowReader) error {
	keys := r.candidate(row, reader)
	if keys == nil {
		return nil
	}
	i := r.next
	if err := r.reserve(b.meter, i); err != nil {
		return err
	}
	for j := range r.terms {
		if r.terms[j].DirectText() {
			keys[j].Text = strings.Clone(keys[j].Text)
		}
	}
	h := &r.hits[i]
	h.row = row.Clone()
	if b.catalog != nil {
		h.catalogRow = b.catalog.current
	}
	if len(r.ranks) == r.keep {
		r.next, r.ranks[0] = r.ranks[0], i
		r.hits[r.next] = hit{}
		heap.Down(r.ranks, 0, r.worse)
	} else {
		r.ranks = append(r.ranks, i)
		r.next++
		if len(r.ranks) == r.keep {
			heap.Init(r.ranks, r.worse)
		}
	}
	return nil
}

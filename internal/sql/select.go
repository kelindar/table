package sql

import (
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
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
	record.Top[int]
	index  int
	cutoff bool
	hits   []hit
	terms  record.Order
	keys   []record.Value
	text   [][]byte
}

// Only scratch arrays are shared between queries. Drop large sorts and
// clear every bound expression and borrowed row before returning to the pool.
var rankings sync.Pool

func (r *ranking) release() {
	if r.reset() {
		rankings.Put(r)
	}
}

func (r *ranking) reset() bool {
	if cap(r.hits) > 1280 || cap(r.keys) > 4096 || cap(r.terms) > 64 {
		return false
	}
	clear(r.hits)
	clear(r.terms)
	clear(r.keys)
	*r = ranking{hits: r.hits[:0], Top: record.Top[int]{Ranks: r.Ranks[:0]}, terms: r.terms[:0], keys: r.keys[:0]}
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

// A pool entry owns its bound readers until the stream closes. Cache only
// the projection and empty result metadata, never row data or page bounds.
type projection struct {
	out              Result
	fields           []record.Expression
	groups           *aggregate.Plan
	counting, stream bool
	wide             *widePlan
	direct           scanPlan
	seek             *column.Seek
}

type selection struct {
	candidates []string
	returning  *ast.ReturningClause
	projection
	order               *column.Seek
	ranked              *ranking
	distinct            bool
	count               int64
	limit, offset, keep int
}

func (b *binder) selectRows(ctx context.Context, t *table.Table, n *ast.SelectStatement, stmt *Statement) (Result, error) {
	var s selection
	return s.run(ctx, b, t, n, stmt)
}

func (s *selection) run(ctx context.Context, b *binder, t *table.Table, n *ast.SelectStatement, stmt *Statement) (Result, error) {
	args := b.args
	ids, err := s.bind(ctx, b, n, stmt, new([1]string))
	if s.ranked != nil {
		defer s.ranked.release()
	}
	if err != nil || b.validate || s.limit == 0 {
		return s.out, err
	}
	if len(b.filters) > 0 {
		ctx = context.WithValue(ctx, column.Filters{}, b.filters)
	}
	reader := b.rowReader()
	if s.stream || s.order != nil {
		// The driver owns the bound readers until Close. Release the input
		// arguments and vector search cache once binding is complete.
		b.args, b.distance = nil, nil
		stream := b.streamFor(s, reader)
		out, err := stream.open(ctx, t, s.out, s.keep)
		if out.Next != nil || err != nil {
			return out, err
		}
		// A cached seek may encounter a new mutable snapshot without an
		// index. Bind the ordinary filter and ranking only on that miss.
		if s.order != nil && s.ranked == nil {
			b.args = args
			if _, err = b.bindAccess(ctx, stmt.Access, new([1]string)); err != nil {
				return Result{}, err
			}
			err = s.bindOrder(ctx, b, n.OrderingTerms)
			defer s.ranked.release()
			if err != nil {
				return Result{}, err
			}
		}
	}
	err = s.scan(ctx, b, t, reader, ids)
	if err = cmp.Or(ctx.Err(), err); err != nil {
		return Result{}, err
	}
	return s.finish(ctx, b, reader)
}

// Use the same decoded row for filtering, ordering and projection.
func (s *selection) scan(ctx context.Context, b *binder, t *table.Table, reader *table.RowReader, ids []string) error {
	full := t != nil && ids == nil
	switch {
	case s.counting && full && b.match == nil:
		total, err := t.Count(ctx)
		s.count = int64(total)
		return err
	// Read aggregate inputs in place. Keep the regular scan for ID
	// lookups, DISTINCT pagination and instrumentation.
	case full && s.groups != nil && b.meter == nil && !s.distinct && b.execution != nil:
		return s.reduce(ctx, b, t, reader)
	case s.ranked != nil:
		if err := s.ranked.init(ctx, b, t, ids != nil, s.keep); err != nil {
			return err
		}
	}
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

// Consume the snapshot in bounded batches. Each reducer sees the current
// reader before advancing, preserving input order and borrowed lifetimes.
func (s *selection) reduce(ctx context.Context, b *binder, t *table.Table, reader *table.RowReader) error {
	e := b.execution
	q := &e.request.Seek
	*q = column.Seek{Reader: reader, Scratch: &e.cursor}
	e.stream.seek = seekContext{ctx, q}
	_, release, err := t.Cursor(&e.stream.seek)
	if err != nil {
		return err
	}
	defer release()
	for ctx.Err() == nil {
		for range 64 {
			if !q.NextDirect() {
				return ctx.Err()
			}
			if b.match != nil {
				if ok, err := b.accept(reader, nil); err != nil {
					return err
				} else if !ok {
					continue
				}
			}
			if err := s.groups.Add(reader); err != nil || b.evalErr != nil {
				return cmp.Or(b.evalErr, err)
			}
		}
	}
	return ctx.Err()
}

// Keep parameter binding in SQL order: projection, filter, grouping and order.
func (s *selection) bind(ctx context.Context, b *binder, n *ast.SelectStatement, stmt *Statement, scratch *[1]string) ([]string, error) {
	const plainText = "TEXT" // Dictionary groups use their integer IDs.
	b.shareDistance = b.mode == writeCandidates || n.WhereExpr != nil || len(n.Columns) > 1 || len(n.OrderingTerms) > 1
	cache := b.execution
	if !stmt.CacheProjection || b.catalog != nil {
		cache = nil
	}
	if b.mode == directSelect && stmt.Access.Before != nil {
		for _, x := range n.GroupByExprs {
			if id, ok := x.(*ast.Ident); ok && (len(n.GroupByExprs) == 1 || b.schema[id.Name] == plainText) {
				b.shared = id.Name
				break
			}
		}
	}
	reuse := cache != nil && cache.projection.out.Columns != nil
	if reuse {
		s.projection = cache.projection
	} else if err := s.project(ctx, b, n, stmt); err != nil {
		return nil, err
	}
	b.filters = nil
	if b.mode == directSelect && b.schema != nil && s.groups == nil && n.WhereExpr != nil && len(n.OrderingTerms) > 0 {
		if id, ok := n.OrderingTerms[0].X.(*ast.Ident); ok {
			b.shared = id.Name
		}
	}
	optimize := b.meter == nil || b.meter.Observe
	b.push = stmt.Access.IDs == nil && optimize && b.catalog == nil
	// Only the order shape is retained. Rebind bounds and page arguments
	// for each call, falling back for different types and NULLs.
	if reuse && s.seek != nil && b.push && !b.validate && b.mode == directSelect {
		q := &cache.request
		q.Seek = *s.seek
		input := binder{schema: b.schema, args: b.args}
		if input.bounds(q, n.WhereExpr) {
			b.push, b.shared = false, ""
			s.order, b.args = &q.Seek, input.args
			return nil, s.page(b, n)
		}
	}
	filterArgs := b.args
	ids, err := b.bindAccess(ctx, stmt.Access, scratch)
	b.push = false
	if s.groups == nil {
		b.shared = ""
	}
	if err != nil {
		return nil, err
	}
	if !reuse && s.groups != nil {
		if err := s.groups.Bind(ctx, b, n); err != nil {
			return nil, err
		}
		s.out.Columns, s.out.Kinds, s.out.Collations = s.groups.Columns, s.groups.Kinds, s.groups.Collations
	}
	if !reuse && cache != nil {
		cache.projection = s.projection
	}
	switch {
	case s.groups != nil:
		if b.schema[b.shared] == plainText {
			s.groups.Shared = &b.key
		}
		s.distinct = !stmt.Grouped && len(n.OrderingTerms) == 0
		err = s.groups.Init(b.meter)
	case len(n.OrderingTerms) > 0:
		err = s.bindOrder(ctx, b, n.OrderingTerms)
		if err == nil && b.mode == directSelect && b.schema != nil && optimize && ids == nil {
			s.order = s.ranked.seek(n.WhereExpr, filterArgs, b)
			if s.order != nil && cache != nil && cache.projection.seek == nil {
				q := s.order
				cache.projection.seek = &column.Seek{Probe: true, Field: q.Field, Text: q.Text, Desc: q.Desc, ReverseID: q.ReverseID, NullsHigh: q.NullsHigh}
			}
		}
	}
	if err == nil {
		err = s.page(b, n)
	}
	return ids, err
}

func (s *selection) project(ctx context.Context, b *binder, n *ast.SelectStatement, stmt *Statement) error {
	var err error
	switch {
	case stmt.Grouped || n.Distinct.IsValid():
		s.groups, err = aggregate.New(ctx, b, n, stmt.Grouped)
	case b.mode == writeCandidates && len(n.OrderingTerms) == 0:
		// Only ORDER BY can refer to the implicit _id projection.
	case plan.CountAll(n):
		s.counting = true
		// Set operators can widen the result type. Keep both slices local.
		meta := []string{"COUNT(*)", kindInteger}
		s.out.Columns, s.out.Kinds = meta[:1:1], meta[1:]
		if alias := n.Columns[0].Alias; alias != nil {
			s.out.Columns[0] = alias.Name
		}
	default:
		s.fields, err = b.Project(ctx, n.Columns, &s.out)
		if b.schema != nil && b.mode == directSelect {
			s.direct = planScan(s.fields)
			s.stream = len(n.OrderingTerms) == 0 && stmt.Access.IDs == nil
			if s.stream {
				s.wide = planWide(s.fields)
			}
		}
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
	case b.mode == writeCandidates:
		if err := b.checkWrites(len(s.candidates)+1, s.returning); err != nil {
			return err
		}
		s.candidates = append(s.candidates, row.ID())
		s.limit--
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
	case s.ranked != nil:
		return s.sorted(ctx, b, reader)
	}
	return s.out, ctx.Err()
}

func (s *selection) sorted(ctx context.Context, b *binder, reader *table.RowReader) (Result, error) {
	hits := s.ranked.Page(b.meter, s.offset, s.limit, s.ranked.compare)
	if b.mode == writeCandidates {
		if err := b.checkWrites(len(hits), s.returning); err != nil {
			return Result{}, err
		}
		s.candidates = make([]string, len(hits))
	} else {
		s.out.Values = make([]any, 0, len(hits)*len(s.fields))
	}
	for i, slot := range hits {
		if err := ctx.Err(); err != nil {
			return Result{}, err
		}
		h := &s.ranked.hits[slot]
		if b.mode == writeCandidates {
			s.candidates[i] = h.row.ID()
			continue
		}
		if b.catalog != nil {
			b.catalog.current = h.catalogRow
		}
		reader.Reset(h.row)
		// Reuse a projected sort key, except when the key would lose the time zone.
		fields := s.fields
		key := &s.ranked.keys[(slot+1)*len(s.ranked.terms)-1]
		if j := s.ranked.index; j >= 0 && key.Tag != record.DateTag {
			s.out.AppendRow(reader, fields[:j])
			s.out.Values = append(s.out.Values, key.Result(fields[j].Kind))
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
	r, ok := rankings.Get().(*ranking)
	if !ok {
		r = new(ranking)
	}
	s.ranked = r
	var err error
	r.index, err = r.terms.Bind(ctx, b, &ast.WindowDefinition{OrderingTerms: terms}, &s.out, s.fields)
	if err != nil {
		return err
	}
	// Physical rows already break ties by ID. Avoid storing it twice.
	last := len(r.terms) - 1
	if f := &r.terms[last]; last > 0 && f.Name == "_id" && !f.Desc && !f.NoCase {
		*f = record.SortField{}
		r.terms = r.terms[:last]
		r.index = -1
	}
	// Never skip an expression that could report an evaluation error.
	r.cutoff = !slices.ContainsFunc(r.terms[1:], func(f record.SortField) bool { return f.Name == "" })
	return nil
}

// Avoid heap maintenance when most of a known input will survive. With
// an active budget retain at most LIMIT + OFFSET candidates.
func (r *ranking) init(ctx context.Context, b *binder, t *table.Table, lookup bool, keep int) error {
	r.Limit = keep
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
			r.Limit = math.MaxInt
		}
	}
	r.hits = slices.Grow(r.hits, size+1)
	r.Ranks = slices.Grow(r.Ranks, size)
	r.keys = slices.Grow(r.keys, (size+1)*len(r.terms))
	return nil
}

func (r *ranking) slot() []record.Value {
	i := r.Next
	if i == len(r.hits) {
		r.hits = append(r.hits, hit{})
		r.keys = slices.Grow(r.keys, len(r.terms))[:len(r.keys)+len(r.terms)]
	}
	base := i * len(r.terms)
	return r.keys[base : base+len(r.terms)]
}

// Small pages can replace a text key many times. Reuse one buffer per
// slot. These strings are private to the heap, so project the original
// column from the winning row instead of returning a scratch string.
func (r *ranking) keepText(slot int, text string) string {
	if r.Limit > 1024/len(r.terms) || len(text) > 1024 {
		return strings.Clone(text)
	}
	if r.text == nil {
		r.text = make([][]byte, (r.Limit+1)*len(r.terms))
		if r.index >= 0 && r.terms[len(r.terms)-1].BorrowedKey() {
			r.index = -1
		}
	}
	r.text[slot] = append(r.text[slot][:0], text...)
	return codec.Borrow(r.text[slot])
}

// A single sort key can be tested on the stack before touching a heap
// slot. In particular, vector distances need only one numeric read.
func (r *ranking) candidate(b *binder, id string, reader *table.RowReader) []record.Value {
	f := &r.terms[0]
	key := b.key.Borrow(&f.Expression, reader)
	if len(r.terms) > 1 {
		return r.tuple(key, id, reader)
	}
	if len(r.Ranks) == r.Limit {
		top := r.Ranks[0]
		if r.breakTie(f.Compare(&key, &r.keys[top]), id, top) >= 0 {
			return nil
		}
	}
	keys := r.slot()
	keys[0] = key
	return keys
}

// Reject a losing prefix before fetching secondary columns. Equal prefixes
// still need the remaining terms and the implicit row ID tie-breaker.
func (r *ranking) tuple(first record.Value, id string, reader *table.RowReader) []record.Value {
	keys := r.slot()
	keys[0] = first
	full := len(r.Ranks) == r.Limit
	order := 0
	for j := range keys {
		f := &r.terms[j]
		if j > 0 {
			keys[j] = f.Borrow(reader)
		}
		if !full || order != 0 {
			continue
		}
		order = f.Compare(&keys[j], &r.keys[r.Ranks[0]*len(keys)+j])
		if order > 0 && r.cutoff {
			return nil
		}
	}
	if full && r.breakTie(order, id, r.Ranks[0]) >= 0 {
		return nil
	}
	return keys
}

func (r *ranking) add(b *binder, row *table.Row, reader *table.RowReader) error {
	keys := r.candidate(b, row.ID(), reader)
	if keys == nil {
		return nil
	}
	i := r.Next
	if err := r.reserve(b.meter, i); err != nil {
		return err
	}
	for j := range r.terms {
		if r.terms[j].BorrowedKey() {
			keys[j].Text = r.keepText(i*len(keys)+j, keys[j].Text)
		}
	}
	h := &r.hits[i]
	h.row = row.Clone()
	if b.catalog != nil {
		h.catalogRow = b.catalog.current
	}
	r.Push(i+1, r.compare)
	if r.Next < len(r.hits) {
		r.hits[r.Next] = hit{}
	}
	return nil
}

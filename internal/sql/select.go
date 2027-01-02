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
// the projection, empty result metadata and constant page bounds.
type projection struct {
	out                     Result
	fields                  []record.Expression
	groups                  *aggregate.Plan
	counting, stream, broad bool
	direct                  scanPlan
	seek                    *column.Order
	limit, offset, keep     int
}

type selection struct {
	candidates []string
	returning  *ast.ReturningClause
	projection
	order    *column.Seek
	ranked   *ranking
	distinct bool
	count    int64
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
	b.initReader()
	if s.stream || s.order != nil {
		// The driver owns the bound readers until Close. Release the input
		// arguments and vector search cache once binding is complete.
		b.args, b.distance = nil, nil
		stream := b.streamFor(s)
		out, err := stream.open(ctx, t, s.out, s.keep)
		if out.Next != nil || err != nil {
			return out, err
		}
		if s.stream {
			// An equality probe missed. The bound predicate is still valid.
			stream.order, stream.request = nil, column.Seek{}
			return stream.open(ctx, t, s.out, s.keep)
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
	err = s.scan(ctx, b, t, ids)
	if err = cmp.Or(ctx.Err(), err); err != nil {
		return Result{}, err
	}
	return s.finish(ctx, b)
}

// Use the same decoded row for filtering, ordering and projection.
func (s *selection) scan(ctx context.Context, b *binder, t *table.Table, ids []string) error {
	if t != nil && ids == nil {
		if s.counting && b.match == nil {
			total, err := t.Count(ctx)
			s.count = int64(total)
			return err
		}
		// DISTINCT pagination and instrumentation need the buffered scan.
		if (s.counting || s.groups != nil) && b.meter == nil && !s.distinct && b.execution != nil {
			return s.reduce(ctx, b, t)
		}
	}
	if s.ranked != nil {
		if err := s.ranked.init(ctx, b, t, ids != nil, s.keep); err != nil {
			return err
		}
	}
	return s.collect(ctx, b, t, ids)
}

// Buffered plans can also read a catalog or an explicit list of IDs.
func (s *selection) collect(ctx context.Context, b *binder, t *table.Table, ids []string) error {
	if start := b.meter.Start(); !start.IsZero() {
		defer func() { b.meter.ScanTime += time.Since(start) }()
	}
	for row, err := range rows(ctx, t, b.catalog, ids) {
		if err != nil {
			return err
		}
		keep, err := b.accept(&row)
		if err != nil {
			return err
		}
		if !keep {
			continue
		}
		err = s.add(b, &row)
		if err = cmp.Or(b.evalErr, err); err != nil {
			return err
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
func (s *selection) reduce(ctx context.Context, b *binder, t *table.Table) error {
	stream := b.streamFor(s)
	switch {
	case s.groups != nil && b.match == nil:
		stream.request.AggregateText = s.groups.TextInput()
	case s.groups != nil && s.groups.Shared != nil:
		stream.request.AggregateText = b.shared
	case s.counting && b.test.Node != nil:
		if id, ok := b.test.Node.X.(*ast.Ident); ok && b.schema[id.Name] == plainText {
			stream.request.AggregateText = id.Name
		}
	}
	release, err := stream.cursor(ctx, t, 0)
	if err != nil {
		return err
	}
	defer release()
	if name := stream.request.AggregateText; s.groups != nil && name != "" && (b.match == nil || b.test.Name == name) {
		if done, err := s.groups.ScanText(ctx, &stream.request, b.reader, stream.next, b.test); done {
			return err
		}
	}
	if b.test.Name != "" && b.schema[b.test.Name] != plainText {
		if n, done, err := b.test.Count(ctx, stream.request.Cache, b.reader, stream.next, s.groups); done {
			s.count = n
			return err
		}
	} else if s.groups != nil && b.match == nil {
		if done, err := s.groups.Integers(ctx, stream.request.Cache, b.reader, stream.next); done {
			return err
		}
	}
	for i := 0; stream.next(); i++ {
		if i%64 == 0 && ctx.Err() != nil {
			break
		}
		if b.match != nil && !b.matches() {
			if b.evalErr != nil {
				return b.evalErr
			}
			continue
		}
		if s.counting {
			s.count++
		} else if err := s.groups.Add(b.reader); err != nil || b.evalErr != nil {
			return cmp.Or(b.evalErr, err)
		}
	}
	return cmp.Or(ctx.Err(), stream.request.ScanError)
}

// Ranking projects rows after sorting, when the predicate's value is stale.
// Unordered projections and aggregates consume it before moving to the next row.
func (b *binder) sharedColumn(n *ast.SelectStatement, where ast.Expr) string {
	test, ok := where.(*ast.BinaryExpr)
	if !ok {
		return ""
	}
	// Each candidate in a row IN list starts with the same field.
	if row, ok := test.X.(*ast.ExprList); ok && len(row.Exprs) > 0 && (test.Op == ast.IN || test.Op == ast.NOTIN) {
		if id, ok := row.Exprs[0].(*ast.Ident); ok {
			return id.Name
		}
	}
	id, ok := test.X.(*ast.Ident)
	if !ok || (b.schema[id.Name] != plainInteger && b.schema[id.Name] != plainReal) {
		return ""
	}
	for _, col := range n.Columns {
		x := col.Expr
		if call, ok := x.(*ast.Call); ok && len(call.Args) == 1 {
			x = call.Args[0]
		}
		if field, ok := x.(*ast.Ident); ok && field.Name == id.Name {
			return id.Name
		}
	}
	return ""
}

// Keep parameter binding in SQL order: projection, filter, grouping and order.
func (s *selection) bind(ctx context.Context, b *binder, n *ast.SelectStatement, stmt *Statement, scratch *[1]string) ([]string, error) {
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
		if len(n.GroupByExprs) == 0 && len(n.OrderingTerms) == 0 {
			b.shared = b.sharedColumn(n, stmt.Access.Before)
		}
	}
	reuse := cache != nil && cache.projection.out.Columns != nil
	if reuse {
		s.projection = cache.projection
		cache.projection.out.Values = nil // Transfer the empty buffer, even on error.
	} else if err := s.project(ctx, b, n, stmt); err != nil {
		return nil, err
	}
	// Ordered projections are already bound. Only the predicate and ranking
	// may share this reader, including on a cached seek's heap fallback.
	if b.mode == directSelect && b.schema != nil && s.groups == nil && n.WhereExpr != nil && len(n.OrderingTerms) > 0 {
		if id, ok := n.OrderingTerms[0].X.(*ast.Ident); ok {
			b.shared = id.Name
		}
	}
	b.filters = nil
	optimize := b.meter == nil || b.meter.Observe
	b.push = stmt.Access.IDs == nil && optimize && b.catalog == nil
	// Rebind search bounds and any variable page arguments
	// for each call, falling back for different types and NULLs.
	filterArgs := b.args
	if reuse && s.seek != nil && b.push && !b.validate && b.mode == directSelect {
		q := &cache.stream.request
		q.Order, q.Probe = *s.seek, true
		if b.bounds(q, n.WhereExpr) {
			b.push = false
			s.order = q
			return nil, s.page(b, n)
		}
		b.args = filterArgs
	}
	// Only the entire WHERE comparison can replace row-by-row filtering.
	if n, ok := stmt.Access.Before.(*ast.BinaryExpr); ok && (s.counting || s.groups != nil) && b.meter == nil {
		b.test.Node = n
	}
	ids, err := b.bindAccess(ctx, stmt.Access, scratch)
	b.push = false
	if err != nil {
		return nil, err
	}
	if !reuse && s.groups != nil {
		if err := s.groups.Bind(ctx, b, n); err != nil {
			return nil, err
		}
		s.out.Columns, s.out.Kinds, s.out.Collations = s.groups.Columns, s.groups.Kinds, s.groups.Collations
	}
	switch {
	case s.groups != nil:
		if b.schema[b.shared] == plainText {
			s.groups.Shared = &b.key
		}
		s.distinct = !stmt.Grouped && len(n.OrderingTerms) == 0
		err = s.groups.Init(b.meter)
	case s.stream && optimize && cache != nil && !s.broad && n.LimitExpr == nil && (reuse || b.meter != nil):
		// Unordered pages with LIMIT can stop early without an index.
		if eq, ok := n.WhereExpr.(*ast.BinaryExpr); ok && eq.Op == ast.EQ {
			input := binder{args: filterArgs, schema: b.schema}
			q := &cache.stream.request
			if input.equality(q, eq) {
				q.Probe = !reuse
				s.order = q
			}
		}
	case len(n.OrderingTerms) > 0:
		err = s.bindOrder(ctx, b, n.OrderingTerms)
		if err == nil && b.mode == directSelect && b.schema != nil && optimize && ids == nil {
			s.order = s.ranked.seek(n.WhereExpr, filterArgs, b)
		}
	}
	if q := s.order; q != nil && !s.stream && s.seek == nil {
		s.direct = planScan(s.fields, q.Field)
		s.direct.covered = !slices.ContainsFunc(s.fields, func(f record.Expression) bool {
			return f.Name != q.Field && f.Name != "_id"
		})
		if cache != nil {
			s.seek = new(q.Order)
		}
	}
	if err == nil {
		err = s.page(b, n)
	}
	if err == nil && cache != nil && (!reuse || s.seek != cache.projection.seek) {
		cache.projection = s.projection
		_, limit := n.LimitExpr.(*ast.BindExpr)
		_, offset := n.OffsetExpr.(*ast.BindExpr)
		if limit || offset {
			cache.projection.keep = 0
		}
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
		s.stream = b.schema != nil && b.mode == directSelect && len(n.OrderingTerms) == 0 && stmt.Access.IDs == nil
		if s.stream {
			s.direct = planScan(s.fields, "")
		}
	}
	return err
}

func (s *selection) page(b *binder, n *ast.SelectStatement) error {
	if s.keep != 0 {
		return nil
	}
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

func (s *selection) add(b *binder, row *table.Row) error {
	switch {
	case s.groups != nil:
		start := b.meter.Start()
		err := s.groups.Add(b.reader)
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
		return s.ranked.add(b, row)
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
		s.out.AppendRow(b.reader, s.fields)
		s.limit--
		return b.meter.Retain(s.out.Values, len(s.fields))
	}
	return nil
}

func (s *selection) finish(ctx context.Context, b *binder) (Result, error) {
	switch {
	case s.groups != nil:
		return s.groups.Finish(ctx, s.out, s.offset, s.limit)
	case s.counting && s.offset == 0:
		s.out.Values = []any{s.count}
	case s.ranked != nil:
		return s.sorted(ctx, b)
	}
	return s.out, ctx.Err()
}

func (s *selection) sorted(ctx context.Context, b *binder) (Result, error) {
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
		b.reader.Reset(h.row)
		s.ranked.project(&s.out, b.reader, s.fields, slot)
		if err := cmp.Or(b.meter.Retain(s.out.Values, len(s.fields)), b.evalErr); err != nil {
			return Result{}, err
		}
	}
	return s.out, ctx.Err()
}

// Reuse a projected sort key unless that would lose its time zone.
func (r *ranking) project(out *Result, reader *table.RowReader, fields []record.Expression, slot int) {
	key := &r.keys[(slot+1)*len(r.terms)-1]
	if j := r.index; j >= 0 && key.Tag != record.DateTag {
		out.AppendRow(reader, fields[:j])
		out.Values = append(out.Values, key.Result(fields[j].Kind))
		fields = fields[j+1:]
	}
	out.AppendRow(reader, fields)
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
func (r *ranking) candidate(b *binder, id string) []record.Value {
	f := &r.terms[0]
	key := b.key.Borrow(&f.Expression, b.reader)
	if len(r.terms) > 1 {
		return r.tuple(key, id, b.reader)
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

func (r *ranking) add(b *binder, row *table.Row) error {
	keys := r.candidate(b, row.ID())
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

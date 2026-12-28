package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"io"

	"github.com/kelindar/table"
	"github.com/kelindar/table/internal/codec"
	"github.com/kelindar/table/internal/column"
	budget "github.com/kelindar/table/internal/sql/limit"
	"github.com/kelindar/table/internal/sql/record"
)

// A stream owns its snapshot and reusable projection buffer.
type rowStream struct {
	*binder
	ctx           context.Context
	read          func([]driver.Value) error
	order         *column.Seek
	key, id       any
	seek          seekContext
	borrowed      any
	raw           []byte
	fields        []record.Expression
	limit, offset int
	next          func() (table.Row, bool)
	reader        *table.RowReader
	wide          *widePlan
	scan          scanPlan
	values        []any
	projected     []any
}

func (b *binder) streamFor(plan *selection, reader *table.RowReader) *rowStream {
	var s *rowStream
	if b.execution == nil {
		s = new(rowStream)
	} else {
		s = &b.execution.stream
	}
	s.binder, s.reader = b, reader
	s.scan = plan.direct
	s.fields, s.order, s.wide = plan.fields, plan.order, plan.wide
	s.limit, s.offset = plan.limit, plan.offset
	return s
}

// The execution is exclusive through Close. Keep only the reusable callback
// and bounded private scratch, never the previous cursor, context or rows.
func (s *rowStream) reset() {
	values := s.values
	if len(values) > 128 {
		values = nil
	} else {
		budget := 64 << 10
		for i, v := range values {
			if buf, ok := v.([]byte); ok && cap(buf) <= budget {
				budget -= cap(buf)
			} else {
				values[i] = nil
			}
		}
	}
	projected := s.projected
	if len(projected) > 128 {
		projected = nil
	}
	clear(projected)
	if cap(s.raw) > 64<<10 {
		s.raw = nil
	}
	*s = rowStream{values: values, read: s.read, projected: projected, raw: s.raw}
}

// Cursor reads the seek only while opening. Keep the context wrapper
// in the pooled stream and clear it with the rest of the cursor.
type seekContext struct {
	context.Context
	order *column.Seek
}

func (c *seekContext) Value(key any) any {
	if _, ok := key.(column.SeekKey); ok {
		return c.order
	}
	return c.Context.Value(key)
}

func (s *rowStream) bindOrder() {
	if s.execution != nil {
		s.order.Scratch = &s.execution.cursor
	}
	s.order.Offset = &s.offset
	s.order.Limit = s.limit
	s.order.KeysOnly = s.meter == nil
	for i, f := range s.fields {
		switch f.Name {
		case s.order.Field:
			s.order.Projection = &s.key
			if s.scan.enabled {
				s.scan.columns[i] = scanKeyValue
			}
		case "_id":
			s.order.ProjectID = &s.id
			if s.scan.enabled {
				s.scan.columns[i] = scanID
			}
		default:
			s.order.KeysOnly = false
		}
	}

	q := s.order
	if !q.KeysOnly && s.scan.enabled && s.meter == nil {
		q.Reader = s.reader
	}
	q.DirectInt = s.scan.enabled && s.meter == nil && !q.Text && q.Projection != nil
}

func (s *rowStream) cursor(ctx context.Context, t *table.Table, out *Result, size int) error {
	var err error
	switch {
	case s.order != nil:
		s.bindOrder()
		s.seek = seekContext{ctx, s.order}
		s.next, out.Release, err = t.Cursor(&s.seek)
	case s.match == nil && size > 0 && size <= 64:
		s.next, err = t.Snapshot(ctx, size)
	default:
		s.next, out.Release, err = t.Cursor(ctx)
	}
	return err
}

func (s *rowStream) open(ctx context.Context, t *table.Table, out Result, size int) (Result, error) {
	if err := s.cursor(ctx, t, &out, size); err != nil || s.next == nil && (s.order == nil || s.order.NextDirect == nil) {
		return Result{}, err
	}
	if s.order != nil {
		// A successful seek covers the entire predicate. The heap fallback
		// above still needs the ordinary filter.
		s.match = nil
		if s.meter != nil {
			s.meter.Index = s.order.IndexName()
		}
	}
	out.Next = s.rows(ctx)
	if s.meter == nil && s.scan.enabled {
		out.Scanner = s
	}
	return out, nil
}

func (s *rowStream) rows(ctx context.Context) func([]driver.Value) error {
	if s.wide != nil && len(s.projected) != len(s.fields) {
		s.projected = make([]any, len(s.fields))
	}
	s.ctx = ctx
	if s.read == nil {
		s.read = func(dest []driver.Value) error {
			if err := s.advance(s.ctx); err != nil {
				return err
			}
			return s.project(dest)
		}
	}
	return s.read
}

// Direct scans keep the index key unboxed until the destination is known.
// Next remains available for ordinary driver and engine consumers.
func (s *rowStream) NextRow() error {
	s.raw = s.raw[:0]
	if err := s.advance(s.ctx); err != nil {
		return Failure("execution", err)
	}
	return nil
}

func (s *rowStream) directValue(value *any) any {
	if s.order.DirectInt {
		// A destination such as *any may retain the key. Resume the
		// ordinary batched boxing path for the rest of this cursor.
		s.key = record.Box(s.order.IntValue, s.order.IntValid)
		if s.order.ProjectID != nil {
			s.id = s.order.IDValue
		}
		s.order.DirectInt = false
	}
	return *value
}

// Only simple columns can defer decoding to Scan. Expressions must still
// run during Next so their errors are visible even when callers skip Scan.
type scanKind uint8

const cosineDistance = "cosine_distance"

const (
	_ scanKind = iota
	scanKeyValue
	scanID
	scanBlob
	scanInteger
	scanReal
)

type scanPlan struct {
	columns [7]scanKind
	blobs   int8
	enabled bool
}

func planScan(fields []record.Expression) (p scanPlan) {
	if len(fields) == 0 || len(fields) > len(p.columns) {
		return p
	}
	for i, f := range fields {
		switch {
		case f.Name == "" || f.Kind == kindVector || f.Kind == kindJSON || f.Name == cosineDistance:
			return scanPlan{}
		case f.DirectBlob():
			p.columns[i] = scanBlob
			p.blobs++
		case f.Integer != nil:
			p.columns[i] = scanInteger
		case f.Number != nil:
			p.columns[i] = scanReal
		}
	}
	p.enabled = true
	return p
}

// Check the sign as well as the round trip. A negative int64 can round
// trip through uint64. Let database/sql report all conversion errors.
func storeInteger[T int | int8 | int16 | int32 | int64 | uint | uint8 | uint16 | uint32 | uint64](ptr *T, v int64) bool {
	n := T(v)
	if ptr == nil || int64(n) != v || (n < 0) != (v < 0) {
		return false
	}
	*ptr = n
	return true
}

func scanIntegerValue(dest any, v int64) bool {
	if ptr, ok := dest.(*int64); ok {
		return storeInteger(ptr, v)
	}
	return scanOtherInteger(dest, v)
}

func scanOtherInteger(dest any, v int64) bool {
	switch ptr := dest.(type) {
	case *int:
		return storeInteger(ptr, v)
	case *uint32:
		return storeInteger(ptr, v)
	case *uint64:
		return storeInteger(ptr, v)
	case *int32:
		return storeInteger(ptr, v)
	case *uint:
		return storeInteger(ptr, v)
	case *int8:
		return storeInteger(ptr, v)
	case *int16:
		return storeInteger(ptr, v)
	case *uint8:
		return storeInteger(ptr, v)
	case *uint16:
		return storeInteger(ptr, v)
	}
	return false
}

func (s *rowStream) ScanColumn(ctx driver.ScanContext, i int, dest any) error {
	f := &s.fields[i]
	switch s.scan.columns[i] {
	case scanKeyValue:
		if s.order.DirectInt && s.order.IntValid && scanIntegerValue(dest, s.order.IntValue) {
			return nil
		}
		return sql.ConvertAssign(ctx, dest, s.directValue(&s.key))
	case scanID:
		if id, ok := dest.(*string); ok && id != nil && s.order.DirectInt {
			*id = s.order.IDValue
			return nil
		}
		return sql.ConvertAssign(ctx, dest, s.directValue(&s.id))
	case scanInteger:
		v, ok := f.Integer(s.reader)
		if ok && scanIntegerValue(dest, v) {
			return nil
		}
		return sql.ConvertAssign(ctx, dest, record.Box(v, ok))
	case scanReal:
		v, ok := f.Number(s.reader)
		if ptr, valid := dest.(*float64); valid && ptr != nil && ok {
			*ptr = v
			return nil
		}
		return sql.ConvertAssign(ctx, dest, record.Box(v, ok))
	case scanBlob:
		return s.scanBlob(ctx, i, dest)
	default:
		return sql.ConvertAssign(ctx, dest, f.Value(s.reader))
	}
}

func (s *rowStream) scanBlob(ctx driver.ScanContext, i int, dest any) error {
	name := s.fields[i].Name
	if ptr, ok := dest.(*[]byte); ok && ptr != nil {
		data, valid := s.reader.Get[codec.Blob](name)
		if !valid {
			*ptr = nil
			return nil
		}
		*ptr = append([]byte{}, data.Bytes...)
		return nil
	}
	if ptr, ok := dest.(*sql.RawBytes); ok && ptr != nil {
		data, valid := s.reader.Get[codec.Blob](name)
		switch {
		case !valid:
			*ptr = nil
		case data.Private && s.scan.blobs == 1:
			raw := data.Bytes
			*ptr = raw[:len(raw):len(raw)]
		default:
			// Keep shared storage immutable, even if the caller edits RawBytes.
			if s.raw == nil {
				s.raw = []byte{}
			}
			start := len(s.raw)
			s.raw = append(s.raw, data.Bytes...)
			*ptr = s.raw[start:len(s.raw):len(s.raw)]
		}
		return nil
	}
	return sql.ConvertAssign(ctx, dest, s.blob(i, name))
}

func (s *rowStream) project(dest []driver.Value) error {
	if s.wide != nil {
		s.reader.Project(s.wide.columns, s.projected)
		for _, i := range s.wide.blobs {
			s.projected[i] = s.blob(i, s.fields[i].Name)
		}
		if s.wide.id >= 0 {
			s.projected[s.wide.id] = s.reader.ID()
		}
		for i, v := range s.projected {
			dest[i] = v
		}
	} else {
		for i, f := range s.fields {
			switch {
			case s.order != nil && f.Name == s.order.Field:
				dest[i] = s.directValue(&s.key)
			case s.order != nil && f.Name == "_id":
				dest[i] = s.directValue(&s.id)
			case f.DirectBlob():
				dest[i] = s.blob(i, f.Name)
			default:
				dest[i] = f.Value(s.reader)
			}
		}
	}
	if err := s.evalErr; err != nil {
		return err
	}
	if s.meter != nil {
		return budget.Measure(s.meter, dest)
	}
	return nil
}

// database/sql borrows driver bytes until Next. Reuse a private slice and
// its boxed header for equal-sized values. Never expose a block's bytes.
func (s *rowStream) blob(i int, name string) any {
	data, ok := s.reader.Get[codec.Blob](name)
	if !ok {
		return nil
	}
	raw := data.Bytes
	// A single BLOB cannot alias a sibling BLOB. Limit the
	// borrowed slice to this value, including its capacity.
	if data.Private && (len(s.fields) == 1 || s.scan.blobs == 1) && len(raw) > 0 {
		if prev, ok := s.borrowed.([]byte); !ok || len(prev) != len(raw) || &prev[0] != &raw[0] {
			s.borrowed = raw[:len(raw):len(raw)]
		}
		return s.borrowed
	}
	if len(s.values) != 2*len(s.fields) {
		s.values = make([]any, 2*len(s.fields))
	}
	// Keep two boxed lengths for alternating payload sizes. Both
	// headers can share storage because Next ends the previous borrow.
	i *= 2
	buf, ok := s.values[i].([]byte)
	if ok && len(buf) == len(raw) {
		copy(buf, raw)
		return s.values[i]
	}
	prev, valid := s.values[i+1].([]byte)
	if valid && len(prev) == len(raw) {
		copy(prev, raw)
		s.values[i], s.values[i+1] = s.values[i+1], s.values[i]
		return s.values[i]
	}
	if cap(prev) > cap(buf) {
		buf = prev
	}
	if buf == nil || cap(buf) < len(raw) {
		buf = make([]byte, len(raw))
	}
	buf = buf[:len(raw)]
	copy(buf, raw)
	s.values[i+1], s.values[i] = s.values[i], buf
	return s.values[i]
}

func (s *rowStream) advance(ctx context.Context) error {
	for s.limit > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}
		if s.order != nil && s.order.NextDirect != nil {
			if !s.order.NextDirect() {
				break
			}
			s.limit--
			return nil
		}
		row, ok := s.next()
		if !ok {
			break
		}
		matched, err := s.accept(s.reader, &row)
		switch {
		case err != nil:
			return err
		case !matched:
			continue
		case s.offset > 0:
			s.offset--
		default:
			s.limit--
			return nil
		}
	}
	return io.EOF
}

// Short projections use the individual SIMD field readers. Wide projections
// with distinct column names can dispatch all cells in one pass.
type widePlan struct {
	blobs   []int
	columns map[string]int
	id      int
}

func planWide(fields []record.Expression) *widePlan {
	if len(fields) < 8 {
		return nil
	}
	p := &widePlan{columns: make(map[string]int, len(fields)), id: -1}
	for i, f := range fields {
		if f.Name == "_id" {
			if p.id >= 0 {
				return nil
			}
			p.id = i
			continue
		}
		if _, dup := p.columns[f.Name]; dup || f.Name == "" || f.Name == cosineDistance || f.Kind == kindJSON {
			return nil
		}
		if f.Kind == "blob" {
			p.blobs = append(p.blobs, i)
			p.columns[f.Name] = -1 // Skip owned conversion in RowReader.Project.
		} else {
			p.columns[f.Name] = i
		}
	}
	return p
}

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
	driverRows
	*binder
	ctx           context.Context
	read          func([]driver.Value) error
	order         *column.Seek
	request       column.Seek
	scratch       any
	borrowed      any
	fields        []record.Expression
	limit, offset int
	next          func() bool
	scan          scanPlan
	blobs         []blobBuffer
	projected     []any
}

func (b *binder) streamFor(plan *selection) *rowStream {
	var s *rowStream
	if b.execution == nil {
		s = new(rowStream)
	} else {
		s = &b.execution.stream
	}
	s.binder = b
	s.scan = plan.direct
	s.fields, s.order = plan.fields, plan.order
	s.limit, s.offset = plan.limit, plan.offset
	return s
}

// The execution is exclusive through Close. Keep only the reusable callback
// and bounded private scratch, never the previous cursor, context or rows.
func (s *rowStream) reset() {
	blobs := s.blobs
	if len(blobs) > 64 {
		blobs = nil
	}
	budget := 64 << 10
	for i := range blobs {
		if n := cap(blobs[i].data); n > budget {
			blobs[i] = blobBuffer{}
		} else {
			budget -= n
		}
	}
	projected := s.projected
	if len(projected) > 128 {
		projected = nil
	}
	clear(projected)
	*s = rowStream{scratch: s.scratch, blobs: blobs, read: s.read, projected: projected}
}

// Ordered and sequential scans advance the same reader in place. A short
// snapshot is sufficient only when no predicate can reject its rows.
func (s *rowStream) cursor(ctx context.Context, t *table.Table, size int) (func(), error) {
	q := s.order
	if q != nil {
		q.Offset, q.Limit = &s.offset, s.limit
		if !s.scan.covered || s.meter != nil {
			q.Reader = s.reader
		}
	} else {
		q = &s.request
		q.Reader = s.reader
		if s.match == nil && size <= 64 {
			q.Limit = size
		}
	}
	q.Context, q.Scratch = ctx, s.scratch
	_, release, err := t.Cursor(q)
	s.next, s.scratch = q.NextDirect, q.Scratch
	return release, err
}

func (s *rowStream) open(ctx context.Context, t *table.Table, out Result, size int) (Result, error) {
	release, err := s.cursor(ctx, t, size)
	if err != nil || s.next == nil {
		return Result{}, err
	}
	out.Release = release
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
		out.Cursor = s
	} else {
		out.Cursor = &s.driverRows
	}
	return out, nil
}

func (s *rowStream) rows(ctx context.Context) func([]driver.Value) error {
	if s.scan.wide != nil && len(s.projected) != len(s.fields) {
		s.projected = make([]any, len(s.fields))
	}
	s.ctx = ctx
	if s.read == nil {
		s.read = func(dest []driver.Value) error {
			if err := s.NextRow(); err != nil {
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
	for s.limit > 0 {
		switch err := s.ctx.Err(); {
		case err != nil:
			return Failure("execution", err)
		case !s.next():
			if s.request.ScanError != nil {
				return Failure("execution", s.request.ScanError)
			}
			return io.EOF
		case s.match != nil || s.meter != nil:
			matched, err := s.accept(nil)
			if err != nil {
				return Failure("execution", err)
			}
			if !matched {
				continue
			}
		}
		if s.offset > 0 {
			s.offset--
			continue
		}
		s.limit--
		return nil
	}
	return io.EOF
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
	wide    map[string]int // Positions for a single pass over a wide row.
	columns [7]scanKind
	blobs   int8
	enabled bool
	covered bool // All projected values come from the index.
}

// Short projections use individual field readers. Wide sequential scans
// decode the row once when every output names a distinct stored column.
func planScan(fields []record.Expression, key string) (p scanPlan) {
	if len(fields) > len(p.columns) {
		if key != "" {
			return p
		}
		p.wide = make(map[string]int, len(fields))
	}
	for i, f := range fields {
		switch {
		case f.Name == "" || f.Name == cosineDistance || f.Kind == kindJSON:
			return scanPlan{}
		case p.wide != nil:
			if _, dup := p.wide[f.Name]; dup {
				return scanPlan{}
			}
			p.wide[f.Name] = i
			if f.DirectBlob() || f.Name == "_id" {
				p.wide[f.Name] = -1 // Supplied by the cursor.
			}
		case f.Kind == kindVector:
			return scanPlan{}
		case f.Name == key:
			p.columns[i] = scanKeyValue
		case key != "" && f.Name == "_id":
			p.columns[i] = scanID
		case f.DirectBlob():
			p.columns[i] = scanBlob
			p.blobs++
		case f.Integer != nil:
			p.columns[i] = scanInteger
		case f.Number != nil:
			p.columns[i] = scanReal
		}
	}
	p.enabled = p.wide == nil && len(fields) != 0
	return p
}

// Check the sign as well as the round trip. A negative int64 can round
// trip through uint64. Let database/sql report all conversion errors.
func storeInteger[T int | int8 | int16 | int32 | uint | uint8 | uint16 | uint32 | uint64](ptr *T, v int64) bool {
	n := T(v)
	if ptr == nil || int64(n) != v || v < 0 && n >= 0 {
		return false
	}
	*ptr = n
	return true
}

func scanIntegerValue(dest any, v int64) bool {
	if ptr, ok := dest.(*int64); ok && ptr != nil {
		*ptr = v
		return true
	}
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
		q := s.order
		if q.KeyValid && !q.Text && scanIntegerValue(dest, q.IntValue) {
			return nil
		}
		if ptr, ok := dest.(*string); ok && ptr != nil && q.Text && q.KeyValid {
			*ptr = q.TextValue
			return nil
		}
		return sql.ConvertAssign(ctx, dest, s.order.BoxedKey())
	case scanID:
		if id, ok := dest.(*string); ok && id != nil {
			*id = s.order.ID()
			return nil
		}
		return sql.ConvertAssign(ctx, dest, s.order.BoxedID())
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
	data, valid := s.reader.Get[codec.BoundBlob](name)
	if !valid {
		return sql.ConvertAssign(ctx, dest, nil)
	}
	if ptr, ok := dest.(*[]byte); ok && ptr != nil {
		*ptr = append([]byte{}, data.Bytes...)
		return nil
	}
	if ptr, ok := dest.(*sql.RawBytes); ok && ptr != nil {
		raw := data.Bytes
		if !data.Private || s.scan.blobs != 1 || raw == nil {
			raw = s.copyBlob(i, raw).data[:len(raw)]
		}
		*ptr = raw[:len(raw):len(raw)]
		return nil
	}
	return sql.ConvertAssign(ctx, dest, s.boxBlob(i, codec.Blob(data)))
}

func (s *rowStream) project(dest []driver.Value) error {
	if s.scan.wide != nil {
		s.reader.Project(s.scan.wide, s.projected)
	}
	for i := range s.fields {
		f := &s.fields[i]
		switch {
		case s.order != nil && f.Name == s.order.Field:
			dest[i] = s.order.BoxedKey()
		case s.order != nil && f.Name == "_id":
			dest[i] = s.order.BoxedID()
		case f.DirectBlob():
			dest[i] = s.blob(i, f.Name)
		case s.scan.wide == nil:
			dest[i] = f.Value(s.reader)
		case f.Name == "_id":
			dest[i] = s.reader.ID()
		default:
			dest[i] = s.projected[i]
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
	data, ok := s.reader.Get[codec.BoundBlob](name)
	if !ok {
		return nil
	}
	return s.boxBlob(i, codec.Blob(data))
}

func (s *rowStream) boxBlob(i int, data codec.Blob) any {
	raw := data.Bytes
	// A single BLOB cannot alias a sibling BLOB. Limit the
	// borrowed slice to this value, including its capacity.
	if data.Private && (len(s.fields) == 1 || s.scan.blobs == 1) && len(raw) > 0 {
		if prev, ok := s.borrowed.([]byte); !ok || len(prev) != len(raw) || &prev[0] != &raw[0] {
			s.borrowed = raw[:len(raw):len(raw)]
		}
		return s.borrowed
	}
	buf := s.copyBlob(i, raw)
	for _, value := range buf.boxed {
		if prev, ok := value.([]byte); ok && len(prev) == len(raw) {
			return value
		}
	}
	buf.boxed[1], buf.boxed[0] = buf.boxed[0], buf.data[:len(raw):len(raw)]
	return buf.boxed[0]
}

// Each projected BLOB owns its scratch until Next. Cache two boxed lengths
// for ordinary driver reads. Direct RawBytes scans only need the bytes.
type blobBuffer struct {
	data  []byte
	boxed [2]any
}

func (s *rowStream) copyBlob(i int, raw []byte) *blobBuffer {
	if len(s.blobs) != len(s.fields) {
		s.blobs = make([]blobBuffer, len(s.fields))
	}
	buf := &s.blobs[i]
	if buf.data == nil || len(buf.data) < len(raw) {
		// A new backing array invalidates both boxed slice headers.
		*buf = blobBuffer{data: append([]byte{}, raw...)}
		buf.data = buf.data[:cap(buf.data)]
	} else {
		copy(buf.data, raw)
	}
	return buf
}

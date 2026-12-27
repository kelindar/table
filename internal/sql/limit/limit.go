package limit

import (
	"errors"
	"fmt"
	"io"
	"time"

	ast "github.com/rqlite/sql"
)

// Options applies to a pool. Nonpositive limits are disabled. Limits apply
// to SELECT, including EXPLAIN ANALYZE. They never truncate a result.
type Options struct {
	ReadOnly                              bool
	MaxAffectedRows, MaxReturningRows     int
	MaxStatementBytes, MaxExpressionDepth int
	MaxScannedRows                        int
	MaxResultRows                         int
	MaxBufferedRows                       int
	MaxResultBytes                        int64
	MaxBufferedBytes                      int64
	MaxGroups                             int
}

// Error identifies the failure stage and preserves the underlying cause.
type Error struct {
	Code         string
	Line, Column int // One-based parser position, zero when unavailable.
	Err          error
}

func (e *Error) Error() string { return e.Err.Error() }
func (e *Error) Unwrap() error { return e.Err }

func Failure(code string, err error) error {
	if err == nil || err == io.EOF {
		return err
	}
	var known *Error
	if errors.As(err, &known) {
		return err
	}
	e := &Error{Code: code, Err: err}
	var syntax *ast.Error
	if errors.As(err, &syntax) {
		e.Line, e.Column = syntax.Pos.Line, syntax.Pos.Column
	}
	return e
}

// Meter tracks query resource use. A nil meter disables accounting.
type Meter struct {
	Options                       Options
	Scanned, Matched, Returned    int
	Bytes                         int64
	Buffered, Groups, Sorted      int
	Memory, Peak                  int64
	Verbose, Observe              bool
	Index                         string
	ScanTime, SortTime, GroupTime time.Duration
}

// Start avoids reading the clock unless EXPLAIN ANALYZE VERBOSE requested
// a breakdown by stage. A nil meter disables timing as well as accounting.
func (m *Meter) Start() time.Time {
	if m != nil && m.Verbose {
		return time.Now()
	}
	return time.Time{}
}

func (m *Meter) Reserve(size int64) error {
	if m == nil {
		return nil
	}
	m.Memory += size
	m.Peak = max(m.Peak, m.Memory)
	if n := m.Options.MaxBufferedBytes; n > 0 && m.Memory > n {
		return Failure("limit", fmt.Errorf("buffer exceeds %d bytes", n))
	}
	return nil
}
func (m *Meter) Group(n int, size int64) error {
	if m == nil {
		return nil
	}
	m.Groups = n
	return m.Key(n, size)
}

// Key bounds a single set of distinct values. Nested sets such as
// COUNT(DISTINCT x) share the byte budget without changing the group count.
func (m *Meter) Key(n int, size int64) error {
	if m == nil {
		return nil
	}
	if limit := m.Options.MaxGroups; limit > 0 && n > limit {
		return Failure("limit", fmt.Errorf("query exceeds %d groups", limit))
	}
	return m.Reserve(size)
}
func (m *Meter) Scan() error {
	if m == nil {
		return nil
	}
	m.Scanned++
	if n := m.Options.MaxScannedRows; n > 0 && m.Scanned > n {
		return Failure("limit", fmt.Errorf("scan exceeds %d rows", n))
	}
	return nil
}
func (m *Meter) Buffer(rows int) error {
	if m == nil {
		return nil
	}
	m.Buffered = max(m.Buffered, rows)
	if n := m.Options.MaxBufferedRows; n > 0 && rows > n {
		return Failure("limit", fmt.Errorf("buffer exceeds %d rows", n))
	}
	return nil
}

func Measure[T any](m *Meter, row []T) error {
	m.Returned++
	if n := m.Options.MaxResultRows; n > 0 && m.Returned > n {
		return Failure("limit", fmt.Errorf("result exceeds %d rows", n))
	}
	if n := m.Options.MaxResultBytes; n > 0 || m.Verbose {
		for _, item := range row {
			m.Bytes += valueBytes(item, 8)
		}
		if n > 0 && m.Bytes > n {
			return Failure("limit", fmt.Errorf("result exceeds %d bytes", n))
		}
	}
	return nil
}

// Retain charges only the last row appended to a result.
func (m *Meter) Retain(values []any, width int) error {
	if m == nil {
		return nil
	}
	return m.Reserve(RowBytes(values[len(values)-width:]))
}

func RowBytes(row []any) int64 {
	size := int64(16 * len(row))
	for _, x := range row {
		size += valueBytes(x, 0)
	}
	return size
}

// Fixed-width scalars already fit in a buffered interface slot. Only
// result accounting charges them separately.
func valueBytes(x any, scalar int64) int64 {
	switch v := x.(type) {
	case nil:
		return 0
	case string:
		return int64(len(v))
	case []byte:
		return int64(len(v))
	case []float32:
		return int64(len(v)) * 4
	default:
		return scalar
	}
}

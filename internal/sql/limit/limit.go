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

type Meter struct {
	Options                       Options
	Scanned, Matched, Returned    int
	Bytes                         int64
	Buffered, Groups, Sorted      int
	Memory, Peak                  int64
	Verbose                       bool
	ScanTime, SortTime, GroupTime time.Duration
}

func (m *Meter) Reserve(size int64) error {
	m.Memory += size
	m.Peak = max(m.Peak, m.Memory)
	if n := m.Options.MaxBufferedBytes; n > 0 && m.Memory > n {
		return Failure("limit", fmt.Errorf("buffer exceeds %d bytes", n))
	}
	return nil
}
func (m *Meter) Group(n int, size int64) error {
	m.Groups = n
	if limit := m.Options.MaxGroups; limit > 0 && n > limit {
		return Failure("limit", fmt.Errorf("query exceeds %d groups", limit))
	}
	return m.Reserve(size)
}
func (m *Meter) Scan() error {
	m.Scanned++
	if n := m.Options.MaxScannedRows; n > 0 && m.Scanned > n {
		return Failure("limit", fmt.Errorf("scan exceeds %d rows", n))
	}
	return nil
}
func (m *Meter) Buffer(rows int) error {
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
			switch v := any(item).(type) {
			case nil:
			case string:
				m.Bytes += int64(len(v))
			case []byte:
				m.Bytes += int64(len(v))
			case []float32:
				m.Bytes += int64(len(v)) * 4
			default:
				m.Bytes += 8
			}
		}
		if n > 0 && m.Bytes > n {
			return Failure("limit", fmt.Errorf("result exceeds %d bytes", n))
		}
	}
	return nil
}

func RowBytes(row []any) int64 {
	size := int64(16 * len(row))
	for _, x := range row {
		switch v := x.(type) {
		case string:
			size += int64(len(v))
		case []byte:
			size += int64(len(v))
		case []float32:
			size += int64(len(v)) * 4
		}
	}
	return size
}

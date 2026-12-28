package sql

import (
	"database/sql/driver"
	"encoding/json"
	"io"
	"reflect"
	"time"

	engine "github.com/kelindar/table/internal/sql"
	"github.com/kelindar/table/internal/sql/record"
)

type directRows struct {
	rows
	record.ColumnScanner
}

var _ driver.RowsColumnScanner = (*directRows)(nil)

type rows struct {
	columns, kinds []string
	values         []any
	next           func([]driver.Value) error
	release        func()
	statement      *engine.Statement
}

func (r *rows) Columns() []string { return r.columns }
func (r *rows) Close() error {
	r.values = nil
	r.next = nil
	if r.release != nil {
		r.release()
		r.release = nil
	}
	return nil
}
func (r *rows) Next(dest []driver.Value) error {
	if r.next != nil {
		if err := r.next(dest); err != nil {
			return engine.Failure("execution", err)
		}
	} else {
		if len(r.values) == 0 {
			return io.EOF
		}
		width := len(r.columns)
		for i, v := range r.values[:width] {
			dest[i] = v
		}
		clear(r.values[:width])
		r.values = r.values[width:]
	}
	for i, v := range dest {
		if vec, ok := v.([]float32); ok {
			data, err := json.Marshal(vec)
			if err != nil {
				return err
			}
			dest[i] = data
		}
	}
	return nil
}

// Keep the SQL type and the Go value returned by Next in one place.
func (r *rows) columnType(i int) (string, reflect.Type) {
	if len(r.kinds) == 0 { // SHOW, DESCRIBE and EXPLAIN
		return "TEXT", reflect.TypeFor[string]()
	}
	switch r.kinds[i] {
	case "number":
		return "REAL", reflect.TypeFor[float64]()
	case "date":
		return "DATETIME", reflect.TypeFor[time.Time]()
	case "integer":
		return "INTEGER", reflect.TypeFor[int64]()
	case "text":
		return "TEXT", reflect.TypeFor[string]()
	case "boolean":
		return "BOOLEAN", reflect.TypeFor[bool]()
	case "blob":
		return "BLOB", reflect.TypeFor[[]byte]()
	case "json":
		return "JSON", reflect.TypeFor[[]byte]()
	case "vector":
		return "VECTOR", reflect.TypeFor[[]byte]()
	}
	return "", reflect.TypeFor[any]()
}

func (r *rows) ColumnTypeDatabaseTypeName(i int) string {
	name, _ := r.columnType(i)
	return name
}

// Expressions and optional fields may return NULL.
func (r *rows) ColumnTypeNullable(i int) (bool, bool) {
	if i < 0 || i >= len(r.columns) || len(r.kinds) == 0 {
		return false, false
	}
	return r.statement.Nullable(i, len(r.columns))
}

func (r *rows) ColumnTypeScanType(i int) reflect.Type {
	_, typ := r.columnType(i)
	return typ
}

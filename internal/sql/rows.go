package sql

import (
	"database/sql/driver"
	"encoding/json"
	"io"
	"reflect"
	"time"
)

// Rows exposes the direct stream itself for the lifetime of a database/sql query.
// Buffered results and expression projections use ordinary driver rows.
func (s *Statement) Rows(r Result) driver.Rows {
	rows := driverRows{columns: r.Columns, kinds: r.Kinds, values: r.Values, next: r.Next, release: r.Release, statement: s}
	switch cursor := r.Cursor.(type) {
	case *rowStream:
		cursor.driverRows = rows
	case *driverRows:
		*cursor = rows
	default:
		return new(rows)
	}
	return r.Cursor
}

type driverRows struct {
	columns, kinds []string
	values         []any
	next           func([]driver.Value) error
	release        func()
	statement      *Statement
}

func (r *driverRows) Columns() []string { return r.columns }
func (r *driverRows) Close() error {
	release := r.release
	*r = driverRows{}
	if release != nil {
		release()
	}
	return nil
}
func (r *driverRows) Next(dest []driver.Value) error {
	if r.next != nil {
		if err := r.next(dest); err != nil {
			return Failure("execution", err)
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
func (r *driverRows) columnType(i int) (string, reflect.Type) {
	if len(r.kinds) == 0 { // SHOW, DESCRIBE and EXPLAIN
		return plainText, reflect.TypeFor[string]()
	}
	switch r.kinds[i] {
	case kindNumber:
		return plainReal, reflect.TypeFor[float64]()
	case "date":
		return "DATETIME", reflect.TypeFor[time.Time]()
	case kindInteger:
		return plainInteger, reflect.TypeFor[int64]()
	case kindText:
		return plainText, reflect.TypeFor[string]()
	case kindBool:
		return "BOOLEAN", reflect.TypeFor[bool]()
	case "blob":
		return "BLOB", reflect.TypeFor[[]byte]()
	case kindJSON:
		return "JSON", reflect.TypeFor[[]byte]()
	case kindVector:
		return "VECTOR", reflect.TypeFor[[]byte]()
	}
	return "", reflect.TypeFor[any]()
}

func (r *driverRows) ColumnTypeDatabaseTypeName(i int) string {
	name, _ := r.columnType(i)
	return name
}

// Expressions and optional fields may return NULL.
func (r *driverRows) ColumnTypeNullable(i int) (bool, bool) {
	if i < 0 || i >= len(r.columns) || len(r.kinds) == 0 {
		return false, false
	}
	return r.statement.Nullable(i, len(r.columns))
}

func (r *driverRows) ColumnTypeScanType(i int) reflect.Type {
	_, typ := r.columnType(i)
	return typ
}

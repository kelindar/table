package sql

import (
	"database/sql/driver"
	"encoding/json"
	"io"
	"reflect"
	"time"

	engine "github.com/kelindar/table/internal/sql"
)

type rows struct {
	result    engine.Result
	statement *engine.Statement
}

func (r *rows) Columns() []string { return r.result.Columns }
func (r *rows) Close() error {
	r.result.Values = nil
	r.result.Next = nil
	if r.result.Release != nil {
		r.result.Release()
		r.result.Release = nil
	}
	return nil
}
func (r *rows) Next(dest []driver.Value) error {
	if r.result.Next != nil {
		if err := r.result.Next(dest); err != nil {
			return engine.Failure("execution", err)
		}
	} else {
		if len(r.result.Values) == 0 {
			return io.EOF
		}
		width := len(r.result.Columns)
		for i, v := range r.result.Values[:width] {
			dest[i] = v
		}
		clear(r.result.Values[:width])
		r.result.Values = r.result.Values[width:]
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

func (r *rows) ColumnTypeDatabaseTypeName(i int) string {
	if len(r.result.Kinds) == 0 {
		return "TEXT"
	} // SHOW, DESCRIBE and EXPLAIN
	switch r.result.Kinds[i] {
	case "number":
		return "REAL"
	case "date":
		return "DATETIME"
	case "integer":
		return "INTEGER"
	case "text":
		return "TEXT"
	case "boolean":
		return "BOOLEAN"
	case "blob":
		return "BLOB"
	case "json":
		return "JSON"
	case "vector":
		return "VECTOR"
	}
	return ""
}

// Expressions and optional fields may return NULL.
func (r *rows) ColumnTypeNullable(i int) (bool, bool) {
	if i < 0 || i >= len(r.result.Columns) || len(r.result.Kinds) == 0 {
		return false, false
	}
	return r.statement.Nullable(i, len(r.result.Columns))
}

func (r *rows) ColumnTypeScanType(i int) reflect.Type {
	switch r.ColumnTypeDatabaseTypeName(i) {
	case "TEXT":
		return reflect.TypeFor[string]()
	case "INTEGER":
		return reflect.TypeFor[int64]()
	case "REAL":
		return reflect.TypeFor[float64]()
	case "BOOLEAN":
		return reflect.TypeFor[bool]()
	case "DATETIME":
		return reflect.TypeFor[time.Time]()
	case "JSON", "BLOB", "VECTOR":
		return reflect.TypeFor[[]byte]()
	}
	return reflect.TypeFor[any]()
}

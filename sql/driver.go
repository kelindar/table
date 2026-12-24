// Package sql registers the "table" database/sql driver for S3-backed tables.
package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"time"

	"github.com/kelindar/table"
	engine "github.com/kelindar/table/internal/sql"
)

func init() { sql.Register("table", transport{}) }

// Open borrows store for the lifetime of the returned pool. Close the pool
// before closing store. Closing the pool never closes the borrowed store.
func Open(store *table.Store) *sql.DB {
	return sql.OpenDB(&connector{engine: &engine.Engine{Store: store}})
}

type transport struct{}

func (transport) OpenConnector(dsn string) (driver.Connector, error) {
	store, err := table.New(dsn)
	if err != nil {
		return nil, err
	}
	return &connector{engine: &engine.Engine{Store: store}, owned: true}, nil
}

func (d transport) Open(dsn string) (driver.Conn, error) {
	c, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return &conn{connector: c.(*connector), standalone: true}, nil
}

type connector struct {
	engine *engine.Engine
	owned  bool
}

func (c *connector) Driver() driver.Driver { return transport{} }
func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.engine.Store == nil {
		return nil, errors.New("table: nil store")
	}
	return &conn{connector: c}, nil
}

func (c *connector) Close() error {
	if c.owned {
		return c.engine.Store.Close(context.Background())
	}
	return nil
}

type conn struct {
	connector  *connector
	standalone bool
}

func (c *conn) Close() error {
	if c.standalone {
		return c.connector.Close()
	}
	return nil
}
func (c *conn) Begin() (driver.Tx, error) { return nil, errors.New("table: transactions unsupported") }
func (c *conn) Prepare(query string) (driver.Stmt, error) {
	s, err := engine.Parse(query)
	if err != nil {
		return nil, err
	}
	s.Prepare()
	return &stmt{engine: c.connector.engine, sql: s}, nil
}

// Execute one-off queries directly so database/sql need not prepare and
// track a temporary statement on the connection.
func (c *conn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	parsed, err := engine.Parse(query)
	if err != nil {
		return nil, err
	}
	s := stmt{engine: c.connector.engine, sql: parsed}
	return s.QueryContext(ctx, args)
}

func (c *conn) CheckNamedValue(v *driver.NamedValue) error {
	if v.Name != "" {
		return errors.New("table: use positional ? parameters")
	}
	if _, ok := v.Value.([]float32); ok {
		return nil
	}
	return driver.ErrSkip
}

type stmt struct {
	engine *engine.Engine
	sql    engine.Statement
}

func (s *stmt) Close() error  { return nil }
func (s *stmt) NumInput() int { return -1 }
func (s *stmt) Exec(args []driver.Value) (driver.Result, error) {
	return s.ExecContext(context.Background(), values(args))
}
func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.QueryContext(context.Background(), values(args))
}
func values(args []driver.Value) []driver.NamedValue {
	v := make([]driver.NamedValue, len(args))
	for i, a := range args {
		v[i] = driver.NamedValue{Ordinal: i + 1, Value: a}
	}
	return v
}
func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	r, err := s.sql.Run(ctx, s.engine, args, false)
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(r.Affected), nil
}
func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	r, err := s.sql.Run(ctx, s.engine, args, true)
	if err != nil {
		return nil, err
	}
	return &rows{result: r}, nil
}

type rows struct{ result engine.Result }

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
			return err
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

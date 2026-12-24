// Package sql registers the "table" database/sql driver for S3-backed tables.
package sql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"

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
	return s.exec(context.Background(), values(args))
}
func (s *stmt) Query(args []driver.Value) (driver.Rows, error) {
	return s.query(context.Background(), values(args))
}
func values(args []driver.Value) []any {
	v := make([]any, len(args))
	for i, a := range args {
		v[i] = a
	}
	return v
}
func named(args []driver.NamedValue) []any {
	v := make([]any, len(args))
	for i, a := range args {
		v[i] = a.Value
	}
	return v
}
func (s *stmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	return s.exec(ctx, named(args))
}
func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	return s.query(ctx, named(args))
}
func (s *stmt) exec(ctx context.Context, args []any) (driver.Result, error) {
	r, err := s.sql.Run(ctx, s.engine, args, false)
	if err != nil {
		return nil, err
	}
	return driver.RowsAffected(r.Affected), nil
}
func (s *stmt) query(ctx context.Context, args []any) (driver.Rows, error) {
	r, err := s.sql.Run(ctx, s.engine, args, true)
	if err != nil {
		return nil, err
	}
	return &rows{result: r}, nil
}

type rows struct{ result engine.Result }

func (r *rows) Columns() []string { return r.result.Columns }
func (r *rows) Close() error      { r.result.Values = nil; return nil }
func (r *rows) Next(dest []driver.Value) error {
	if len(r.result.Values) == 0 {
		return io.EOF
	}
	width := len(r.result.Columns)
	for i, v := range r.result.Values[:width] {
		if vector, ok := v.([]float32); ok {
			data, err := json.Marshal(vector)
			if err != nil {
				return err
			}
			v = data
		}
		dest[i] = v
	}
	clear(r.result.Values[:width])
	r.result.Values = r.result.Values[width:]
	return nil
}

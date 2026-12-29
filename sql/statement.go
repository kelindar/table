package sql

import (
	"context"
	"database/sql/driver"

	engine "github.com/kelindar/table/internal/sql"
)

type stmt struct {
	engine *engine.Engine
	*prepared
}

func (s *stmt) Close() error  { return nil }
func (s *stmt) NumInput() int { return s.sql.NumInput() }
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
		return nil, engine.Failure("execution", err)
	}
	return driver.RowsAffected(r.Affected), nil
}
func (s *stmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	r, err := s.sql.Run(ctx, s.engine, args, true)
	if err != nil {
		return nil, engine.Failure("execution", err)
	}
	return s.sql.Rows(r), nil
}

package eventstore

import (
	"context"
	"database/sql"
)

// Querier is what the package needs from a connection: *sql.DB, *sql.Tx and
// *sql.Conn satisfy it, as do the connection pools of most ORMs built on
// database/sql (for example GORM's Statement.ConnPool).
type Querier interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

var (
	_ Querier = (*sql.DB)(nil)
	_ Querier = (*sql.Tx)(nil)
	_ Querier = (*sql.Conn)(nil)
)

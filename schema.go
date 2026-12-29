package eventstore

import (
	"context"
	_ "embed"
)

// Schema is the SQL that creates the events table, its indexes and the
// append-only triggers. It is idempotent and needs PostgreSQL 14 or newer.
// Copy it into your migrations, or run it with Migrate.
//
//go:embed schema.sql
var Schema string

// Migrate creates the events table, its indexes and triggers if they are
// missing.
func Migrate(ctx context.Context, db Querier) error {
	_, err := db.ExecContext(ctx, Schema)
	return err
}

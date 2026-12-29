package eventstore_test

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"net/url"
	"os"
	"testing"

	eventstore "github.com/foolsparadisede/go-eventstore"

	_ "github.com/lib/pq"
)

// testDB returns a database whose search path is a fresh schema holding the
// events table. Integration tests run only when EVENTSTORE_TEST_DATABASE_URL
// names a PostgreSQL database, such as
// postgres://postgres:password@localhost:5432/eventstore_test?sslmode=disable.
func testDB(t *testing.T) *sql.DB {
	t.Helper()
	base := os.Getenv("EVENTSTORE_TEST_DATABASE_URL")
	if base == "" {
		t.Skip("set EVENTSTORE_TEST_DATABASE_URL to run integration tests")
	}
	suffix := make([]byte, 6)
	_, _ = rand.Read(suffix)
	schema := "eventstore_test_" + hex.EncodeToString(suffix)

	admin := open(t, base)
	if _, err := admin.Exec(`CREATE SCHEMA "` + schema + `"`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = admin.Exec(`DROP SCHEMA "` + schema + `" CASCADE`) })

	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db := open(t, u.String())
	if err := eventstore.Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	return db
}

func open(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func begin(t *testing.T, db *sql.DB) *sql.Tx {
	t.Helper()
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	return tx
}

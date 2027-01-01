# go-eventstore

Event sourcing on PostgreSQL for Go, with `database/sql` and
[`lib/pq`](https://github.com/lib/pq).

- **One append-only `events` table** is the only domain state. Triggers reject
  `UPDATE`, `DELETE` and `TRUNCATE`, so the log doubles as an audit log.
- **Streams** (`order`/`42`) with consecutive versions, serialized by
  transaction-scoped advisory locks.
- **Metadata** on every event: actor, source, correlation and causation, taken
  from the `context.Context`.
- **Reactors** run inside the appending transaction (follow-up events, work
  queues).
- **In-memory views** replayed at startup and kept current. The store reads
  the log in commit order (`tx_id < pg_snapshot_xmin(...)`), so it never skips
  an event, however concurrent transactions interleave.
- **Audit queries** with filters and cursor paging.

Requires PostgreSQL 14+ and Go 1.25+.

## Install

```sh
go get github.com/foolsparadisede/go-eventstore@latest
```

## Schema

Run `eventstore.Migrate(ctx, db)` at startup, or copy `schema.sql`
(also available as `eventstore.Schema`) into your migrations. Add expression
indexes for the lookups your commands run, for example:

```sql
CREATE INDEX events_user_email ON events ((data ->> 'email')) WHERE stream_type = 'user';
```

## Usage

```go
import (
	"database/sql"

	eventstore "github.com/foolsparadisede/go-eventstore"
	_ "github.com/lib/pq"
)

const StreamAccount = "account"

type Deposited struct {
	Amount int `json:"amount"`
}

// Account is command-side state folded from one stream.
type Account struct{ Balance int }

func (a *Account) Apply(e eventstore.Event) error {
	if e.Type == "Deposited" {
		var d Deposited
		if err := e.Decode(&d); err != nil {
			return err
		}
		a.Balance += d.Amount
	}
	return nil
}

// Balances is a query-side view over all accounts.
type Balances struct{ byID map[string]int }

func (b *Balances) Apply(e eventstore.Event) error {
	if e.StreamType == StreamAccount && e.Type == "Deposited" {
		var d Deposited
		if err := e.Decode(&d); err != nil {
			return err
		}
		b.byID[e.StreamID] += d.Amount
	}
	return nil
}

func init() {
	eventstore.RegisterStream(StreamAccount)
	eventstore.RegisterView("balances", func() eventstore.View { return &Balances{byID: map[string]int{}} })
	eventstore.SetDefaultActor(eventstore.Actor{Type: eventstore.ActorSystem, ID: "my-service"})
}

// Deposit is a command: lock, load, fold, decide, append — in one transaction.
func Deposit(ctx context.Context, db *sql.DB, id string, amount int) error {
	return eventstore.InTx(ctx, db, func(tx *sql.Tx) error {
		if err := eventstore.LockStream(ctx, tx, StreamAccount, id); err != nil {
			return err
		}
		events, err := eventstore.Load(ctx, tx, StreamAccount, id)
		if err != nil {
			return err
		}
		var acc Account
		if err := eventstore.Fold(&acc, events); err != nil {
			return err
		}
		if acc.Balance+amount > 1_000_000 {
			return errors.New("limit exceeded")
		}
		_, err = eventstore.Append(ctx, tx, StreamAccount, id, eventstore.New("Deposited", Deposited{amount}))
		return err
	})
}

func main() {
	db, _ := sql.Open("postgres", os.Getenv("DATABASE_URL"))
	ctx := context.Background()
	if err := eventstore.Migrate(ctx, db); err != nil { ... }

	store, err := eventstore.Open(ctx, db) // replays the log into every view
	if err != nil { ... }
	go store.Run(ctx, time.Second)         // follows events from other processes

	ctx = eventstore.WithActor(ctx, eventstore.Actor{Type: eventstore.ActorUser, ID: "u1"})
	err = store.SyncAfter(ctx, Deposit(ctx, db, "42", 10)) // wait for own events

	store.Read(func() {
		fmt.Println(eventstore.ViewOf[*Balances](store, "balances").byID["42"])
	})
}
```

### Rules for views

`View.Apply` receives every event of every stream exactly once, in stream
order, under the store's write lock: it must not block or query the database.
Read views only inside `Store.Read`, which gives a consistent snapshot of all
views.

### Using it with an ORM

Any connection implementing `Querier` (`ExecContext`, `QueryContext`,
`QueryRowContext`) works — `*sql.DB`, `*sql.Tx`, `*sql.Conn`, or for GORM
`tx.Statement.ConnPool` inside a transaction. A `*sql.DB` passed to `Append` is
wrapped in its own transaction; anything else must already be one.

### Audit queries

```go
events, err := eventstore.List(ctx, db, eventstore.Filter{
	ActorID:   "u1",
	Condition: "data->>'orderId' = $1", Args: []any{"42"}, // extra SQL, own placeholders
	Before:    cursor, Limit: 50,
})
```

## Tests

Integration tests need a PostgreSQL database; each test uses its own schema.

```sh
EVENTSTORE_TEST_DATABASE_URL='postgres://postgres:password@localhost:5432/eventstore_test?sslmode=disable' go test -race ./...
```

## Benchmarks

`benchmark_test.go` measures replay (`Open`), `Load`, `StreamIDs`, `List`,
`Sync`, appends (single, batched, concurrent, contended) and a whole command
against a log of `EVENTSTORE_BENCH_EVENTS` events (default 1,000,000), seeded
once per run in its own schema:

```sh
EVENTSTORE_TEST_DATABASE_URL='…' go test -run '^$' -bench . -benchmem
```

On pull requests, CI runs `.github/bench-compare.sh`, which runs the same
benchmarks against the base commit and the head on one runner and fails when
[benchstat](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat) reports a
significant regression: sec/op above +20%, or B/op or allocs/op above +10%.
Run it locally with benchstat on `PATH`:

```sh
EVENTSTORE_TEST_DATABASE_URL='…' .github/bench-compare.sh origin/main
```

## License

[GNU Lesser General Public License v2.1](LICENSE) (`LGPL-2.1-or-later`).

// Package eventstore is event sourcing on PostgreSQL with database/sql.
//
// Every domain fact is an immutable event in one append-only table, events,
// which is the only domain state. Events belong to streams (a stream type and
// ID, such as "order"/"42") and carry metadata about who caused them.
//
// Commands lock the stream they decide on (LockStream), Load and Fold its
// events into state, check invariants and Append new events, all in one
// transaction. Reactors run inside that transaction for every appended event,
// to append follow-up events or maintain process tables.
//
// Queries read in-memory views. Open replays the whole log into every
// registered View; Store.Run follows new events and Store.Sync waits for a
// command's own events. The store reads the log in commit order, using
// transaction IDs, so it never skips an event whatever order concurrent
// transactions commit in, and applies each stream's events in version order.
//
// Stream types, reactors and views are declared on a Registry. The
// package-level functions use Default; use NewRegistry for tests or several
// independent models in one process.
//
// The package uses the github.com/lib/pq driver for array parameters, but
// works with any database/sql PostgreSQL driver, and with ORMs whose
// connections implement Querier. Create the table with Migrate or copy
// Schema into your migrations; it needs PostgreSQL 14 or newer.
package eventstore

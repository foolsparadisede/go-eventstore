package eventstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// ErrUnknownStream reports an append to a stream type that was not registered.
var ErrUnknownStream = errors.New("eventstore: unknown stream type")

func lockKey(streamType, streamID string) string { return streamType + ":" + streamID }

// LockStream serializes writers of one stream until the transaction ends.
// Append takes it too; commands take it before loading the stream they decide
// on. Advisory locks do not assign a transaction ID, so holding one does not
// delay the projection of other transactions' events. tx must be a
// transaction.
func LockStream(ctx context.Context, tx Querier, streamType, streamID string) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", lockKey(streamType, streamID))
	return err
}

// LockStreamShared lets several transactions rely on a stream not changing,
// while writers (LockStream, Append) wait for them.
func LockStreamShared(ctx context.Context, tx Querier, streamType, streamID string) error {
	_, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock_shared(hashtextextended($1, 0))", lockKey(streamType, streamID))
	return err
}

// TryLockStream takes the stream lock only if it is free, for workers that
// must not wait on a lock while holding row locks of their own.
func TryLockStream(ctx context.Context, tx Querier, streamType, streamID string) (bool, error) {
	var locked bool
	err := tx.QueryRowContext(ctx, "SELECT pg_try_advisory_xact_lock(hashtextextended($1, 0))", lockKey(streamType, streamID)).Scan(&locked)
	return locked, err
}

// Append stores events at the end of a stream using the Default registry.
func Append(ctx context.Context, tx Querier, streamType, streamID string, events ...Pending) ([]Event, error) {
	return Default.Append(ctx, tx, streamType, streamID, events...)
}

// Append stores events at the end of a stream and runs the registry's
// reactors. tx must be a transaction, except that a *sql.DB is wrapped in one
// of its own. ctx supplies the metadata (see WithActor).
func (r *Registry) Append(ctx context.Context, tx Querier, streamType, streamID string, events ...Pending) ([]Event, error) {
	if len(events) == 0 {
		return nil, nil
	}
	if streamType == "" || streamID == "" {
		return nil, errors.New("eventstore: stream type and ID are required")
	}
	if !r.knownStream(streamType) {
		return nil, fmt.Errorf("%w %q", ErrUnknownStream, streamType)
	}
	// Locks and the version read are only meaningful inside a transaction.
	if db, ok := tx.(*sql.DB); ok {
		var stored []Event
		err := InTx(ctx, db, func(tx *sql.Tx) error {
			var err error
			stored, err = r.Append(ctx, tx, streamType, streamID, events...)
			return err
		})
		return stored, err
	}
	meta := r.Metadata(ctx)
	if err := LockStream(ctx, tx, streamType, streamID); err != nil {
		return nil, err
	}
	var version int64
	if err := tx.QueryRowContext(ctx, "SELECT COALESCE(MAX(version), 0) FROM events WHERE stream_type = $1 AND stream_id = $2",
		streamType, streamID).Scan(&version); err != nil {
		return nil, err
	}
	rawMeta, err := json.Marshal(meta)
	if err != nil {
		return nil, err
	}
	stored := make([]Event, 0, len(events))
	for _, p := range events {
		data, err := json.Marshal(p.Data)
		if err != nil {
			return nil, fmt.Errorf("encode %s: %w", p.Type, err)
		}
		if string(data) == "null" {
			data = []byte("{}")
		}
		schema := p.SchemaVersion
		if schema == 0 {
			schema = 1
		}
		version++
		e := Event{StreamType: streamType, StreamID: streamID, Version: version, Type: p.Type, SchemaVersion: schema, Data: data, Metadata: meta}
		var occurred time.Time
		if err := tx.QueryRowContext(ctx, `INSERT INTO events (stream_type, stream_id, version, type, schema_version, data, metadata)
			VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb) RETURNING position, occurred_at`,
			streamType, streamID, version, p.Type, schema, string(data), string(rawMeta)).Scan(&e.Position, &occurred); err != nil {
			return nil, fmt.Errorf("append %s: %w", p.Type, err)
		}
		e.OccurredAt = occurred.UTC()
		stored = append(stored, e)
	}
	// Reactors see the stream's new events only after all of them are stored.
	reactors := r.currentReactors()
	for _, e := range stored {
		for _, react := range reactors {
			if err := react(ctx, tx, e); err != nil {
				return nil, fmt.Errorf("react to %s: %w", e.Type, err)
			}
		}
	}
	return stored, nil
}

// InTx runs fn in a transaction that commits if fn returns nil and rolls back
// otherwise.
func InTx(ctx context.Context, db *sql.DB, fn func(tx *sql.Tx) error) (err error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

package eventstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strconv"
	"time"
)

const selectEvents = `SELECT position, tx_id::text, stream_type, stream_id, version, type, schema_version,
	data::text, metadata::text, occurred_at FROM events`

// scan reads rows of selectEvents; txs, if not nil, receives each event's
// transaction ID.
func scan(rows *sql.Rows, txs *[]uint64) ([]Event, error) {
	defer rows.Close()
	var events []Event
	for rows.Next() {
		var e Event
		var tx, data, meta string
		var occurred time.Time
		if err := rows.Scan(&e.Position, &tx, &e.StreamType, &e.StreamID, &e.Version, &e.Type, &e.SchemaVersion,
			&data, &meta, &occurred); err != nil {
			return nil, err
		}
		e.Data, e.OccurredAt = json.RawMessage(data), occurred.UTC()
		if err := json.Unmarshal([]byte(meta), &e.Metadata); err != nil {
			return nil, fmt.Errorf("decode metadata of event %d: %w", e.Position, err)
		}
		if txs != nil {
			id, err := strconv.ParseUint(tx, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("event %d has invalid transaction ID %q", e.Position, tx)
			}
			*txs = append(*txs, id)
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

func query(ctx context.Context, q Querier, sql string, args ...any) ([]Event, error) {
	rows, err := q.QueryContext(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	return scan(rows, nil)
}

// Load returns one stream's events in order. Commands call it after locking
// the stream (LockStream), so the state they fold cannot change before they
// append. An empty result means the stream does not exist.
func Load(ctx context.Context, q Querier, streamType, streamID string) ([]Event, error) {
	return query(ctx, q, selectEvents+" WHERE stream_type = $1 AND stream_id = $2 ORDER BY version", streamType, streamID)
}

// LoadAll returns every event of a stream type, grouped by stream and in
// stream order. Use it only for stream types with few events.
func LoadAll(ctx context.Context, q Querier, streamType string) ([]Event, error) {
	return query(ctx, q, selectEvents+" WHERE stream_type = $1 ORDER BY stream_id, version", streamType)
}

// StreamIDs returns the distinct IDs of streams of one type that have an
// event matching condition, an SQL expression over the events columns whose
// placeholders $1, $2, … take args, such as "data->>'email' = $1". Callers
// then Load each stream to decide. Back frequent conditions with an
// expression index.
func StreamIDs(ctx context.Context, q Querier, streamType, condition string, args ...any) ([]string, error) {
	rows, err := q.QueryContext(ctx, "SELECT DISTINCT stream_id FROM events WHERE ("+condition+") AND stream_type = $"+
		strconv.Itoa(len(args)+1)+" ORDER BY stream_id", append(append([]any(nil), args...), streamType)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// Folder is a state that events can be applied to in stream order.
type Folder interface {
	Apply(Event) error
}

// Fold applies events to state in order.
func Fold(state Folder, events []Event) error {
	for _, e := range events {
		if err := state.Apply(e); err != nil {
			return err
		}
	}
	return nil
}

// FoldEach folds a LoadAll result into one state per stream, created by
// newState, and returns them keyed by stream ID.
func FoldEach[T Folder](events []Event, newState func(id string) T) (map[string]T, error) {
	states := map[string]T{}
	for _, e := range events {
		state, ok := states[e.StreamID]
		if !ok {
			state = newState(e.StreamID)
			states[e.StreamID] = state
		}
		if err := state.Apply(e); err != nil {
			return nil, err
		}
	}
	return states, nil
}

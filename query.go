package eventstore

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/lib/pq"
)

// Filter selects events for audit views. Results are newest first; Before is
// an exclusive position cursor. Unset fields do not filter.
type Filter struct {
	ActorID    string
	ActorType  string
	StreamType string
	StreamID   string
	Types      []string
	From       *time.Time // inclusive
	To         *time.Time // exclusive
	Before     int64
	// Limit defaults to DefaultLimit and must not exceed MaxLimit.
	Limit int
	// Condition is an extra SQL expression over the events columns, ANDed
	// with the other fields. Its placeholders $1, $2, … take Args; for
	// example "data->>'orderId' = $1".
	Condition string
	Args      []any
}

// Limits for Filter.Limit.
const (
	DefaultLimit = 50
	MaxLimit     = 200
)

// List returns matching events, newest first.
func List(ctx context.Context, q Querier, f Filter) ([]Event, error) {
	var where []string
	args := append([]any(nil), f.Args...)
	if f.Condition != "" {
		where = append(where, "("+f.Condition+")")
	}
	add := func(clause string, value any) {
		args = append(args, value)
		where = append(where, strings.ReplaceAll(clause, "?", "$"+strconv.Itoa(len(args))))
	}
	if f.ActorID != "" {
		add("metadata->'actor'->>'id' = ?", f.ActorID)
	}
	if f.ActorType != "" {
		add("metadata->'actor'->>'type' = ?", f.ActorType)
	}
	if f.StreamType != "" {
		add("stream_type = ?", f.StreamType)
	}
	if f.StreamID != "" {
		add("stream_id = ?", f.StreamID)
	}
	if len(f.Types) > 0 {
		add("type = ANY(?)", pq.Array(f.Types))
	}
	if f.From != nil {
		add("occurred_at >= ?", *f.From)
	}
	if f.To != nil {
		add("occurred_at < ?", *f.To)
	}
	if f.Before > 0 {
		add("position < ?", f.Before)
	}
	sql := selectEvents
	if len(where) > 0 {
		sql += " WHERE " + strings.Join(where, " AND ")
	}
	sql += " ORDER BY position DESC LIMIT " + strconv.Itoa(limit(f.Limit))
	return query(ctx, q, sql, args...)
}

func limit(n int) int {
	if n < 1 || n > MaxLimit {
		return DefaultLimit
	}
	return n
}

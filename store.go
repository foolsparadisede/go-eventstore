package eventstore

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"sync"
	"time"
)

// Store holds the in-memory views of one database. It reads the log in commit
// order: events are visible only once every transaction that could still
// insert an earlier one has finished (transaction IDs below the snapshot's
// xmin), so no event is ever skipped, whatever order transactions commit in.
type Store struct {
	db          Querier
	log         *slog.Logger
	syncTimeout time.Duration
	batchSize   int

	mu    sync.RWMutex
	views map[string]View
	order []View

	catchUp sync.Mutex
	// Checkpoint: the last event read, in (tx_id, position) order.
	lastTx  uint64
	lastPos int64
	// Applied version per stream, and events read ahead of an earlier version
	// of the same stream (possible when a later transaction got its ID first).
	versions map[string]int64
	pending  map[string]map[int64]Event
	count    int
}

// Option configures a Store.
type Option func(*Store)

// WithLogger sets the logger for projection errors and warnings; the default
// is slog.Default().
func WithLogger(l *slog.Logger) Option { return func(s *Store) { s.log = l } }

// WithSyncTimeout sets how long Sync waits for committed events before it
// returns ErrSyncTimeout; the default is ten seconds.
func WithSyncTimeout(d time.Duration) Option { return func(s *Store) { s.syncTimeout = d } }

// WithBatchSize sets how many events CatchUp reads per query; the default is
// 1000.
func WithBatchSize(n int) Option { return func(s *Store) { s.batchSize = n } }

// Open builds the Default registry's views; see Registry.Open.
func Open(ctx context.Context, db Querier, opts ...Option) (*Store, error) {
	return Default.Open(ctx, db, opts...)
}

// Open builds every view registered so far from the whole log, up to every
// event committed before the call. db is normally a *sql.DB; the store reads
// with it outside transactions.
func (r *Registry) Open(ctx context.Context, db Querier, opts ...Option) (*Store, error) {
	s := &Store{db: db, log: slog.Default(), syncTimeout: 10 * time.Second, batchSize: 1000,
		views: map[string]View{}, versions: map[string]int64{}, pending: map[string]map[int64]Event{}}
	for _, opt := range opts {
		opt(s)
	}
	r.mu.RLock()
	for _, name := range r.viewNames {
		v := r.views[name]()
		s.views[name] = v
		s.order = append(s.order, v)
	}
	r.mu.RUnlock()
	// Wait for events that committed before startup but sit behind a
	// transaction that is still running; Run picks them up if this times out.
	if err := s.Sync(ctx); err != nil {
		if !errors.Is(err, ErrSyncTimeout) {
			return nil, err
		}
		s.log.Warn("views start behind the log; a long transaction is still running")
	}
	return s, nil
}

// View returns the named view. Read it only inside Read.
func (s *Store) View(name string) View {
	v, ok := s.views[name]
	if !ok {
		panic("eventstore: unknown view " + name)
	}
	return v
}

// ViewOf returns the named view as T; see Store.View.
func ViewOf[T View](s *Store, name string) T {
	return s.View(name).(T)
}

// Read runs fn while no events are being applied, so it sees all views at the
// same point of the log.
func (s *Store) Read(fn func()) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	fn()
}

// Events returns how many events the views have applied.
func (s *Store) Events() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.count
}

// Run keeps the views current until ctx ends. Writers call Sync for their own
// events; polling picks up events from other processes.
func (s *Store) Run(ctx context.Context, interval time.Duration) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
		}
		if err := s.CatchUp(ctx); err != nil && ctx.Err() == nil {
			s.log.Error("event projection", "error", err)
		}
	}
}

func streamKey(streamType, streamID string) string { return streamType + "\x00" + streamID }

// CatchUp applies every event that is safe to read now.
func (s *Store) CatchUp(ctx context.Context) error {
	s.catchUp.Lock()
	defer s.catchUp.Unlock()
	for {
		// ORDER BY qualifies tx_id: unqualified, it would name selectEvents'
		// tx_id::text output column, sort IDs as text ("100" before "99") and
		// skip the events_commit_order index.
		rows, err := s.db.QueryContext(ctx, selectEvents+` WHERE (tx_id, position) > ($1::text::xid8, $2)
			AND tx_id < pg_snapshot_xmin(pg_current_snapshot()) ORDER BY events.tx_id, events.position LIMIT `+strconv.Itoa(s.batchSize),
			strconv.FormatUint(s.lastTx, 10), s.lastPos)
		if err != nil {
			return err
		}
		var txs []uint64
		events, err := scan(rows, &txs)
		if err != nil {
			return err
		}
		if len(events) == 0 {
			return nil
		}
		s.mu.Lock()
		for i, e := range events {
			s.receive(e)
			s.lastTx, s.lastPos = txs[i], e.Position
		}
		s.mu.Unlock()
	}
}

// receive applies e and any buffered successors of its stream.
func (s *Store) receive(e Event) {
	key := streamKey(e.StreamType, e.StreamID)
	applied := s.versions[key]
	switch {
	case e.Version <= applied:
		return
	case e.Version > applied+1:
		if s.pending[key] == nil {
			s.pending[key] = map[int64]Event{}
		}
		s.pending[key][e.Version] = e
		return
	}
	for {
		for _, v := range s.order {
			if err := v.Apply(e); err != nil {
				// A view that cannot use an event must not stop the others.
				s.log.Error("apply event to view", "position", e.Position, "type", e.Type, "error", err)
			}
		}
		s.versions[key] = e.Version
		s.count++
		next, ok := s.pending[key][e.Version+1]
		if !ok {
			return
		}
		delete(s.pending[key], next.Version)
		if len(s.pending[key]) == 0 {
			delete(s.pending, key)
		}
		e = next
	}
}

// ErrSyncTimeout reports that committed events were not yet applied, usually
// because an older transaction is still running.
var ErrSyncTimeout = errors.New("eventstore: views are not yet up to date")

// Sync waits until the views include every event committed before the call,
// such as the events of a command that just committed. It gives up after the
// sync timeout (WithSyncTimeout); the events are then applied later.
func (s *Store) Sync(ctx context.Context) error {
	var latest int64
	if err := s.db.QueryRowContext(ctx, "SELECT COALESCE(MAX(position), 0) FROM events").Scan(&latest); err != nil {
		return err
	}
	deadline := time.Now().Add(s.syncTimeout)
	for {
		if err := s.CatchUp(ctx); err != nil {
			return err
		}
		s.catchUp.Lock()
		tx, pos, buffered := s.lastTx, s.lastPos, len(s.pending)
		s.catchUp.Unlock()
		var behind bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM events WHERE position <= $1 AND (tx_id, position) > ($2::text::xid8, $3))`,
			latest, strconv.FormatUint(tx, 10), pos).Scan(&behind); err != nil {
			return err
		}
		if !behind && buffered == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return ErrSyncTimeout
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

// SyncAfter is a convenience for handlers: after a successful command (err is
// nil) it waits for the views, and logs rather than returns a sync failure.
// It returns err unchanged.
func (s *Store) SyncAfter(ctx context.Context, err error) error {
	if err != nil || s == nil {
		return err
	}
	if syncErr := s.Sync(context.WithoutCancel(ctx)); syncErr != nil {
		s.log.Warn("views not yet updated after command", "error", syncErr)
	}
	return nil
}

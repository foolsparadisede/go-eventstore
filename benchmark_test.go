package eventstore_test

// Benchmarks against PostgreSQL with a large, pre-filled log. They run only
// when EVENTSTORE_TEST_DATABASE_URL is set:
//
//	go test -run '^$' -bench . -benchmem
//
// EVENTSTORE_BENCH_EVENTS sets how many events the log holds before the
// benchmarks start (default 1,000,000). The log is seeded once per test binary
// in a fresh schema that is dropped afterwards. Read benchmarks run before
// write benchmarks, so they always see the seeded log and nothing else.
//
// This file uses only the public API and no helpers from other test files,
// so CI can copy it onto the base commit of a pull request and compare both.

import (
	"context"
	crand "crypto/rand"
	"database/sql"
	"encoding/hex"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	eventstore "github.com/foolsparadisede/go-eventstore"

	_ "github.com/lib/pq"
)

const (
	benchStream          = "bench_account"
	benchEventsPerStream = 50
	benchActors          = 1000
	benchDefaultEvents   = 1_000_000
	benchSeedChunk       = 50_000
)

var benchTypes = []string{"Opened", "Deposited", "Withdrawn", "Renamed"}

type benchEnv struct {
	db      *sql.DB
	admin   *sql.DB
	schema  string
	events  int
	streams int
	err     error
}

var (
	benchOnce   sync.Once
	benchShared benchEnv
)

func TestMain(m *testing.M) {
	code := m.Run()
	if benchShared.admin != nil {
		_ = benchShared.db.Close()
		_, _ = benchShared.admin.Exec(`DROP SCHEMA "` + benchShared.schema + `" CASCADE`)
		_ = benchShared.admin.Close()
	}
	os.Exit(code)
}

// benchSetup returns the shared seeded database, seeding it on first use.
func benchSetup(b *testing.B) *benchEnv {
	b.Helper()
	base := os.Getenv("EVENTSTORE_TEST_DATABASE_URL")
	if base == "" {
		b.Skip("set EVENTSTORE_TEST_DATABASE_URL to run benchmarks")
	}
	benchOnce.Do(func() { benchShared.err = benchSeed(base) })
	if benchShared.err != nil {
		b.Fatal(benchShared.err)
	}
	return &benchShared
}

func benchSeed(base string) error {
	events := benchDefaultEvents
	if v := os.Getenv("EVENTSTORE_BENCH_EVENTS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < benchEventsPerStream {
			return fmt.Errorf("EVENTSTORE_BENCH_EVENTS must be a number >= %d", benchEventsPerStream)
		}
		events = n
	}
	events -= events % benchEventsPerStream
	suffix := make([]byte, 6)
	_, _ = crand.Read(suffix)
	schema := "eventstore_bench_" + hex.EncodeToString(suffix)

	admin, err := sql.Open("postgres", base)
	if err != nil {
		return err
	}
	if _, err := admin.Exec(`CREATE SCHEMA "` + schema + `"`); err != nil {
		_ = admin.Close()
		return err
	}
	u, err := url.Parse(base)
	if err != nil {
		return err
	}
	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	db, err := sql.Open("postgres", u.String())
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(32)
	db.SetMaxIdleConns(32)
	benchShared = benchEnv{db: db, admin: admin, schema: schema, events: events, streams: events / benchEventsPerStream}

	ctx := context.Background()
	if err := eventstore.Migrate(ctx, db); err != nil {
		return err
	}
	// An expression index as the README recommends for command lookups.
	if _, err := db.Exec(`CREATE INDEX bench_owner ON events ((data ->> 'owner')) WHERE stream_type = '` + benchStream + `'`); err != nil {
		return err
	}
	start := time.Now()
	// Each chunk is its own transaction, so the log spans many transaction
	// IDs. Event g belongs to stream g/50 at version g%50+1; occurred_at
	// spreads the log over the last year.
	for from := 0; from < events; from += benchSeedChunk {
		to := min(from+benchSeedChunk, events) - 1
		if _, err := db.Exec(`INSERT INTO events (stream_type, stream_id, version, type, data, metadata, occurred_at)
			SELECT $1, 'acc-' || (g / $2), g % $2 + 1,
				(ARRAY['Opened','Deposited','Withdrawn','Renamed'])[CASE WHEN g % $2 = 0 THEN 1 ELSE 2 + g % 3 END],
				jsonb_build_object('amount', g % 997, 'currency', 'EUR', 'owner', 'owner-' || (g / $2),
					'note', 'seeded benchmark event ' || g),
				jsonb_build_object('actor', jsonb_build_object('type', 'user', 'id', 'user-' || (g % $3)),
					'source', 'bench', 'correlationId', md5(g::text)),
				now() - make_interval(secs => ($4 - g) * (31536000.0 / $4))
			FROM generate_series($5::bigint, $6::bigint) AS g`,
			benchStream, benchEventsPerStream, benchActors, events, from, to); err != nil {
			return fmt.Errorf("seed events: %w", err)
		}
	}
	if _, err := db.Exec(`VACUUM ANALYZE events`); err != nil {
		return err
	}
	fmt.Fprintf(os.Stderr, "benchmark log: %d events in %d streams, seeded in %s\n",
		events, events/benchEventsPerStream, time.Since(start).Round(time.Millisecond))
	return nil
}

// benchRegistry registers the benchmark stream and a view that decodes every
// event, as a typical read model does.
func benchRegistry() *eventstore.Registry {
	r := eventstore.NewRegistry()
	r.RegisterStream(benchStream)
	r.RegisterView("balances", func() eventstore.View { return &balanceView{byID: map[string]int{}} })
	return r
}

type benchPayload struct {
	Amount   int    `json:"amount"`
	Currency string `json:"currency"`
	Owner    string `json:"owner"`
	Note     string `json:"note"`
}

type balanceView struct{ byID map[string]int }

func (v *balanceView) Apply(e eventstore.Event) error {
	if e.StreamType != benchStream {
		return nil
	}
	var p benchPayload
	if err := e.Decode(&p); err != nil {
		return err
	}
	switch e.Type {
	case "Deposited":
		v.byID[e.StreamID] += p.Amount
	case "Withdrawn":
		v.byID[e.StreamID] -= p.Amount
	}
	return nil
}

func reportRate(b *testing.B, events int) {
	b.ReportMetric(float64(events)/b.Elapsed().Seconds(), "events/s")
}

// newID returns a stream ID unique within and across benchmark runs.
var idCounter atomic.Int64

func newID(prefix string) string {
	return prefix + "-" + strconv.FormatInt(time.Now().UnixNano(), 36) + "-" + strconv.FormatInt(idCounter.Add(1), 36)
}

// ---- Read benchmarks: the seeded log only. ----

// BenchmarkOpen replays the whole log into a view, as an application does at
// startup.
func BenchmarkOpen(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	reg := benchRegistry()
	b.ResetTimer()
	for b.Loop() {
		store, err := reg.Open(ctx, env.db)
		if err != nil {
			b.Fatal(err)
		}
		if store.Events() != env.events {
			b.Fatalf("applied %d events, want %d", store.Events(), env.events)
		}
	}
	reportRate(b, b.N*env.events)
}

// BenchmarkLoad loads one random stream, as a command does before deciding.
func BenchmarkLoad(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(1, 2))
	for b.Loop() {
		id := "acc-" + strconv.Itoa(rng.IntN(env.streams))
		events, err := eventstore.Load(ctx, env.db, benchStream, id)
		if err != nil {
			b.Fatal(err)
		}
		if len(events) < benchEventsPerStream {
			b.Fatalf("loaded %d events of %s", len(events), id)
		}
	}
	reportRate(b, b.N*benchEventsPerStream)
}

// BenchmarkStreamIDs looks up streams by payload through an expression index.
func BenchmarkStreamIDs(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(3, 4))
	for b.Loop() {
		owner := "owner-" + strconv.Itoa(rng.IntN(env.streams))
		ids, err := eventstore.StreamIDs(ctx, env.db, benchStream, "data->>'owner' = $1", owner)
		if err != nil {
			b.Fatal(err)
		}
		if len(ids) != 1 {
			b.Fatalf("found %d streams for %s", len(ids), owner)
		}
	}
}

// BenchmarkList runs audit queries with the filters the indexes support.
func BenchmarkList(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(5, 6))
	month := time.Now().AddDate(0, -6, 0)
	monthEnd := month.AddDate(0, 1, 0)
	cases := []struct {
		name   string
		filter func() eventstore.Filter
	}{
		{"latest", func() eventstore.Filter { return eventstore.Filter{} }},
		{"page", func() eventstore.Filter {
			return eventstore.Filter{Before: 1 + rng.Int64N(int64(env.events)), Limit: 100}
		}},
		{"actor", func() eventstore.Filter {
			return eventstore.Filter{ActorID: "user-" + strconv.Itoa(rng.IntN(benchActors))}
		}},
		{"type", func() eventstore.Filter { return eventstore.Filter{Types: []string{"Opened"}} }},
		{"stream", func() eventstore.Filter {
			return eventstore.Filter{StreamType: benchStream, StreamID: "acc-" + strconv.Itoa(rng.IntN(env.streams))}
		}},
		{"timerange", func() eventstore.Filter { return eventstore.Filter{From: &month, To: &monthEnd} }},
	}
	for _, c := range cases {
		b.Run(c.name, func(b *testing.B) {
			for b.Loop() {
				events, err := eventstore.List(ctx, env.db, c.filter())
				if err != nil {
					b.Fatal(err)
				}
				if len(events) == 0 {
					b.Fatal("no events")
				}
			}
		})
	}
}

// BenchmarkSyncIdle measures what Sync costs when the views are current, the
// usual case after a command that appended nothing new to others.
func BenchmarkSyncIdle(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	store, err := benchRegistry().Open(ctx, env.db)
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for b.Loop() {
		if err := store.Sync(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

// ---- Write benchmarks: they grow the log, so they run last. ----

// BenchmarkAppend appends batches of events to new streams, one transaction
// per batch.
func BenchmarkAppend(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	reg := benchRegistry()
	for _, size := range []int{1, 10, 100} {
		batch := make([]eventstore.Pending, size)
		for i := range batch {
			batch[i] = eventstore.New("Deposited", benchPayload{Amount: i, Currency: "EUR", Owner: "bench", Note: "appended"})
		}
		b.Run("events="+strconv.Itoa(size), func(b *testing.B) {
			for b.Loop() {
				if _, err := reg.Append(ctx, env.db, benchStream, newID("append"), batch...); err != nil {
					b.Fatal(err)
				}
			}
			reportRate(b, b.N*size)
		})
	}
}

// BenchmarkAppendLongStream appends to the end of one stream that keeps
// growing.
func BenchmarkAppendLongStream(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	reg := benchRegistry()
	id := newID("long")
	e := eventstore.New("Deposited", benchPayload{Amount: 1, Currency: "EUR", Owner: "bench"})
	for b.Loop() {
		if _, err := reg.Append(ctx, env.db, benchStream, id, e); err != nil {
			b.Fatal(err)
		}
	}
	reportRate(b, b.N)
}

// BenchmarkAppendParallel appends single events from concurrent writers,
// each to its own streams.
func BenchmarkAppendParallel(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	reg := benchRegistry()
	e := eventstore.New("Deposited", benchPayload{Amount: 1, Currency: "EUR", Owner: "bench"})
	b.SetParallelism(4)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := reg.Append(ctx, env.db, benchStream, newID("parallel"), e); err != nil {
				b.Error(err)
				return
			}
		}
	})
	reportRate(b, b.N)
}

// BenchmarkAppendContended appends from concurrent writers to a few shared
// streams, so writers queue on the stream locks.
func BenchmarkAppendContended(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	reg := benchRegistry()
	ids := []string{newID("hot"), newID("hot"), newID("hot"), newID("hot")}
	e := eventstore.New("Deposited", benchPayload{Amount: 1, Currency: "EUR", Owner: "bench"})
	var n atomic.Int64
	b.SetParallelism(4)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			id := ids[n.Add(1)%int64(len(ids))]
			if _, err := reg.Append(ctx, env.db, benchStream, id, e); err != nil {
				b.Error(err)
				return
			}
		}
	})
	reportRate(b, b.N)
}

// BenchmarkCommand runs a whole command: lock and load a stream, append to
// it, then wait until the views include the new event.
func BenchmarkCommand(b *testing.B) {
	env := benchSetup(b)
	ctx := context.Background()
	reg := benchRegistry()
	store, err := reg.Open(ctx, env.db)
	if err != nil {
		b.Fatal(err)
	}
	rng := rand.New(rand.NewPCG(7, 8))
	e := eventstore.New("Deposited", benchPayload{Amount: 1, Currency: "EUR", Owner: "bench"})
	b.ResetTimer()
	for b.Loop() {
		id := "acc-" + strconv.Itoa(rng.IntN(env.streams))
		err := eventstore.InTx(ctx, env.db, func(tx *sql.Tx) error {
			if err := eventstore.LockStream(ctx, tx, benchStream, id); err != nil {
				return err
			}
			events, err := eventstore.Load(ctx, tx, benchStream, id)
			if err != nil {
				return err
			}
			var balance balanceView
			balance.byID = map[string]int{}
			if err := eventstore.Fold(&balance, events); err != nil {
				return err
			}
			_, err = reg.Append(ctx, tx, benchStream, id, e)
			return err
		})
		if err != nil {
			b.Fatal(err)
		}
		if err := store.Sync(ctx); err != nil {
			b.Fatal(err)
		}
	}
}

package eventstore_test

import (
	"context"
	"slices"
	"testing"

	eventstore "github.com/foolsparadisede/go-eventstore"
)

const orderStream = "order_test"

// orderView records, per stream, the versions in the order it applied them.
type orderView struct{ applied map[string][]int64 }

func (v *orderView) Apply(e eventstore.Event) error {
	if e.StreamType == orderStream {
		v.applied[e.StreamID] = append(v.applied[e.StreamID], e.Version)
	}
	return nil
}

func orderRegistry() *eventstore.Registry {
	r := eventstore.NewRegistry()
	r.RegisterStream(orderStream)
	r.RegisterView("order", func() eventstore.View { return &orderView{applied: map[string][]int64{}} })
	return r
}

func applied(s *eventstore.Store) map[string][]int64 {
	result := map[string][]int64{}
	s.Read(func() {
		for id, versions := range eventstore.ViewOf[*orderView](s, "order").applied {
			result[id] = slices.Clone(versions)
		}
	})
	return result
}

// TestStoreCommitOrder checks that the store never skips an event whose
// transaction commits after a later-numbered one, and applies each stream's
// versions in order even when their transactions commit out of order.
func TestStoreCommitOrder(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	reg := orderRegistry()
	appendOne := func(tx eventstore.Querier, id string) {
		t.Helper()
		if _, err := reg.Append(ctx, tx, orderStream, id, eventstore.New("Happened", nil)); err != nil {
			t.Fatal(err)
		}
	}
	store, err := reg.Open(ctx, db)
	if err != nil {
		t.Fatal(err)
	}

	// Transaction A takes an xid and the lower position, then stays open
	// while B (higher position and xid) commits.
	a := begin(t, db)
	appendOne(a, "a")
	appendOne(db, "b")
	if err := store.CatchUp(ctx); err != nil {
		t.Fatal(err)
	}
	if got := applied(store); len(got) != 0 {
		t.Fatalf("events applied while an older transaction is running: %v", got)
	}

	// Within A, append version 2 of a stream whose version 1 a later
	// transaction (C) committed: in commit order, version 2 comes first.
	appendOne(db, "c")
	appendOne(a, "c")
	if err := a.Commit(); err != nil {
		t.Fatal(err)
	}
	if err := store.Sync(ctx); err != nil {
		t.Fatal(err)
	}
	want := map[string][]int64{"a": {1}, "b": {1}, "c": {1, 2}}
	if got := applied(store); !mapsEqual(got, want) {
		t.Fatalf("applied %v, want %v", got, want)
	}
	if n := store.Events(); n != 4 {
		t.Fatalf("store applied %d events, want 4", n)
	}

	// A fresh replay builds the same state.
	replayed, err := reg.Open(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	if got := applied(replayed); !mapsEqual(got, want) {
		t.Fatalf("replay applied %v, want %v", got, want)
	}
}

func mapsEqual(a, b map[string][]int64) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if !slices.Equal(v, b[k]) {
			return false
		}
	}
	return true
}

// TestStoreTransactionIDOrder checks that the store reads transaction IDs in
// numeric order: as text, "100" sorts before "99", and a batch that crossed
// such a boundary would move the checkpoint past the events of transaction 99.
func TestStoreTransactionIDOrder(t *testing.T) {
	db := testDB(t)
	ctx := context.Background()
	// Every cluster has used more than 100 transaction IDs, so both are below
	// the snapshot's xmin and safe to read.
	for _, e := range []struct{ id, tx string }{{"a", "99"}, {"b", "100"}} {
		if _, err := db.Exec(`INSERT INTO events (stream_type, stream_id, version, type, data, metadata, tx_id)
			VALUES ($1, $2, 1, 'Happened', '{}', '{"actor":{"type":"system"}}', $3::text::xid8)`, orderStream, e.id, e.tx); err != nil {
			t.Fatal(err)
		}
	}
	store, err := orderRegistry().Open(ctx, db, eventstore.WithBatchSize(1))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]int64{"a": {1}, "b": {1}}
	if got := applied(store); !mapsEqual(got, want) {
		t.Fatalf("applied %v, want %v", got, want)
	}
}

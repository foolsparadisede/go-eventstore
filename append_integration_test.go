package eventstore_test

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	eventstore "github.com/foolsparadisede/go-eventstore"
)

type account struct {
	ID      string
	Balance int
}

type deposited struct {
	Amount int `json:"amount"`
}

func (a *account) Apply(e eventstore.Event) error {
	switch e.Type {
	case "Opened":
		a.Balance = 0
	case "Deposited":
		var d deposited
		if err := e.Decode(&d); err != nil {
			return err
		}
		a.Balance += d.Amount
	}
	return nil
}

func TestAppendLoadFold(t *testing.T) {
	db := testDB(t)
	reg := eventstore.NewRegistry()
	reg.RegisterStream("account")
	reg.SetDefaultActor(eventstore.Actor{Type: eventstore.ActorSystem, ID: "tests"})

	ctx := eventstore.WithCorrelation(eventstore.WithSource(context.Background(), "test"), "req-1")
	stored, err := reg.Append(ctx, db, "account", "1",
		eventstore.New("Opened", nil), eventstore.New("Deposited", deposited{Amount: 5}))
	if err != nil {
		t.Fatal(err)
	}
	if len(stored) != 2 || stored[0].Version != 1 || stored[1].Version != 2 || stored[1].Position <= stored[0].Position {
		t.Fatalf("unexpected stored events: %+v", stored)
	}
	if string(stored[0].Data) != "{}" || stored[0].SchemaVersion != 1 {
		t.Fatalf("nil payload stored as %s, schema %d", stored[0].Data, stored[0].SchemaVersion)
	}

	userCtx := eventstore.WithCausation(eventstore.WithActor(context.Background(), eventstore.Actor{Type: eventstore.ActorUser, ID: "u1"}), stored[1].Position)
	if err := eventstore.InTx(userCtx, db, func(tx *sql.Tx) error {
		if err := eventstore.LockStream(userCtx, tx, "account", "1"); err != nil {
			return err
		}
		_, err := reg.Append(userCtx, tx, "account", "1", eventstore.Pending{Type: "Deposited", SchemaVersion: 2, Data: deposited{Amount: 7}})
		return err
	}); err != nil {
		t.Fatal(err)
	}

	events, err := eventstore.Load(ctx, db, "account", "1")
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 3 {
		t.Fatalf("loaded %d events, want 3", len(events))
	}
	m := events[0].Metadata
	if m.Actor.ID != "tests" || m.Source != "test" || m.CorrelationID != "req-1" || m.CausationID != nil {
		t.Fatalf("unexpected metadata %+v", m)
	}
	m = events[2].Metadata
	if m.Actor.ID != "u1" || m.CausationID == nil || *m.CausationID != stored[1].Position || events[2].SchemaVersion != 2 {
		t.Fatalf("unexpected metadata %+v (schema %d)", m, events[2].SchemaVersion)
	}
	acc := &account{ID: "1"}
	if err := eventstore.Fold(acc, events); err != nil || acc.Balance != 12 {
		t.Fatalf("balance %d, err %v", acc.Balance, err)
	}

	if _, err := reg.Append(ctx, db, "account", "2", eventstore.New("Deposited", deposited{Amount: 1})); err != nil {
		t.Fatal(err)
	}
	all, err := eventstore.LoadAll(ctx, db, "account")
	if err != nil {
		t.Fatal(err)
	}
	states, err := eventstore.FoldEach(all, func(id string) *account { return &account{ID: id} })
	if err != nil || len(states) != 2 || states["1"].Balance != 12 || states["2"].Balance != 1 {
		t.Fatalf("FoldEach = %+v, %v", states, err)
	}
	ids, err := eventstore.StreamIDs(ctx, db, "account", "(data->>'amount')::int > $1", 3)
	if err != nil || len(ids) != 1 || ids[0] != "1" {
		t.Fatalf("StreamIDs = %v, %v", ids, err)
	}
}

func TestAppendRejectsUnknownStream(t *testing.T) {
	db := testDB(t)
	reg := eventstore.NewRegistry()
	if _, err := reg.Append(context.Background(), db, "nope", "1", eventstore.New("X", nil)); !errors.Is(err, eventstore.ErrUnknownStream) {
		t.Fatalf("err = %v, want ErrUnknownStream", err)
	}
}

func TestReactorRunsInTransaction(t *testing.T) {
	db := testDB(t)
	reg := eventstore.NewRegistry()
	reg.RegisterStream("cause")
	reg.RegisterStream("effect")
	fail := errors.New("reactor failed")
	ctx := context.Background()
	reg.RegisterReactor(func(ctx context.Context, tx eventstore.Querier, e eventstore.Event) error {
		switch e.Type {
		case "Fail":
			return fail
		case "Ping":
			_, err := reg.Append(eventstore.WithCausation(ctx, e.Position), tx, "effect", e.StreamID, eventstore.New("Pong", nil))
			return err
		}
		return nil
	})

	if _, err := reg.Append(ctx, db, "cause", "1", eventstore.New("Ping", nil)); err != nil {
		t.Fatal(err)
	}
	effects, err := eventstore.Load(ctx, db, "effect", "1")
	if err != nil || len(effects) != 1 || effects[0].Metadata.CausationID == nil {
		t.Fatalf("effects = %+v, %v", effects, err)
	}

	if _, err := reg.Append(ctx, db, "cause", "2", eventstore.New("Fail", nil)); !errors.Is(err, fail) {
		t.Fatalf("err = %v, want reactor error", err)
	}
	if events, _ := eventstore.Load(ctx, db, "cause", "2"); len(events) != 0 {
		t.Fatalf("events of a failed reaction were kept: %+v", events)
	}
}

func TestEventsAreAppendOnly(t *testing.T) {
	db := testDB(t)
	reg := eventstore.NewRegistry()
	reg.RegisterStream("s")
	if _, err := reg.Append(context.Background(), db, "s", "1", eventstore.New("X", nil)); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{"UPDATE events SET type = 'Y'", "DELETE FROM events", "TRUNCATE events"} {
		if _, err := db.Exec(stmt); err == nil {
			t.Errorf("%s succeeded", stmt)
		}
	}
	// Migrate is idempotent.
	if err := eventstore.Migrate(context.Background(), db); err != nil {
		t.Fatal(err)
	}
}

func TestList(t *testing.T) {
	db := testDB(t)
	reg := eventstore.NewRegistry()
	reg.RegisterStream("order")
	reg.RegisterStream("invoice")
	alice := eventstore.WithActor(context.Background(), eventstore.Actor{Type: eventstore.ActorUser, ID: "alice"})
	for _, step := range []struct {
		ctx                context.Context
		stream, id, typ, o string
	}{
		{alice, "order", "1", "Placed", "1"},
		{context.Background(), "order", "1", "Shipped", "1"},
		{alice, "invoice", "9", "Issued", "1"},
		{alice, "order", "2", "Placed", "2"},
	} {
		if _, err := reg.Append(step.ctx, db, step.stream, step.id, eventstore.New(step.typ, map[string]string{"orderId": step.o})); err != nil {
			t.Fatal(err)
		}
	}
	types := func(f eventstore.Filter) []string {
		t.Helper()
		events, err := eventstore.List(context.Background(), db, f)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		for _, e := range events {
			out = append(out, e.StreamType+"/"+e.Type)
		}
		return out
	}
	check := func(name string, got []string, want ...string) {
		t.Helper()
		if len(got) != len(want) {
			t.Fatalf("%s: got %v, want %v", name, got, want)
		}
		for i := range got {
			if got[i] != want[i] {
				t.Fatalf("%s: got %v, want %v", name, got, want)
			}
		}
	}
	check("all", types(eventstore.Filter{}), "order/Placed", "invoice/Issued", "order/Shipped", "order/Placed")
	check("actor", types(eventstore.Filter{ActorID: "alice", StreamType: "order"}), "order/Placed", "order/Placed")
	check("types", types(eventstore.Filter{Types: []string{"Shipped", "Issued"}}), "invoice/Issued", "order/Shipped")
	check("condition", types(eventstore.Filter{Condition: "data->>'orderId' = $1", Args: []any{"1"}, Limit: 2}), "invoice/Issued", "order/Shipped")
	all, _ := eventstore.List(context.Background(), db, eventstore.Filter{})
	check("before", types(eventstore.Filter{Before: all[1].Position}), "order/Shipped", "order/Placed")
}

func TestConcurrentAppendsGetConsecutiveVersions(t *testing.T) {
	db := testDB(t)
	reg := eventstore.NewRegistry()
	reg.RegisterStream("counter")
	ctx := context.Background()
	errs := make(chan error, 20)
	for range 20 {
		go func() {
			_, err := reg.Append(ctx, db, "counter", "1", eventstore.New("Incremented", nil))
			errs <- err
		}()
	}
	for range 20 {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	events, err := eventstore.Load(ctx, db, "counter", "1")
	if err != nil || len(events) != 20 {
		t.Fatalf("loaded %d events, %v", len(events), err)
	}
	for i, e := range events {
		if e.Version != int64(i+1) {
			t.Fatalf("event %d has version %d", i, e.Version)
		}
	}
}

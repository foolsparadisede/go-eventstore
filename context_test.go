package eventstore_test

import (
	"context"
	"testing"

	eventstore "github.com/foolsparadisede/go-eventstore"
)

func TestMetadataFromContext(t *testing.T) {
	fallback := eventstore.Actor{Type: eventstore.ActorSystem, ID: "svc"}
	m := eventstore.MetadataFrom(context.Background(), fallback)
	if m.Actor != fallback || m.Source != "" || m.CorrelationID != "" || m.CausationID != nil {
		t.Fatalf("empty context gave %+v", m)
	}

	user := eventstore.Actor{Type: eventstore.ActorUser, ID: "42", Email: "a@example.com"}
	ctx := eventstore.WithCausation(eventstore.WithCorrelation(eventstore.WithSource(eventstore.WithActor(context.Background(), user), "api"), "req"), 7)
	m = eventstore.MetadataFrom(ctx, fallback)
	if m.Actor != user || m.Source != "api" || m.CorrelationID != "req" || m.CausationID == nil || *m.CausationID != 7 {
		t.Fatalf("got %+v", m)
	}
	if _, ok := eventstore.ActorFrom(eventstore.WithActor(context.Background(), eventstore.Actor{})); ok {
		t.Fatal("an actor without type counts as set")
	}
}

func TestRegistryDefaultActor(t *testing.T) {
	r := eventstore.NewRegistry()
	if got := r.Metadata(context.Background()).Actor; got.Type != eventstore.ActorSystem || got.ID != "" {
		t.Fatalf("default actor %+v", got)
	}
	r.SetDefaultActor(eventstore.Actor{Type: eventstore.ActorSystem, ID: "svc"})
	if got := r.Metadata(context.Background()).Actor; got.ID != "svc" {
		t.Fatalf("default actor %+v", got)
	}
}

func TestRegistryRejectsDuplicates(t *testing.T) {
	r := eventstore.NewRegistry()
	r.RegisterStream("s")
	r.RegisterView("v", func() eventstore.View { return nil })
	for name, fn := range map[string]func(){
		"stream": func() { r.RegisterStream("s") },
		"view":   func() { r.RegisterView("v", func() eventstore.View { return nil }) },
	} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("duplicate %s did not panic", name)
				}
			}()
			fn()
		}()
	}
}

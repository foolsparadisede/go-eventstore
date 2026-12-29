package eventstore

import (
	"context"
	"sync"
)

// Reactor runs inside the appending transaction after the events are stored
// and may append further events (for example, scheduling follow-up work) or
// maintain process tables such as work queues. ctx is the context passed to
// Append. An error makes Append fail, and the caller rolls back.
type Reactor func(ctx context.Context, tx Querier, e Event) error

// View is an in-memory read model built only from events. Apply receives
// every event of every stream once, in stream order; views ignore the events
// they do not need. Apply runs under the store's write lock and must not
// block or touch the database.
type View interface {
	Apply(Event) error
}

// Registry holds the stream types, reactors and views of one application.
// Most applications use the package-level functions, which act on Default;
// separate registries are useful for tests and for several independent event
// models in one process.
type Registry struct {
	mu           sync.RWMutex
	streams      map[string]bool
	reactors     []Reactor
	viewNames    []string
	views        map[string]func() View
	defaultActor Actor
}

// NewRegistry returns an empty registry whose events default to the actor
// {Type: "system"}.
func NewRegistry() *Registry {
	return &Registry{streams: map[string]bool{}, views: map[string]func() View{}, defaultActor: Actor{Type: ActorSystem}}
}

// Default is the registry the package-level functions use.
var Default = NewRegistry()

// RegisterStream declares a stream type. Appending to an undeclared type
// fails, which catches typos before they reach the log.
func (r *Registry) RegisterStream(streamType string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.streams[streamType] {
		panic("eventstore: duplicate stream type " + streamType)
	}
	r.streams[streamType] = true
}

// RegisterReactor adds a reactor that sees every newly appended event.
func (r *Registry) RegisterReactor(fn Reactor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reactors = append(r.reactors, fn)
}

// RegisterView names a view; each Store creates its own instance and applies
// events to views in registration order.
func (r *Registry) RegisterView(name string, factory func() View) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.views[name]; ok {
		panic("eventstore: duplicate view " + name)
	}
	r.viewNames = append(r.viewNames, name)
	r.views[name] = factory
}

// SetDefaultActor sets the actor recorded for events appended without one
// (see WithActor), for example {Type: "system", ID: "my-service"}.
func (r *Registry) SetDefaultActor(a Actor) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.defaultActor = a
}

// Metadata returns the metadata Append records for ctx.
func (r *Registry) Metadata(ctx context.Context) Metadata {
	r.mu.RLock()
	fallback := r.defaultActor
	r.mu.RUnlock()
	return MetadataFrom(ctx, fallback)
}

func (r *Registry) knownStream(streamType string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.streams[streamType]
}

func (r *Registry) currentReactors() []Reactor {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return append([]Reactor(nil), r.reactors...)
}

// RegisterStream declares a stream type in the Default registry.
func RegisterStream(streamType string) { Default.RegisterStream(streamType) }

// RegisterReactor adds a reactor to the Default registry.
func RegisterReactor(fn Reactor) { Default.RegisterReactor(fn) }

// RegisterView adds a view to the Default registry.
func RegisterView(name string, factory func() View) { Default.RegisterView(name, factory) }

// SetDefaultActor sets the Default registry's fallback actor.
func SetDefaultActor(a Actor) { Default.SetDefaultActor(a) }

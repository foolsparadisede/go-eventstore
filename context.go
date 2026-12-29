package eventstore

import "context"

type contextKey int

const (
	actorKey contextKey = iota
	sourceKey
	correlationKey
	causationKey
)

// WithActor attributes events appended with this context.
func WithActor(ctx context.Context, a Actor) context.Context {
	return context.WithValue(ctx, actorKey, a)
}

// WithSource records the entry point, such as "api" or "cli".
func WithSource(ctx context.Context, source string) context.Context {
	return context.WithValue(ctx, sourceKey, source)
}

// WithCorrelation groups events caused by one request or job run.
func WithCorrelation(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, correlationKey, id)
}

// WithCausation marks events as consequences of the event at position.
func WithCausation(ctx context.Context, position int64) context.Context {
	return context.WithValue(ctx, causationKey, position)
}

// ActorFrom returns the context's actor, if one was set with WithActor.
func ActorFrom(ctx context.Context) (Actor, bool) {
	a, ok := ctx.Value(actorKey).(Actor)
	return a, ok && a.Type != ""
}

// MetadataFrom returns the metadata Append records for ctx, attributing
// events without an actor to fallback.
func MetadataFrom(ctx context.Context, fallback Actor) Metadata {
	m := Metadata{Actor: fallback}
	if a, ok := ActorFrom(ctx); ok {
		m.Actor = a
	}
	m.Source, _ = ctx.Value(sourceKey).(string)
	m.CorrelationID, _ = ctx.Value(correlationKey).(string)
	if p, ok := ctx.Value(causationKey).(int64); ok {
		m.CausationID = &p
	}
	return m
}

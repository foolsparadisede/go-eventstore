package eventstore

import (
	"encoding/json"
	"fmt"
	"time"
)

// Actor types for event metadata. Actor.Type is a free-form string, so
// applications may define their own (for example "workflow").
const (
	ActorUser      = "user"
	ActorAPIKey    = "api_key"
	ActorSystem    = "system"
	ActorMigration = "migration"
)

// Actor is who caused an event.
type Actor struct {
	Type  string `json:"type"`
	ID    string `json:"id,omitempty"`
	Name  string `json:"name,omitempty"`
	Email string `json:"email,omitempty"`
}

// Metadata is stored with every event. Append fills it from the context of
// the transaction (see WithActor, WithSource, WithCorrelation, WithCausation).
type Metadata struct {
	Actor         Actor  `json:"actor"`
	Source        string `json:"source,omitempty"`
	CorrelationID string `json:"correlationId,omitempty"`
	// CausationID is the position of the event that caused this one.
	CausationID *int64 `json:"causationId,omitempty"`
	// Migrated marks events written by a data migration rather than a command.
	Migrated bool `json:"migrated,omitempty"`
}

// Event is a stored fact. Position is global and strictly increasing; Version
// counts events within one stream starting at 1.
type Event struct {
	Position      int64
	StreamType    string
	StreamID      string
	Version       int64
	Type          string
	SchemaVersion int
	Data          json.RawMessage
	Metadata      Metadata
	OccurredAt    time.Time
}

// Decode unmarshals the event payload.
func (e Event) Decode(v any) error {
	if err := json.Unmarshal(e.Data, v); err != nil {
		return fmt.Errorf("decode %s event %d: %w", e.Type, e.Position, err)
	}
	return nil
}

// Pending is an event about to be appended. Data is marshalled to JSON; a
// SchemaVersion of 0 is stored as 1.
type Pending struct {
	Type          string
	SchemaVersion int
	Data          any
}

// New is a convenience constructor for schema version 1 payloads.
func New(eventType string, data any) Pending { return Pending{Type: eventType, Data: data} }

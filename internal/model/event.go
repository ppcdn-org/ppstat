package model

import "time"

// Event is the normalized, storage-ready form of one client telemetry event.
// Properties is a JSON object serialized by the ingest handler; it is stored
// as MySQL JSON and interpreted according to EventType + SchemaVersion.
type Event struct {
	EventID       string
	EventType     string
	SchemaVersion int
	AppID         string
	StreamName    string
	SessionID     string
	ClientID      string
	Path          string
	OccurredAt    time.Time
	ReceivedAt    time.Time
	UserAgent     string
	IP            string
	Properties    string
}

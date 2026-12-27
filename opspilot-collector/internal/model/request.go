package model

type Request struct {
	Events []EventRequest `json:"events"`
}

type EventRequest struct {
	SchemaVersion string         `json:"schema_version"`
	EventId       string         `json:"event_id"`
	EventType     string         `json:"event_type"`
	Service       string         `json:"service"`
	Environment   string         `json:"environment"`
	TimeStamp     string         `json:"timestamp"`
	Payload       PayloadRequest `json:"payload"`
}

type PayloadRequest struct {
	Message string  `json:"message,omitempty"`
	Name    string  `json:"name,omitempty"`
	Kind    string  `json:"kind,omitempty"`
	Value   float64 `json:"value,omitzero"`
	Unit    string  `json:"unit,omitempty"`
}

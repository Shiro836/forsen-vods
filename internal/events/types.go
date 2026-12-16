package events

// Event topics used for pub/sub fan-out across the server and SSE streams.
const (
	TopicJobs     = "jobs"
	TopicLive     = "live"
	TopicClips    = "clips"
	TopicArchives = "archives"
	TopicLinks    = "links"
	TopicChat        = "chat"
	TopicMetrics     = "metrics"
	TopicPermissions = "permissions"
)

// Canonical event type identifiers.
const (
	JobStatusChanged  = "job.status_changed"
	JobProgress       = "job.progress"
	BatchCreated      = "batch.created"
	BatchUpdated      = "batch.updated"
	LiveStateChanged  = "live.state_changed"
	LiveTelemetry     = "live.telemetry"
	ClipStatusChanged = "clip.status_changed"
	ArchiveUpdated    = "archive.updated"
	LinksUpdated      = "links.updated"
	ChatMessages       = "chat.messages"
	MetricsUpdated     = "metrics.updated"
	PermissionsUpdated = "permissions.updated"
)

// Event represents a single domain notification published onto the event bus.
type Event struct {
	Type   string            `json:"type"`
	Scope  map[string]string `json:"scope,omitempty"`
	UserID string            `json:"user_id,omitempty"`
	Data   any               `json:"data,omitempty"`
}

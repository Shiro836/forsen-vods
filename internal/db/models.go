package db

import (
	"time"

	"github.com/google/uuid"
)

// Archive sources.
const (
	SourceLive        = "live"
	SourceVODBackfill = "vod_backfill"
)

// Archive lifecycle statuses.
const (
	StatusRecording   = "recording"
	StatusRecorded    = "recorded"
	StatusTranscoding = "transcoding"
	StatusReady       = "ready"
	StatusFailed      = "failed"
)

// Video codecs.
const (
	CodecH264 = "h264"
	CodecAV1  = "av1"
)

// Transcode job statuses.
const (
	TranscodeQueued    = "queued"
	TranscodeRunning   = "running"
	TranscodeCompleted = "completed"
	TranscodeFailed    = "failed"
)

// Clip modes and job statuses.
const (
	ClipModeCopy = "copy"
	ClipModeH264 = "h264"

	ClipQueued  = "queued"
	ClipRunning = "running"
	ClipReady   = "ready"
	ClipFailed  = "failed"
)

// Emote & badge asset providers.
const (
	ProviderTwitch      = "twitch"
	Provider7TV         = "7tv"
	ProviderBTTV        = "bttv"
	ProviderFFZ         = "ffz"
	ProviderTwitchBadge = "twitch_badge"
)

// MutedSegment represents a muted audio range within a Twitch VOD.
type MutedSegment struct {
	OffsetMS   int64 `json:"offset_ms"`
	DurationMS int64 `json:"duration_ms"`
}

// Archive represents a row in the archives table.
type Archive struct {
	ID                uuid.UUID      `json:"id"`
	TwitchStreamID    *string        `json:"twitch_stream_id,omitempty"`
	TwitchVODID       *string        `json:"twitch_vod_id,omitempty"`
	Source            string         `json:"source"`
	Status            string         `json:"status"`
	ActiveCodec       string         `json:"active_codec"`
	Title             string         `json:"title"`
	Width             int            `json:"width"`
	Height            int            `json:"height"`
	FPS               float64        `json:"fps"`
	StartedAt         time.Time      `json:"started_at"`
	EndedAt           *time.Time     `json:"ended_at,omitempty"`
	DurationMS        int64          `json:"duration_ms"`
	SourceSizeBytes   int64          `json:"source_size_bytes"`
	ArchivedSizeBytes int64          `json:"archived_size_bytes"`
	HLSH264Key        string         `json:"hls_h264_key"`
	HLSAV1Key         string         `json:"hls_av1_key"`
	SegmentIndexKey   string         `json:"segment_index_key"`
	ThumbsVTTKey      string         `json:"thumbs_vtt_key"`
	EmoteManifestKey  string         `json:"emote_manifest_key"`
	ChatChunkCount    int            `json:"chat_chunk_count"`
	MutedSegments     []MutedSegment `json:"muted_segments"`
	HasAdWarning      bool           `json:"has_ad_warning"`
	H264DeletedAt     *time.Time     `json:"h264_deleted_at,omitempty"`
	ErrorMessage      string         `json:"error_message,omitempty"`
	CreatedAt         time.Time      `json:"created_at"`
	UpdatedAt         time.Time      `json:"updated_at"`
}

// ActiveHLSKey returns the MinIO key for the currently active HLS playlist.
func (a Archive) ActiveHLSKey() string {
	if a.ActiveCodec == CodecAV1 && a.HLSAV1Key != "" {
		return a.HLSAV1Key
	}
	return a.HLSH264Key
}

// ArchiveChapter represents a row in archive_chapters.
type ArchiveChapter struct {
	ID         int64     `json:"id"`
	ArchiveID  uuid.UUID `json:"archive_id"`
	OffsetMS   int64     `json:"offset_ms"`
	DurationMS int64     `json:"duration_ms"`
	GameID     string    `json:"game_id"`
	GameName   string    `json:"game_name"`
	Title      string    `json:"title"`
	BoxArtURL  string    `json:"box_art_url"`
	CreatedAt  time.Time `json:"created_at"`
}

// ViewerSample represents a time-series viewer count sample during a live stream.
type ViewerSample struct {
	ArchiveID   uuid.UUID `json:"archive_id"`
	OffsetMS    int64     `json:"offset_ms"`
	ViewerCount int       `json:"viewer_count"`
}

// Game represents cached Twitch game metadata.
type Game struct {
	GameID    string    `json:"game_id"`
	Name      string    `json:"name"`
	BoxArtURL string    `json:"box_art_url"`
	IGDBID    string    `json:"igdb_id"`
	UpdatedAt time.Time `json:"updated_at"`
}

// EmoteAsset represents a deduplicated mirrored emote or badge asset in MinIO.
type EmoteAsset struct {
	Provider    string    `json:"provider"`
	ExternalID  string    `json:"external_id"`
	Scale       string    `json:"scale"`
	StorageKey  string    `json:"storage_key"`
	Width       int       `json:"width"`
	Height      int       `json:"height"`
	Animated    bool      `json:"animated"`
	ZeroWidth   bool      `json:"zero_width"`
	ContentType string    `json:"content_type"`
	CreatedAt   time.Time `json:"created_at"`
}

// TranscodeJob represents a row in transcode_jobs.
type TranscodeJob struct {
	ID           uuid.UUID  `json:"id"`
	ArchiveID    uuid.UUID  `json:"archive_id"`
	Status       string     `json:"status"`
	Codec        string     `json:"codec"`
	Preset       int        `json:"preset"`
	ProgressPct  int16      `json:"progress_pct"`
	ChunksTotal  int        `json:"chunks_total"`
	ChunksDone   int        `json:"chunks_done"`
	AvgVMAF      *float32   `json:"avg_vmaf,omitempty"`
	InputBytes   int64      `json:"input_bytes"`
	OutputBytes  int64      `json:"output_bytes"`
	StartedAt    *time.Time `json:"started_at,omitempty"`
	FinishedAt   *time.Time `json:"finished_at,omitempty"`
	ErrorMessage string     `json:"error_message,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
}

// ClipJob represents a row in clip_jobs.
type ClipJob struct {
	ID             uuid.UUID `json:"id"`
	ArchiveID      uuid.UUID `json:"archive_id"`
	StartMS        int64     `json:"start_ms"`
	EndMS          int64     `json:"end_ms"`
	Mode           string    `json:"mode"`
	Status         string    `json:"status"`
	SnappedStartMS *int64    `json:"snapped_start_ms,omitempty"`
	SnappedEndMS   *int64    `json:"snapped_end_ms,omitempty"`
	FilePath       string    `json:"file_path"`
	FileSizeBytes  int64     `json:"file_size_bytes"`
	ErrorMessage   string    `json:"error_message,omitempty"`
	CreatedAt      time.Time `json:"created_at"`
	ExpiresAt      time.Time `json:"expires_at"`
}

// ArchiveFilter controls search, filtering, and pagination in ListArchives.
type ArchiveFilter struct {
	Query   string
	Game    string
	Codec   string
	Status  string
	Page    int
	PerPage int
}

// ArchiveSummary combines an Archive with its batch-loaded chapters and distinct game tags.
type ArchiveSummary struct {
	Archive
	Chapters  []ArchiveChapter `json:"chapters"`
	GameNames []string         `json:"game_names"`
}

// ArchiveListResult holds a paginated list of archives.
type ArchiveListResult struct {
	Items      []ArchiveSummary `json:"items"`
	TotalCount int              `json:"total_count"`
	Page       int              `json:"page"`
	PerPage    int              `json:"per_page"`
	TotalPages int              `json:"total_pages"`
}

// GameOption represents a game entry for the UI filter dropdown.
type GameOption struct {
	GameID       string `json:"game_id"`
	GameName     string `json:"game_name"`
	ArchiveCount int    `json:"archive_count"`
}

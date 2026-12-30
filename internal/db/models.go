package db

import (
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	SourceLive           = "live"
	SourceVODBackfill    = "vod_backfill"
	SourceExternalImport = "external_import"
)

const (
	StatusRecording   = "recording"
	StatusImporting   = "importing"
	StatusRecorded    = "recorded"
	StatusTranscoding = "transcoding"
	StatusReady       = "ready"
	StatusFailed      = "failed"
)

const (
	CodecH264 = "h264"
	CodecAV1  = "av1"
)

const (
	ClipModeCopy = "copy"
	ClipModeH264 = "h264"

	ClipQueued  = "queued"
	ClipRunning = "running"
	ClipReady   = "ready"
	ClipFailed  = "failed"
)

const (
	ProviderTwitch      = "twitch"
	Provider7TV         = "7tv"
	ProviderBTTV        = "bttv"
	ProviderFFZ         = "ffz"
	ProviderTwitchBadge = "twitch_badge"
)

const (
	LinkKindYouTube = "youtube"
	LinkKindCustom  = "custom"

	LinkSourceAuto   = "auto"
	LinkSourceManual = "manual"

	LinkSortDate     = "date"
	LinkSortViews    = "views"
	LinkSortWatched  = "watched"
	LinkSortDuration = "duration"
	LinkSortTitle    = "title"
	LinkSortChannel  = "channel"

	SortDirDesc = "desc"
	SortDirAsc  = "asc"

	LinkDurationShort  = "short"  // < 2m
	LinkDurationMedium = "medium" // 2–5m
	LinkDurationLong   = "long"   // 5–15m
	LinkDurationXLong  = "xlong"  // 15m+

	ArchiveSortDate     = "date"
	ArchiveSortDuration = "duration"
	ArchiveSortLinks    = "links"
	ArchiveSortTitle    = "title"

	ArchiveDurationShort  = "short"  // < 5h
	ArchiveDurationNormal = "normal" // 5–7h
	ArchiveDurationLong   = "long"   // 7h+
)

const (
	LinksScanPending   = "pending"
	LinksScanOK        = "ok"
	LinksScanWarning   = "warning"
	LinksScanDismissed = "dismissed"
	LinksScanFailed    = "failed"
)

const (
	RoleMod   = "mod"
	RoleAdmin = "admin"

	PermissionStatusGranted = "granted"
	PermissionStatusDenied  = "denied"
)

type User struct {
	ID           uuid.UUID  `json:"id"`
	TwitchUserID string     `json:"twitch_user_id"`
	TwitchLogin  string     `json:"twitch_login"`
	DisplayName  string     `json:"display_name"`
	AvatarURL    string     `json:"avatar_url"`
	LastSeenAt   *time.Time `json:"last_seen_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

type PermissionEntry struct {
	ID           uuid.UUID  `json:"id"`
	TwitchUserID string     `json:"twitch_user_id"`
	TwitchLogin  string     `json:"twitch_login"`
	Role         string     `json:"role"`
	Status       string     `json:"status"`
	GrantedBy    string     `json:"granted_by"`
	RevokedBy    string     `json:"revoked_by"`
	RevokedAt    *time.Time `json:"revoked_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

type MutedSegment struct {
	OffsetMS   int64 `json:"offset_ms"`
	DurationMS int64 `json:"duration_ms"`
}

type AdjacentArchive struct {
	ID        uuid.UUID `json:"id"`
	Title     string    `json:"title"`
	StartedAt time.Time `json:"started_at"`
}

type Archive struct {
	ID                uuid.UUID      `json:"id"`
	TwitchStreamID    *string        `json:"twitch_stream_id,omitempty"`
	TwitchVODID       *string        `json:"twitch_vod_id,omitempty"`
	ExternalSource    string         `json:"external_source,omitempty"`
	ExternalID        *string        `json:"external_id,omitempty"`
	ExternalURL       string         `json:"external_url,omitempty"`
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
	AV1PromotedAt     *time.Time     `json:"av1_promoted_at,omitempty"`
	H264DeletedAt     *time.Time     `json:"h264_deleted_at,omitempty"`
	ErrorMessage      string         `json:"error_message,omitempty"`
	LinksScanStatus   string         `json:"links_scan_status"`
	LinksScanWarning  string         `json:"links_scan_warning,omitempty"`
	CreatedAt         time.Time      `json:"created_at"`
	UpdatedAt         time.Time      `json:"updated_at"`
}

func (a Archive) ActiveHLSKey() string {
	if a.ActiveCodec == CodecAV1 && a.HLSAV1Key != "" {
		return a.HLSAV1Key
	}
	return a.HLSH264Key
}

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

type ViewerSample struct {
	ArchiveID   uuid.UUID `json:"archive_id"`
	OffsetMS    int64     `json:"offset_ms"`
	ViewerCount int       `json:"viewer_count"`
}

type Game struct {
	GameID    string    `json:"game_id"`
	Name      string    `json:"name"`
	BoxArtURL string    `json:"box_art_url"`
	IGDBID    string    `json:"igdb_id"`
	UpdatedAt time.Time `json:"updated_at"`
}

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

type Clip struct {
	ID             uuid.UUID  `json:"id"`
	ArchiveID      uuid.UUID  `json:"archive_id"`
	JobID          *uuid.UUID `json:"job_id,omitempty"`
	CreatedBy      string     `json:"created_by"`
	StartMS        int64      `json:"start_ms"`
	EndMS          int64      `json:"end_ms"`
	Format         string     `json:"format"`
	Status         string     `json:"status"`
	SnappedStartMS *int64     `json:"snapped_start_ms,omitempty"`
	SnappedEndMS   *int64     `json:"snapped_end_ms,omitempty"`
	FilePath       string     `json:"file_path"`
	FileSizeBytes  int64      `json:"file_size_bytes"`
	ErrorMessage   string     `json:"error_message,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
	ExpiresAt      time.Time  `json:"expires_at"`
}

// Mode aliases Format for HTML templates.
func (c Clip) Mode() string { return c.Format }

type ClipWithArchive struct {
	Clip
	ArchiveTitle string `json:"archive_title"`
}

// OffsetShift describes an incremental timeline shift applied at or after
// PreStitchOffsetMS during lossless VOD gap stitching.
type OffsetShift struct {
	PreStitchOffsetMS int64
	DeltaMS           int64
}

type ArchiveFilter struct {
	Query         string
	Game          string
	Codec         string
	Status        string
	IncludeFailed bool
	DateFrom      *time.Time
	DateTo        *time.Time
	Duration      string
	Sort          string
	Dir           string
	Page     int
	PerPage  int
}

type ArchiveSummary struct {
	Archive
	Chapters  []ArchiveChapter `json:"chapters"`
	GameNames []string         `json:"game_names"`
	LinkCount int              `json:"link_count"`
}

func (a ArchiveSummary) FirstChapterOffsetSec(gameName string) (int64, bool) {
	target := strings.TrimSpace(gameName)
	if target == "" {
		return 0, false
	}
	for _, ch := range a.Chapters {
		if strings.EqualFold(ch.GameName, target) {
			if ch.OffsetMS <= 0 {
				return 0, true
			}
			return ch.OffsetMS / 1000, true
		}
	}
	return 0, false
}

type ArchiveListResult struct {
	Items      []ArchiveSummary `json:"items"`
	TotalCount int              `json:"total_count"`
	Page       int              `json:"page"`
	PerPage    int              `json:"per_page"`
	TotalPages int              `json:"total_pages"`
}

type GameOption struct {
	GameID       string `json:"game_id"`
	GameName     string `json:"game_name"`
	BoxArtURL    string `json:"box_art_url,omitempty"`
	ArchiveCount int    `json:"archive_count"`
}

type RecentGameOption struct {
	GameID       string    `json:"game_id"`
	GameName     string    `json:"game_name"`
	BoxArtURL    string    `json:"box_art_url,omitempty"`
	ArchiveCount int       `json:"archive_count"`
	LastPlayedAt time.Time `json:"last_played_at"`
}

type ArchiveLink struct {
	ID               uuid.UUID `json:"id"`
	ArchiveID        uuid.UUID `json:"archive_id"`
	Kind             string    `json:"kind"`
	Source           string    `json:"source"`
	YouTubeID        string    `json:"youtube_id"`
	URL              string    `json:"url"`
	Title            string    `json:"title"`
	ChannelName      string    `json:"channel_name"`
	ChannelURL       string    `json:"channel_url"`
	ChannelAvatarKey string    `json:"channel_avatar_key,omitempty"`
	Tag              string    `json:"tag"`
	ThumbnailKey     string    `json:"thumbnail_key"`
	StartMS          int64     `json:"start_ms"`
	EndMS            int64     `json:"end_ms"`
	WatchedMS        int64     `json:"watched_ms"`
	YTDurationMS     int64     `json:"yt_duration_ms"`
	YTStartSec       int       `json:"yt_start_sec"`
	YTViewCount      *int64    `json:"yt_view_count,omitempty"`
	CreatedBy        string    `json:"created_by"`
	CreatedAt        time.Time `json:"created_at"`
	UpdatedAt        time.Time `json:"updated_at"`
}

type ArchiveLinkWithVOD struct {
	ArchiveLink
	ArchiveTitle     string    `json:"archive_title"`
	ArchiveStartedAt time.Time `json:"archive_started_at"`
	ArchiveStatus    string    `json:"archive_status"`
}

type LinkChannelOption struct {
	ChannelName string `json:"channel_name"`
	AvatarKey   string `json:"avatar_key,omitempty"`
	LinkCount   int    `json:"link_count"`
}

type LinkFilter struct {
	Query        string
	Kind         string
	Channel      string
	Tag          string
	DateFrom     *time.Time
	DateTo       *time.Time
	Duration     string
	MinWatchedMS int64
	ArchiveID    *uuid.UUID
	Sort         string
	Dir          string
	Page         int
	PerPage      int
}

type LinkListResult struct {
	Items      []ArchiveLinkWithVOD `json:"items"`
	TotalCount int                  `json:"total_count"`
	Page       int                  `json:"page"`
	PerPage    int                  `json:"per_page"`
	TotalPages int                  `json:"total_pages"`
}

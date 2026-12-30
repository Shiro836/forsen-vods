package web

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"reflect"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/linkle"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/transcode"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// LiveState represents the live ingest recorder snapshot shown in the UI and /api/health.
type LiveState struct {
	State       string `json:"state"` // "idle" | "recording" | "grace_period"
	ArchiveID   string `json:"archive_id"`
	Title       string `json:"title"`
	GameName    string `json:"game_name"`
	ViewerCount int    `json:"viewer_count"`
	DurationMS  int64  `json:"duration_ms"`
	HasAdWarn   bool   `json:"has_ad_warning"`
}

// IngestController decouples internal/web from internal/ingest.
type IngestController interface {
	LiveState() LiveState
	LiveUserMessageCount(archiveID uuid.UUID, twitchUserID string) (int, bool)
	LiveUserMessages(archiveID uuid.UUID, twitchUserID string) ([]chat.Message, bool)
}

// TranscodeController decouples internal/web from internal/transcode.
type TranscodeController interface {
	RunningCount() int
}

// RemoteBundleImporter validates, uploads, and promotes an AV1 tar bundle from a remote worker.
// Satisfied directly by *transcode.BundleImporter.
type RemoteBundleImporter interface {
	ImportAV1Bundle(ctx context.Context, archiveID uuid.UUID, r io.Reader) (*transcode.BundleImportResult, error)
}

// JobController decouples internal/web from internal/jobs.
// Satisfied directly by *jobs.Service.
type JobController interface {
	ListBatches(ctx context.Context, limit int) ([]*jobs.BatchSummary, error)
	GetBatch(ctx context.Context, id uuid.UUID) (*jobs.JobBatch, error)
	ListJobsByBatch(ctx context.Context, batchID uuid.UUID) ([]*jobs.Job, error)
	GetJob(ctx context.Context, id uuid.UUID) (*jobs.Job, error)
	CancelJob(ctx context.Context, id uuid.UUID) (bool, error)
	CancelBatch(ctx context.Context, batchID uuid.UUID) (int, error)
	RetryJob(ctx context.Context, id uuid.UUID) (*jobs.Job, error)
	RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*jobs.Job, error)
}

// BackfillRequest configures an admin-triggered modular VOD backfill DAG batch.
type BackfillRequest struct {
	Source         string
	VODID          string
	From           *time.Time
	To             *time.Time
	Limit          int
	SortAsc        bool
	MaxPendingH264 int
	CreatedBy      string
}

// SyncVODCatalogRequest configures an admin-triggered VOD source map sync DAG batch.
type SyncVODCatalogRequest struct {
	Source    string
	From      *time.Time
	To        *time.Time
	CreatedBy string
}

// ErrNoBackfillCandidates signals that no missing VODs matched a backfill request.
var ErrNoBackfillCandidates = errors.New("web: no missing VODs match the selected filters")

// ErrNoUnmuteCandidates signals that no ready AV1 archives currently have muted audio.
var ErrNoUnmuteCandidates = errors.New("web: no ready AV1 archives with muted audio found")

// ErrArchiveNotReadyAV1 signals that the target archive is not in ready AV1 state.
var ErrArchiveNotReadyAV1 = errors.New("web: archive is not ready AV1")

// ErrNoSignalsCandidates signals that all archives with links/chapters and chat already have signals.
var ErrNoSignalsCandidates = errors.New("web: no archives need link signal computation")

// PipelineController decouples internal/web from the pipeline DAG orchestrator.
type PipelineController interface {
	TriggerBackfillBatch(ctx context.Context, req BackfillRequest) (*jobs.JobBatch, error)
	TriggerSyncVODCatalogBatch(ctx context.Context, req SyncVODCatalogRequest) (*jobs.JobBatch, error)
	TriggerStitchBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error)
	TriggerTranscodeBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error)
	TriggerExtractLinksBatch(ctx context.Context, archiveID uuid.UUID, fullVOD bool, createdBy string) (*jobs.JobBatch, error)
	TriggerImportChatBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error)
	TriggerUnmuteBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error)
	TriggerComputeSignalsBatch(ctx context.Context, force bool, createdBy string) (*jobs.JobBatch, error)
}

// GameEngine decouples internal/web from internal/linkle.
// Satisfied directly by *linkle.Engine.
type GameEngine interface {
	ListGames(ctx context.Context, callerRole string) ([]linkle.GameCatalogEntry, error)
	GetGame(ctx context.Context, gameID, callerRole string) (*linkle.GameCatalogEntry, error)
	UpdateGameConfig(ctx context.Context, cfg *db.LinkleGameConfig) error
	PreviewAST(ctx context.Context, entity, dsl string, limit int) (*linkle.ASTPreviewResult, error)
	StartSession(ctx context.Context, req linkle.StartSessionReq) (*linkle.PublicBoardView, error)
	GetSessionView(ctx context.Context, sessionID uuid.UUID, callerRole, playerKey string) (*linkle.PublicBoardView, error)
	SubmitTurn(ctx context.Context, sessionID uuid.UUID, callerRole, playerKey string, action linkle.TurnAction) (*linkle.PublicBoardView, error)
	VerifyAssetToken(token string) (storageKey, contentType string, err error)
}

// LinkHelper decouples internal/web from internal/links for manual segment creation & editing.
type LinkHelper interface {
	ResolveYouTubeLink(ctx context.Context, rawURL string) (*links.VideoMeta, string, int, error)
	CaptureFrameThumbnail(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (string, error)
}

// TwitchUserResolver decouples internal/web from internal/twitch for resolving Twitch logins to user IDs.
type TwitchUserResolver interface {
	GetUserByLogin(ctx context.Context, login string) (*twitch.User, error)
}

// HealthDB is the narrow database contract for health probes.
type HealthDB interface {
	Ping(ctx context.Context) error
}

// ArchiveReadDB is the narrow database contract for public archive, game, chapter, and viewer reads.
type ArchiveReadDB interface {
	ListArchives(ctx context.Context, filter db.ArchiveFilter) (*db.ArchiveListResult, error)
	ListDistinctGames(ctx context.Context, query string, limit int) ([]db.GameOption, error)
	ListRecentGames(ctx context.Context, limit int) ([]db.RecentGameOption, error)
	GetGameBoxArtURL(ctx context.Context, gameName string) (string, error)
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	GetAdjacentArchives(ctx context.Context, id uuid.UUID, startedAt time.Time) (prev *db.AdjacentArchive, next *db.AdjacentArchive, err error)
	ListChapters(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error)
	ListViewerSamples(ctx context.Context, archiveID uuid.UUID) ([]db.ViewerSample, error)
	GetViewerSampleStats(ctx context.Context, archiveID uuid.UUID) (peak int, avg int, err error)
}

// ArchiveAdminDB is the narrow database contract for admin archive mutations and VOD catalog browsing.
type ArchiveAdminDB interface {
	UpdateArchiveTitle(ctx context.Context, id uuid.UUID, title string) error
	DeleteArchive(ctx context.Context, id uuid.UUID) error
	ListVODCatalog(ctx context.Context, filter db.VODCatalogFilter) (*db.VODCatalogListResult, error)
}

// LinkFeedDB is the narrow database contract for public reaction links browsing.
type LinkFeedDB interface {
	ListLinksFeed(ctx context.Context, filter db.LinkFilter) (*db.LinkListResult, error)
	ListDistinctLinkChannels(ctx context.Context, query string, limit int) ([]db.LinkChannelOption, error)
	GetChannelAvatarKey(ctx context.Context, channelName string) (string, error)
	ListArchiveLinks(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveLink, error)
}

// SegmentModDB is the narrow database contract for moderator segment CRUD and link scan warnings.
type SegmentModDB interface {
	GetArchiveLinkByID(ctx context.Context, id uuid.UUID) (*db.ArchiveLink, error)
	CreateArchiveLink(ctx context.Context, link db.ArchiveLink) (*db.ArchiveLink, error)
	UpdateArchiveLink(ctx context.Context, id uuid.UUID, p db.UpdateArchiveLinkParams) (*db.ArchiveLink, error)
	DeleteArchiveLink(ctx context.Context, id uuid.UUID) error
	UpdateArchiveLinksScanStatus(ctx context.Context, archiveID uuid.UUID, status, warning string) error
	ListArchivesWithLinkWarnings(ctx context.Context, limit int) ([]db.Archive, error)
}

// ClipWebDB is the narrow database contract for clip listing, lookup, and per-user concurrency checks.
type ClipWebDB interface {
	ListClipsByArchive(ctx context.Context, archiveID uuid.UUID, limit int) ([]db.Clip, error)
	CountActiveClipsByUser(ctx context.Context, createdBy string) (int, error)
	GetClip(ctx context.Context, id uuid.UUID) (*db.Clip, error)
}

// UserPermissionDB is the narrow database contract for Twitch OAuth users and RBAC roles.
type UserPermissionDB interface {
	UpsertUser(ctx context.Context, twitchUserID, login, displayName, avatarURL string) (*db.User, error)
	TouchUserLastSeen(ctx context.Context, twitchUserID string) error
	GetUserRoles(ctx context.Context, twitchUserID string) (isMod bool, isAdmin bool, err error)
	GrantRole(ctx context.Context, twitchUserID, twitchLogin, role, grantedBy string) error
	RevokeRole(ctx context.Context, twitchUserID, role, revokedBy string) error
	ListGrantedRoles(ctx context.Context, role string) ([]db.PermissionEntry, error)
}

// SiteCounterDB is the narrow database contract for persistent site-wide lifetime counters.
type SiteCounterDB interface {
	IncrementSiteCounter(ctx context.Context, key string, delta int64) error
}

// LinkleWebDB is the narrow database contract for Linkle signal coverage stats.
type LinkleWebDB interface {
	GetLinkSignalsStats(ctx context.Context) (*db.LinkSignalsStats, error)
}

// ArchiveDB composes all domain database contracts required by the web layer.
// Satisfied directly by *db.Store.
type ArchiveDB interface {
	HealthDB
	ArchiveReadDB
	ArchiveAdminDB
	LinkFeedDB
	SegmentModDB
	ClipWebDB
	UserPermissionDB
	SiteCounterDB
	LinkleWebDB
}

// ObjectStore is the narrow object storage contract required by the web layer.
// Satisfied directly by *storage.Client.
type ObjectStore interface {
	EnsureBucket(ctx context.Context) error
	PresignGetURI(ctx context.Context, key string, ttl time.Duration, downloadFilename string) (string, error)
	GetStream(ctx context.Context, key string) (io.ReadCloser, storage.ObjectInfo, error)
	GetStreamRange(ctx context.Context, key string, start, end int64) (io.ReadCloser, storage.ObjectInfo, error)
	GetBytes(ctx context.Context, key string) ([]byte, error)
	Head(ctx context.Context, key string) (storage.ObjectInfo, error)
	GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error)
	DeleteObject(ctx context.Context, key string) error
	DeletePrefix(ctx context.Context, prefix string) (int, error)
}

// ScratchQuota is the narrow tmpfs quota contract required by the web layer.
// Satisfied directly by *storage.QuotaGuard.
type ScratchQuota interface {
	FreeGiB() (float64, error)
	MinFreeGiB() int
}

// ClipController is the narrow VOD cutter contract required by the web layer.
// Satisfied directly by *cutter.Service.
type ClipController interface {
	SubmitClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, format, createdBy string) (*db.Clip, error)
	RunningCount() int
	DownloadFilename(archive *db.Archive, clip *db.Clip) string
}

var (
	_ ArchiveDB          = (*db.Store)(nil)
	_ ObjectStore        = (*storage.Client)(nil)
	_ ScratchQuota       = (*storage.QuotaGuard)(nil)
	_ ClipController     = (*cutter.Service)(nil)
	_ JobController      = (*jobs.Service)(nil)
	_ LinkHelper           = (*links.Extractor)(nil)
	_ TwitchUserResolver   = (*twitch.HelixClient)(nil)
	_ RemoteBundleImporter = (*transcode.BundleImporter)(nil)
	_ GameEngine           = (*linkle.Engine)(nil)
)

// Deps holds all dependencies for constructing a web.Server cleanly in one call.
type Deps struct {
	Config         config.Config
	DB             ArchiveDB
	Store          ObjectStore
	Quota          ScratchQuota
	Cutter         ClipController
	Ingest         IngestController
	Transcode      TranscodeController
	BundleImporter RemoteBundleImporter
	EventBus       *events.Bus
	Jobs           JobController
	Pipeline       PipelineController
	LinkHelper     LinkHelper
	TwitchUsers    TwitchUserResolver
	Games          GameEngine
	Logger         *slog.Logger
}

type noopIngestController struct{}

func (noopIngestController) LiveState() LiveState {
	return LiveState{State: "idle"}
}

func (noopIngestController) LiveUserMessageCount(uuid.UUID, string) (int, bool) {
	return 0, false
}

func (noopIngestController) LiveUserMessages(uuid.UUID, string) ([]chat.Message, bool) {
	return nil, false
}

type noopTranscodeController struct{}

func (noopTranscodeController) RunningCount() int { return 0 }

func isTypedNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer, reflect.Interface, reflect.Slice, reflect.Map, reflect.Func, reflect.Chan:
		return rv.IsNil()
	default:
		return false
	}
}

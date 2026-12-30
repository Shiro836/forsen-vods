package web

import (
	"context"
	"fmt"
	"html/template"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	webassets "github.com/Shiro836/forsen-vods/web"
)

const (
	defaultHealthCacheTTL = 5 * time.Second
	clipRateLimitMax      = 5
	clipRateLimitWindow   = time.Minute
	maxActiveClipsPerUser = 3
	maxThumbCaptures      = 2
	maxFullVODDownloads   = 8
)

// Server serves the SSR HTML UI, HTMX partials, media presign/X-Accel-Redirect
// endpoints, health check JSON, and Twitch OAuth2 DB-permissioned mod/admin endpoints.
type Server struct {
	cfg         config.Config
	db          ArchiveDB
	store       ObjectStore
	quota       ScratchQuota
	cutter      ClipController
	ingest      IngestController
	transcode      TranscodeController
	bundleImporter RemoteBundleImporter
	eventBus       *events.Bus
	jobs        JobController
	pipeline    PipelineController
	linkHelper  LinkHelper
	twitchUsers TwitchUserResolver
	games       GameEngine
	logger      *slog.Logger

	pages     map[string]*template.Template
	partials  map[string]*template.Template
	cspHeader string
	handler      http.Handler

	clipLimiter *slidingWindowLimiter
	sseLimiter  *sseConnLimiter
	thumbSem        chan struct{}
	fullVODSem      chan struct{}
	bundleUploadSem chan struct{}

	healthCacheTTL time.Duration
	healthMu       sync.Mutex
	healthCached   healthCacheEntry

	lastSeenMu        sync.Mutex
	lastSeenAt        map[string]time.Time
	pendingWatchedSec atomic.Int64

	startedAt         time.Time
	startupDBCheckWin time.Duration

	userChatCache *userChatIndexCache

	// Optional overrides for Twitch OAuth endpoints & HTTP client (used in unit tests).
	oauthAuthURL string
	oauthTokURL  string
	oauthUserURL string
	oauthHTTP    *http.Client
}

// NewServer constructs a fully wired HTTP Server from a single Deps struct.
func NewServer(deps Deps) (*Server, error) {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}

	if isTypedNil(deps.DB) {
		deps.DB = nil
	}
	if isTypedNil(deps.Store) {
		deps.Store = nil
	}
	if isTypedNil(deps.Quota) {
		deps.Quota = nil
	}
	if isTypedNil(deps.Cutter) {
		deps.Cutter = nil
	}
	if isTypedNil(deps.Ingest) {
		deps.Ingest = noopIngestController{}
	}
	if isTypedNil(deps.Transcode) {
		deps.Transcode = noopTranscodeController{}
	}
	if isTypedNil(deps.BundleImporter) {
		deps.BundleImporter = nil
	}
	if isTypedNil(deps.Jobs) {
		deps.Jobs = nil
	}
	if isTypedNil(deps.Pipeline) {
		deps.Pipeline = nil
	}
	if isTypedNil(deps.LinkHelper) {
		deps.LinkHelper = nil
	}
	if isTypedNil(deps.TwitchUsers) {
		deps.TwitchUsers = nil
	}
	if isTypedNil(deps.Games) {
		deps.Games = nil
	}

	pages, partials, err := parseTemplates(webassets.TemplatesFS)
	if err != nil {
		return nil, fmt.Errorf("web: parse templates: %w", err)
	}

	s := &Server{
		cfg:            deps.Config,
		db:             deps.DB,
		store:          deps.Store,
		quota:          deps.Quota,
		cutter:         deps.Cutter,
		ingest:         deps.Ingest,
		transcode:       deps.Transcode,
		bundleImporter:  deps.BundleImporter,
		eventBus:        deps.EventBus,
		jobs:           deps.Jobs,
		pipeline:       deps.Pipeline,
		linkHelper:     deps.LinkHelper,
		twitchUsers:    deps.TwitchUsers,
		games:          deps.Games,
		logger:         logger.With("component", "web"),
		pages:          pages,
		partials:       partials,
		clipLimiter:    newSlidingWindowLimiter(clipRateLimitMax, clipRateLimitWindow),
		sseLimiter:     newSSEConnLimiter(defaultSSEGlobalLimit, defaultSSEUserLimit, defaultSSEIPLimit),
		thumbSem:        make(chan struct{}, maxThumbCaptures),
		fullVODSem:      make(chan struct{}, maxFullVODDownloads),
		bundleUploadSem: make(chan struct{}, maxRemoteBundleUploads),
		healthCacheTTL: defaultHealthCacheTTL,
		lastSeenAt:     make(map[string]time.Time),
		startedAt:      time.Now(),
		userChatCache:  newUserChatIndexCache(deps.Store, maxUserIndexCacheEntries),
	}
	s.cspHeader = s.buildCSPHeader()
	s.handler = s.buildHandler()
	return s, nil
}

// Handler returns the root http.Handler wrapped with recovery, logging, security headers, body limits, and CSRF protection.
func (s *Server) Handler() http.Handler {
	return s.handler
}

// ServeHTTP allows *Server to be passed directly as http.Server.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

// FlushPendingCounters persists buffered video watch-time seconds into PostgreSQL.
func (s *Server) FlushPendingCounters(ctx context.Context) {
	if s.db == nil {
		return
	}
	delta := s.pendingWatchedSec.Swap(0)
	if delta <= 0 {
		return
	}
	if err := s.db.IncrementSiteCounter(ctx, db.SiteCounterWatchedSeconds, delta); err != nil {
		s.pendingWatchedSec.Add(delta)
		s.logger.Warn("flush watched_seconds failed", "delta", delta, "err", err)
	}
}

func (s *Server) buildHandler() http.Handler {
	mux := http.NewServeMux()

	// Auth, crawler policy & health endpoints
	mux.HandleFunc("GET /robots.txt", s.handleRobotsTxt)
	mux.HandleFunc("HEAD /robots.txt", s.handleRobotsTxt)
	mux.HandleFunc("GET /login", s.handleLoginPage)
	mux.HandleFunc("GET /auth/twitch/login", s.handleTwitchLogin)
	mux.HandleFunc("GET /auth/twitch/callback", s.handleTwitchCallback)
	mux.HandleFunc("POST /auth/logout", s.handleLogout)
	mux.HandleFunc("GET /api/health", s.handleHealth)
	mux.HandleFunc("POST /api/internal/archives/{id}/av1-bundle", s.handleUploadAV1Bundle)

	// Public viewing pages (optionalUser hydrates .User if logged in; zero login wall)
	mux.Handle("GET /{$}", s.optionalUser(http.HandlerFunc(s.handleHome)))
	mux.Handle("GET /vods", s.optionalUser(http.HandlerFunc(s.handleIndex)))
	mux.HandleFunc("GET /vods/partials/games", s.handleVODsGamesPartial)
	mux.Handle("GET /links", s.optionalUser(http.HandlerFunc(s.handleLinks)))
	mux.HandleFunc("GET /links/partials/channels", s.handleLinksChannelsPartial)
	mux.Handle("GET /vod/{id}", s.optionalUser(http.HandlerFunc(s.handleVODWatch)))
	mux.Handle("GET /metrics", s.optionalUser(http.HandlerFunc(s.handleMetrics)))
	mux.Handle("GET /vod/{id}/partials/links", s.optionalUser(http.HandlerFunc(s.handleVODLinksPartial)))

	// Linkle games (visibility-gated per game in DB; admin-only while all games have visibility='admin')
	mux.Handle("GET /games", s.optionalUser(http.HandlerFunc(s.handleGamesHub)))
	mux.Handle("GET /games/asset/{token}", s.optionalUser(http.HandlerFunc(s.handleGameAsset)))
	mux.Handle("GET /games/{slug}", s.optionalUser(http.HandlerFunc(s.handleGamePlay)))
	mux.Handle("POST /games/{slug}/sessions", s.optionalUser(http.HandlerFunc(s.handleGameCreateSession)))
	mux.Handle("POST /games/{slug}/sessions/{id}/turn", s.optionalUser(http.HandlerFunc(s.handleGameSubmitTurn)))

	// Hot-path public partials, media, chat chunks, and clip/VOD downloads (zero cookie/DB auth overhead)
	mux.HandleFunc("GET /partials/home/links", s.handleHomeLinksPartial)
	mux.HandleFunc("GET /partials/home/games", s.handleHomeGamesPartial)
	mux.HandleFunc("GET /partials/home/streams", s.handleHomeStreamsPartial)
	mux.HandleFunc("GET /vod/{id}/download", s.handleVODDownload)
	mux.HandleFunc("HEAD /vod/{id}/download", s.handleVODDownload)
	mux.HandleFunc("GET /vod/{id}/partials/header", s.handleVODHeaderPartial)
	mux.HandleFunc("GET /vod/{id}/partials/chapters", s.handleVODChaptersPartial)
	mux.HandleFunc("GET /vod/{id}/partials/clips", s.handleVODClipsPartial)
	mux.HandleFunc("GET /clips/{id}", s.handleClipStatus)
	mux.HandleFunc("GET /clips/{id}/download", s.handleClipDownload)
	mux.HandleFunc("GET /partials/live-banner", s.handleLiveBanner)
	mux.HandleFunc("GET /media/{key...}", s.handleMedia)
	mux.HandleFunc("GET /vod/{id}/chat/mine", s.handleVODMyChat)
	mux.HandleFunc("GET /vod/{id}/chat/{chunk}", s.handleVODChatChunk)

	// Server-Sent Events (public for live/archives/links/clips/chat/metrics; admin-only for jobs/permissions)
	mux.HandleFunc("GET /sse", s.handleSSE)

	// Login-required clip submission
	mux.Handle("POST /clips", s.requireLogin(http.HandlerFunc(s.handleCreateClip)))

	// Moderator endpoints (DB-backed mod OR admin role)
	mux.Handle("GET /mod", s.requireModAuth(http.HandlerFunc(s.handleMod)))
	mux.Handle("GET /mod/partials/link-warnings", s.requireModAuth(http.HandlerFunc(s.handleModLinkWarningsPartial)))
	mux.Handle("GET /mod/partials/archive-options", s.requireModAuth(http.HandlerFunc(s.handleModArchiveOptionsPartial)))
	mux.Handle("POST /mod/links/{id}/dismiss", s.requireModAuth(http.HandlerFunc(s.handleModLinkDismiss)))
	mux.Handle("POST /mod/links/{id}/rescan", s.requireModAuth(http.HandlerFunc(s.handleModLinkRescan)))
	mux.Handle("POST /mod/segments", s.requireModAuth(http.HandlerFunc(s.handleModCreateSegment)))
	mux.Handle("POST /mod/segments/{id}/edit", s.requireModAuth(http.HandlerFunc(s.handleModEditSegment)))
	mux.Handle("POST /mod/segments/{id}/delete", s.requireModAuth(http.HandlerFunc(s.handleModDeleteSegment)))

	// Admin endpoints (DB-backed admin role ONLY)
	mux.Handle("GET /admin", s.requireAdminAuth(http.HandlerFunc(s.handleAdmin)))
	mux.Handle("GET /admin/partials/failed-archives", s.requireAdminAuth(http.HandlerFunc(s.handleAdminFailedArchivesPartial)))
	mux.Handle("GET /admin/partials/manage-archive", s.requireAdminAuth(http.HandlerFunc(s.handleAdminManageArchivePartial)))
	mux.Handle("GET /admin/partials/archive-options", s.requireAdminAuth(http.HandlerFunc(s.handleAdminArchiveOptionsPartial)))
	mux.Handle("GET /admin/partials/vod-catalog", s.requireAdminAuth(http.HandlerFunc(s.handleAdminVODCatalogPartial)))
	mux.Handle("GET /admin/partials/permissions", s.requireAdminAuth(http.HandlerFunc(s.handleAdminPermissionsPartial)))
	mux.Handle("POST /admin/permissions/grant", s.requireAdminAuth(http.HandlerFunc(s.handleAdminGrantPermission)))
	mux.Handle("POST /admin/permissions/revoke", s.requireAdminAuth(http.HandlerFunc(s.handleAdminRevokePermission)))
	mux.Handle("POST /admin/backfill", s.requireAdminAuth(http.HandlerFunc(s.handleAdminBackfill)))
	mux.Handle("POST /admin/backfill/sync", s.requireAdminAuth(http.HandlerFunc(s.handleAdminSyncVODCatalog)))
	mux.Handle("POST /admin/stitch", s.requireAdminAuth(http.HandlerFunc(s.handleAdminStitch)))
	mux.Handle("POST /admin/stitch/{id}", s.requireAdminAuth(http.HandlerFunc(s.handleAdminStitch)))
	mux.Handle("POST /admin/transcode/{id}/retry", s.requireAdminAuth(http.HandlerFunc(s.handleAdminTranscodeRetry)))
	mux.Handle("POST /admin/archives/{id}/title", s.requireAdminAuth(http.HandlerFunc(s.handleAdminUpdateArchiveTitle)))
	mux.Handle("POST /admin/archives/{id}/delete", s.requireAdminAuth(http.HandlerFunc(s.handleAdminDeleteArchive)))
	mux.Handle("POST /admin/archives/{id}/import-chat", s.requireAdminAuth(http.HandlerFunc(s.handleAdminImportChat)))
	mux.Handle("POST /admin/archives/{id}/extract-links", s.requireAdminAuth(http.HandlerFunc(s.handleAdminExtractLinks)))
	mux.Handle("POST /admin/archives/{id}/unmute", s.requireAdminAuth(http.HandlerFunc(s.handleAdminUnmute)))
	mux.Handle("POST /admin/unmute", s.requireAdminAuth(http.HandlerFunc(s.handleAdminUnmute)))

	// Admin Games Lab & AST Query Playground (strictly DB-backed admin role)
	mux.Handle("GET /admin/games", s.requireAdminAuth(http.HandlerFunc(s.handleAdminGames)))
	mux.Handle("POST /admin/games/ast-preview", s.requireAdminAuth(http.HandlerFunc(s.handleAdminASTPreview)))
	mux.Handle("POST /admin/games/{slug}/config", s.requireAdminAuth(http.HandlerFunc(s.handleAdminUpdateGameConfig)))
	mux.Handle("POST /admin/games/signals/backfill", s.requireAdminAuth(http.HandlerFunc(s.handleAdminSignalsBackfill)))

	// Admin Jobs UI & controls
	// Jobs pages & API: read-only visibility for mods & admins; mutating actions strictly admin-only.
	mux.Handle("GET /jobs", s.requireModAuth(http.HandlerFunc(s.handleJobsPage)))
	mux.Handle("GET /jobs/partials/batches", s.requireModAuth(http.HandlerFunc(s.handleJobsBatchesPartial)))
	mux.Handle("GET /jobs/batch/{id}", s.requireModAuth(http.HandlerFunc(s.handleJobsBatchDetail)))
	mux.Handle("GET /jobs/batch/{id}/partials/jobs", s.requireModAuth(http.HandlerFunc(s.handleJobsBatchJobsPartial)))
	mux.Handle("POST /jobs/batch/{id}/retry", s.requireAdminAuth(http.HandlerFunc(s.handleJobsBatchRetry)))
	mux.Handle("POST /jobs/batch/{id}/cancel", s.requireAdminAuth(http.HandlerFunc(s.handleJobsBatchCancel)))
	mux.Handle("POST /jobs/{id}/retry", s.requireAdminAuth(http.HandlerFunc(s.handleJobsJobRetry)))
	mux.Handle("POST /jobs/{id}/cancel", s.requireAdminAuth(http.HandlerFunc(s.handleJobsJobCancel)))
	mux.Handle("GET /api/batches", s.requireModAuth(http.HandlerFunc(s.handleAPIBatches)))
	mux.Handle("GET /api/batches/{id}/jobs", s.requireModAuth(http.HandlerFunc(s.handleAPIBatchJobs)))

	// Pre-compressed (Brotli + Gzip) embedded static assets with per-file ETags
	staticSrv := staticAssetsHandler(prebuiltStaticAssets())
	mux.Handle("GET /static/{path...}", staticSrv)
	mux.Handle("HEAD /static/{path...}", staticSrv)

	// Styled 404 catch-all for unknown paths
	mux.HandleFunc("/", s.handleNotFound)

	return metrics.Middleware(
		s.recoverMiddleware(
			s.loggingMiddleware(
				s.botGuardMiddleware(
					s.securityHeadersMiddleware(
						s.maxBodyMiddleware(
							s.csrfMiddleware(
								s.responseETagMiddleware(mux),
							),
						),
					),
				),
			),
		),
	)
}

func (s *Server) handleNotFound(w http.ResponseWriter, r *http.Request) {
	s.renderError(w, r, http.StatusNotFound, "Page Not Found", "The page you are looking for does not exist.")
}

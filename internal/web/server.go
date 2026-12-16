package web

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"io/fs"
	"log/slog"
	"math"
	"net/http"
	"net/url"
	"runtime/debug"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
	webassets "github.com/Shiro836/forsen-vods/web"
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
}

// TranscodeController decouples internal/web from internal/transcode.
type TranscodeController interface {
	RunningCount() int
}

// JobController decouples internal/web from internal/jobs.
// Satisfied directly by *jobs.Service.
type JobController interface {
	ListBatches(ctx context.Context, limit int) ([]*jobs.BatchSummary, error)
	GetBatch(ctx context.Context, id uuid.UUID) (*jobs.JobBatch, error)
	ListJobsByBatch(ctx context.Context, batchID uuid.UUID) ([]*jobs.Job, error)
	ListRecentJobs(ctx context.Context, limit int) ([]*jobs.Job, error)
	GetJob(ctx context.Context, id uuid.UUID) (*jobs.Job, error)
	CancelJob(ctx context.Context, id uuid.UUID) (bool, error)
	CancelBatch(ctx context.Context, batchID uuid.UUID) (int, error)
	RetryJob(ctx context.Context, id uuid.UUID) (*jobs.Job, error)
	RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*jobs.Job, error)
	CountRunning(ctx context.Context) (int, error)
}

// PipelineController decouples internal/web from the pipeline DAG orchestrator.
type PipelineController interface {
	TriggerBackfillBatch(ctx context.Context, vodID string, limit int, createdBy string) (*jobs.JobBatch, error)
	TriggerStitchBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error)
	TriggerTranscodeBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error)
	TriggerExtractLinksBatch(ctx context.Context, archiveID uuid.UUID, fullVOD bool, createdBy string) (*jobs.JobBatch, error)
}

// LinkHelper decouples internal/web from internal/links for manual segment creation.
type LinkHelper interface {
	ResolveYouTubeLink(ctx context.Context, rawURL string) (*links.VideoMeta, string, int, error)
	CaptureFrameThumbnail(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (string, error)
}

// TwitchUserResolver decouples internal/web from internal/twitch for resolving Twitch logins to user IDs.
type TwitchUserResolver interface {
	GetUserByLogin(ctx context.Context, login string) (*twitch.User, error)
}

// Narrow internal interfaces satisfied by *db.Store, *storage.Client,
// *storage.QuotaGuard, and *cutter.Service for clean unit testing.
type archiveDB interface {
	Ping(ctx context.Context) error
	ListArchives(ctx context.Context, filter db.ArchiveFilter) (*db.ArchiveListResult, error)
	ListDistinctGames(ctx context.Context) ([]db.GameOption, error)
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	ListChapters(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error)
	ListViewerSamples(ctx context.Context, archiveID uuid.UUID) ([]db.ViewerSample, error)
	ListRecentClips(ctx context.Context, limit int) ([]db.ClipJob, error)
	GetClipJob(ctx context.Context, id uuid.UUID) (*db.ClipJob, error)
	MarkArchiveRecordedForRetry(ctx context.Context, id uuid.UUID) error
	ListLinksFeed(ctx context.Context, filter db.LinkFilter) (*db.LinkListResult, error)
	ListArchiveLinks(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveLink, error)
	GetArchiveLinkByID(ctx context.Context, id uuid.UUID) (*db.ArchiveLink, error)
	CreateArchiveLink(ctx context.Context, link db.ArchiveLink) (*db.ArchiveLink, error)
	DeleteArchiveLink(ctx context.Context, id uuid.UUID) error
	UpdateArchiveLinksScanStatus(ctx context.Context, archiveID uuid.UUID, status, warning string) error
	ListArchivesWithLinkWarnings(ctx context.Context, limit int) ([]db.Archive, error)
	UpsertUser(ctx context.Context, twitchUserID, login, displayName, avatarURL string) (*db.User, error)
	GetUserRoles(ctx context.Context, twitchUserID string) (isMod bool, isAdmin bool, err error)
	GrantRole(ctx context.Context, twitchUserID, twitchLogin, role, grantedBy string) error
	RevokeRole(ctx context.Context, twitchUserID, role, revokedBy string) error
	ListGrantedRoles(ctx context.Context, role string) ([]db.PermissionEntry, error)
}

type objectStore interface {
	EnsureBucket(ctx context.Context) error
	PresignGetURI(ctx context.Context, key string, ttl time.Duration, downloadFilename string) (string, error)
	GetStream(ctx context.Context, key string) (io.ReadCloser, minio.ObjectInfo, error)
}

type scratchQuota interface {
	FreeGiB() (float64, error)
	MinFreeGiB() int
	BaseDir() string
}

type clipController interface {
	SubmitClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, mode string) (*db.ClipJob, error)
	RunningCount() int
	DownloadFilename(archive *db.Archive, job *db.ClipJob) string
}

var (
	_ archiveDB          = (*db.Store)(nil)
	_ objectStore        = (*storage.Client)(nil)
	_ scratchQuota       = (*storage.QuotaGuard)(nil)
	_ clipController     = (*cutter.Service)(nil)
	_ JobController      = (*jobs.Service)(nil)
	_ LinkHelper         = (*links.Extractor)(nil)
	_ TwitchUserResolver = (*twitch.HelixClient)(nil)
)

type noopIngestController struct{}

func (noopIngestController) LiveState() LiveState {
	return LiveState{State: "idle"}
}

type noopTranscodeController struct{}

func (noopTranscodeController) RunningCount() int { return 0 }

// Server serves the SSR HTML UI, HTMX partials, media presign/X-Accel-Redirect
// endpoints, health check JSON, and Twitch OAuth2 DB-permissioned mod/admin endpoints.
type Server struct {
	cfg       config.Config
	db        archiveDB
	store     objectStore
	quota     scratchQuota
	cutter    clipController
	ingest    IngestController
	transcode TranscodeController
	logger    *slog.Logger

	depMu       sync.RWMutex
	eventBus    *events.Bus
	jobs        JobController
	pipeline    PipelineController
	linkHelper  LinkHelper
	twitchUsers TwitchUserResolver

	pages        map[string]*template.Template
	partials     map[string]*template.Template
	assetVersion string
	handler      http.Handler

	// Optional overrides for Twitch OAuth endpoints & HTTP client (used in unit tests).
	oauthAuthURL string
	oauthTokURL  string
	oauthUserURL string
	oauthHTTP    *http.Client
}

// NewServer constructs a fully wired HTTP Server using concrete application dependencies.
func NewServer(
	cfg config.Config,
	database *db.Store,
	store *storage.Client,
	quota *storage.QuotaGuard,
	clipSvc *cutter.Service,
	ingest IngestController,
	transcode TranscodeController,
	logger *slog.Logger,
) (*Server, error) {
	var dbDep archiveDB
	if database != nil {
		dbDep = database
	}
	var storeDep objectStore
	if store != nil {
		storeDep = store
	}
	var quotaDep scratchQuota
	if quota != nil {
		quotaDep = quota
	}
	var clipDep clipController
	if clipSvc != nil {
		clipDep = clipSvc
	}
	return newServerWithDeps(cfg, dbDep, storeDep, quotaDep, clipDep, ingest, transcode, logger)
}

func newServerWithDeps(
	cfg config.Config,
	database archiveDB,
	store objectStore,
	quota scratchQuota,
	clipSvc clipController,
	ingest IngestController,
	transcode TranscodeController,
	logger *slog.Logger,
) (*Server, error) {
	if logger == nil {
		logger = slog.Default()
	}
	if ingest == nil {
		ingest = noopIngestController{}
	}
	if transcode == nil {
		transcode = noopTranscodeController{}
	}

	pages, partials, err := parseTemplates(webassets.TemplatesFS)
	if err != nil {
		return nil, fmt.Errorf("web: parse templates: %w", err)
	}

	assetVersion, err := computeAssetVersion(webassets.StaticFS)
	if err != nil {
		return nil, fmt.Errorf("web: compute asset version: %w", err)
	}

	s := &Server{
		cfg:          cfg,
		db:           database,
		store:        store,
		quota:        quota,
		cutter:       clipSvc,
		ingest:       ingest,
		transcode:    transcode,
		logger:       logger.With("component", "web"),
		pages:        pages,
		partials:     partials,
		assetVersion: assetVersion,
	}

	s.handler = s.buildHandler()
	return s, nil
}

// SetEventBus wires the pub/sub event bus used by GET /sse.
func (s *Server) SetEventBus(bus *events.Bus) {
	s.depMu.Lock()
	s.eventBus = bus
	s.depMu.Unlock()
}

// SetJobController wires the DAG job queue controller used by Admin & /api/batches endpoints.
func (s *Server) SetJobController(jc JobController) {
	s.depMu.Lock()
	s.jobs = jc
	s.depMu.Unlock()
}

// SetPipelineController wires the pipeline batch orchestrator used by backfill/stitch/transcode actions.
func (s *Server) SetPipelineController(pc PipelineController) {
	s.depMu.Lock()
	s.pipeline = pc
	s.depMu.Unlock()
}

// SetLinkHelper wires the YouTube metadata resolver & frame thumbnail capturer for manual segments.
func (s *Server) SetLinkHelper(h LinkHelper) {
	s.depMu.Lock()
	s.linkHelper = h
	s.depMu.Unlock()
}

// SetTwitchUserResolver wires the Twitch Helix user resolver used for granting/revoking roles.
func (s *Server) SetTwitchUserResolver(r TwitchUserResolver) {
	s.depMu.Lock()
	s.twitchUsers = r
	s.depMu.Unlock()
}

func (s *Server) getEventBus() *events.Bus {
	s.depMu.RLock()
	b := s.eventBus
	s.depMu.RUnlock()
	return b
}

func (s *Server) getJobs() JobController {
	s.depMu.RLock()
	jc := s.jobs
	s.depMu.RUnlock()
	return jc
}

func (s *Server) getPipeline() PipelineController {
	s.depMu.RLock()
	pc := s.pipeline
	s.depMu.RUnlock()
	return pc
}

func (s *Server) getLinkHelper() LinkHelper {
	s.depMu.RLock()
	lh := s.linkHelper
	s.depMu.RUnlock()
	return lh
}

func (s *Server) getTwitchUsers() TwitchUserResolver {
	s.depMu.RLock()
	r := s.twitchUsers
	s.depMu.RUnlock()
	return r
}

// Handler returns the root http.Handler wrapped with recovery, logging, and security headers.
func (s *Server) Handler() http.Handler {
	return s.handler
}

// ServeHTTP allows *Server to be passed directly as http.Server.Handler.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.handler.ServeHTTP(w, r)
}

func (s *Server) buildHandler() http.Handler {
	mux := http.NewServeMux()

	// Public landing, metrics & Twitch OAuth2 login
	mux.HandleFunc("GET /{$}", s.handleRoot)
	mux.HandleFunc("GET /login", s.handleLoginPage)
	mux.HandleFunc("GET /metrics", s.handleMetrics)
	mux.HandleFunc("GET /auth/twitch/login", s.handleTwitchLogin)
	mux.HandleFunc("GET /auth/twitch/callback", s.handleTwitchCallback)
	mux.HandleFunc("POST /auth/logout", s.handleLogout)
	mux.HandleFunc("GET /api/health", s.handleHealth)

	// Authenticated VOD catalog, links, player, media, chat, clips & live banner
	mux.Handle("GET /vods", s.requireLogin(http.HandlerFunc(s.handleIndex)))
	mux.Handle("GET /links", s.requireLogin(http.HandlerFunc(s.handleLinks)))
	mux.Handle("GET /vod/{id}", s.requireLogin(http.HandlerFunc(s.handleVODWatch)))
	mux.Handle("GET /vod/{id}/partials/header", s.requireLogin(http.HandlerFunc(s.handleVODHeaderPartial)))
	mux.Handle("GET /vod/{id}/partials/links", s.requireLogin(http.HandlerFunc(s.handleVODLinksPartial)))
	mux.Handle("GET /vod/{id}/partials/clips", s.requireLogin(http.HandlerFunc(s.handleVODClipsPartial)))
	mux.Handle("GET /media/{key...}", s.requireLogin(http.HandlerFunc(s.handleMedia)))
	mux.Handle("GET /vod/{id}/chat/{chunk}", s.requireLogin(http.HandlerFunc(s.handleVODChatChunk)))
	mux.Handle("POST /clips", s.requireLogin(http.HandlerFunc(s.handleCreateClip)))
	mux.Handle("GET /clips", s.requireLogin(http.HandlerFunc(s.handleListClips)))
	mux.Handle("GET /clips/{id}", s.requireLogin(http.HandlerFunc(s.handleClipStatus)))
	mux.Handle("GET /clips/{id}/download", s.requireLogin(http.HandlerFunc(s.handleClipDownload)))
	mux.Handle("GET /partials/live-banner", s.requireLogin(http.HandlerFunc(s.handleLiveBanner)))
	mux.Handle("GET /partials/clips-table", s.requireLogin(http.HandlerFunc(s.handleClipsTablePartial)))

	// Server-Sent Events push stream (401 unauthenticated; 403 non-admin for topic=jobs)
	mux.HandleFunc("GET /sse", s.handleSSE)

	// Moderator endpoints (DB-backed mod OR admin role)
	mux.Handle("GET /mod", s.requireModAuth(http.HandlerFunc(s.handleMod)))
	mux.Handle("GET /mod/partials/link-warnings", s.requireModAuth(http.HandlerFunc(s.handleModLinkWarningsPartial)))
	mux.Handle("POST /mod/links/{id}/dismiss", s.requireModAuth(http.HandlerFunc(s.handleModLinkDismiss)))
	mux.Handle("POST /mod/links/{id}/rescan", s.requireModAuth(http.HandlerFunc(s.handleModLinkRescan)))
	mux.Handle("POST /mod/segments", s.requireModAuth(http.HandlerFunc(s.handleModCreateSegment)))
	mux.Handle("POST /mod/segments/{id}/delete", s.requireModAuth(http.HandlerFunc(s.handleModDeleteSegment)))

	// Admin endpoints (DB-backed admin role ONLY)
	mux.Handle("GET /admin", s.requireAdminAuth(http.HandlerFunc(s.handleAdmin)))
	mux.Handle("GET /admin/batches/{id}", s.requireAdminAuth(http.HandlerFunc(s.handleAdminBatchDetail)))
	mux.Handle("GET /admin/partials/batches", s.requireAdminAuth(http.HandlerFunc(s.handleAdminBatchesPartial)))
	mux.Handle("GET /admin/partials/batch/{id}", s.requireAdminAuth(http.HandlerFunc(s.handleAdminBatchJobsPartial)))
	mux.Handle("GET /admin/partials/failed-archives", s.requireAdminAuth(http.HandlerFunc(s.handleAdminFailedArchivesPartial)))
	mux.Handle("GET /admin/partials/permissions", s.requireAdminAuth(http.HandlerFunc(s.handleAdminPermissionsPartial)))
	mux.Handle("POST /admin/permissions/grant", s.requireAdminAuth(http.HandlerFunc(s.handleAdminGrantPermission)))
	mux.Handle("POST /admin/permissions/revoke", s.requireAdminAuth(http.HandlerFunc(s.handleAdminRevokePermission)))
	mux.Handle("POST /admin/backfill", s.requireAdminAuth(http.HandlerFunc(s.handleAdminBackfill)))
	mux.Handle("POST /admin/stitch", s.requireAdminAuth(http.HandlerFunc(s.handleAdminStitch)))
	mux.Handle("POST /admin/stitch/{id}", s.requireAdminAuth(http.HandlerFunc(s.handleAdminStitch)))
	mux.Handle("POST /admin/transcode/{id}/retry", s.requireAdminAuth(http.HandlerFunc(s.handleAdminTranscodeRetry)))
	mux.Handle("POST /admin/batches/{id}/cancel", s.requireAdminAuth(http.HandlerFunc(s.handleAdminBatchCancel)))
	mux.Handle("POST /admin/batches/{id}/retry", s.requireAdminAuth(http.HandlerFunc(s.handleAdminBatchRetry)))
	mux.Handle("POST /admin/jobs/{id}/cancel", s.requireAdminAuth(http.HandlerFunc(s.handleAdminJobCancel)))
	mux.Handle("POST /admin/jobs/{id}/retry", s.requireAdminAuth(http.HandlerFunc(s.handleAdminJobRetry)))
	mux.Handle("GET /api/batches", s.requireAdminAuth(http.HandlerFunc(s.handleAPIBatches)))
	mux.Handle("GET /api/batches/{id}/jobs", s.requireAdminAuth(http.HandlerFunc(s.handleAPIBatchJobs)))

	// Embedded static assets
	staticSub, err := fs.Sub(webassets.StaticFS, "static")
	if err != nil {
		panic(fmt.Sprintf("web: static fs.Sub failed: %v", err))
	}
	fileSrv := http.StripPrefix("/static/", http.FileServerFS(staticSub))
	mux.Handle("GET /static/{path...}", s.staticCacheMiddleware(fileSrv))

	return metrics.Middleware(s.recoverMiddleware(s.loggingMiddleware(s.securityHeadersMiddleware(mux))))
}

func (s *Server) staticCacheMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/static/vendor/") || r.URL.Query().Get("v") != "" {
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		} else {
			w.Header().Set("Cache-Control", "public, max-age=3600")
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) securityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("X-Frame-Options", "DENY")
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(p []byte) (int, error) {
	if sr.status == 0 {
		sr.status = http.StatusOK
	}
	n, err := sr.ResponseWriter.Write(p)
	sr.bytes += n
	return n, err
}

func (sr *statusRecorder) Flush() {
	if fl, ok := sr.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter {
	return sr.ResponseWriter
}

func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		dur := time.Since(start)
		lvl := slog.LevelInfo
		if strings.HasPrefix(r.URL.Path, "/static/") || strings.HasPrefix(r.URL.Path, "/media/") || r.URL.Path == "/api/health" {
			lvl = slog.LevelDebug
		}
		if rec.status >= 500 {
			lvl = slog.LevelError
		} else if rec.status >= 400 {
			lvl = slog.LevelWarn
		}

		s.logger.Log(r.Context(), lvl, "http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"bytes", rec.bytes,
			"duration_ms", dur.Milliseconds(),
			"remote", r.RemoteAddr,
		)
	})
}

func (s *Server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				s.logger.Error("http handler panic recovered",
					"method", r.Method,
					"path", r.URL.Path,
					"panic", rec,
					"stack", string(debug.Stack()),
				)
				http.Error(w, "Internal Server Error", http.StatusInternalServerError)
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *Server) renderPage(w http.ResponseWriter, name string, status int, data any) {
	tmpl, ok := s.pages[name]
	if !ok {
		s.logger.Error("unknown page template", "template", name)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, "base", data); err != nil {
		s.logger.Error("render page template failed", "template", name, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}

func (s *Server) renderPartial(w http.ResponseWriter, name string, status int, data any) {
	tmpl, ok := s.partials[name]
	if !ok {
		s.logger.Error("unknown partial template", "template", name)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	var buf bytes.Buffer
	if err := tmpl.ExecuteTemplate(&buf, name, data); err != nil {
		s.logger.Error("render partial template failed", "template", name, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(status)
	_, _ = buf.WriteTo(w)
}

func parseTemplates(fsys fs.FS) (pages map[string]*template.Template, partials map[string]*template.Template, err error) {
	funcs := templateFuncs()

	pageSpecs := map[string][]string{
		"login": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/login.html",
		},
		"index": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/vod_grid.html",
			"templates/index.html",
		},
		"links": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/links_grid.html",
			"templates/links.html",
		},
		"vod": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/clip_status.html",
			"templates/partials/vod_header.html",
			"templates/partials/vod_links.html",
			"templates/partials/vod_clips.html",
			"templates/vod.html",
		},
		"clips": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/clips_table.html",
			"templates/clips.html",
		},
		"metrics": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/metrics.html",
		},
		"mod": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/admin_notice.html",
			"templates/partials/mod_link_warnings.html",
			"templates/mod.html",
		},
		"admin": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/admin_notice.html",
			"templates/partials/admin_permissions.html",
			"templates/partials/admin_batches.html",
			"templates/partials/admin_failed_archives.html",
			"templates/admin.html",
		},
		"admin_batch": {
			"templates/base.html",
			"templates/partials/live_banner.html",
			"templates/partials/admin_notice.html",
			"templates/partials/admin_batch_jobs.html",
			"templates/admin_batch.html",
		},
	}

	pages = make(map[string]*template.Template, len(pageSpecs))
	for name, files := range pageSpecs {
		t, parseErr := template.New(name).Funcs(funcs).ParseFS(fsys, files...)
		if parseErr != nil {
			return nil, nil, fmt.Errorf("page %s: %w", name, parseErr)
		}
		pages[name] = t
	}

	partialSpecs := map[string]string{
		"vod_grid":              "templates/partials/vod_grid.html",
		"links_grid":            "templates/partials/links_grid.html",
		"live_banner":           "templates/partials/live_banner.html",
		"clip_status":           "templates/partials/clip_status.html",
		"clips_table":           "templates/partials/clips_table.html",
		"vod_header":            "templates/partials/vod_header.html",
		"vod_links":             "templates/partials/vod_links.html",
		"vod_clips":             "templates/partials/vod_clips.html",
		"admin_notice":          "templates/partials/admin_notice.html",
		"admin_permissions":     "templates/partials/admin_permissions.html",
		"admin_batches":         "templates/partials/admin_batches.html",
		"admin_batch_jobs":      "templates/partials/admin_batch_jobs.html",
		"admin_failed_archives": "templates/partials/admin_failed_archives.html",
		"mod_link_warnings":     "templates/partials/mod_link_warnings.html",
	}

	partials = make(map[string]*template.Template, len(partialSpecs))
	for name, file := range partialSpecs {
		files := []string{file}
		if name == "admin_permissions" {
			files = append(files, "templates/partials/admin_notice.html")
		}
		t, parseErr := template.New(name).Funcs(funcs).ParseFS(fsys, files...)
		if parseErr != nil {
			return nil, nil, fmt.Errorf("partial %s: %w", name, parseErr)
		}
		partials[name] = t
	}

	return pages, partials, nil
}

func computeAssetVersion(fsys fs.FS) (string, error) {
	h := sha256.New()
	err := fs.WalkDir(fsys, "static", func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		data, err := fs.ReadFile(fsys, path)
		if err != nil {
			return err
		}
		_, _ = io.WriteString(h, path)
		_, _ = h.Write(data)
		return nil
	})
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil))[:10], nil
}

func templateFuncs() template.FuncMap {
	return template.FuncMap{
		"formatDuration": formatDuration,
		"formatBytes":    formatBytes,
		"formatDate":        formatDate,
		"formatDateTime":    formatDateTime,
		"formatDateTimePtr": formatDateTimePtr,
		"formatTimeHMS":  formatTimeHMS,
		"formatClockMS":  formatClockMS,
		"formatFPS":      formatFPS,
		"formatCount":    formatCount,
		"boxArtURL":      boxArtURL,
		"pctSaved":       pctSaved,
		"toJSON":         toJSON,
		"add":            func(a, b int) int { return a + b },
		"sub":            func(a, b int) int { return a - b },
		"sub64":          func(a, b int64) int64 { return a - b },
		"div": func(a, b int) int {
			if b == 0 {
				return 0
			}
			return a / b
		},
		"div64": func(a, b int64) int64 {
			if b == 0 {
				return 0
			}
			return a / b
		},
		"upper":    strings.ToUpper,
		"urlQuery":     url.QueryEscape,
		"pageURL":      buildVODPageURL,
		"linksPageURL": buildLinksPageURL,
		"truncate":     truncateRunes,
		"derefInt64": func(p *int64) int64 {
			if p == nil {
				return 0
			}
			return *p
		},
		"derefFloat32": func(p *float32) float32 {
			if p == nil {
				return 0
			}
			return *p
		},
		"derefStr": func(p *string) string {
			if p == nil {
				return ""
			}
			return *p
		},
		"percent":            calcPercent,
		"pctFloat":           calcPctFloat,
		"shortID":            shortID,
		"shortIDPtr":         shortIDPtr,
		"statusBadgeClass":   statusBadgeClass,
		"statusLabel":        statusLabel,
		"jobDepLabels":       jobDepLabels,
		"formatJobType":      formatJobType,
		"isIndeterminateJob": isIndeterminateJob,
	}
}

func calcPercent(cur, total int) int {
	if total <= 0 || cur <= 0 {
		return 0
	}
	if cur >= total {
		return 100
	}
	return (cur * 100) / total
}

func calcPctFloat(cur, total int) string {
	if total <= 0 || cur <= 0 {
		return "0%"
	}
	pct := (float64(cur) / float64(total)) * 100.0
	if pct > 100 {
		pct = 100
	}
	return fmt.Sprintf("%.2f%%", pct)
}

func shortID(id uuid.UUID) string {
	if id == uuid.Nil {
		return ""
	}
	return id.String()[:8]
}

func shortIDPtr(id *uuid.UUID) string {
	if id == nil {
		return ""
	}
	return shortID(*id)
}

func statusBadgeClass(status string) string {
	switch status {
	case jobs.StatusCompleted, db.ClipReady:
		return "badge-success"
	case jobs.StatusRunning:
		return "badge-accent"
	case jobs.StatusPending, db.ClipQueued:
		return "badge-info"
	case jobs.StatusBlocked:
		return "badge-warn"
	case jobs.StatusFailed:
		return "badge-danger"
	case jobs.StatusCancelled:
		return "badge-neutral"
	default:
		return "badge-neutral"
	}
}

func statusLabel(status string) string {
	switch status {
	case jobs.StatusPending:
		return "Pending"
	case jobs.StatusBlocked:
		return "Blocked"
	case jobs.StatusRunning:
		return "Running"
	case jobs.StatusCompleted:
		return "Completed"
	case jobs.StatusFailed:
		return "Failed"
	case jobs.StatusCancelled:
		return "Cancelled"
	default:
		if status == "" {
			return "Unknown"
		}
		return strings.ToUpper(status[:1]) + status[1:]
	}
}

func jobDepLabels(job *jobs.Job, jobMap map[uuid.UUID]*jobs.Job) []string {
	if job == nil || len(job.DependsOn) == 0 {
		return nil
	}
	out := make([]string, 0, len(job.DependsOn))
	for _, depID := range job.DependsOn {
		if parent, ok := jobMap[depID]; ok && parent != nil && strings.TrimSpace(parent.Label) != "" {
			out = append(out, parent.Label)
		} else {
			out = append(out, shortID(depID))
		}
	}
	return out
}

func formatJobType(jobType string) string {
	switch jobType {
	case jobs.TypeReconcileVOD:
		return "Reconcile VOD"
	case jobs.TypeStitchGaps:
		return "Stitch Gaps"
	case jobs.TypeBackfillVOD:
		return "Backfill VOD"
	case jobs.TypeImportChat:
		return "Import Chat"
	case jobs.TypeGenerateSprites:
		return "Generate Sprites"
	case jobs.TypeTranscodeAV1:
		return "AV1 Transcode"
	case jobs.TypeExtractLinks:
		return "Extract Links"
	default:
		return jobType
	}
}

func isIndeterminateJob(job *jobs.Job) bool {
	if job == nil || job.Status != jobs.StatusRunning {
		return false
	}
	if job.Progress == nil {
		return true
	}
	return job.Progress.Total <= 0 && job.Progress.Pct <= 0
}

func formatDuration(ms int64) string {
	if ms <= 0 {
		return "0s"
	}
	totalSec := ms / 1000
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	s := totalSec % 60
	if h > 0 {
		return fmt.Sprintf("%dh %02dm", h, m)
	}
	if m > 0 {
		return fmt.Sprintf("%dm %02ds", m, s)
	}
	return fmt.Sprintf("%ds", s)
}

func formatBytes(b int64) string {
	if b <= 0 {
		return "0 B"
	}
	const (
		kib = 1024.0
		mib = 1024.0 * kib
		gib = 1024.0 * mib
		tib = 1024.0 * gib
	)
	fb := float64(b)
	switch {
	case fb >= tib:
		return fmt.Sprintf("%.2f TiB", fb/tib)
	case fb >= gib:
		return fmt.Sprintf("%.2f GiB", fb/gib)
	case fb >= mib:
		return fmt.Sprintf("%.1f MiB", fb/mib)
	case fb >= kib:
		return fmt.Sprintf("%.1f KiB", fb/kib)
	default:
		return fmt.Sprintf("%d B", b)
	}
}

func formatDate(t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	return t.UTC().Format("Jan 2, 2006")
}

func formatDateTime(t time.Time) string {
	if t.IsZero() {
		return "—"
	}
	return t.UTC().Format("2006-01-02 15:04 UTC")
}

func formatDateTimePtr(t *time.Time) string {
	if t == nil {
		return "—"
	}
	return formatDateTime(*t)
}

func formatTimeHMS(ms int64) string {
	if ms < 0 {
		ms = 0
	}
	totalSec := ms / 1000
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	s := totalSec % 60
	return fmt.Sprintf("%02d:%02d:%02d", h, m, s)
}

func formatClockMS(ms int64) string {
	if ms < 0 {
		ms = 0
	}
	totalSec := ms / 1000
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	s := totalSec % 60
	if h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%02d:%02d", m, s)
}

func formatFPS(fps float64) string {
	if fps <= 0 {
		return "60"
	}
	return strconv.Itoa(int(math.Round(fps)))
}

func formatCount(n int) string {
	if n < 0 {
		return "0"
	}
	s := strconv.Itoa(n)
	if len(s) <= 3 {
		return s
	}
	var out strings.Builder
	rem := len(s) % 3
	if rem > 0 {
		out.WriteString(s[:rem])
		if len(s) > rem {
			out.WriteByte(',')
		}
	}
	for i := rem; i < len(s); i += 3 {
		if i > rem {
			out.WriteByte(',')
		}
		out.WriteString(s[i : i+3])
	}
	return out.String()
}

func boxArtURL(tmpl string, w, h int) string {
	if tmpl == "" {
		return ""
	}
	ws := strconv.Itoa(w)
	hs := strconv.Itoa(h)
	r := strings.NewReplacer(
		"{width}", ws,
		"{height}", hs,
		"%7Bwidth%7D", ws,
		"%7Bheight%7D", hs,
	)
	return r.Replace(tmpl)
}

func pctSaved(src, arch int64) int {
	if src <= 0 || arch <= 0 || arch >= src {
		return 0
	}
	return int(math.Round((1.0 - float64(arch)/float64(src)) * 100.0))
}

func toJSON(v any) template.JS {
	// encoding/json escapes <, >, &, U+2028, U+2029 by default, making the
	// output safe inside <script type="application/json">.
	b, err := json.Marshal(v)
	if err != nil {
		return template.JS("{}")
	}
	return template.JS(b)
}

func buildVODPageURL(q, game, codec string, page int) string {
	vals := url.Values{}
	if q != "" {
		vals.Set("q", q)
	}
	if game != "" {
		vals.Set("game", game)
	}
	if codec != "" && codec != "all" {
		vals.Set("codec", codec)
	}
	if page > 1 {
		vals.Set("page", strconv.Itoa(page))
	}
	enc := vals.Encode()
	if enc == "" {
		return "/vods"
	}
	return "/vods?" + enc
}

func buildLinksPageURL(q, kind string, page int) string {
	vals := url.Values{}
	if q != "" {
		vals.Set("q", q)
	}
	if kind != "" && kind != "all" {
		vals.Set("kind", kind)
	}
	if page > 1 {
		vals.Set("page", strconv.Itoa(page))
	}
	enc := vals.Encode()
	if enc == "" {
		return "/links"
	}
	return "/links?" + enc
}

func truncateRunes(s string, maxLen int) string {
	if maxLen <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxLen {
		return s
	}
	return string(runes[:maxLen]) + "…"
}

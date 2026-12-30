package metrics

import (
	"context"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// SnapshotStats holds point-in-time archive, link, clip, and job aggregates
// pushed into Prometheus gauges by UpdateSnapshot.
type SnapshotStats struct {
	TotalArchives        int
	ReadyArchives        int
	AV1Archives          int
	RecordingArchives    int
	ImportingArchives    int
	RecordedArchives     int
	TranscodingArchives  int
	FailedArchives       int
	H264RetainedArchives int
	LinksWarningArchives int
	ChatArchivedCount      int
	SpritesReadyCount      int
	MutedArchives          int64
	MissingChapterArchives int64
	TotalDurationMS      int64
	TotalSourceBytes     int64
	TotalArchivedBytes   int64
	TotalLinks           int
	YouTubeLinks         int
	CustomSegments       int
	AutoLinks            int
	ManualLinks          int
	TotalLinksWatchedMS  int64
	TotalClips           int
	ReadyClips           int
	QueuedClips          int
	RunningClips         int
	FailedClips          int
	ClipsCopyCount       int
	ClipsH264Count       int
	ReadyClipsBytes      int64
	ReadyClipsDurationMS int64
	JobsRunning          int
	JobsPending          int
	JobsBlocked          int
	JobsFailed           int
	JobsCompleted        int
	JobsCancelled        int
	TotalUsers                int
	ActiveUsers24h            int
	ActiveUsers7d             int
	ActiveUsers30d            int
	EmoteAssetsTotal          int
	UniqueGames               int
	LinkleSessionsTotal       int
	LifetimeVODDownloads      int64
	LifetimeVODDownloadBytes  int64
	LifetimeClipDownloads     int64
	LifetimeClipDownloadBytes int64
	LifetimeClipsCreated      int64
	LifetimeVODViews          int64
	LifetimeWatchedSeconds    int64
}

const (
	defaultSnapshotInterval = 15 * time.Second
	bytesPerGiB             = 1024 * 1024 * 1024
)

var (
	HTTPRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_http_requests_total",
		Help: "Total HTTP requests handled by BAJ VODS, partitioned by method, normalized route, and status code.",
	}, []string{"method", "route", "status"})

	HTTPRequestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_http_request_duration_seconds",
		Help:    "HTTP request duration in seconds, partitioned by method and normalized route (excludes /sse).",
		Buckets: []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5},
	}, []string{"method", "route"})

	HTTPActiveConnections = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_http_active_connections",
		Help: "Number of currently in-flight HTTP requests.",
	})

	SSEActiveClients = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_sse_active_clients",
		Help: "Number of active Server-Sent Events clients by topic.",
	}, []string{"topic"})

	LiveRecording = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_live_recording",
		Help: "Whether the live ingest recorder is currently active (1 = recording/grace_period, 0 = idle).",
	})

	LiveViewers = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_live_viewers",
		Help: "Current viewer count of the live Twitch stream being recorded.",
	})

	LiveDurationSeconds = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_live_duration_seconds",
		Help: "Elapsed duration in seconds of the currently recording live stream.",
	})

	JobsCompletedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_jobs_completed_total",
		Help: "Total finished DAG jobs partitioned by job_type and terminal result (completed, failed, cancelled).",
	}, []string{"job_type", "result"})

	JobDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_job_duration_seconds",
		Help:    "Execution duration of finished DAG jobs in seconds by job_type.",
		Buckets: []float64{1, 5, 15, 30, 60, 180, 600, 1800, 3600, 7200},
	}, []string{"job_type"})

	ArchivesTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_archives_total",
		Help: "Total archived streams by tier (total, ready, av1).",
	}, []string{"tier"})

	ArchiveDurationSecondsTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_archive_duration_seconds_total",
		Help: "Total archived stream duration in seconds across all VODs.",
	})

	ArchiveBytesTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_archive_bytes_total",
		Help: "Total archived video bytes by tier (h264_source, av1_archived).",
	}, []string{"tier"})

	LinksTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_links_total",
		Help: "Total reacted links and custom segments by kind (youtube, custom).",
	}, []string{"kind"})

	ClipsTotal = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_clips_total",
		Help: "Total clip export jobs by status bucket (total, ready).",
	}, []string{"status"})

	JobsByStatus = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_jobs_by_status",
		Help: "Current count of DAG jobs in PostgreSQL by status (running, pending, blocked, failed, completed).",
	}, []string{"status"})

	TmpfsFreeBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_tmpfs_free_bytes",
		Help: "Free bytes available on the scratch tmpfs filesystem.",
	})

	LinkleVisualPathTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_linkle_visual_path_total",
		Help: "Total BAJ Games visual clue resolutions by path (vision_cache, vision_live, programmatic).",
	}, []string{"path"})

	LinkleClueResolveDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_linkle_clue_resolve_duration_seconds",
		Help:    "Duration in seconds to resolve BAJ Games media clues by kind.",
		Buckets: []float64{0.005, 0.015, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20},
	}, []string{"kind"})
)

// NormalizeRoute collapses dynamic path segments (UUIDs, media keys, static asset paths)
// into a small bounded set of route templates suitable for Prometheus labels.
func NormalizeRoute(path string) string {
	if idx := strings.IndexByte(path, '?'); idx >= 0 {
		path = path[:idx]
	}
	if path == "" || path == "/" {
		return "/"
	}
	if len(path) > 1 && strings.HasSuffix(path, "/") {
		path = strings.TrimRight(path, "/")
		if path == "" {
			return "/"
		}
	}

	switch path {
	case "/robots.txt",
		"/login",
		"/auth/twitch/login",
		"/auth/twitch/callback",
		"/auth/logout",
		"/api/health",
		"/api/batches",
		"/metrics",
		"/vods",
		"/links",
		"/clips",
		"/sse",
		"/mod",
		"/games",
		"/admin",
		"/admin/games",
		"/admin/games/ast-preview",
		"/admin/games/signals/backfill",
		"/admin/backfill",
		"/admin/stitch",
		"/admin/partials/permissions",
		"/admin/partials/failed-archives",
		"/partials/live-banner":
		return path
	}

	switch {
	case strings.HasPrefix(path, "/static/"):
		return "/static/*"
	case strings.HasPrefix(path, "/media/"):
		return "/media/*"
	case strings.HasPrefix(path, "/vod/"):
		rest := strings.TrimPrefix(path, "/vod/")
		switch {
		case strings.Contains(rest, "/chat"):
			return "/vod/{id}/chat"
		case strings.Contains(rest, "/partials/"):
			return "/vod/{id}/partials/*"
		case strings.HasSuffix(rest, "/download"):
			return "/vod/{id}/download"
		default:
			return "/vod/{id}"
		}
	case strings.HasPrefix(path, "/clips/"):
		if strings.HasSuffix(path, "/download") {
			return "/clips/{id}/download"
		}
		return "/clips/{id}"
	case strings.HasPrefix(path, "/mod/"):
		return "/mod/*"
	case strings.HasPrefix(path, "/games/asset/"):
		return "/games/asset/{token}"
	case strings.HasPrefix(path, "/games/"):
		switch {
		case strings.HasSuffix(path, "/turn"):
			return "/games/{slug}/sessions/{id}/turn"
		case strings.HasSuffix(path, "/sessions"):
			return "/games/{slug}/sessions"
		default:
			return "/games/{slug}"
		}
	case strings.HasPrefix(path, "/admin/games/") && strings.HasSuffix(path, "/config"):
		return "/admin/games/{slug}/config"
	case path == "/jobs":
		return "/jobs"
	case path == "/jobs/partials/batches":
		return "/jobs/partials/batches"
	case strings.HasPrefix(path, "/jobs/batch/"):
		return "/jobs/batch/{id}"
	case strings.HasPrefix(path, "/jobs/"):
		return "/jobs/{id}"
	case strings.HasPrefix(path, "/admin/permissions/"):
		return "/admin/permissions/*"
	case strings.HasPrefix(path, "/admin/stitch/"):
		return "/admin/stitch/{id}"
	case strings.HasPrefix(path, "/admin/transcode/"):
		return "/admin/transcode/{id}"
	case strings.HasPrefix(path, "/api/batches/"):
		return "/api/batches/{id}"
	case strings.HasPrefix(path, "/api/internal/archives/") && strings.HasSuffix(path, "/av1-bundle"):
		return "/api/internal/archives/{id}/av1-bundle"
	default:
		return "/other"
	}
}

// normalizePattern converts a Go 1.22+ ServeMux r.Pattern into a low-cardinality
// Prometheus route label compatible with existing Grafana dashboards.
func normalizePattern(pattern string) string {
	pat := strings.TrimSpace(pattern)
	if pat == "" {
		return ""
	}
	// Strip leading HTTP method prefix (e.g. "GET /vod/{id}" -> "/vod/{id}").
	if _, rest, ok := strings.Cut(pat, " "); ok {
		pat = strings.TrimSpace(rest)
	}
	// Strip optional host prefix before the leading slash.
	if idx := strings.IndexByte(pat, '/'); idx > 0 {
		pat = pat[idx:]
	}

	switch pat {
	case "/":
		// Bare "/" in Go ServeMux is a catch-all subtree match (including 404 probes),
		// not the exact home page ("/{$}"); fall back to path normalization.
		return ""
	case "/{$}":
		return "/"
	case "/static/{path...}":
		return "/static/*"
	case "/media/{key...}":
		return "/media/*"
	case "/vod/{id}/chat/{chunk}":
		return "/vod/{id}/chat"
	case "/games/{slug}":
		return "/games/{slug}"
	case "/games/asset/{token}":
		return "/games/asset/{token}"
	case "/games/{slug}/sessions/{id}/turn":
		return "/games/{slug}/sessions/{id}/turn"
	case "/admin/games/{slug}/config":
		return "/admin/games/{slug}/config"
	}

	if strings.HasSuffix(pat, "/{$}") {
		pat = strings.TrimSuffix(pat, "/{$}")
		if pat == "" {
			return "/"
		}
	}
	return pat
}

func normalizeRequestRoute(pattern, path string) string {
	if route := normalizePattern(pattern); route != "" {
		return route
	}
	return NormalizeRoute(path)
}

type responseWriter struct {
	http.ResponseWriter
	status      int
	bytes       int64
	wroteHeader bool
}

func (rw *responseWriter) WriteHeader(code int) {
	if !rw.wroteHeader {
		rw.status = code
		rw.wroteHeader = true
	}
	rw.ResponseWriter.WriteHeader(code)
}

func (rw *responseWriter) Write(p []byte) (int, error) {
	if !rw.wroteHeader {
		rw.status = http.StatusOK
		rw.wroteHeader = true
	}
	n, err := rw.ResponseWriter.Write(p)
	rw.bytes += int64(n)
	return n, err
}

func (rw *responseWriter) Flush() {
	if fl, ok := rw.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func (rw *responseWriter) Unwrap() http.ResponseWriter {
	return rw.ResponseWriter
}

// Middleware instruments HTTP requests with active connection count, status-labeled
// request totals, and request duration histograms (excluding long-lived /sse streams).
// The wrapped ResponseWriter preserves http.Flusher and Unwrap() for SSE and http.ResponseController.
func Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		HTTPActiveConnections.Inc()
		defer HTTPActiveConnections.Dec()

		rw := &responseWriter{
			ResponseWriter: w,
			status:         http.StatusOK,
		}
		next.ServeHTTP(rw, r)

		route := normalizeRequestRoute(r.Pattern, r.URL.Path)
		HTTPRequestsTotal.WithLabelValues(r.Method, route, strconv.Itoa(rw.status)).Inc()
		if rw.bytes > 0 {
			HTTPResponseBytesTotal.WithLabelValues(route).Add(float64(rw.bytes))
		}
		if route != "/sse" && route != "/vod/{id}/download" && route != "/api/internal/archives/{id}/av1-bundle" {
			HTTPRequestDuration.WithLabelValues(r.Method, route).Observe(time.Since(start).Seconds())
		}
	})
}

// UpdateSnapshot sets the point-in-time archive, queue, tmpfs, and live stream gauges.
func UpdateSnapshot(stats *SnapshotStats, freeGiB float64, freeOK bool, liveRecording bool, liveViewers int, liveDurMS int64) {
	if stats != nil {
		ArchivesTotal.WithLabelValues("total").Set(float64(stats.TotalArchives))
		ArchivesTotal.WithLabelValues("ready").Set(float64(stats.ReadyArchives))
		ArchivesTotal.WithLabelValues("av1").Set(float64(stats.AV1Archives))

		ArchivesByStatus.WithLabelValues("recording").Set(float64(stats.RecordingArchives))
		ArchivesByStatus.WithLabelValues("importing").Set(float64(stats.ImportingArchives))
		ArchivesByStatus.WithLabelValues("recorded").Set(float64(stats.RecordedArchives))
		ArchivesByStatus.WithLabelValues("transcoding").Set(float64(stats.TranscodingArchives))
		ArchivesByStatus.WithLabelValues("ready").Set(float64(stats.ReadyArchives))
		ArchivesByStatus.WithLabelValues("failed").Set(float64(stats.FailedArchives))

		ArchivesFeatureCount.WithLabelValues("h264_retained").Set(float64(stats.H264RetainedArchives))
		ArchivesFeatureCount.WithLabelValues("links_warning").Set(float64(stats.LinksWarningArchives))
		ArchivesFeatureCount.WithLabelValues("chat_archived").Set(float64(stats.ChatArchivedCount))
		ArchivesFeatureCount.WithLabelValues("sprites_ready").Set(float64(stats.SpritesReadyCount))
		ArchivesFeatureCount.WithLabelValues("muted_archives").Set(float64(stats.MutedArchives))
		ArchivesFeatureCount.WithLabelValues("missing_chapters").Set(float64(stats.MissingChapterArchives))

		ArchiveDurationSecondsTotal.Set(float64(stats.TotalDurationMS) / 1000.0)

		ArchiveBytesTotal.WithLabelValues("h264_source").Set(float64(stats.TotalSourceBytes))
		ArchiveBytesTotal.WithLabelValues("av1_archived").Set(float64(stats.TotalArchivedBytes))

		LinksTotal.WithLabelValues("youtube").Set(float64(stats.YouTubeLinks))
		LinksTotal.WithLabelValues("custom").Set(float64(stats.CustomSegments))
		LinksBySource.WithLabelValues("auto").Set(float64(stats.AutoLinks))
		LinksBySource.WithLabelValues("manual").Set(float64(stats.ManualLinks))
		LinksWatchedSecondsTotal.Set(float64(stats.TotalLinksWatchedMS) / 1000.0)

		ClipsTotal.WithLabelValues("total").Set(float64(stats.TotalClips))
		ClipsTotal.WithLabelValues("ready").Set(float64(stats.ReadyClips))
		ClipsTotal.WithLabelValues("queued").Set(float64(stats.QueuedClips))
		ClipsTotal.WithLabelValues("running").Set(float64(stats.RunningClips))
		ClipsTotal.WithLabelValues("failed").Set(float64(stats.FailedClips))

		ClipsByFormat.WithLabelValues("copy").Set(float64(stats.ClipsCopyCount))
		ClipsByFormat.WithLabelValues("h264").Set(float64(stats.ClipsH264Count))
		ClipsReadyBytes.Set(float64(stats.ReadyClipsBytes))
		ClipsReadyDurationSeconds.Set(float64(stats.ReadyClipsDurationMS) / 1000.0)

		JobsByStatus.WithLabelValues("running").Set(float64(stats.JobsRunning))
		JobsByStatus.WithLabelValues("pending").Set(float64(stats.JobsPending))
		JobsByStatus.WithLabelValues("blocked").Set(float64(stats.JobsBlocked))
		JobsByStatus.WithLabelValues("failed").Set(float64(stats.JobsFailed))
		JobsByStatus.WithLabelValues("completed").Set(float64(stats.JobsCompleted))
		JobsByStatus.WithLabelValues("cancelled").Set(float64(stats.JobsCancelled))

		UsersTotal.Set(float64(stats.TotalUsers))
		UsersActive.WithLabelValues("24h").Set(float64(stats.ActiveUsers24h))
		UsersActive.WithLabelValues("7d").Set(float64(stats.ActiveUsers7d))
		UsersActive.WithLabelValues("30d").Set(float64(stats.ActiveUsers30d))
		UniqueGamesTotal.Set(float64(stats.UniqueGames))
		LinkleSessionsTotal.Set(float64(stats.LinkleSessionsTotal))
		LifetimeVODDownloadsTotal.Set(float64(stats.LifetimeVODDownloads))
		LifetimeVODDownloadBytesTotal.Set(float64(stats.LifetimeVODDownloadBytes))
		LifetimeClipDownloadsTotal.Set(float64(stats.LifetimeClipDownloads))
		LifetimeClipDownloadBytesTotal.Set(float64(stats.LifetimeClipDownloadBytes))
		LifetimeClipsCreatedTotal.Set(float64(stats.LifetimeClipsCreated))
		LifetimeVODViewsTotal.Set(float64(stats.LifetimeVODViews))
		LifetimeWatchedSecondsTotal.Set(float64(stats.LifetimeWatchedSeconds))
		EmoteAssetsTotal.Set(float64(stats.EmoteAssetsTotal))
	}

	if freeOK {
		if freeGiB < 0 {
			freeGiB = 0
		}
		TmpfsFreeBytes.Set(freeGiB * bytesPerGiB)
	}

	if liveRecording {
		LiveRecording.Set(1)
	} else {
		LiveRecording.Set(0)
	}
	if liveViewers < 0 {
		liveViewers = 0
	}
	LiveViewers.Set(float64(liveViewers))
	if liveDurMS < 0 {
		liveDurMS = 0
	}
	LiveDurationSeconds.Set(float64(liveDurMS) / 1000.0)
}

// LiveStateFunc returns the current live recorder status tuple: (recording, viewers, durationMS).
type LiveStateFunc func() (recording bool, viewers int, durationMS int64)

// StartSnapshotCollector immediately polls stats, scratch quota, and live recorder state
// and continues refreshing on interval (defaulting to 15s) until ctx is cancelled.
func StartSnapshotCollector(
	ctx context.Context,
	fetchStatsFn func(context.Context) (*SnapshotStats, error),
	freeGiBFn func() (float64, error),
	liveStateFn LiveStateFunc,
	interval time.Duration,
	logger *slog.Logger,
) {
	if interval <= 0 {
		interval = defaultSnapshotInterval
	}
	if logger == nil {
		logger = slog.Default()
	}

	collect := func() {
		var stats *SnapshotStats
		if fetchStatsFn != nil {
			qCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			var err error
			stats, err = fetchStatsFn(qCtx)
			cancel()
			if err != nil && ctx.Err() == nil {
				logger.Warn("metrics: fetch public stats failed", "err", err)
			}
		}

		var (
			freeGiB float64
			freeOK  bool
		)
		if freeGiBFn != nil {
			if g, err := freeGiBFn(); err != nil {
				logger.Warn("metrics: read tmpfs free space failed", "err", err)
			} else {
				freeGiB = g
				freeOK = true
			}
		}

		var (
			liveRecording bool
			liveViewers   int
			liveDurMS     int64
		)
		if liveStateFn != nil {
			liveRecording, liveViewers, liveDurMS = liveStateFn()
		}

		UpdateSnapshot(stats, freeGiB, freeOK, liveRecording, liveViewers, liveDurMS)
	}

	collect()

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			collect()
		}
	}
}

// NewMetricsServer returns an internal HTTP server exposing Prometheus /metrics
// and a lightweight /healthz probe.
func NewMetricsServer(addr string) *http.Server {
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", promhttp.Handler())
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok\n"))
	})
	return &http.Server{
		Addr:              addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
}

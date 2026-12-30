package metrics

import (
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// HTTP response throughput & security counters.
	HTTPResponseBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_http_response_bytes_total",
		Help: "Total HTTP response bytes written by Go, partitioned by normalized route.",
	}, []string{"route"})

	HTTPPanicsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "baj_vods_http_panics_total",
		Help: "Total HTTP handler panics recovered by middleware.",
	})

	HTTPCSRFRejectedTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "baj_vods_http_csrf_rejected_total",
		Help: "Total mutating HTTP requests rejected by CSRF/Origin checks.",
	})

	BotsBlockedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_bots_blocked_total",
		Help: "Total scraper/bot HTTP requests rejected by Go bot guard middleware by scope (site, download).",
	}, []string{"scope"})

	AuthEventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_auth_events_total",
		Help: "Total authentication events (login_success, login_failed, logout).",
	}, []string{"event"})

	// Media serving & watched segments.
	MediaRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_media_requests_total",
		Help: "Total served media requests partitioned by kind (segment, playlist, init, segment_index, sprite, poster, vtt, chat_chunk, chat_manifest, emote, badge, yt_asset, custom_thumb, other), codec (av1, h264, none), and cache mode (cached, nocache, direct).",
	}, []string{"kind", "codec", "cache"})

	MediaRejectedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_media_rejected_total",
		Help: "Total rejected /media/ requests by reason (traversal, invalid_key, presign_error).",
	}, []string{"reason"})

	VODPageViewsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_vod_page_views_total",
		Help: "Total VOD watch page (/vod/{id}) loads partitioned by playback state (live, av1, h264, other).",
	}, []string{"state"})

	// Full VOD & clip downloads.
	VODDownloadsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_vod_downloads_total",
		Help: "Total full VOD download requests (/vod/{id}/download, GET only) by codec, range mode (full, partial), and result (completed, aborted, rejected_concurrency, error).",
	}, []string{"codec", "range", "result"})

	VODDownloadBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_vod_download_bytes_total",
		Help: "Total bytes streamed to clients via /vod/{id}/download by codec.",
	}, []string{"codec"})

	VODDownloadsActive = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_vod_downloads_active",
		Help: "Number of currently active full VOD download streams.",
	})

	VODDownloadDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_vod_download_duration_seconds",
		Help:    "Wall-clock duration of full/range VOD downloads in seconds.",
		Buckets: []float64{1, 5, 15, 30, 60, 180, 600, 1800, 3600},
	}, []string{"codec", "range"})

	ClipDownloadsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_clip_downloads_total",
		Help: "Total clip download redirects (/clips/{id}/download) by clip format (copy, h264).",
	}, []string{"format"})

	ClipDownloadBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_clip_download_bytes_total",
		Help: "Total bytes of ready clips served via /clips/{id}/download (from stored clip file size) by format.",
	}, []string{"format"})

	// Clip cutting pipeline.
	ClipsSubmittedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_clips_submitted_total",
		Help: "Total clip export requests submitted via POST /clips by format and result (queued, rate_limited, active_limit, invalid, error).",
	}, []string{"format", "result"})

	ClipsCutTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_clips_cut_total",
		Help: "Total clip export jobs processed by format (copy, h264) and outcome (completed, failed, cancelled).",
	}, []string{"format", "result"})

	ClipCutDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_clip_cut_duration_seconds",
		Help:    "Wall-clock execution time to cut and upload a clip in seconds by format.",
		Buckets: []float64{0.5, 1, 2.5, 5, 10, 20, 45, 90, 180, 300, 600},
	}, []string{"format"})

	ClipOutputDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_clip_output_duration_seconds",
		Help:    "Duration of completed clips in seconds by format.",
		Buckets: []float64{5, 15, 30, 60, 120, 300, 600, 1800, 3600},
	}, []string{"format"})

	ClipOutputBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_clip_output_bytes_total",
		Help: "Total output bytes produced by completed clip exports by format.",
	}, []string{"format"})

	ClipsRunning = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_clips_running",
		Help: "Number of clip exports currently running in the cutter.",
	})

	// SSE & in-process EventBus.
	OnlineVisitors = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_online_visitors",
		Help: "Current number of unique visitors online via active SSE connections, split by auth (twitch, guest).",
	}, []string{"auth"})

	SSEActiveConnections = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_sse_active_connections",
		Help: "Current number of active SSE connections (open browser tabs, not multiplied by topics).",
	})

	SSEConnectionsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_sse_connections_total",
		Help: "Total SSE connection attempts by outcome (accepted, rejected_limit, rejected_auth, rejected_bad_request).",
	}, []string{"result"})

	SSEEventsSentTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_sse_events_sent_total",
		Help: "Total SSE events delivered to clients by topic.",
	}, []string{"topic"})

	EventBusPublishedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_eventbus_published_total",
		Help: "Total events published to the in-process event bus by topic.",
	}, []string{"topic"})

	EventBusDroppedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_eventbus_dropped_total",
		Help: "Total buffered events evicted for slow subscribers on the event bus by topic.",
	}, []string{"topic"})

	// Live ingest, backfill, and VOD gap stitching.
	IngestSegmentsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_ingest_segments_total",
		Help: "Total media segments processed by ingest source (live, backfill, stitch) and result (ok, download_error, upload_error, ad_refused).",
	}, []string{"source", "result"})

	IngestBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_ingest_bytes_total",
		Help: "Total segment bytes ingested by source (live, backfill, stitch).",
	}, []string{"source"})

	IngestSegmentFetchDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_ingest_segment_fetch_duration_seconds",
		Help:    "Latency in seconds to download a media segment from Twitch CDN by source (live, backfill, stitch).",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20},
	}, []string{"source"})

	LiveEventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_live_events_total",
		Help: "Total notable live recorder events (grace_entered, grace_resumed, token_refresh_ok, token_refresh_error, ad_warning, discontinuity, playlist_poll_error).",
	}, []string{"event"})

	StitchGapsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_stitch_gaps_total",
		Help: "Total VOD gap stitch runs by outcome (spliced, clean, error).",
	}, []string{"result"})

	StitchRecoveredSecondsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "baj_vods_stitch_recovered_seconds_total",
		Help: "Total missing stream seconds recovered by lossless VOD gap stitching.",
	})

	// Transcoding, hover sprites, and remote AV1 bundle imports.
	TranscodeDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_transcode_duration_seconds",
		Help:    "Execution duration in seconds of transcode stages (sprites, av1, remote_import).",
		Buckets: []float64{5, 15, 30, 60, 180, 300, 600, 1200, 1800, 3600, 7200},
	}, []string{"stage"})

	TranscodeRealtimeFactor = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_transcode_realtime_factor",
		Help: "Realtime speed multiplier (archive_duration / wall_time) of the most recent completed local AV1 transcode.",
	})

	TranscodeBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_transcode_bytes_total",
		Help: "Total input H.264 and output AV1 bytes across completed AV1 promotions (input_h264, output_av1).",
	}, []string{"direction"})

	RemoteBundleUploadsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_remote_bundle_uploads_total",
		Help: "Total remote AV1 bundle upload requests by outcome (ok, rejected_auth, rejected_concurrency, invalid, error).",
	}, []string{"result"})

	RemoteBundleBytesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "baj_vods_remote_bundle_bytes_total",
		Help: "Total archived AV1 bytes imported via remote bundle uploads.",
	})

	RemoteBundleUploadDurationSeconds = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "baj_vods_remote_bundle_upload_duration_seconds",
		Help:    "Duration in seconds of streaming remote AV1 bundle imports.",
		Buckets: []float64{5, 15, 30, 60, 180, 600, 1200, 3600},
	})

	// Links extraction: Vision LLM & YouTube Data API.
	VisionRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_vision_requests_total",
		Help: "Total Vision LLM requests partitioned by kind (strips, frame_meta) and result (ok, error).",
	}, []string{"kind", "result"})

	VisionRequestDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_vision_request_duration_seconds",
		Help:    "Vision LLM inference request latency in seconds by kind (strips, frame_meta).",
		Buckets: []float64{0.1, 0.25, 0.5, 1, 2, 5, 10, 20, 45, 60},
	}, []string{"kind"})

	YouTubeAPIRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_youtube_api_requests_total",
		Help: "Total YouTube API / oEmbed requests by method (videos, channels, oembed) and result (ok, not_found, error).",
	}, []string{"method", "result"})

	YouTubeAPIDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_youtube_api_duration_seconds",
		Help:    "YouTube API / oEmbed request latency in seconds by method.",
		Buckets: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15},
	}, []string{"method"})

	LinksExtractedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_links_extracted_total",
		Help: "Total YouTube links extracted and persisted by source (live, offline).",
	}, []string{"source"})

	LinksResolvedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_links_resolved_total",
		Help: "Total YouTube link resolution attempts by mode (live, offline) and outcome (api_primary, api_secondary, vision_fallback, dropped_not_youtube, resolve_error).",
	}, []string{"mode", "outcome"})

	// Audio unmuting & archive.org routing.
	UnmuteRunsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_unmute_runs_total",
		Help: "Total audio unmuting runs by result (patched, metadata_updated, skipped, error).",
	}, []string{"result"})

	UnmuteWindowsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_unmute_windows_total",
		Help: "Total muted audio windows processed by source (archive_org_hls, archive_org_ts) and result (patched, already_ok, unrecoverable, error).",
	}, []string{"source", "result"})

	UnmuteRecoveredSecondsTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "baj_vods_unmute_recovered_seconds_total",
		Help: "Total muted stream seconds recovered by audio unmuting.",
	})

	ArchiveOrgRouteEventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_archiveorg_route_events_total",
		Help: "Total archive.org routing events by layer (proxy, mirror) and event (failover, cooldown, slow_abort, hedge_win).",
	}, []string{"layer", "event"})

	// TwitchTracker chapter fetcher & Cloudflare browser solver.
	TwitchTrackerRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_twitchtracker_requests_total",
		Help: "Total TwitchTracker requests by kind (streams_list, stream_page, cf_solve) and result (ok, error).",
	}, []string{"kind", "result"})

	TwitchTrackerRequestDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_twitchtracker_request_duration_seconds",
		Help:    "Duration in seconds of TwitchTracker requests by kind (streams_list, stream_page, cf_solve).",
		Buckets: []float64{0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 90},
	}, []string{"kind"})

	// Chat recording, emotes, and user chat search cache.
	ChatLiveMessagesTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "baj_vods_chat_live_messages_total",
		Help: "Total live Twitch IRC chat messages recorded.",
	})

	ChatLiveReconnectsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_chat_live_reconnects_total",
		Help: "Total live Twitch IRC WebSocket reconnects by reason (server_requested, disconnect).",
	}, []string{"reason"})

	ChatChunksFlushedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_chat_chunks_flushed_total",
		Help: "Total chat chunks uploaded to MinIO by kind (live_tail, live_sealed, vod_import).",
	}, []string{"kind"})

	EmotesMirroredTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_emotes_mirrored_total",
		Help: "Total emote/badge assets mirrored to MinIO by provider and result (ok, error).",
	}, []string{"provider", "result"})

	UserChatCacheTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_user_chat_cache_total",
		Help: "Total lookups against the in-memory user chat index LRU cache by result (hit, negative_hit, miss, singleflight, error).",
	}, []string{"result"})

	UserChatCacheEntries = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_user_chat_cache_entries",
		Help: "Current number of archive entries cached in the user chat index LRU cache.",
	})

	JustLogRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_justlog_requests_total",
		Help: "Total JustLog day fetch requests by mirror host and result (ok, not_found, error).",
	}, []string{"host", "result"})

	JustLogGapFillsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_justlog_gap_fills_total",
		Help: "Total JustLog multi-mirror empty-chunk gap-fill attempts by result (recovered, partial, unfilled).",
	}, []string{"result"})

	// External clients: MinIO S3 & Twitch Helix/GQL.
	StorageOpsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_storage_ops_total",
		Help: "Total Go-side MinIO/S3 operations by op (put, get, head, delete, delete_prefix, presign) and result (ok, not_found, error).",
	}, []string{"op", "result"})

	StorageOpDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_storage_op_duration_seconds",
		Help:    "Latency in seconds of Go-side MinIO/S3 operations by op.",
		Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15},
	}, []string{"op"})

	StorageBytesTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_storage_bytes_total",
		Help: "Total bytes transferred by Go-side MinIO operations by direction (upload, download).",
	}, []string{"direction"})

	TwitchAPIRequestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_twitch_api_requests_total",
		Help: "Total Twitch API requests partitioned by api (helix, gql), op, and result (ok, rate_limited, error).",
	}, []string{"api", "op", "result"})

	TwitchAPIDurationSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_twitch_api_duration_seconds",
		Help:    "Latency in seconds of Twitch API requests by api (helix, gql) and op.",
		Buckets: []float64{0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 15},
	}, []string{"api", "op"})

	// DAG job queue latency, retries, and stale-lease reaping.
	JobQueueWaitSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "baj_vods_job_queue_wait_seconds",
		Help:    "Queue wait latency in seconds from job scheduled_at to worker claim by job_type.",
		Buckets: []float64{0.05, 0.25, 1, 5, 15, 60, 300, 900, 3600},
	}, []string{"job_type"})

	JobsRetriedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_jobs_retried_total",
		Help: "Total transient DAG job retries scheduled by job_type.",
	}, []string{"job_type"})

	JobsReapedStaleTotal = promauto.NewCounter(prometheus.CounterOpts{
		Name: "baj_vods_jobs_reaped_stale_total",
		Help: "Total stale running DAG jobs reclaimed by the lease reaper.",
	})

	// Storage reaper counters.
	ReaperRunsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_reaper_runs_total",
		Help: "Total storage reaper sweeps by result (ok, error).",
	}, []string{"result"})

	ReaperDeletedTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "baj_vods_reaper_deleted_total",
		Help: "Total resources cleaned by the storage reaper by kind (expired_clip, failed_clip, scratch_dir, h264_archive, h264_object).",
	}, []string{"kind"})

	// Extended point-in-time DB & tmpfs gauges populated by UpdateSnapshot.
	ArchivesByStatus = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_archives_by_status",
		Help: "Current count of archives in PostgreSQL by status (recording, importing, recorded, transcoding, ready, failed).",
	}, []string{"status"})

	ArchivesFeatureCount = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_archives_feature_count",
		Help: "Current count of archives with specific attributes (h264_retained, links_warning, chat_archived, sprites_ready, muted_archives, missing_chapters).",
	}, []string{"feature"})

	LinksBySource = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_links_by_source",
		Help: "Current count of archive links by source (auto, manual).",
	}, []string{"source"})

	LinksWatchedSecondsTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_links_watched_seconds_total",
		Help: "Total watched duration in seconds across all recorded archive links.",
	})

	ClipsByFormat = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_clips_by_format",
		Help: "Current count of clips in PostgreSQL by format (copy, h264).",
	}, []string{"format"})

	ClipsReadyBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_clips_ready_bytes",
		Help: "Total storage bytes currently occupied by ready clips.",
	})

	ClipsReadyDurationSeconds = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_clips_ready_duration_seconds",
		Help: "Total video duration in seconds across all currently ready clips.",
	})

	UsersTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_users_total",
		Help: "Total unique Twitch accounts that have signed in to BAJ VODS.",
	})

	UsersActive = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "baj_vods_users_active",
		Help: "Unique signed-in Twitch accounts seen within recent windows (24h, 7d, 30d).",
	}, []string{"window"})

	UniqueGamesTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_unique_games_total",
		Help: "Total distinct games recorded across archived stream chapters.",
	})

	LinkleSessionsTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_linkle_sessions_total",
		Help: "Total BAJ Games (Linkle) sessions played all-time.",
	})

	LifetimeVODDownloadsTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_lifetime_vod_downloads_total",
		Help: "Persistent all-time count of completed full VOD downloads from PostgreSQL.",
	})

	LifetimeVODDownloadBytesTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_lifetime_vod_download_bytes_total",
		Help: "Persistent all-time total bytes delivered by full VOD downloads from PostgreSQL.",
	})

	LifetimeClipDownloadsTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_lifetime_clip_downloads_total",
		Help: "Persistent all-time count of clip downloads from PostgreSQL.",
	})

	LifetimeClipDownloadBytesTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_lifetime_clip_download_bytes_total",
		Help: "Persistent all-time total bytes delivered by clip downloads from PostgreSQL.",
	})

	LifetimeClipsCreatedTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_lifetime_clips_created_total",
		Help: "Persistent all-time count of completed clip exports from PostgreSQL (survives 24h clip expiration).",
	})

	LifetimeVODViewsTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_lifetime_vod_views_total",
		Help: "Persistent all-time count of VOD watch page opens from PostgreSQL.",
	})

	LifetimeWatchedSecondsTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_lifetime_watched_seconds_total",
		Help: "Persistent all-time seconds of video streamed to viewers from PostgreSQL (4s per AV1 segment, 2s per H.264 segment).",
	})

	EmoteAssetsTotal = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_emote_assets_total",
		Help: "Total mirrored emote and badge assets stored in PostgreSQL.",
	})

	TmpfsTotalBytes = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "baj_vods_tmpfs_total_bytes",
		Help: "Total capacity in bytes of the scratch tmpfs filesystem.",
	})
)

func init() {
	OnlineVisitors.WithLabelValues("twitch").Set(0)
	OnlineVisitors.WithLabelValues("guest").Set(0)
}

// ClassifyMediaKey maps an allowlisted /media/ object key into bounded Prometheus
// labels (kind, codec) without leaking archive UUIDs or filenames.
func ClassifyMediaKey(key string) (kind, codec string) {
	if strings.HasPrefix(key, "assets/") {
		switch {
		case strings.HasPrefix(key, "assets/emotes/"):
			return "emote", "none"
		case strings.HasPrefix(key, "assets/badges/"):
			return "badge", "none"
		case strings.HasPrefix(key, "assets/yt/"):
			return "yt_asset", "none"
		default:
			return "other", "none"
		}
	}

	if strings.HasPrefix(key, "archives/") {
		parts := strings.Split(key, "/")
		if len(parts) >= 4 {
			section := parts[2]
			file := parts[3]
			switch section {
			case "av1", "h264":
				switch {
				case strings.HasSuffix(file, ".m4s") || strings.HasSuffix(file, ".ts"):
					return "segment", section
				case file == "playlist.m3u8":
					return "playlist", section
				case file == "init.mp4":
					return "init", section
				case file == "segments.json":
					return "segment_index", section
				default:
					return "other", section
				}
			case "thumbs":
				switch {
				case file == "poster.webp":
					return "poster", "none"
				case file == "thumbs.vtt":
					return "vtt", "none"
				case strings.HasPrefix(file, "sprite_"):
					return "sprite", "none"
				}
			case "chat":
				switch {
				case file == "manifest.json":
					return "chat_manifest", "none"
				case strings.HasPrefix(file, "chunk_"):
					return "chat_chunk", "none"
				}
			case "links":
				return "custom_thumb", "none"
			}
		}
	}

	return "other", "none"
}

// PoolStats holds PostgreSQL connection pool counters reported to Prometheus.
type PoolStats struct {
	AcquiredConns           int32
	IdleConns               int32
	ConstructingConns       int32
	TotalConns              int32
	MaxConns                int32
	AcquireCount            int64
	AcquireDuration         time.Duration
	EmptyAcquireCount       int64
	CanceledAcquireCount    int64
	NewConnsCount           int64
	MaxLifetimeDestroyCount int64
	MaxIdleDestroyCount     int64
}

type DBPoolStatsProvider interface {
	PoolStats() PoolStats
}

type dbPoolCollector struct {
	provider DBPoolStatsProvider

	connsDesc         *prometheus.Desc
	acquireCountDesc  *prometheus.Desc
	acquireDurDesc    *prometheus.Desc
	emptyAcquireDesc  *prometheus.Desc
	canceledAcqDesc   *prometheus.Desc
	newConnsDesc      *prometheus.Desc
	maxLifetimeDesc   *prometheus.Desc
	maxIdleClosedDesc *prometheus.Desc
}

func NewDBPoolCollector(provider DBPoolStatsProvider) prometheus.Collector {
	return &dbPoolCollector{
		provider: provider,
		connsDesc: prometheus.NewDesc(
			"baj_vods_db_pool_connections",
			"Current PostgreSQL connection pool counts by state (acquired, idle, constructing, total, max).",
			[]string{"state"}, nil,
		),
		acquireCountDesc: prometheus.NewDesc(
			"baj_vods_db_pool_acquire_total",
			"Cumulative count of successful connection acquires from the pgxpool.",
			nil, nil,
		),
		acquireDurDesc: prometheus.NewDesc(
			"baj_vods_db_pool_acquire_duration_seconds_total",
			"Cumulative seconds spent acquiring connections from the pgxpool.",
			nil, nil,
		),
		emptyAcquireDesc: prometheus.NewDesc(
			"baj_vods_db_pool_empty_acquire_total",
			"Cumulative count of acquires that waited because the pool had no idle connection.",
			nil, nil,
		),
		canceledAcqDesc: prometheus.NewDesc(
			"baj_vods_db_pool_canceled_acquire_total",
			"Cumulative count of connection acquires canceled by context timeout/cancellation.",
			nil, nil,
		),
		newConnsDesc: prometheus.NewDesc(
			"baj_vods_db_pool_new_connections_total",
			"Cumulative count of new PostgreSQL connections opened by the pool.",
			nil, nil,
		),
		maxLifetimeDesc: prometheus.NewDesc(
			"baj_vods_db_pool_max_lifetime_destroy_total",
			"Cumulative count of connections destroyed because they exceeded MaxConnLifetime.",
			nil, nil,
		),
		maxIdleClosedDesc: prometheus.NewDesc(
			"baj_vods_db_pool_max_idle_destroy_total",
			"Cumulative count of connections destroyed because they exceeded MaxConnIdleTime.",
			nil, nil,
		),
	}
}

func (c *dbPoolCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.connsDesc
	ch <- c.acquireCountDesc
	ch <- c.acquireDurDesc
	ch <- c.emptyAcquireDesc
	ch <- c.canceledAcqDesc
	ch <- c.newConnsDesc
	ch <- c.maxLifetimeDesc
	ch <- c.maxIdleClosedDesc
}

func (c *dbPoolCollector) Collect(ch chan<- prometheus.Metric) {
	if c == nil || c.provider == nil {
		return
	}
	st := c.provider.PoolStats()
	ch <- prometheus.MustNewConstMetric(c.connsDesc, prometheus.GaugeValue, float64(st.AcquiredConns), "acquired")
	ch <- prometheus.MustNewConstMetric(c.connsDesc, prometheus.GaugeValue, float64(st.IdleConns), "idle")
	ch <- prometheus.MustNewConstMetric(c.connsDesc, prometheus.GaugeValue, float64(st.ConstructingConns), "constructing")
	ch <- prometheus.MustNewConstMetric(c.connsDesc, prometheus.GaugeValue, float64(st.TotalConns), "total")
	ch <- prometheus.MustNewConstMetric(c.connsDesc, prometheus.GaugeValue, float64(st.MaxConns), "max")
	ch <- prometheus.MustNewConstMetric(c.acquireCountDesc, prometheus.CounterValue, float64(st.AcquireCount))
	ch <- prometheus.MustNewConstMetric(c.acquireDurDesc, prometheus.CounterValue, st.AcquireDuration.Seconds())
	ch <- prometheus.MustNewConstMetric(c.emptyAcquireDesc, prometheus.CounterValue, float64(st.EmptyAcquireCount))
	ch <- prometheus.MustNewConstMetric(c.canceledAcqDesc, prometheus.CounterValue, float64(st.CanceledAcquireCount))
	ch <- prometheus.MustNewConstMetric(c.newConnsDesc, prometheus.CounterValue, float64(st.NewConnsCount))
	ch <- prometheus.MustNewConstMetric(c.maxLifetimeDesc, prometheus.CounterValue, float64(st.MaxLifetimeDestroyCount))
	ch <- prometheus.MustNewConstMetric(c.maxIdleClosedDesc, prometheus.CounterValue, float64(st.MaxIdleDestroyCount))
}

func RegisterDBPoolCollector(provider DBPoolStatsProvider) {
	if provider == nil {
		return
	}
	if err := prometheus.Register(NewDBPoolCollector(provider)); err != nil {
		var alreadyRegistered prometheus.AlreadyRegisteredError
		if errors.As(err, &alreadyRegistered) {
			return
		}
		slog.Warn("metrics: register db pool collector failed", "err", err)
	}
}

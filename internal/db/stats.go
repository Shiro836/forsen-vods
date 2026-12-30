package db

import (
	"context"
	"fmt"
	"strings"
)

const (
	SiteCounterVODDownloadsCompleted = "vod_downloads_completed"
	SiteCounterVODDownloadBytes      = "vod_download_bytes"
	SiteCounterClipDownloads         = "clip_downloads"
	SiteCounterClipDownloadBytes     = "clip_download_bytes"
	SiteCounterClipsCreated          = "clips_created"
	SiteCounterVODViews              = "vod_views"
	SiteCounterWatchedSeconds        = "watched_seconds"
)

type PublicStats struct {
	TotalArchives          int
	ReadyArchives          int
	AV1Archives            int
	RecordingArchives      int
	ImportingArchives      int
	RecordedArchives       int
	TranscodingArchives    int
	FailedArchives         int
	H264RetainedArchives   int
	LinksWarningArchives   int
	ChatArchivedCount      int
	SpritesReadyCount      int
	MutedArchives          int
	MissingChapterArchives int
	TotalDurationMS        int64
	TotalSourceBytes       int64
	TotalArchivedBytes     int64

	TotalLinks          int
	YouTubeLinks        int
	CustomSegments      int
	AutoLinks           int
	ManualLinks         int
	TotalLinksWatchedMS int64

	TotalClips           int
	ReadyClips           int
	QueuedClips          int
	RunningClips         int
	FailedClips          int
	ClipsCopyCount       int
	ClipsH264Count       int
	ReadyClipsBytes      int64
	ReadyClipsDurationMS int64

	JobsRunning   int
	JobsPending   int
	JobsBlocked   int
	JobsFailed    int
	JobsCompleted int
	JobsCancelled int

	TotalUsers       int
	ActiveUsers24h   int
	ActiveUsers7d    int
	ActiveUsers30d   int
	EmoteAssetsTotal int

	UniqueGames         int
	LinkleSessionsTotal int

	LifetimeVODDownloads      int64
	LifetimeVODDownloadBytes  int64
	LifetimeClipDownloads     int64
	LifetimeClipDownloadBytes int64
	LifetimeClipsCreated      int64
	LifetimeVODViews          int64
	LifetimeWatchedSeconds    int64
}

func countFilterInt(cond string) string {
	return "COALESCE(COUNT(*) FILTER (WHERE " + cond + "), 0)::int"
}

// IncrementSiteCounter atomically adds delta to a persistent site_counters key.
func (s *Store) IncrementSiteCounter(ctx context.Context, key string, delta int64) error {
	key = strings.TrimSpace(key)
	if key == "" || delta <= 0 {
		return nil
	}
	q := Psql.Insert("site_counters").
		Columns("key", "value").
		Values(key, delta).
		Suffix(OnConflictDoUpdate(
			[]string{"key"},
			"value = site_counters.value + EXCLUDED.value",
			"updated_at = NOW()",
		))
	if _, err := s.Exec(ctx, q); err != nil {
		return fmt.Errorf("db: increment site counter %q: %w", key, err)
	}
	return nil
}

func (s *Store) GetPublicStats(ctx context.Context) (*PublicStats, error) {
	stats := &PublicStats{}

	archivesQ := Psql.Select(
		"COALESCE(COUNT(*), 0)::int",
		countFilterInt("status = 'ready'"),
		countFilterInt("active_codec = 'av1'"),
		countFilterInt("status = 'recording'"),
		countFilterInt("status = 'importing'"),
		countFilterInt("status = 'recorded'"),
		countFilterInt("status = 'transcoding'"),
		countFilterInt("status = 'failed'"),
		countFilterInt("hls_h264_key <> '' AND h264_deleted_at IS NULL"),
		countFilterInt("links_scan_status IN ('warning', 'failed')"),
		countFilterInt("chat_chunk_count > 0"),
		countFilterInt("thumbs_vtt_key <> ''"),
		countFilterInt("status = 'ready' AND jsonb_array_length(COALESCE(muted_segments, '[]'::jsonb)) > 0"),
		countFilterInt("status = 'ready' AND NOT EXISTS (SELECT 1 FROM archive_chapters ac WHERE ac.archive_id = archives.id AND ac.game_name <> '')"),
		"COALESCE(SUM(duration_ms), 0)::bigint",
		"COALESCE(SUM(source_size_bytes), 0)::bigint",
		"COALESCE(SUM(archived_size_bytes), 0)::bigint",
	).From("archives")
	if err := s.QueryRow(ctx, archivesQ).Scan(
		&stats.TotalArchives,
		&stats.ReadyArchives,
		&stats.AV1Archives,
		&stats.RecordingArchives,
		&stats.ImportingArchives,
		&stats.RecordedArchives,
		&stats.TranscodingArchives,
		&stats.FailedArchives,
		&stats.H264RetainedArchives,
		&stats.LinksWarningArchives,
		&stats.ChatArchivedCount,
		&stats.SpritesReadyCount,
		&stats.MutedArchives,
		&stats.MissingChapterArchives,
		&stats.TotalDurationMS,
		&stats.TotalSourceBytes,
		&stats.TotalArchivedBytes,
	); err != nil {
		return nil, fmt.Errorf("db: public stats archives: %w", err)
	}

	linksQ := Psql.Select(
		"COALESCE(COUNT(*), 0)::int",
		countFilterInt("kind = 'youtube'"),
		countFilterInt("kind = 'custom'"),
		countFilterInt("source = 'auto'"),
		countFilterInt("source = 'manual'"),
		"COALESCE(SUM(watched_ms), 0)::bigint",
	).From("archive_links")
	if err := s.QueryRow(ctx, linksQ).Scan(
		&stats.TotalLinks,
		&stats.YouTubeLinks,
		&stats.CustomSegments,
		&stats.AutoLinks,
		&stats.ManualLinks,
		&stats.TotalLinksWatchedMS,
	); err != nil {
		return nil, fmt.Errorf("db: public stats archive_links: %w", err)
	}

	clipsQ := Psql.Select(
		"COALESCE(COUNT(*), 0)::int",
		countFilterInt("status = 'ready'"),
		countFilterInt("status = 'queued'"),
		countFilterInt("status = 'running'"),
		countFilterInt("status = 'failed'"),
		countFilterInt("format = 'copy'"),
		countFilterInt("format = 'h264'"),
		"COALESCE(SUM(file_size_bytes) FILTER (WHERE status = 'ready'), 0)::bigint",
		"COALESCE(SUM(GREATEST(0, end_ms - start_ms)) FILTER (WHERE status = 'ready'), 0)::bigint",
	).From("clips")
	if err := s.QueryRow(ctx, clipsQ).Scan(
		&stats.TotalClips,
		&stats.ReadyClips,
		&stats.QueuedClips,
		&stats.RunningClips,
		&stats.FailedClips,
		&stats.ClipsCopyCount,
		&stats.ClipsH264Count,
		&stats.ReadyClipsBytes,
		&stats.ReadyClipsDurationMS,
	); err != nil {
		return nil, fmt.Errorf("db: public stats clips: %w", err)
	}

	jobsQ := Psql.Select(
		countFilterInt("status = 'running'"),
		countFilterInt("status = 'pending'"),
		countFilterInt("status = 'blocked'"),
		countFilterInt("status = 'failed'"),
		countFilterInt("status = 'completed'"),
		countFilterInt("status = 'cancelled'"),
	).From("jobs")
	if err := s.QueryRow(ctx, jobsQ).Scan(
		&stats.JobsRunning,
		&stats.JobsPending,
		&stats.JobsBlocked,
		&stats.JobsFailed,
		&stats.JobsCompleted,
		&stats.JobsCancelled,
	); err != nil {
		return nil, fmt.Errorf("db: public stats jobs: %w", err)
	}

	usersQ := Psql.Select(
		"COALESCE(COUNT(*), 0)::int",
		countFilterInt("last_seen_at >= NOW() - INTERVAL '24 hours'"),
		countFilterInt("last_seen_at >= NOW() - INTERVAL '7 days'"),
		countFilterInt("last_seen_at >= NOW() - INTERVAL '30 days'"),
	).From("users")
	if err := s.QueryRow(ctx, usersQ).Scan(
		&stats.TotalUsers,
		&stats.ActiveUsers24h,
		&stats.ActiveUsers7d,
		&stats.ActiveUsers30d,
	); err != nil {
		return nil, fmt.Errorf("db: public stats users: %w", err)
	}
	if err := s.QueryRow(ctx, Psql.Select("COALESCE(COUNT(*), 0)::int").From("emote_assets")).Scan(&stats.EmoteAssetsTotal); err != nil {
		return nil, fmt.Errorf("db: public stats emote_assets: %w", err)
	}
	if err := s.QueryRow(ctx, Psql.Select("COALESCE(COUNT(DISTINCT game_name) FILTER (WHERE game_name <> ''), 0)::int").From("archive_chapters")).Scan(&stats.UniqueGames); err != nil {
		return nil, fmt.Errorf("db: public stats unique games: %w", err)
	}
	if err := s.QueryRow(ctx, Psql.Select("COALESCE(COUNT(*), 0)::int").From("linkle_sessions")).Scan(&stats.LinkleSessionsTotal); err != nil {
		return nil, fmt.Errorf("db: public stats linkle_sessions: %w", err)
	}

	type counterRow struct {
		key string
		val int64
	}
	countersQ := Psql.Select("key", "value").From("site_counters")
	rows, err := CollectRows(ctx, s, countersQ, func(r Row) (counterRow, error) {
		var row counterRow
		err := r.Scan(&row.key, &row.val)
		return row, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: public stats site_counters: %w", err)
	}
	for _, row := range rows {
		switch row.key {
		case SiteCounterVODDownloadsCompleted:
			stats.LifetimeVODDownloads = row.val
		case SiteCounterVODDownloadBytes:
			stats.LifetimeVODDownloadBytes = row.val
		case SiteCounterClipDownloads:
			stats.LifetimeClipDownloads = row.val
		case SiteCounterClipDownloadBytes:
			stats.LifetimeClipDownloadBytes = row.val
		case SiteCounterClipsCreated:
			stats.LifetimeClipsCreated = row.val
		case SiteCounterVODViews:
			stats.LifetimeVODViews = row.val
		case SiteCounterWatchedSeconds:
			stats.LifetimeWatchedSeconds = row.val
		}
	}

	return stats, nil
}

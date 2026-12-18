package db

import (
	"context"
	"fmt"
)

// PublicStats holds lightweight aggregate counts and byte/duration totals
// surfaced on the public /metrics page and exported as Prometheus gauges.
type PublicStats struct {
	TotalArchives        int
	ReadyArchives        int
	AV1Archives          int
	RecordingArchives    int
	RecordedArchives     int
	TranscodingArchives  int
	FailedArchives       int
	H264RetainedArchives int
	LinksWarningArchives int
	ChatArchivedCount    int
	SpritesReadyCount    int
	TotalDurationMS      int64
	TotalSourceBytes     int64
	TotalArchivedBytes   int64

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
	EmoteAssetsTotal int
}

// GetPublicStats executes fast aggregate queries over archives, archive_links,
// clips, jobs, users, and emote_assets. All aggregates coalesce NULLs to zero
// so empty tables return clean zeroed counts without scan errors.
func (s *Store) GetPublicStats(ctx context.Context) (*PublicStats, error) {
	stats := &PublicStats{}

	archivesQ := psql.Select(
		"COALESCE(COUNT(*), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'ready'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE active_codec = 'av1'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'recording'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'recorded'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'transcoding'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'failed'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE hls_h264_key <> '' AND h264_deleted_at IS NULL), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE links_scan_status IN ('warning', 'failed')), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE chat_chunk_count > 0), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE thumbs_vtt_key <> ''), 0)::int",
		"COALESCE(SUM(duration_ms), 0)::bigint",
		"COALESCE(SUM(source_size_bytes), 0)::bigint",
		"COALESCE(SUM(archived_size_bytes), 0)::bigint",
	).From("archives")
	if err := queryRowSQL(ctx, s.pool, archivesQ).Scan(
		&stats.TotalArchives,
		&stats.ReadyArchives,
		&stats.AV1Archives,
		&stats.RecordingArchives,
		&stats.RecordedArchives,
		&stats.TranscodingArchives,
		&stats.FailedArchives,
		&stats.H264RetainedArchives,
		&stats.LinksWarningArchives,
		&stats.ChatArchivedCount,
		&stats.SpritesReadyCount,
		&stats.TotalDurationMS,
		&stats.TotalSourceBytes,
		&stats.TotalArchivedBytes,
	); err != nil {
		return nil, fmt.Errorf("db: public stats archives: %w", err)
	}

	linksQ := psql.Select(
		"COALESCE(COUNT(*), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE kind = 'youtube'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE kind = 'custom'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE source = 'auto'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE source = 'manual'), 0)::int",
		"COALESCE(SUM(watched_ms), 0)::bigint",
	).From("archive_links")
	if err := queryRowSQL(ctx, s.pool, linksQ).Scan(
		&stats.TotalLinks,
		&stats.YouTubeLinks,
		&stats.CustomSegments,
		&stats.AutoLinks,
		&stats.ManualLinks,
		&stats.TotalLinksWatchedMS,
	); err != nil {
		return nil, fmt.Errorf("db: public stats archive_links: %w", err)
	}

	clipsQ := psql.Select(
		"COALESCE(COUNT(*), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'ready'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'queued'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'running'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'failed'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE format = 'copy'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE format = 'h264'), 0)::int",
		"COALESCE(SUM(file_size_bytes) FILTER (WHERE status = 'ready'), 0)::bigint",
		"COALESCE(SUM(GREATEST(0, end_ms - start_ms)) FILTER (WHERE status = 'ready'), 0)::bigint",
	).From("clips")
	if err := queryRowSQL(ctx, s.pool, clipsQ).Scan(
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

	jobsQ := psql.Select(
		"COALESCE(COUNT(*) FILTER (WHERE status = 'running'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'pending'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'blocked'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'failed'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'completed'), 0)::int",
		"COALESCE(COUNT(*) FILTER (WHERE status = 'cancelled'), 0)::int",
	).From("jobs")
	if err := queryRowSQL(ctx, s.pool, jobsQ).Scan(
		&stats.JobsRunning,
		&stats.JobsPending,
		&stats.JobsBlocked,
		&stats.JobsFailed,
		&stats.JobsCompleted,
		&stats.JobsCancelled,
	); err != nil {
		return nil, fmt.Errorf("db: public stats jobs: %w", err)
	}

	usersQ := psql.Select("COALESCE(COUNT(*), 0)::int").From("users")
	if err := queryRowSQL(ctx, s.pool, usersQ).Scan(&stats.TotalUsers); err != nil {
		return nil, fmt.Errorf("db: public stats users: %w", err)
	}

	emotesQ := psql.Select("COALESCE(COUNT(*), 0)::int").From("emote_assets")
	if err := queryRowSQL(ctx, s.pool, emotesQ).Scan(&stats.EmoteAssetsTotal); err != nil {
		return nil, fmt.Errorf("db: public stats emote_assets: %w", err)
	}

	return stats, nil
}

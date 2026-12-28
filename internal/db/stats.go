package db

import (
	"context"
	"fmt"
)

type PublicStats struct {
	TotalArchives        int
	ReadyArchives        int
	AV1Archives          int
	RecordingArchives    int
	ImportingArchives    int
	RecordedArchives     int
	TranscodingArchives  int
	FailedArchives       int
	H264RetainedArchives   int
	LinksWarningArchives   int
	ChatArchivedCount      int
	SpritesReadyCount      int
	MutedArchives          int
	MissingChapterArchives int
	TotalDurationMS        int64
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

func countFilterInt(cond string) string {
	return "COALESCE(COUNT(*) FILTER (WHERE " + cond + "), 0)::int"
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

	if err := s.QueryRow(ctx, Psql.Select("COALESCE(COUNT(*), 0)::int").From("users")).Scan(&stats.TotalUsers); err != nil {
		return nil, fmt.Errorf("db: public stats users: %w", err)
	}
	if err := s.QueryRow(ctx, Psql.Select("COALESCE(COUNT(*), 0)::int").From("emote_assets")).Scan(&stats.EmoteAssetsTotal); err != nil {
		return nil, fmt.Errorf("db: public stats emote_assets: %w", err)
	}

	return stats, nil
}

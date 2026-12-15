package db

import (
	"context"
	"fmt"
)

// PublicStats holds lightweight aggregate counts and byte/duration totals
// surfaced on the public /metrics page and exported as Prometheus gauges.
type PublicStats struct {
	TotalArchives      int
	ReadyArchives      int
	AV1Archives        int
	TotalDurationMS    int64
	TotalSourceBytes   int64
	TotalArchivedBytes int64
	TotalLinks         int
	YouTubeLinks       int
	CustomSegments     int
	TotalClips         int
	ReadyClips         int
	JobsRunning        int
	JobsPending        int
	JobsBlocked        int
	JobsFailed         int
	JobsCompleted      int
}

// GetPublicStats executes fast aggregate queries over archives, archive_links,
// clip_jobs, and jobs. All aggregates coalesce NULLs to zero so empty tables
// return clean zeroed counts without scan errors.
func (s *Store) GetPublicStats(ctx context.Context) (*PublicStats, error) {
	stats := &PublicStats{}

	if err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(COUNT(*), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE status = 'ready'), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE active_codec = 'av1'), 0)::int,
			COALESCE(SUM(duration_ms), 0)::bigint,
			COALESCE(SUM(source_size_bytes), 0)::bigint,
			COALESCE(SUM(archived_size_bytes), 0)::bigint
		FROM archives
	`).Scan(
		&stats.TotalArchives,
		&stats.ReadyArchives,
		&stats.AV1Archives,
		&stats.TotalDurationMS,
		&stats.TotalSourceBytes,
		&stats.TotalArchivedBytes,
	); err != nil {
		return nil, fmt.Errorf("db: public stats archives: %w", err)
	}

	if err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(COUNT(*), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE kind = 'youtube'), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE kind = 'custom'), 0)::int
		FROM archive_links
	`).Scan(
		&stats.TotalLinks,
		&stats.YouTubeLinks,
		&stats.CustomSegments,
	); err != nil {
		return nil, fmt.Errorf("db: public stats archive_links: %w", err)
	}

	if err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(COUNT(*), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE status = 'ready'), 0)::int
		FROM clip_jobs
	`).Scan(
		&stats.TotalClips,
		&stats.ReadyClips,
	); err != nil {
		return nil, fmt.Errorf("db: public stats clip_jobs: %w", err)
	}

	if err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(COUNT(*) FILTER (WHERE status = 'running'), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE status = 'pending'), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE status = 'blocked'), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE status = 'failed'), 0)::int,
			COALESCE(COUNT(*) FILTER (WHERE status = 'completed'), 0)::int
		FROM jobs
	`).Scan(
		&stats.JobsRunning,
		&stats.JobsPending,
		&stats.JobsBlocked,
		&stats.JobsFailed,
		&stats.JobsCompleted,
	); err != nil {
		return nil, fmt.Errorf("db: public stats jobs: %w", err)
	}

	return stats, nil
}

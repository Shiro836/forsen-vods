package db

import (
	"context"
	"fmt"
	"strings"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

var (
	archiveLinkColumns = []string{
		"id", "archive_id", "kind", "source", "youtube_id", "url", "title",
		"channel_name", "channel_url", "channel_avatar_key", "tag", "thumbnail_key",
		"start_ms", "end_ms", "watched_ms", "yt_duration_ms", "yt_start_sec", "yt_view_count",
		"created_by", "created_at", "updated_at",
	}
	archiveLinkInsertColumns = []string{
		"archive_id", "kind", "source", "youtube_id", "url", "title",
		"channel_name", "channel_url", "channel_avatar_key", "tag", "thumbnail_key",
		"start_ms", "end_ms", "watched_ms", "yt_duration_ms", "yt_start_sec", "yt_view_count",
		"created_by",
	}
)

type UpdateArchiveLinkParams struct {
	Title           string
	URL             string
	ChannelName     string
	ChannelURL      string
	Tag             string
	StartMS         int64
	EndMS           int64
	WatchedMS       int64
	YTStartSec      int
	UpdateThumbnail bool
	ThumbnailKey    string
}

func scanArchiveLink(row Row) (*ArchiveLink, error) {
	var l ArchiveLink
	err := row.Scan(
		&l.ID,
		&l.ArchiveID,
		&l.Kind,
		&l.Source,
		&l.YouTubeID,
		&l.URL,
		&l.Title,
		&l.ChannelName,
		&l.ChannelURL,
		&l.ChannelAvatarKey,
		&l.Tag,
		&l.ThumbnailKey,
		&l.StartMS,
		&l.EndMS,
		&l.WatchedMS,
		&l.YTDurationMS,
		&l.YTStartSec,
		&l.YTViewCount,
		&l.CreatedBy,
		&l.CreatedAt,
		&l.UpdatedAt,
	)
	if err != nil {
		return nil, err
	}
	return &l, nil
}

func scanArchiveLinkValue(row Row) (ArchiveLink, error) {
	l, err := scanArchiveLink(row)
	if err != nil {
		return ArchiveLink{}, err
	}
	return *l, nil
}

func clampViewCount(v *int64) *int64 {
	if v == nil {
		return nil
	}
	val := max(int64(0), *v)
	return &val
}

func insertArchiveLinkQuery(archiveID uuid.UUID, l ArchiveLink) sq.InsertBuilder {
	return Psql.Insert("archive_links").
		Columns(archiveLinkInsertColumns...).
		Values(
			archiveID, l.Kind, l.Source, l.YouTubeID, l.URL, l.Title,
			l.ChannelName, l.ChannelURL, strings.TrimSpace(l.ChannelAvatarKey), l.Tag, l.ThumbnailKey,
			l.StartMS, l.EndMS, l.WatchedMS, l.YTDurationMS, l.YTStartSec, l.YTViewCount,
			l.CreatedBy,
		)
}

func (s *Store) CreateArchiveLink(ctx context.Context, link ArchiveLink) (*ArchiveLink, error) {
	if link.Kind == "" {
		if link.YouTubeID != "" {
			link.Kind = LinkKindYouTube
		} else {
			link.Kind = LinkKindCustom
		}
	}
	if link.Source == "" {
		link.Source = LinkSourceManual
	}
	if link.StartMS < 0 {
		return nil, fmt.Errorf("db: create archive link: start_ms (%d) must be >= 0", link.StartMS)
	}
	if link.EndMS < link.StartMS {
		return nil, fmt.Errorf("db: create archive link: end_ms (%d) must be >= start_ms (%d)", link.EndMS, link.StartMS)
	}
	if link.WatchedMS == 0 && link.EndMS > link.StartMS {
		link.WatchedMS = link.EndMS - link.StartMS
	}
	link.WatchedMS = max(int64(0), link.WatchedMS)
	link.YTDurationMS = max(int64(0), link.YTDurationMS)
	link.YTStartSec = max(0, link.YTStartSec)
	link.YTViewCount = clampViewCount(link.YTViewCount)

	q := insertArchiveLinkQuery(link.ArchiveID, link).Suffix(Returning(archiveLinkColumns...))
	out, err := scanArchiveLink(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: create archive link: %w", err)
	}
	return out, nil
}

func (s *Store) UpdateArchiveLinkSpan(ctx context.Context, id uuid.UUID, endMS, watchedMS int64, ytStartSec int) (*ArchiveLink, error) {
	endMS = max(int64(0), endMS)
	watchedMS = max(int64(0), watchedMS)
	ytStartSec = max(0, ytStartSec)

	q := Psql.Update("archive_links").
		Set("end_ms", sq.Expr("GREATEST(end_ms, ?)", endMS)).
		Set("watched_ms", sq.Expr("GREATEST(watched_ms, ?)", watchedMS)).
		Set("yt_start_sec", sq.Expr("CASE WHEN yt_start_sec = 0 AND ? > 0 THEN ? ELSE yt_start_sec END", ytStartSec, ytStartSec)).
		Set("updated_at", NowExpr).
		Where(sq.Eq{"id": id}).
		Suffix(Returning(archiveLinkColumns...))
	out, err := scanArchiveLink(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: update archive link span %s: %w", id, err)
	}
	return out, nil
}

func (s *Store) UpgradeArchiveLink(ctx context.Context, link ArchiveLink) (*ArchiveLink, error) {
	startMS := max(int64(0), link.StartMS)
	endMS := max(startMS, link.EndMS)
	watchedMS := max(int64(0), link.WatchedMS)
	if watchedMS == 0 && endMS > startMS {
		watchedMS = endMS - startMS
	}
	ytDurationMS := max(int64(0), link.YTDurationMS)
	ytStartSec := max(0, link.YTStartSec)
	thumbKey := strings.TrimSpace(link.ThumbnailKey)
	avatarKey := strings.TrimSpace(link.ChannelAvatarKey)
	viewCount := clampViewCount(link.YTViewCount)

	q := Psql.Update("archive_links").
		Set("youtube_id", strings.TrimSpace(link.YouTubeID)).
		Set("url", strings.TrimSpace(link.URL)).
		Set("title", strings.TrimSpace(link.Title)).
		Set("channel_name", strings.TrimSpace(link.ChannelName)).
		Set("channel_url", strings.TrimSpace(link.ChannelURL)).
		Set("channel_avatar_key", sq.Expr("CASE WHEN ? <> '' THEN ? ELSE channel_avatar_key END", avatarKey, avatarKey)).
		Set("thumbnail_key", sq.Expr("CASE WHEN ? <> '' THEN ? ELSE thumbnail_key END", thumbKey, thumbKey)).
		Set("start_ms", startMS).
		Set("end_ms", endMS).
		Set("watched_ms", watchedMS).
		Set("yt_duration_ms", ytDurationMS).
		Set("yt_start_sec", ytStartSec).
		Set("yt_view_count", sq.Expr("COALESCE(?, yt_view_count)", viewCount)).
		Set("updated_at", NowExpr).
		Where(sq.Eq{"id": link.ID}).
		Suffix(Returning(archiveLinkColumns...))
	out, err := scanArchiveLink(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: upgrade archive link %s: %w", link.ID, err)
	}
	return out, nil
}

func (s *Store) UpdateArchiveLink(ctx context.Context, id uuid.UUID, p UpdateArchiveLinkParams) (*ArchiveLink, error) {
	if p.StartMS < 0 {
		return nil, fmt.Errorf("db: update archive link %s: start_ms (%d) must be >= 0", id, p.StartMS)
	}
	if p.EndMS < p.StartMS {
		return nil, fmt.Errorf("db: update archive link %s: end_ms (%d) must be >= start_ms (%d)", id, p.EndMS, p.StartMS)
	}
	watchedMS := p.WatchedMS
	if watchedMS == 0 && p.EndMS > p.StartMS {
		watchedMS = p.EndMS - p.StartMS
	}
	watchedMS = max(int64(0), watchedMS)
	ytStartSec := max(0, p.YTStartSec)

	q := Psql.Update("archive_links").
		Set("title", strings.TrimSpace(p.Title)).
		Set("url", strings.TrimSpace(p.URL)).
		Set("channel_name", strings.TrimSpace(p.ChannelName)).
		Set("channel_url", strings.TrimSpace(p.ChannelURL)).
		Set("tag", strings.TrimSpace(p.Tag)).
		Set("start_ms", p.StartMS).
		Set("end_ms", p.EndMS).
		Set("watched_ms", watchedMS).
		Set("yt_start_sec", ytStartSec).
		Set("updated_at", NowExpr).
		Where(sq.Eq{"id": id}).
		Suffix(Returning(archiveLinkColumns...))
	if p.UpdateThumbnail {
		q = q.Set("thumbnail_key", strings.TrimSpace(p.ThumbnailKey))
	}

	out, err := scanArchiveLink(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: update archive link %s: %w", id, err)
	}
	return out, nil
}

func (s *Store) GetArchiveLinkByID(ctx context.Context, id uuid.UUID) (*ArchiveLink, error) {
	q := Psql.Select(archiveLinkColumns...).From("archive_links").Where(sq.Eq{"id": id})
	out, err := scanArchiveLink(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get archive link %s: %w", id, err)
	}
	return out, nil
}

func (s *Store) DeleteArchiveLink(ctx context.Context, id uuid.UUID) error {
	if err := s.execRequired(ctx, Psql.Delete("archive_links").Where(sq.Eq{"id": id})); err != nil {
		return fmt.Errorf("db: delete archive link %s: %w", id, err)
	}
	return nil
}

func (s *Store) ListArchiveLinks(ctx context.Context, archiveID uuid.UUID) ([]ArchiveLink, error) {
	q := Psql.Select(archiveLinkColumns...).
		From("archive_links").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("start_ms ASC", "created_at ASC")
	out, err := CollectRows(ctx, s, q, scanArchiveLinkValue)
	if err != nil {
		return nil, fmt.Errorf("db: list archive links for %s: %w", archiveID, err)
	}
	if out == nil {
		return []ArchiveLink{}, nil
	}
	return out, nil
}

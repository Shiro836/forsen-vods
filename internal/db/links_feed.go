package db

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	sq "github.com/Masterminds/squirrel"
)

func applyLinkFilter(b sq.SelectBuilder, filter LinkFilter) sq.SelectBuilder {
	if q := strings.TrimSpace(filter.Query); q != "" {
		pat := "%" + EscapeLike(q) + "%"
		or := sq.Or{
			sq.ILike{"l.title": pat},
			sq.ILike{"l.channel_name": pat},
			sq.ILike{"l.tag": pat},
			sq.ILike{"l.youtube_id": pat},
			sq.ILike{"l.url": pat},
			sq.ILike{"a.title": pat},
		}
		if ytID := extractYouTubeIDFromQuery(q); ytID != "" {
			or = append(sq.Or{sq.Eq{"l.youtube_id": ytID}}, or...)
		}
		b = b.Where(or)
	}
	if kind := strings.TrimSpace(filter.Kind); kind != "" {
		b = b.Where(sq.Eq{"l.kind": kind})
	}
	if ch := strings.TrimSpace(filter.Channel); ch != "" {
		b = b.Where(sq.ILike{"l.channel_name": "%" + EscapeLike(ch) + "%"})
	}
	if tag := strings.TrimSpace(filter.Tag); tag != "" {
		b = b.Where(sq.Expr("lower(l.tag) = lower(?)", tag))
	}
	if filter.DateFrom != nil && !filter.DateFrom.IsZero() {
		b = b.Where(sq.GtOrEq{"a.started_at": filter.DateFrom.UTC()})
	}
	if filter.DateTo != nil && !filter.DateTo.IsZero() {
		b = b.Where(sq.Lt{"a.started_at": filter.DateTo.UTC()})
	}
	// Buckets align with observed video-length quartiles (p25=2.1m, p50=4.6m, p75=12.5m).
	switch strings.ToLower(strings.TrimSpace(filter.Duration)) {
	case LinkDurationShort:
		b = b.Where(sq.Gt{"l.yt_duration_ms": 0}).Where(sq.Lt{"l.yt_duration_ms": 2 * 60 * 1000})
	case LinkDurationMedium:
		b = b.Where(sq.GtOrEq{"l.yt_duration_ms": 2 * 60 * 1000}).Where(sq.Lt{"l.yt_duration_ms": 5 * 60 * 1000})
	case LinkDurationLong:
		b = b.Where(sq.GtOrEq{"l.yt_duration_ms": 5 * 60 * 1000}).Where(sq.Lt{"l.yt_duration_ms": 15 * 60 * 1000})
	case LinkDurationXLong:
		b = b.Where(sq.GtOrEq{"l.yt_duration_ms": 15 * 60 * 1000})
	}
	if filter.MinWatchedMS > 0 {
		b = b.Where(sq.GtOrEq{"l.watched_ms": filter.MinWatchedMS})
	}
	if filter.ArchiveID != nil {
		b = b.Where(sq.Eq{"l.archive_id": *filter.ArchiveID})
	}
	return b
}

func buildLinksFeedOrderBy(sortBy, dir string) []string {
	d := SortDirection(dir)
	switch strings.ToLower(strings.TrimSpace(sortBy)) {
	case LinkSortViews:
		return []string{"l.yt_view_count " + d + " NULLS LAST", "a.started_at DESC", "l.start_ms DESC", "l.id DESC"}
	case LinkSortWatched:
		return []string{"l.watched_ms " + d, "a.started_at DESC", "l.start_ms DESC", "l.id DESC"}
	case LinkSortDuration:
		return []string{"NULLIF(l.yt_duration_ms, 0) " + d + " NULLS LAST", "a.started_at DESC", "l.start_ms DESC", "l.id DESC"}
	case LinkSortTitle:
		return []string{"lower(l.title) " + d, "a.started_at DESC", "l.start_ms DESC", "l.id DESC"}
	case LinkSortChannel:
		return []string{"lower(NULLIF(l.channel_name, '')) " + d + " NULLS LAST", "a.started_at DESC", "l.start_ms DESC", "l.id DESC"}
	default:
		return []string{"a.started_at " + d, "l.start_ms " + d, "l.created_at " + d, "l.id " + d}
	}
}

func buildLinksFeedQueries(filter LinkFilter, perPage int, offset uint64) (sq.SelectBuilder, sq.SelectBuilder) {
	countQ := applyLinkFilter(
		Psql.Select("COUNT(*)").From("archive_links l").Join("archives a ON a.id = l.archive_id"),
		filter,
	)
	listCols := append(PrefixColumns("l", archiveLinkColumns), "a.title", "a.started_at", "a.status")
	listQ := applyLinkFilter(
		Psql.Select(listCols...).
			From("archive_links l").
			Join("archives a ON a.id = l.archive_id"),
		filter,
	).OrderBy(buildLinksFeedOrderBy(filter.Sort, filter.Dir)...).
		Limit(uint64(perPage)).
		Offset(offset)
	return countQ, listQ
}

func scanArchiveLinkWithVOD(row Row) (ArchiveLinkWithVOD, error) {
	var item ArchiveLinkWithVOD
	err := row.Scan(
		&item.ID,
		&item.ArchiveID,
		&item.Kind,
		&item.Source,
		&item.YouTubeID,
		&item.URL,
		&item.Title,
		&item.ChannelName,
		&item.ChannelURL,
		&item.ChannelAvatarKey,
		&item.Tag,
		&item.ThumbnailKey,
		&item.StartMS,
		&item.EndMS,
		&item.WatchedMS,
		&item.YTDurationMS,
		&item.YTStartSec,
		&item.YTViewCount,
		&item.CreatedBy,
		&item.CreatedAt,
		&item.UpdatedAt,
		&item.ArchiveTitle,
		&item.ArchiveStartedAt,
		&item.ArchiveStatus,
	)
	return item, err
}

func (s *Store) ListLinksFeed(ctx context.Context, filter LinkFilter) (*LinkListResult, error) {
	page, perPage, offset := Paginate(filter.Page, filter.PerPage, 24, 100)
	countQ, listQ := buildLinksFeedQueries(filter, perPage, offset)

	var totalCount int
	if err := s.QueryRow(ctx, countQ).Scan(&totalCount); err != nil {
		return nil, fmt.Errorf("db: count links feed: %w", err)
	}

	items, err := CollectRows(ctx, s, listQ, scanArchiveLinkWithVOD)
	if err != nil {
		return nil, fmt.Errorf("db: list links feed: %w", err)
	}
	if items == nil {
		items = []ArchiveLinkWithVOD{}
	}

	return &LinkListResult{
		Items:      items,
		TotalCount: totalCount,
		Page:       page,
		PerPage:    perPage,
		TotalPages: CalcTotalPages(totalCount, perPage),
	}, nil
}

func (s *Store) ListDistinctLinkChannels(ctx context.Context, query string, limit int) ([]LinkChannelOption, error) {
	q := Psql.Select(
		"channel_name",
		"COALESCE(MAX(NULLIF(channel_avatar_key, '')), '') AS avatar_key",
		"COUNT(*)::int AS link_count",
	).From("archive_links").
		Where(sq.NotEq{"channel_name": ""})
	if trimmed := strings.TrimSpace(query); trimmed != "" {
		q = q.Where(sq.ILike{"channel_name": "%" + EscapeLike(trimmed) + "%"})
	}
	q = q.GroupBy("channel_name").
		OrderBy("link_count DESC", "lower(channel_name) ASC")
	if limit > 0 {
		q = q.Limit(uint64(limit))
	}
	out, err := CollectRows(ctx, s, q, func(r Row) (LinkChannelOption, error) {
		var opt LinkChannelOption
		err := r.Scan(&opt.ChannelName, &opt.AvatarKey, &opt.LinkCount)
		return opt, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list distinct link channels: %w", err)
	}
	return out, nil
}

func (s *Store) GetChannelAvatarKey(ctx context.Context, channelName string) (string, error) {
	name := strings.TrimSpace(channelName)
	if name == "" {
		return "", nil
	}
	q := Psql.Select("COALESCE(MAX(NULLIF(channel_avatar_key, '')), '')").
		From("archive_links").
		Where(sq.Expr("lower(channel_name) = lower(?)", name))
	var key string
	if err := s.QueryRow(ctx, q).Scan(&key); err != nil {
		return "", fmt.Errorf("db: get channel avatar key for %q: %w", name, err)
	}
	return key, nil
}

func isValidYouTubeID(s string) bool {
	if len(s) != 11 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

func extractYouTubeIDFromQuery(raw string) string {
	q := strings.TrimSpace(raw)
	if q == "" {
		return ""
	}
	lower := strings.ToLower(q)
	if !strings.Contains(lower, "youtube.com") && !strings.Contains(lower, "youtu.be") {
		return ""
	}
	parseTarget := q
	if !strings.HasPrefix(lower, "http://") && !strings.HasPrefix(lower, "https://") {
		parseTarget = "https://" + q
	}
	u, err := url.Parse(parseTarget)
	if err != nil {
		return ""
	}
	host := strings.ToLower(u.Hostname())
	host = strings.TrimPrefix(host, "www.")
	host = strings.TrimPrefix(host, "m.")
	host = strings.TrimPrefix(host, "music.")

	if host == "youtu.be" {
		seg := strings.Trim(u.Path, "/")
		if idx := strings.IndexByte(seg, '/'); idx >= 0 {
			seg = seg[:idx]
		}
		if isValidYouTubeID(seg) {
			return seg
		}
		return ""
	}
	if host == "youtube.com" || host == "youtube-nocookie.com" {
		if v := strings.TrimSpace(u.Query().Get("v")); isValidYouTubeID(v) {
			return v
		}
		parts := strings.Split(strings.Trim(u.Path, "/"), "/")
		if len(parts) >= 2 {
			switch parts[0] {
			case "shorts", "embed", "live", "v":
				if isValidYouTubeID(parts[1]) {
					return parts[1]
				}
			}
		}
	}
	return ""
}

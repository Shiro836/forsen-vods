package db

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const archiveLinkSelectColumns = `
	id, archive_id, kind, source, youtube_id, url, title,
	channel_name, channel_url, channel_avatar_key, tag, thumbnail_key,
	start_ms, end_ms, watched_ms, yt_duration_ms, yt_start_sec, yt_view_count,
	created_by, created_at, updated_at
`

// UpdateArchiveLinkParams holds editable fields for UpdateArchiveLink.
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

func scanArchiveLink(row pgx.Row) (*ArchiveLink, error) {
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
		return nil, mapNotFound(err)
	}
	return &l, nil
}

func clampViewCount(v *int64) *int64 {
	if v == nil {
		return nil
	}
	val := max(int64(0), *v)
	return &val
}

type matchedAutoLink struct {
	existingID uuid.UUID
	incoming   ArchiveLink
}

func normalizeAutoLink(l ArchiveLink) ArchiveLink {
	if l.Kind == "" {
		l.Kind = LinkKindYouTube
	}
	l.Source = LinkSourceAuto
	if l.StartMS < 0 {
		l.StartMS = 0
	}
	if l.EndMS < l.StartMS {
		l.EndMS = l.StartMS
	}
	if l.WatchedMS < 0 {
		l.WatchedMS = 0
	}
	if l.YTDurationMS < 0 {
		l.YTDurationMS = 0
	}
	if l.YTStartSec < 0 {
		l.YTStartSec = 0
	}
	l.YTViewCount = clampViewCount(l.YTViewCount)
	return l
}

func autoLinkMatchKey(l ArchiveLink) string {
	if id := strings.TrimSpace(l.YouTubeID); id != "" {
		return "yt:" + id
	}
	if u := strings.TrimSpace(l.URL); u != "" {
		return "url:" + u
	}
	return ""
}

// matchAutoLinks diffs existing auto-extracted links against incoming scan results,
// greedily preserving existing UUIDs (and created_at) for matched youtube_id / URL rows
// prioritized by largest overlap and then nearest start_ms.
func matchAutoLinks(existing []ArchiveLink, incoming []ArchiveLink) (updates []matchedAutoLink, inserts []ArchiveLink, deleteIDs []uuid.UUID) {
	normIncoming := make([]ArchiveLink, len(incoming))
	for i, l := range incoming {
		normIncoming[i] = normalizeAutoLink(l)
	}

	type pair struct {
		exIdx     int
		inIdx     int
		overlaps  bool
		overlapMS int64
		startDiff int64
	}

	byKey := make(map[string][]int)
	for i, ex := range existing {
		if key := autoLinkMatchKey(ex); key != "" {
			byKey[key] = append(byKey[key], i)
		}
	}

	var pairs []pair
	for inIdx, in := range normIncoming {
		key := autoLinkMatchKey(in)
		if key == "" {
			continue
		}
		for _, exIdx := range byKey[key] {
			ex := existing[exIdx]
			ovStart := max(ex.StartMS, in.StartMS)
			ovEnd := min(ex.EndMS, in.EndMS)
			overlaps := ex.StartMS <= in.EndMS && in.StartMS <= ex.EndMS
			var overlapMS int64
			if overlaps && ovEnd > ovStart {
				overlapMS = ovEnd - ovStart
			}
			diff := ex.StartMS - in.StartMS
			if diff < 0 {
				diff = -diff
			}
			pairs = append(pairs, pair{
				exIdx:     exIdx,
				inIdx:     inIdx,
				overlaps:  overlaps,
				overlapMS: overlapMS,
				startDiff: diff,
			})
		}
	}

	sort.SliceStable(pairs, func(i, j int) bool {
		if pairs[i].overlaps != pairs[j].overlaps {
			return pairs[i].overlaps
		}
		if pairs[i].overlaps && pairs[i].overlapMS != pairs[j].overlapMS {
			return pairs[i].overlapMS > pairs[j].overlapMS
		}
		if pairs[i].startDiff != pairs[j].startDiff {
			return pairs[i].startDiff < pairs[j].startDiff
		}
		if pairs[i].exIdx != pairs[j].exIdx {
			return pairs[i].exIdx < pairs[j].exIdx
		}
		return pairs[i].inIdx < pairs[j].inIdx
	})

	usedEx := make([]bool, len(existing))
	usedIn := make([]bool, len(normIncoming))
	for _, p := range pairs {
		if usedEx[p.exIdx] || usedIn[p.inIdx] {
			continue
		}
		usedEx[p.exIdx] = true
		usedIn[p.inIdx] = true
		updates = append(updates, matchedAutoLink{
			existingID: existing[p.exIdx].ID,
			incoming:   normIncoming[p.inIdx],
		})
	}

	for i, in := range normIncoming {
		if !usedIn[i] {
			inserts = append(inserts, in)
		}
	}
	for i, ex := range existing {
		if !usedEx[i] {
			deleteIDs = append(deleteIDs, ex.ID)
		}
	}
	return updates, inserts, deleteIDs
}

// ReplaceAutoArchiveLinks transactionally reconciles auto-extracted links for an archive
// while preserving existing UUIDs and created_at for matched links and never touching
// manual/custom segments (source = 'manual').
func (s *Store) ReplaceAutoArchiveLinks(ctx context.Context, archiveID uuid.UUID, links []ArchiveLink) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: replace auto archive links begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	lockQ := psql.Select(archiveLinkSelectColumns).
		From("archive_links").
		Where(sq.Eq{"archive_id": archiveID, "source": LinkSourceAuto}).
		OrderBy("start_ms ASC", "created_at ASC").
		Suffix("FOR UPDATE")
	rows, err := querySQL(ctx, tx, lockQ)
	if err != nil {
		return fmt.Errorf("db: lock existing auto links for archive %s: %w", archiveID, err)
	}
	var existing []ArchiveLink
	for rows.Next() {
		l, scanErr := scanArchiveLink(rows)
		if scanErr != nil {
			rows.Close()
			return fmt.Errorf("db: scan existing auto link for archive %s: %w", archiveID, err)
		}
		existing = append(existing, *l)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("db: iterate existing auto links for archive %s: %w", archiveID, err)
	}

	updates, inserts, deleteIDs := matchAutoLinks(existing, links)

	if len(deleteIDs) > 0 {
		delQ := psql.Delete("archive_links").Where(sq.Expr("id = ANY(?::uuid[])", deleteIDs))
		if _, err := execSQL(ctx, tx, delQ); err != nil {
			return fmt.Errorf("db: delete obsolete auto links for archive %s: %w", archiveID, err)
		}
	}

	for _, u := range updates {
		l := u.incoming
		updQ := psql.Update("archive_links").
			Set("kind", l.Kind).
			Set("youtube_id", l.YouTubeID).
			Set("url", l.URL).
			Set("title", l.Title).
			Set("channel_name", l.ChannelName).
			Set("channel_url", l.ChannelURL).
			Set("channel_avatar_key", sq.Expr("CASE WHEN ? <> '' THEN ? ELSE channel_avatar_key END", strings.TrimSpace(l.ChannelAvatarKey), strings.TrimSpace(l.ChannelAvatarKey))).
			Set("tag", l.Tag).
			Set("thumbnail_key", l.ThumbnailKey).
			Set("start_ms", l.StartMS).
			Set("end_ms", l.EndMS).
			Set("watched_ms", l.WatchedMS).
			Set("yt_duration_ms", l.YTDurationMS).
			Set("yt_start_sec", l.YTStartSec).
			Set("yt_view_count", sq.Expr("COALESCE(?, yt_view_count)", l.YTViewCount)).
			Set("created_by", l.CreatedBy).
			Set("updated_at", sq.Expr("NOW()")).
			Where(sq.Eq{"id": u.existingID})
		if _, err := execSQL(ctx, tx, updQ); err != nil {
			return fmt.Errorf("db: update matched auto archive link %s for archive %s: %w", u.existingID, archiveID, err)
		}
	}

	for _, l := range inserts {
		insQ := psql.Insert("archive_links").
			Columns(
				"archive_id", "kind", "source", "youtube_id", "url", "title",
				"channel_name", "channel_url", "channel_avatar_key", "tag", "thumbnail_key",
				"start_ms", "end_ms", "watched_ms", "yt_duration_ms", "yt_start_sec", "yt_view_count",
				"created_by",
			).
			Values(
				archiveID, l.Kind, LinkSourceAuto, l.YouTubeID, l.URL, l.Title,
				l.ChannelName, l.ChannelURL, strings.TrimSpace(l.ChannelAvatarKey), l.Tag, l.ThumbnailKey,
				l.StartMS, l.EndMS, l.WatchedMS, l.YTDurationMS, l.YTStartSec, l.YTViewCount,
				l.CreatedBy,
			)
		if _, err := execSQL(ctx, tx, insQ); err != nil {
			return fmt.Errorf("db: insert auto archive link %q for archive %s: %w", l.Title, archiveID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: replace auto archive links commit tx: %w", err)
	}
	return nil
}

// CreateArchiveLink inserts a single archive link or manual custom segment and returns the created row.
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
	if link.WatchedMS < 0 {
		link.WatchedMS = 0
	}
	if link.YTDurationMS < 0 {
		link.YTDurationMS = 0
	}
	if link.YTStartSec < 0 {
		link.YTStartSec = 0
	}
	link.YTViewCount = clampViewCount(link.YTViewCount)

	q := psql.Insert("archive_links").
		Columns(
			"archive_id", "kind", "source", "youtube_id", "url", "title",
			"channel_name", "channel_url", "channel_avatar_key", "tag", "thumbnail_key",
			"start_ms", "end_ms", "watched_ms", "yt_duration_ms", "yt_start_sec", "yt_view_count",
			"created_by",
		).
		Values(
			link.ArchiveID, link.Kind, link.Source, link.YouTubeID, link.URL, link.Title,
			link.ChannelName, link.ChannelURL, strings.TrimSpace(link.ChannelAvatarKey), link.Tag, link.ThumbnailKey,
			link.StartMS, link.EndMS, link.WatchedMS, link.YTDurationMS, link.YTStartSec, link.YTViewCount,
			link.CreatedBy,
		).
		Suffix("RETURNING " + archiveLinkSelectColumns)

	out, err := scanArchiveLink(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: create archive link: %w", err)
	}
	return out, nil
}

// UpdateArchiveLinkSpan extends an existing archive link's end_ms/watched_ms (and optionally yt_start_sec)
// when a live viewer returns to the same video within the hide/return merge window.
func (s *Store) UpdateArchiveLinkSpan(ctx context.Context, id uuid.UUID, endMS, watchedMS int64, ytStartSec int) (*ArchiveLink, error) {
	if endMS < 0 {
		endMS = 0
	}
	if watchedMS < 0 {
		watchedMS = 0
	}
	if ytStartSec < 0 {
		ytStartSec = 0
	}
	q := psql.Update("archive_links").
		Set("end_ms", sq.Expr("GREATEST(end_ms, ?)", endMS)).
		Set("watched_ms", sq.Expr("GREATEST(watched_ms, ?)", watchedMS)).
		Set("yt_start_sec", sq.Expr("CASE WHEN yt_start_sec = 0 AND ? > 0 THEN ? ELSE yt_start_sec END", ytStartSec, ytStartSec)).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id}).
		Suffix("RETURNING " + archiveLinkSelectColumns)
	out, err := scanArchiveLink(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: update archive link span %s: %w", id, err)
	}
	return out, nil
}

// UpgradeArchiveLink replaces an existing archive link's resolved YouTube identity,
// metadata, and time bounds (e.g. when a later live observation verifies an earlier
// misread/unresolved adjacent span).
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

	q := psql.Update("archive_links").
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
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": link.ID}).
		Suffix("RETURNING " + archiveLinkSelectColumns)
	out, err := scanArchiveLink(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: upgrade archive link %s: %w", link.ID, err)
	}
	return out, nil
}

// UpdateArchiveLink edits an existing archive link's metadata and time bounds.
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
	if watchedMS < 0 {
		watchedMS = 0
	}
	ytStartSec := p.YTStartSec
	if ytStartSec < 0 {
		ytStartSec = 0
	}

	q := psql.Update("archive_links").
		Set("title", strings.TrimSpace(p.Title)).
		Set("url", strings.TrimSpace(p.URL)).
		Set("channel_name", strings.TrimSpace(p.ChannelName)).
		Set("channel_url", strings.TrimSpace(p.ChannelURL)).
		Set("tag", strings.TrimSpace(p.Tag)).
		Set("start_ms", p.StartMS).
		Set("end_ms", p.EndMS).
		Set("watched_ms", watchedMS).
		Set("yt_start_sec", ytStartSec).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id}).
		Suffix("RETURNING " + archiveLinkSelectColumns)
	if p.UpdateThumbnail {
		q = q.Set("thumbnail_key", strings.TrimSpace(p.ThumbnailKey))
	}

	out, err := scanArchiveLink(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: update archive link %s: %w", id, err)
	}
	return out, nil
}

// GetArchiveLinkByID fetches a single archive link by UUID.
func (s *Store) GetArchiveLinkByID(ctx context.Context, id uuid.UUID) (*ArchiveLink, error) {
	q := psql.Select(archiveLinkSelectColumns).From("archive_links").Where(sq.Eq{"id": id})
	out, err := scanArchiveLink(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: get archive link %s: %w", id, err)
	}
	return out, nil
}

// DeleteArchiveLink removes an archive link by UUID.
func (s *Store) DeleteArchiveLink(ctx context.Context, id uuid.UUID) error {
	tag, err := execSQL(ctx, s.pool, psql.Delete("archive_links").Where(sq.Eq{"id": id}))
	if err != nil {
		return fmt.Errorf("db: delete archive link %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: delete archive link %s: %w", id, ErrNotFound)
	}
	return nil
}

// ListArchiveLinks returns all links and custom segments for an archive ordered by start_ms ascending.
func (s *Store) ListArchiveLinks(ctx context.Context, archiveID uuid.UUID) ([]ArchiveLink, error) {
	q := psql.Select(archiveLinkSelectColumns).
		From("archive_links").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("start_ms ASC", "created_at ASC")
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list archive links for %s: %w", archiveID, err)
	}
	defer rows.Close()

	out := make([]ArchiveLink, 0)
	for rows.Next() {
		l, err := scanArchiveLink(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan archive link: %w", err)
		}
		out = append(out, *l)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate archive links: %w", err)
	}
	return out, nil
}

func applyLinkFilter(b sq.SelectBuilder, filter LinkFilter) sq.SelectBuilder {
	if q := strings.TrimSpace(filter.Query); q != "" {
		pat := "%" + q + "%"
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
		b = b.Where(sq.ILike{"l.channel_name": "%" + ch + "%"})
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
	// Buckets align with real video-length quartiles (p25=2.1m, p50=4.6m, p75=12.5m).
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
	d := "DESC"
	if strings.EqualFold(strings.TrimSpace(dir), SortDirAsc) {
		d = "ASC"
	}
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

func buildLinksFeedQueries(filter LinkFilter, perPage, offset int) (sq.SelectBuilder, sq.SelectBuilder) {
	countQ := applyLinkFilter(
		psql.Select("COUNT(*)").From("archive_links l").Join("archives a ON a.id = l.archive_id"),
		filter,
	)
	listQ := applyLinkFilter(
		psql.Select(prefixColumns("l", archiveLinkSelectColumns), "a.title", "a.started_at", "a.status").
			From("archive_links l").
			Join("archives a ON a.id = l.archive_id"),
		filter,
	).OrderBy(buildLinksFeedOrderBy(filter.Sort, filter.Dir)...).
		Limit(uint64(perPage)).
		Offset(uint64(offset))
	return countQ, listQ
}

// ListLinksFeed returns a paginated global feed of archive links joined with parent VOD metadata,
// supporting combineable filters (search, kind, channel, source, tag, date range, duration,
// minimum watched time, archive) and explicit sort order/direction.
func (s *Store) ListLinksFeed(ctx context.Context, filter LinkFilter) (*LinkListResult, error) {
	page := filter.Page
	if page < 1 {
		page = 1
	}
	perPage := filter.PerPage
	if perPage < 1 {
		perPage = 24
	}
	if perPage > 100 {
		perPage = 100
	}

	offset := (page - 1) * perPage
	countQ, listQ := buildLinksFeedQueries(filter, perPage, offset)

	var totalCount int
	if err := queryRowSQL(ctx, s.pool, countQ).Scan(&totalCount); err != nil {
		return nil, fmt.Errorf("db: count links feed: %w", err)
	}

	totalPages := 0
	if totalCount > 0 {
		totalPages = (totalCount + perPage - 1) / perPage
	}

	rows, err := querySQL(ctx, s.pool, listQ)
	if err != nil {
		return nil, fmt.Errorf("db: list links feed: %w", err)
	}
	defer rows.Close()

	items := make([]ArchiveLinkWithVOD, 0, perPage)
	for rows.Next() {
		var item ArchiveLinkWithVOD
		if err := rows.Scan(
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
		); err != nil {
			return nil, fmt.Errorf("db: scan links feed row: %w", err)
		}
		items = append(items, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate links feed: %w", err)
	}

	return &LinkListResult{
		Items:      items,
		TotalCount: totalCount,
		Page:       page,
		PerPage:    perPage,
		TotalPages: totalPages,
	}, nil
}

// ListDistinctLinkChannels returns distinct non-empty channel names (with avatar key)
// matching optional case-insensitive substring query, ordered by link count descending,
// then alphabetically.
func (s *Store) ListDistinctLinkChannels(ctx context.Context, query string, limit int) ([]LinkChannelOption, error) {
	q := psql.Select(
		"channel_name",
		"COALESCE(MAX(NULLIF(channel_avatar_key, '')), '') AS avatar_key",
		"COUNT(*)::int AS link_count",
	).From("archive_links").
		Where(sq.NotEq{"channel_name": ""})
	if trimmed := strings.TrimSpace(query); trimmed != "" {
		q = q.Where(sq.ILike{"channel_name": "%" + trimmed + "%"})
	}
	q = q.GroupBy("channel_name").
		OrderBy("link_count DESC", "lower(channel_name) ASC")
	if limit > 0 {
		q = q.Limit(uint64(limit))
	}
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list distinct link channels: %w", err)
	}
	defer rows.Close()

	var out []LinkChannelOption
	for rows.Next() {
		var opt LinkChannelOption
		if err := rows.Scan(&opt.ChannelName, &opt.AvatarKey, &opt.LinkCount); err != nil {
			return nil, fmt.Errorf("db: scan distinct link channel: %w", err)
		}
		out = append(out, opt)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate distinct link channels: %w", err)
	}
	return out, nil
}

// GetChannelAvatarKey returns the mirrored avatar key for an exact channel name (case-insensitive),
// or "" if none is stored.
func (s *Store) GetChannelAvatarKey(ctx context.Context, channelName string) (string, error) {
	name := strings.TrimSpace(channelName)
	if name == "" {
		return "", nil
	}
	q := psql.Select("COALESCE(MAX(NULLIF(channel_avatar_key, '')), '')").
		From("archive_links").
		Where(sq.Expr("lower(channel_name) = lower(?)", name))
	var key string
	if err := queryRowSQL(ctx, s.pool, q).Scan(&key); err != nil {
		return "", fmt.Errorf("db: get channel avatar key for %q: %w", name, err)
	}
	return key, nil
}

// ListChannelURLsMissingAvatars returns distinct non-empty YouTube channel URLs from archive_links.
// When includeExisting is false, only rows where channel_avatar_key = '' are returned.
func (s *Store) ListChannelURLsMissingAvatars(ctx context.Context, includeExisting bool) ([]string, error) {
	q := psql.Select("DISTINCT channel_url").
		From("archive_links").
		Where(sq.NotEq{"channel_url": ""}).
		OrderBy("channel_url ASC")
	if !includeExisting {
		q = q.Where(sq.Eq{"channel_avatar_key": ""})
	}
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list channel urls for avatar backfill: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var u string
		if err := rows.Scan(&u); err != nil {
			return nil, fmt.Errorf("db: scan channel url: %w", err)
		}
		out = append(out, u)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate channel urls: %w", err)
	}
	return out, nil
}

// UpdateChannelAvatars bulk-updates channel_avatar_key for matching channel_url rows.
// Returns the number of rows whose avatar key changed.
func (s *Store) UpdateChannelAvatars(ctx context.Context, avatars map[string]string) (int64, error) {
	if len(avatars) == 0 {
		return 0, nil
	}
	urls := make([]string, 0, len(avatars))
	keys := make([]string, 0, len(avatars))
	for u, k := range avatars {
		u = strings.TrimSpace(u)
		k = strings.TrimSpace(k)
		if u == "" || k == "" {
			continue
		}
		urls = append(urls, u)
		keys = append(keys, k)
	}
	if len(urls) == 0 {
		return 0, nil
	}

	q := psql.Update("archive_links AS l").
		Prefix("WITH v(channel_url, avatar_key) AS (SELECT * FROM unnest(?::text[], ?::text[]))", urls, keys).
		Set("channel_avatar_key", sq.Expr("v.avatar_key")).
		Set("updated_at", sq.Expr("NOW()")).
		From("v").
		Where("l.channel_url = v.channel_url").
		Where("l.channel_avatar_key IS DISTINCT FROM v.avatar_key")
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return 0, fmt.Errorf("db: update channel avatars: %w", err)
	}
	return tag.RowsAffected(), nil
}

// ListYouTubeIDsMissingViews returns distinct YouTube video IDs from archive_links.
// When includeExisting is false, only rows where yt_view_count IS NULL are returned.
func (s *Store) ListYouTubeIDsMissingViews(ctx context.Context, includeExisting bool) ([]string, error) {
	q := psql.Select("DISTINCT youtube_id").
		From("archive_links").
		Where(sq.NotEq{"youtube_id": ""}).
		OrderBy("youtube_id ASC")
	if !includeExisting {
		q = q.Where("yt_view_count IS NULL")
	}
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list youtube ids for views backfill: %w", err)
	}
	defer rows.Close()

	var out []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("db: scan youtube id: %w", err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate youtube ids: %w", err)
	}
	return out, nil
}

// UpdateLinkViewCounts bulk-updates yt_view_count for matching youtube_id rows.
// Returns the number of rows whose view count changed.
func (s *Store) UpdateLinkViewCounts(ctx context.Context, counts map[string]int64) (int64, error) {
	if len(counts) == 0 {
		return 0, nil
	}
	ids := make([]string, 0, len(counts))
	views := make([]int64, 0, len(counts))
	for id, v := range counts {
		id = strings.TrimSpace(id)
		if id == "" || v < 0 {
			continue
		}
		ids = append(ids, id)
		views = append(views, v)
	}
	if len(ids) == 0 {
		return 0, nil
	}

	q := psql.Update("archive_links AS l").
		Prefix("WITH v(youtube_id, view_count) AS (SELECT * FROM unnest(?::text[], ?::bigint[]))", ids, views).
		Set("yt_view_count", sq.Expr("v.view_count")).
		Set("updated_at", sq.Expr("NOW()")).
		From("v").
		Where("l.youtube_id = v.youtube_id").
		Where("l.yt_view_count IS DISTINCT FROM v.view_count")
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return 0, fmt.Errorf("db: update link view counts: %w", err)
	}
	return tag.RowsAffected(), nil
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

// extractYouTubeIDFromQuery extracts an 11-character YouTube video ID when a user
// pastes a full YouTube URL into the links search box.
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

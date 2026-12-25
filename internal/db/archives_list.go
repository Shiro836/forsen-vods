package db

import (
	"context"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

func applyArchiveFilter(b sq.SelectBuilder, filter ArchiveFilter) sq.SelectBuilder {
	if q := strings.TrimSpace(filter.Query); q != "" {
		pat := "%" + EscapeLike(q) + "%"
		chapterMatch := sq.Select("1").
			From("archive_chapters c").
			Where("c.archive_id = a.id").
			Where(sq.Or{
				sq.ILike{"c.game_name": pat},
				sq.ILike{"c.title": pat},
			})
		b = b.Where(sq.Or{
			sq.ILike{"a.title": pat},
			ExistsExpr(chapterMatch),
		})
	}
	if g := strings.TrimSpace(filter.Game); g != "" {
		gameMatch := sq.Select("1").
			From("archive_chapters c").
			Where("c.archive_id = a.id").
			Where(sq.Or{
				sq.Eq{"c.game_id": g},
				sq.Expr("LOWER(c.game_name) = LOWER(?)", g),
			})
		b = b.Where(ExistsExpr(gameMatch))
	}
	if codec := strings.TrimSpace(filter.Codec); codec != "" {
		b = b.Where(sq.Eq{"a.active_codec": codec})
	}
	if status := strings.TrimSpace(filter.Status); status != "" {
		b = b.Where(sq.Eq{"a.status": status})
	} else if filter.IncludeFailed {
		// Admin/mod archive selectors still hide unplayable in-progress imports.
		b = b.Where(sq.NotEq{"a.status": StatusImporting})
	} else {
		// Hide unplayable failed and in-progress import archives from default catalog listings.
		b = b.Where(sq.NotEq{"a.status": []string{StatusFailed, StatusImporting}})
	}
	if filter.DateFrom != nil && !filter.DateFrom.IsZero() {
		b = b.Where(sq.GtOrEq{"a.started_at": filter.DateFrom.UTC()})
	}
	if filter.DateTo != nil && !filter.DateTo.IsZero() {
		b = b.Where(sq.Lt{"a.started_at": filter.DateTo.UTC()})
	}
	// Buckets reflect Forsen's ~6h stream schedule (p25=5.8h, p50=5.9h, p75=6.1h).
	switch strings.ToLower(strings.TrimSpace(filter.Duration)) {
	case ArchiveDurationShort:
		b = b.Where(sq.Gt{"a.duration_ms": 0}).Where(sq.Lt{"a.duration_ms": 5 * 60 * 60 * 1000})
	case ArchiveDurationNormal:
		b = b.Where(sq.GtOrEq{"a.duration_ms": 5 * 60 * 60 * 1000}).Where(sq.LtOrEq{"a.duration_ms": 7 * 60 * 60 * 1000})
	case ArchiveDurationLong:
		b = b.Where(sq.Gt{"a.duration_ms": 7 * 60 * 60 * 1000})
	}
	return b
}

func applyArchivesOrderBy(b sq.SelectBuilder, sortBy, dir string) sq.SelectBuilder {
	d := SortDirection(dir)
	switch strings.ToLower(strings.TrimSpace(sortBy)) {
	case ArchiveSortDuration:
		return b.OrderBy("a.duration_ms "+d, "a.started_at DESC", "a.id DESC")
	case ArchiveSortLinks:
		linkCountSub := sq.Select("COUNT(*)").From("archive_links l").Where("l.archive_id = a.id")
		return b.OrderByClause(OrderSubquery(linkCountSub, d)).OrderBy("a.started_at DESC", "a.id DESC")
	case ArchiveSortTitle:
		return b.OrderBy("lower(a.title) "+d, "a.started_at DESC", "a.id DESC")
	default:
		return b.OrderBy("a.started_at "+d, "a.id "+d)
	}
}

func buildListArchivesQueries(filter ArchiveFilter, perPage int, offset uint64) (sq.SelectBuilder, sq.SelectBuilder) {
	countQ := applyArchiveFilter(Psql.Select("COUNT(*)").From("archives a"), filter)
	listQ := applyArchivesOrderBy(
		applyArchiveFilter(Psql.Select(PrefixColumns("a", archiveColumns)...).From("archives a"), filter),
		filter.Sort, filter.Dir,
	).Limit(uint64(perPage)).Offset(offset)
	return countQ, listQ
}

func (s *Store) ListArchives(ctx context.Context, filter ArchiveFilter) (*ArchiveListResult, error) {
	page, perPage, offset := Paginate(filter.Page, filter.PerPage, 24, 100)
	countQ, listQ := buildListArchivesQueries(filter, perPage, offset)

	var totalCount int
	if err := s.QueryRow(ctx, countQ).Scan(&totalCount); err != nil {
		return nil, fmt.Errorf("db: count archives: %w", err)
	}

	archives, err := CollectRows(ctx, s, listQ, scanArchiveValue)
	if err != nil {
		return nil, fmt.Errorf("db: list archives: %w", err)
	}

	ids := make([]uuid.UUID, len(archives))
	for i, a := range archives {
		ids[i] = a.ID
	}

	chaptersByArchive, err := s.loadChaptersByArchiveIDs(ctx, ids)
	if err != nil {
		return nil, err
	}
	linkCountsByArchive, err := s.loadLinkCountsByArchiveIDs(ctx, ids)
	if err != nil {
		return nil, err
	}

	items := make([]ArchiveSummary, 0, len(archives))
	for _, a := range archives {
		chs := chaptersByArchive[a.ID]
		if chs == nil {
			chs = []ArchiveChapter{}
		}
		items = append(items, ArchiveSummary{
			Archive:   a,
			Chapters:  chs,
			GameNames: distinctGameNames(chs),
			LinkCount: linkCountsByArchive[a.ID],
		})
	}

	return &ArchiveListResult{
		Items:      items,
		TotalCount: totalCount,
		Page:       page,
		PerPage:    perPage,
		TotalPages: CalcTotalPages(totalCount, perPage),
	}, nil
}

func (s *Store) loadChaptersByArchiveIDs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID][]ArchiveChapter, error) {
	out := make(map[uuid.UUID][]ArchiveChapter, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	q := Psql.Select(archiveChapterColumns...).
		From("archive_chapters").
		Where(sq.Expr("archive_id = ANY(?)", ids)).
		OrderBy("archive_id", "offset_ms ASC")
	chs, err := CollectRows(ctx, s, q, scanArchiveChapter)
	if err != nil {
		return nil, fmt.Errorf("db: batch load archive chapters: %w", err)
	}
	for _, ch := range chs {
		out[ch.ArchiveID] = append(out[ch.ArchiveID], ch)
	}
	return out, nil
}

func (s *Store) loadLinkCountsByArchiveIDs(ctx context.Context, ids []uuid.UUID) (map[uuid.UUID]int, error) {
	out := make(map[uuid.UUID]int, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	type linkCountRow struct {
		archiveID uuid.UUID
		count     int
	}
	q := Psql.Select("archive_id", "COUNT(*)::int").
		From("archive_links").
		Where(sq.Expr("archive_id = ANY(?)", ids)).
		GroupBy("archive_id")
	rows, err := CollectRows(ctx, s, q, func(r Row) (linkCountRow, error) {
		var lc linkCountRow
		err := r.Scan(&lc.archiveID, &lc.count)
		return lc, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: batch load archive link counts: %w", err)
	}
	for _, lc := range rows {
		out[lc.archiveID] = lc.count
	}
	return out, nil
}

func (s *Store) ListDistinctGames(ctx context.Context, query string, limit int) ([]GameOption, error) {
	q := Psql.Select(
		"COALESCE(MAX(NULLIF(c.game_id, '')), '') AS game_id",
		"c.game_name",
		"COALESCE(MAX(NULLIF(c.box_art_url, '')), '') AS box_art_url",
		"COUNT(DISTINCT c.archive_id)::int AS archive_count",
	).From("archive_chapters c").
		Join("archives a ON a.id = c.archive_id").
		Where(sq.NotEq{"c.game_name": ""}).
		Where(sq.NotEq{"a.status": []string{StatusFailed, StatusImporting}})
	if trimmed := strings.TrimSpace(query); trimmed != "" {
		q = q.Where(sq.ILike{"c.game_name": "%" + EscapeLike(trimmed) + "%"})
	}
	q = q.GroupBy("c.game_name").
		OrderBy("archive_count DESC", "lower(c.game_name) ASC")
	if limit > 0 {
		q = q.Limit(uint64(limit))
	}
	out, err := CollectRows(ctx, s, q, func(r Row) (GameOption, error) {
		var opt GameOption
		err := r.Scan(&opt.GameID, &opt.GameName, &opt.BoxArtURL, &opt.ArchiveCount)
		return opt, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list distinct games: %w", err)
	}
	return out, nil
}

func (s *Store) ListRecentGames(ctx context.Context, limit int) ([]RecentGameOption, error) {
	if limit <= 0 {
		limit = 8
	}
	q := Psql.Select(
		"COALESCE(MAX(NULLIF(c.game_id, '')), '') AS game_id",
		"c.game_name",
		"COALESCE(MAX(NULLIF(c.box_art_url, '')), '') AS box_art_url",
		"COUNT(DISTINCT c.archive_id)::int AS archive_count",
		"MAX(a.started_at) AS last_played_at",
	).From("archive_chapters c").
		Join("archives a ON a.id = c.archive_id").
		Where(sq.NotEq{"c.game_name": ""}).
		Where(sq.NotEq{"a.status": []string{StatusFailed, StatusImporting}}).
		Where(sq.Expr("lower(c.game_name) <> ?", "just chatting")).
		GroupBy("c.game_name").
		OrderBy("last_played_at DESC", "archive_count DESC", "lower(c.game_name) ASC").
		Limit(uint64(limit))

	out, err := CollectRows(ctx, s, q, func(r Row) (RecentGameOption, error) {
		var opt RecentGameOption
		err := r.Scan(&opt.GameID, &opt.GameName, &opt.BoxArtURL, &opt.ArchiveCount, &opt.LastPlayedAt)
		return opt, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list recent games: %w", err)
	}
	return out, nil
}

func (s *Store) GetGameBoxArtURL(ctx context.Context, gameName string) (string, error) {
	name := strings.TrimSpace(gameName)
	if name == "" {
		return "", nil
	}
	q := Psql.Select("COALESCE(MAX(NULLIF(box_art_url, '')), '')").
		From("archive_chapters").
		Where(sq.Expr("lower(game_name) = lower(?)", name))
	var art string
	if err := s.QueryRow(ctx, q).Scan(&art); err != nil {
		return "", fmt.Errorf("db: get game box art url for %q: %w", name, err)
	}
	return art, nil
}

func distinctGameNames(chapters []ArchiveChapter) []string {
	seen := make(map[string]struct{}, len(chapters))
	out := make([]string, 0, len(chapters))
	for _, ch := range chapters {
		name := strings.TrimSpace(ch.GameName)
		if name == "" {
			continue
		}
		key := strings.ToLower(name)
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, name)
	}
	return out
}

// IterateArchives walks all non-importing archives in deterministic keyset order
// (started_at DESC, id DESC) without offset-pagination drift or O(N^2) skips.
func (s *Store) IterateArchives(ctx context.Context, batchSize int, fn func([]Archive) error) error {
	if batchSize <= 0 {
		batchSize = 100
	}
	var (
		hasCursor    bool
		lastStarted  time.Time
		lastID       uuid.UUID
	)
	for {
		q := Psql.Select(archiveColumns...).
			From("archives").
			Where(sq.NotEq{"status": StatusImporting}).
			OrderBy("started_at DESC", "id DESC").
			Limit(uint64(batchSize))
		if hasCursor {
			q = q.Where(sq.Expr("(started_at, id) < (?, ?)", lastStarted, lastID))
		}
		batch, err := CollectRows(ctx, s, q, scanArchiveValue)
		if err != nil {
			return fmt.Errorf("db: iterate archives: %w", err)
		}
		if len(batch) == 0 {
			return nil
		}
		if err := fn(batch); err != nil {
			return err
		}
		if len(batch) < batchSize {
			return nil
		}
		last := batch[len(batch)-1]
		lastStarted = last.StartedAt
		lastID = last.ID
		hasCursor = true
	}
}

// ListReadyAV1ArchivesForUnmute returns all ready AV1 archives that either have recorded
// muted_segments or were imported from archive_org_hls (whose playlists may have listed -muted.ts
// even when unmuted .ts siblings exist on Archive.org).
func (s *Store) ListReadyAV1ArchivesForUnmute(ctx context.Context) ([]Archive, error) {
	q := Psql.Select(archiveColumns...).
		From("archives").
		Where(sq.Eq{
			"status":       StatusReady,
			"active_codec": CodecAV1,
		}).
		Where(sq.Or{
			sq.Expr("jsonb_array_length(muted_segments) > 0"),
			sq.Eq{"external_source": "archive_org_hls"},
		}).
		OrderBy("started_at DESC", "id DESC")
	out, err := CollectRows(ctx, s, q, scanArchiveValue)
	if err != nil {
		return nil, fmt.Errorf("db: list ready av1 archives for unmute: %w", err)
	}
	return out, nil
}

// ListReadyAV1MutedArchives returns all ready AV1 archives that currently have at least one
// recorded muted_segments range.
func (s *Store) ListReadyAV1MutedArchives(ctx context.Context) ([]Archive, error) {
	q := Psql.Select(archiveColumns...).
		From("archives").
		Where(sq.Eq{
			"status":       StatusReady,
			"active_codec": CodecAV1,
		}).
		Where(sq.Expr("jsonb_array_length(muted_segments) > 0")).
		OrderBy("started_at DESC", "id DESC")
	out, err := CollectRows(ctx, s, q, scanArchiveValue)
	if err != nil {
		return nil, fmt.Errorf("db: list ready av1 muted archives: %w", err)
	}
	return out, nil
}

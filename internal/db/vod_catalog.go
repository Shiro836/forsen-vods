package db

import (
	"context"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/dbtx"
)

type VODCatalogEntry struct {
	ID           uuid.UUID `json:"id"`
	SourceName   string    `json:"source_name"`
	ExternalID   string    `json:"external_id"`
	CanonicalID  string    `json:"canonical_id,omitempty"`
	TwitchVODID  string    `json:"twitch_vod_id,omitempty"`
	Title        string    `json:"title"`
	SourceURL    string    `json:"source_url"`
	StartedAt    time.Time `json:"started_at"`
	DurationMS   int64     `json:"duration_ms"`
	SizeBytes    int64     `json:"size_bytes"`
	ChapterCount int       `json:"chapter_count"`
	DiscoveredAt time.Time `json:"discovered_at"`
	UpdatedAt    time.Time `json:"updated_at"`
}

type VODCatalogRow struct {
	VODCatalogEntry
	ArchiveID     *uuid.UUID `json:"archive_id,omitempty"`
	ArchiveStatus string     `json:"archive_status,omitempty"`
	ArchiveCodec  string     `json:"archive_codec,omitempty"`
	ArchiveTitle  string     `json:"archive_title,omitempty"`
}

func (r VODCatalogRow) State() string {
	switch r.ArchiveStatus {
	case "":
		return "missing"
	case StatusReady:
		return "ready"
	case StatusImporting:
		return "importing"
	case StatusFailed:
		return "failed"
	default:
		return "queued"
	}
}

func (r VODCatalogRow) CanImport() bool {
	return r.ArchiveStatus == "" || r.ArchiveStatus == StatusFailed
}

type VODCatalogFilter struct {
	Source  string
	State   string
	Year    int
	Query   string
	SortAsc bool
	Page    int
	PerPage int
}

type VODCatalogListResult struct {
	Items             []VODCatalogRow `json:"items"`
	Total             int             `json:"total"`
	MissingCount      int             `json:"missing_count"`
	ArchivedCount     int             `json:"archived_count"`
	TotalCatalogCount int             `json:"total_catalog_count"`
	Page              int             `json:"page"`
	PerPage           int             `json:"per_page"`
	TotalPages        int             `json:"total_pages"`
	Sources           []string        `json:"sources"`
	Years             []int           `json:"years"`
	LastSyncedAt      *time.Time      `json:"last_synced_at,omitempty"`
}

var (
	vodCatalogColumns = []string{
		"id", "source_name", "external_id", "canonical_id", "twitch_vod_id",
		"title", "source_url", "started_at", "duration_ms", "size_bytes", "chapter_count",
		"discovered_at", "updated_at",
	}
	vodCatalogUpsertConflict = OnConflictDoUpdate(
		[]string{"source_name", "external_id"},
		"canonical_id = CASE WHEN EXCLUDED.canonical_id <> '' THEN EXCLUDED.canonical_id ELSE vod_catalog.canonical_id END",
		"twitch_vod_id = CASE WHEN EXCLUDED.twitch_vod_id <> '' THEN EXCLUDED.twitch_vod_id ELSE vod_catalog.twitch_vod_id END",
		"title = CASE WHEN EXCLUDED.title <> '' AND EXCLUDED.title <> EXCLUDED.external_id THEN EXCLUDED.title WHEN vod_catalog.title = '' THEN EXCLUDED.title ELSE vod_catalog.title END",
		"source_url = CASE WHEN EXCLUDED.source_url <> '' THEN EXCLUDED.source_url ELSE vod_catalog.source_url END",
		"started_at = EXCLUDED.started_at",
		"duration_ms = CASE WHEN EXCLUDED.duration_ms > 0 THEN EXCLUDED.duration_ms ELSE vod_catalog.duration_ms END",
		"size_bytes = CASE WHEN EXCLUDED.size_bytes > 0 THEN EXCLUDED.size_bytes ELSE vod_catalog.size_bytes END",
		"chapter_count = CASE WHEN EXCLUDED.chapter_count > 0 THEN EXCLUDED.chapter_count ELSE vod_catalog.chapter_count END",
		"updated_at = NOW()",
	)
)

func vodCatalogArchiveLateralJoin() sq.Sqlizer {
	inner := sq.Select("a.id", "a.status", "a.active_codec", "a.title", "a.hls_h264_key", "a.hls_av1_key").
		From("archives a").
		Where(sq.Or{
			sq.Expr("(c.canonical_id <> '' AND a.external_id = c.canonical_id)"),
			sq.Expr("(c.twitch_vod_id <> '' AND a.twitch_vod_id = c.twitch_vod_id)"),
			sq.Expr("ABS(EXTRACT(EPOCH FROM (a.started_at - c.started_at))) <= 5400"),
			sq.Expr("(a.ended_at IS NOT NULL AND c.started_at >= a.started_at - INTERVAL '5 minutes' AND c.started_at <= a.ended_at)"),
		}).
		OrderBy(
			"(c.canonical_id <> '' AND a.external_id = c.canonical_id) DESC",
			"(c.twitch_vod_id <> '' AND a.twitch_vod_id = c.twitch_vod_id) DESC",
			"CASE a.status WHEN 'ready' THEN 0 WHEN 'transcoding' THEN 1 WHEN 'recorded' THEN 2 WHEN 'importing' THEN 3 WHEN 'recording' THEN 4 ELSE 5 END ASC",
			"ABS(EXTRACT(EPOCH FROM (a.started_at - c.started_at))) ASC",
		).
		Limit(1)
	return LateralJoin("ma", inner)
}

type VODCatalogBackfillQuery struct {
	Source  string
	VODID   string
	From    *time.Time
	To      *time.Time
	SortAsc bool
	Limit   int
}

// ListMissingVODCatalogCandidates queries vod_catalog joined against archives for
// importable candidates (missing or empty failed rows) matching the backfill filter.
func (s *Store) ListMissingVODCatalogCandidates(ctx context.Context, filter VODCatalogBackfillQuery) ([]VODCatalogRow, error) {
	cols := append(
		PrefixColumns("c", vodCatalogColumns),
		"ma.id", "COALESCE(ma.status, '')", "COALESCE(ma.active_codec, '')", "COALESCE(ma.title, '')",
	)
	q := Psql.Select(cols...).
		From("vod_catalog c").
		JoinClause(vodCatalogArchiveLateralJoin()).
		Where(sq.Or{
			sq.Eq{"ma.id": nil},
			sq.And{
				sq.Eq{"ma.status": StatusFailed},
				sq.Eq{"ma.hls_h264_key": ""},
				sq.Eq{"ma.hls_av1_key": ""},
			},
		})

	if src := strings.ToLower(strings.TrimSpace(filter.Source)); src != "" {
		if src == "archive_org" {
			q = q.Where(sq.Eq{"c.source_name": []string{"archive_org_hls", "archive_org_ts"}})
		} else {
			q = q.Where(sq.Eq{"c.source_name": src})
		}
	}
	if vodID := strings.TrimSpace(filter.VODID); vodID != "" {
		q = q.Where(sq.Or{
			sq.Eq{"c.external_id": vodID},
			sq.Eq{"c.canonical_id": vodID},
			sq.Eq{"c.twitch_vod_id": vodID},
		})
	}
	if filter.From != nil && !filter.From.IsZero() {
		q = q.Where(sq.GtOrEq{"c.started_at": filter.From.UTC()})
	}
	if filter.To != nil && !filter.To.IsZero() {
		q = q.Where(sq.Lt{"c.started_at": filter.To.UTC()})
	}

	if filter.SortAsc {
		q = q.OrderBy("c.started_at ASC", "CASE WHEN c.source_name = 'archive_org_hls' THEN 0 ELSE 1 END ASC", "c.external_id ASC")
	} else {
		q = q.OrderBy("c.started_at DESC", "CASE WHEN c.source_name = 'archive_org_hls' THEN 0 ELSE 1 END ASC", "c.external_id DESC")
	}
	if filter.Limit > 0 {
		q = q.Limit(uint64(filter.Limit))
	}

	items, err := CollectRows(ctx, s, q, func(r Row) (VODCatalogRow, error) {
		var row VODCatalogRow
		err := r.Scan(
			&row.ID, &row.SourceName, &row.ExternalID, &row.CanonicalID, &row.TwitchVODID,
			&row.Title, &row.SourceURL, &row.StartedAt, &row.DurationMS, &row.SizeBytes, &row.ChapterCount,
			&row.DiscoveredAt, &row.UpdatedAt,
			&row.ArchiveID, &row.ArchiveStatus, &row.ArchiveCodec, &row.ArchiveTitle,
		)
		return row, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list missing vod_catalog candidates: %w", err)
	}
	return items, nil
}

func (s *Store) UpsertVODCatalogBatch(ctx context.Context, entries []VODCatalogEntry) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}

	return dbtx.Do(ctx, s, dbtx.ReadCommitted, func(ctx context.Context) (int, error) {
		upserted := 0
		for _, e := range entries {
			src := strings.TrimSpace(e.SourceName)
			extID := strings.TrimSpace(e.ExternalID)
			if src == "" || extID == "" || e.StartedAt.IsZero() {
				continue
			}
			q := Psql.Insert("vod_catalog").
				Columns(
					"source_name", "external_id", "canonical_id", "twitch_vod_id",
					"title", "source_url", "started_at", "duration_ms", "size_bytes", "chapter_count",
				).
				Values(
					src,
					extID,
					strings.TrimSpace(e.CanonicalID),
					strings.TrimSpace(e.TwitchVODID),
					strings.TrimSpace(e.Title),
					strings.TrimSpace(e.SourceURL),
					e.StartedAt.UTC(),
					max(int64(0), e.DurationMS),
					max(int64(0), e.SizeBytes),
					max(0, e.ChapterCount),
				).
				Suffix(vodCatalogUpsertConflict)
			if _, err := s.Exec(ctx, q); err != nil {
				return upserted, fmt.Errorf("db: upsert vod_catalog %s/%s: %w", src, extID, err)
			}
			upserted++
		}
		return upserted, nil
	})
}

func (s *Store) GetVODCatalogMap(ctx context.Context) (map[string]VODCatalogEntry, error) {
	q := Psql.Select(vodCatalogColumns...).From("vod_catalog")
	entries, err := CollectRows(ctx, s, q, func(r Row) (VODCatalogEntry, error) {
		var e VODCatalogEntry
		err := r.Scan(
			&e.ID, &e.SourceName, &e.ExternalID, &e.CanonicalID, &e.TwitchVODID,
			&e.Title, &e.SourceURL, &e.StartedAt, &e.DurationMS, &e.SizeBytes, &e.ChapterCount,
			&e.DiscoveredAt, &e.UpdatedAt,
		)
		return e, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: load vod_catalog map: %w", err)
	}
	out := make(map[string]VODCatalogEntry, len(entries))
	for _, e := range entries {
		out[e.SourceName+":"+e.ExternalID] = e
	}
	return out, nil
}

func applyVODCatalogFilter(b sq.SelectBuilder, f VODCatalogFilter, includeState bool) sq.SelectBuilder {
	if src := strings.ToLower(strings.TrimSpace(f.Source)); src != "" {
		if src == "archive_org" {
			b = b.Where(sq.Eq{"c.source_name": []string{"archive_org_hls", "archive_org_ts"}})
		} else {
			b = b.Where(sq.Eq{"c.source_name": src})
		}
	}
	if f.Year >= 2013 && f.Year <= 2100 {
		start := time.Date(f.Year, 1, 1, 0, 0, 0, 0, time.UTC)
		b = b.Where(sq.GtOrEq{"c.started_at": start}).Where(sq.Lt{"c.started_at": start.AddDate(1, 0, 0)})
	}
	if q := strings.TrimSpace(f.Query); q != "" {
		like := "%" + q + "%"
		b = b.Where(sq.Or{
			sq.ILike{"c.title": like},
			sq.ILike{"c.external_id": like},
			sq.ILike{"c.twitch_vod_id": like},
			sq.ILike{"c.source_name": like},
		})
	}
	if includeState {
		switch strings.ToLower(strings.TrimSpace(f.State)) {
		case "missing":
			b = b.Where(sq.Eq{"ma.id": nil})
		case "archived":
			b = b.Where(sq.NotEq{"ma.id": nil})
		case "ready":
			b = b.Where(sq.Eq{"ma.status": StatusReady})
		case "importing":
			b = b.Where(sq.Eq{"ma.status": []string{StatusImporting, StatusRecorded, StatusTranscoding, StatusRecording}})
		case "failed":
			b = b.Where(sq.Eq{"ma.status": StatusFailed})
		}
	}
	return b
}

func (s *Store) listVODCatalogFacets(ctx context.Context) (sources []string, years []int, err error) {
	srcQ := Psql.Select("DISTINCT source_name").
		From("vod_catalog").
		Where(sq.NotEq{"source_name": ""}).
		OrderBy("source_name ASC")
	sources, err = CollectRows(ctx, s, srcQ, scanString)
	if err != nil {
		return nil, nil, fmt.Errorf("db: list vod_catalog sources: %w", err)
	}

	yearQ := Psql.Select("DISTINCT EXTRACT(YEAR FROM started_at AT TIME ZONE 'UTC')::int AS yr").
		From("vod_catalog").
		OrderBy("yr DESC")
	years, err = CollectRows(ctx, s, yearQ, func(r Row) (int, error) {
		var yr int
		err := r.Scan(&yr)
		return yr, err
	})
	if err != nil {
		return nil, nil, fmt.Errorf("db: list vod_catalog years: %w", err)
	}
	return sources, years, nil
}

func (s *Store) ListVODCatalog(ctx context.Context, filter VODCatalogFilter) (*VODCatalogListResult, error) {
	page, perPage, _ := Paginate(filter.Page, filter.PerPage, 25, 100)
	lateralJoin := vodCatalogArchiveLateralJoin()

	res := &VODCatalogListResult{
		Page:    page,
		PerPage: perPage,
	}

	summaryQ := applyVODCatalogFilter(
		Psql.Select(
			"COUNT(*)",
			"COUNT(*) FILTER (WHERE ma.id IS NULL)",
			"COUNT(*) FILTER (WHERE ma.id IS NOT NULL)",
			"MAX(c.updated_at)",
		).From("vod_catalog c").JoinClause(lateralJoin),
		filter, false,
	)
	if err := s.QueryRow(ctx, summaryQ).Scan(
		&res.TotalCatalogCount, &res.MissingCount, &res.ArchivedCount, &res.LastSyncedAt,
	); err != nil {
		return nil, fmt.Errorf("db: vod_catalog summary query: %w", err)
	}

	countQ := applyVODCatalogFilter(
		Psql.Select("COUNT(*)").From("vod_catalog c").JoinClause(lateralJoin),
		filter, true,
	)
	if err := s.QueryRow(ctx, countQ).Scan(&res.Total); err != nil {
		return nil, fmt.Errorf("db: vod_catalog count query: %w", err)
	}
	res.TotalPages = CalcTotalPages(res.Total, perPage)
	if res.TotalPages > 0 && page > res.TotalPages {
		page = res.TotalPages
		res.Page = page
	}

	sources, years, err := s.listVODCatalogFacets(ctx)
	if err != nil {
		return nil, err
	}
	res.Sources = sources
	res.Years = years

	orderBy := []string{"c.started_at DESC", "c.external_id DESC"}
	if filter.SortAsc {
		orderBy = []string{"c.started_at ASC", "c.external_id ASC"}
	}
	cols := append(
		PrefixColumns("c", vodCatalogColumns),
		"ma.id", "COALESCE(ma.status, '')", "COALESCE(ma.active_codec, '')", "COALESCE(ma.title, '')",
	)
	rowsQ := applyVODCatalogFilter(
		Psql.Select(cols...).
			From("vod_catalog c").
			JoinClause(lateralJoin),
		filter, true,
	).OrderBy(orderBy...).
		Limit(uint64(perPage)).
		Offset(uint64((page - 1) * perPage))

	items, err := CollectRows(ctx, s, rowsQ, func(r Row) (VODCatalogRow, error) {
		var row VODCatalogRow
		err := r.Scan(
			&row.ID, &row.SourceName, &row.ExternalID, &row.CanonicalID, &row.TwitchVODID,
			&row.Title, &row.SourceURL, &row.StartedAt, &row.DurationMS, &row.SizeBytes, &row.ChapterCount,
			&row.DiscoveredAt, &row.UpdatedAt,
			&row.ArchiveID, &row.ArchiveStatus, &row.ArchiveCodec, &row.ArchiveTitle,
		)
		return row, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list vod_catalog rows: %w", err)
	}
	res.Items = items
	return res, nil
}

package db

import (
	"context"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

// VODCatalogEntry represents one discovered downloadable VOD from an external or native VODSource.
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

// VODCatalogRow pairs a VODCatalogEntry with its live matched archive row (if any).
type VODCatalogRow struct {
	VODCatalogEntry
	ArchiveID     *uuid.UUID `json:"archive_id,omitempty"`
	ArchiveStatus string     `json:"archive_status,omitempty"` // "", "importing", "recorded", "transcoding", "ready", "failed", "recording"
	ArchiveCodec  string     `json:"archive_codec,omitempty"`
	ArchiveTitle  string     `json:"archive_title,omitempty"`
}

// State returns the normalized display state for this catalog row:
// "missing", "importing", "queued" (recorded/transcoding/recording), "ready", or "failed".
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

// CanImport reports whether this row can be queued for backfill right now.
func (r VODCatalogRow) CanImport() bool {
	return r.ArchiveStatus == "" || r.ArchiveStatus == StatusFailed
}

// VODCatalogFilter filters and paginates the VOD source catalog map.
type VODCatalogFilter struct {
	Source  string // "", "archive_org", "archive_org_hls", "archive_org_ts", "twitch", etc.
	State   string // "", "missing", "archived", "importing", "failed"
	Year    int    // Optional UTC calendar year (e.g. 2026)
	Query   string // Optional case-insensitive search on title/external_id/twitch_vod_id
	SortAsc bool   // When true, sort oldest-first; otherwise newest-first
	Page    int
	PerPage int
}

// VODCatalogListResult holds a paginated page of the date-sorted VOD source map plus summary stats.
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

const vodCatalogArchiveLateralJoin = `LEFT JOIN LATERAL (
	SELECT a.id, a.status, a.active_codec, a.title
	FROM archives a
	WHERE (c.canonical_id <> '' AND a.external_id = c.canonical_id)
	   OR (c.twitch_vod_id <> '' AND a.twitch_vod_id = c.twitch_vod_id)
	   OR ABS(EXTRACT(EPOCH FROM (a.started_at - c.started_at))) <= 5400
	   OR (a.ended_at IS NOT NULL AND c.started_at >= a.started_at - INTERVAL '5 minutes' AND c.started_at <= a.ended_at)
	ORDER BY
		(c.canonical_id <> '' AND a.external_id = c.canonical_id) DESC,
		(c.twitch_vod_id <> '' AND a.twitch_vod_id = c.twitch_vod_id) DESC,
		CASE a.status
			WHEN 'ready' THEN 0
			WHEN 'transcoding' THEN 1
			WHEN 'recorded' THEN 2
			WHEN 'importing' THEN 3
			WHEN 'recording' THEN 4
			ELSE 5
		END ASC,
		ABS(EXTRACT(EPOCH FROM (a.started_at - c.started_at))) ASC
	LIMIT 1
) ma ON TRUE`

// UpsertVODCatalogBatch inserts or updates discovered VOD catalog entries in a single transaction,
// preserving existing enriched metadata when an incoming row has blank/zero fields.
func (s *Store) UpsertVODCatalogBatch(ctx context.Context, entries []VODCatalogEntry) (int, error) {
	if len(entries) == 0 {
		return 0, nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("db: begin vod_catalog upsert tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	upserted := 0
	for _, e := range entries {
		src := strings.TrimSpace(e.SourceName)
		extID := strings.TrimSpace(e.ExternalID)
		if src == "" || extID == "" || e.StartedAt.IsZero() {
			continue
		}
		q := psql.Insert("vod_catalog").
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
			Suffix(`ON CONFLICT (source_name, external_id) DO UPDATE SET
				canonical_id  = CASE WHEN EXCLUDED.canonical_id <> '' THEN EXCLUDED.canonical_id ELSE vod_catalog.canonical_id END,
				twitch_vod_id = CASE WHEN EXCLUDED.twitch_vod_id <> '' THEN EXCLUDED.twitch_vod_id ELSE vod_catalog.twitch_vod_id END,
				title         = CASE WHEN EXCLUDED.title <> '' AND EXCLUDED.title <> EXCLUDED.external_id THEN EXCLUDED.title WHEN vod_catalog.title = '' THEN EXCLUDED.title ELSE vod_catalog.title END,
				source_url    = CASE WHEN EXCLUDED.source_url <> '' THEN EXCLUDED.source_url ELSE vod_catalog.source_url END,
				started_at    = EXCLUDED.started_at,
				duration_ms   = CASE WHEN EXCLUDED.duration_ms > 0 THEN EXCLUDED.duration_ms ELSE vod_catalog.duration_ms END,
				size_bytes    = CASE WHEN EXCLUDED.size_bytes > 0 THEN EXCLUDED.size_bytes ELSE vod_catalog.size_bytes END,
				chapter_count = CASE WHEN EXCLUDED.chapter_count > 0 THEN EXCLUDED.chapter_count ELSE vod_catalog.chapter_count END,
				updated_at    = NOW()`)

		if _, err := execSQL(ctx, tx, q); err != nil {
			return upserted, fmt.Errorf("db: upsert vod_catalog %s/%s: %w", src, extID, err)
		}
		upserted++
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("db: commit vod_catalog upsert tx: %w", err)
	}
	return upserted, nil
}

// GetVODCatalogMap returns existing vod_catalog entries keyed by "source_name:external_id"
// so incremental catalog syncs can reuse already-enriched titles, VOD IDs, and chapter counts.
func (s *Store) GetVODCatalogMap(ctx context.Context) (map[string]VODCatalogEntry, error) {
	q := psql.Select(
		"id", "source_name", "external_id", "canonical_id", "twitch_vod_id",
		"title", "source_url", "started_at", "duration_ms", "size_bytes", "chapter_count",
		"discovered_at", "updated_at",
	).From("vod_catalog")

	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: load vod_catalog map: %w", err)
	}
	defer rows.Close()

	out := make(map[string]VODCatalogEntry)
	for rows.Next() {
		var e VODCatalogEntry
		if err := rows.Scan(
			&e.ID, &e.SourceName, &e.ExternalID, &e.CanonicalID, &e.TwitchVODID,
			&e.Title, &e.SourceURL, &e.StartedAt, &e.DurationMS, &e.SizeBytes, &e.ChapterCount,
			&e.DiscoveredAt, &e.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("db: scan vod_catalog map row: %w", err)
		}
		out[e.SourceName+":"+e.ExternalID] = e
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate vod_catalog map rows: %w", err)
	}
	return out, nil
}

func applyVODCatalogFilter(b sq.SelectBuilder, f VODCatalogFilter, includeState bool) sq.SelectBuilder {
	src := strings.ToLower(strings.TrimSpace(f.Source))
	if src != "" {
		if src == "archive_org" {
			b = b.Where(sq.Eq{"c.source_name": []string{"archive_org_hls", "archive_org_ts"}})
		} else {
			b = b.Where(sq.Eq{"c.source_name": src})
		}
	}
	if f.Year >= 2013 && f.Year <= 2100 {
		start := time.Date(f.Year, 1, 1, 0, 0, 0, 0, time.UTC)
		end := start.AddDate(1, 0, 0)
		b = b.Where(sq.GtOrEq{"c.started_at": start}).Where(sq.Lt{"c.started_at": end})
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
			b = b.Where("ma.id IS NULL")
		case "archived":
			b = b.Where("ma.id IS NOT NULL")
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

// ListVODCatalog returns a date-sorted, paginated slice of the VOD source map joined live
// against archives, together with overall missing/archived counts and available filter facets.
func (s *Store) ListVODCatalog(ctx context.Context, filter VODCatalogFilter) (*VODCatalogListResult, error) {
	page := filter.Page
	if page < 1 {
		page = 1
	}
	perPage := filter.PerPage
	if perPage <= 0 {
		perPage = 25
	}
	if perPage > 100 {
		perPage = 100
	}

	res := &VODCatalogListResult{
		Page:    page,
		PerPage: perPage,
	}

	// 1. Summary counts across the current source/year/query slice (ignoring state filter).
	summaryQ := psql.Select(
		"COUNT(*)",
		"COUNT(*) FILTER (WHERE ma.id IS NULL)",
		"COUNT(*) FILTER (WHERE ma.id IS NOT NULL)",
		"MAX(c.updated_at)",
	).From("vod_catalog c").JoinClause(vodCatalogArchiveLateralJoin)
	summaryQ = applyVODCatalogFilter(summaryQ, filter, false)

	var lastSynced *time.Time
	if err := queryRowSQL(ctx, s.pool, summaryQ).Scan(
		&res.TotalCatalogCount,
		&res.MissingCount,
		&res.ArchivedCount,
		&lastSynced,
	); err != nil {
		return nil, fmt.Errorf("db: vod_catalog summary query: %w", err)
	}
	res.LastSyncedAt = lastSynced

	// 2. Filtered total for pagination.
	countQ := psql.Select("COUNT(*)").From("vod_catalog c").JoinClause(vodCatalogArchiveLateralJoin)
	countQ = applyVODCatalogFilter(countQ, filter, true)
	if err := queryRowSQL(ctx, s.pool, countQ).Scan(&res.Total); err != nil {
		return nil, fmt.Errorf("db: vod_catalog count query: %w", err)
	}
	if res.Total > 0 {
		res.TotalPages = (res.Total + perPage - 1) / perPage
	}
	if res.TotalPages > 0 && page > res.TotalPages {
		page = res.TotalPages
		res.Page = page
	}

	// 3. Facets: distinct sources and years present in vod_catalog.
	srcQ := psql.Select("DISTINCT source_name").From("vod_catalog").OrderBy("source_name ASC")
	if srcRows, err := querySQL(ctx, s.pool, srcQ); err == nil {
		for srcRows.Next() {
			var name string
			if scanErr := srcRows.Scan(&name); scanErr == nil && name != "" {
				res.Sources = append(res.Sources, name)
			}
		}
		srcRows.Close()
	}

	yearQ := psql.Select("DISTINCT EXTRACT(YEAR FROM started_at AT TIME ZONE 'UTC')::int AS yr").
		From("vod_catalog").
		OrderBy("yr DESC")
	if yrRows, err := querySQL(ctx, s.pool, yearQ); err == nil {
		for yrRows.Next() {
			var yr int
			if scanErr := yrRows.Scan(&yr); scanErr == nil && yr > 0 {
				res.Years = append(res.Years, yr)
			}
		}
		yrRows.Close()
	}

	// 4. Paginated rows sorted by date.
	orderBy := "c.started_at DESC, c.external_id DESC"
	if filter.SortAsc {
		orderBy = "c.started_at ASC, c.external_id ASC"
	}
	rowsQ := psql.Select(
		"c.id", "c.source_name", "c.external_id", "c.canonical_id", "c.twitch_vod_id",
		"c.title", "c.source_url", "c.started_at", "c.duration_ms", "c.size_bytes", "c.chapter_count",
		"c.discovered_at", "c.updated_at",
		"ma.id", "COALESCE(ma.status, '')", "COALESCE(ma.active_codec, '')", "COALESCE(ma.title, '')",
	).
		From("vod_catalog c").
		JoinClause(vodCatalogArchiveLateralJoin).
		OrderBy(orderBy).
		Limit(uint64(perPage)).
		Offset(uint64((page - 1) * perPage))
	rowsQ = applyVODCatalogFilter(rowsQ, filter, true)

	rows, err := querySQL(ctx, s.pool, rowsQ)
	if err != nil {
		return nil, fmt.Errorf("db: list vod_catalog rows: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var r VODCatalogRow
		if err := rows.Scan(
			&r.ID, &r.SourceName, &r.ExternalID, &r.CanonicalID, &r.TwitchVODID,
			&r.Title, &r.SourceURL, &r.StartedAt, &r.DurationMS, &r.SizeBytes, &r.ChapterCount,
			&r.DiscoveredAt, &r.UpdatedAt,
			&r.ArchiveID, &r.ArchiveStatus, &r.ArchiveCodec, &r.ArchiveTitle,
		); err != nil {
			return nil, fmt.Errorf("db: scan vod_catalog row: %w", err)
		}
		res.Items = append(res.Items, r)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate vod_catalog rows: %w", err)
	}

	return res, nil
}

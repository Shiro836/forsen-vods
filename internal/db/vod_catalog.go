package db

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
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
			sq.Expr("(a.started_at BETWEEN c.started_at - INTERVAL '90 minutes' AND c.started_at + INTERVAL '90 minutes')"),
			sq.Expr("(c.started_at >= a.started_at - INTERVAL '5 minutes' AND c.started_at <= COALESCE(a.ended_at, a.started_at + (a.duration_ms * INTERVAL '1 millisecond')))"),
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

	// Deduplicate by (source_name, external_id) keeping the last entry so a single
	// INSERT ... ON CONFLICT DO UPDATE never attempts to update the same row twice.
	type key struct {
		src   string
		extID string
	}
	dedupIdx := make(map[key]int, len(entries))
	cleaned := make([]VODCatalogEntry, 0, len(entries))
	for _, e := range entries {
		src := strings.TrimSpace(e.SourceName)
		extID := strings.TrimSpace(e.ExternalID)
		if src == "" || extID == "" || e.StartedAt.IsZero() {
			continue
		}
		e.SourceName = src
		e.ExternalID = extID
		e.CanonicalID = strings.TrimSpace(e.CanonicalID)
		e.TwitchVODID = strings.TrimSpace(e.TwitchVODID)
		e.Title = strings.TrimSpace(e.Title)
		e.SourceURL = strings.TrimSpace(e.SourceURL)
		e.StartedAt = e.StartedAt.UTC()
		e.DurationMS = max(int64(0), e.DurationMS)
		e.SizeBytes = max(int64(0), e.SizeBytes)
		e.ChapterCount = max(0, e.ChapterCount)

		k := key{src: src, extID: extID}
		if idx, exists := dedupIdx[k]; exists {
			cleaned[idx] = e
		} else {
			dedupIdx[k] = len(cleaned)
			cleaned = append(cleaned, e)
		}
	}
	if len(cleaned) == 0 {
		return 0, nil
	}

	n := len(cleaned)
	sources := make([]string, n)
	extIDs := make([]string, n)
	canonIDs := make([]string, n)
	twitchIDs := make([]string, n)
	titles := make([]string, n)
	urls := make([]string, n)
	startedAts := make([]time.Time, n)
	durMS := make([]int64, n)
	sizeBytes := make([]int64, n)
	chapCounts := make([]int32, n)
	for i, e := range cleaned {
		sources[i] = e.SourceName
		extIDs[i] = e.ExternalID
		canonIDs[i] = e.CanonicalID
		twitchIDs[i] = e.TwitchVODID
		titles[i] = e.Title
		urls[i] = e.SourceURL
		startedAts[i] = e.StartedAt
		durMS[i] = e.DurationMS
		sizeBytes[i] = e.SizeBytes
		chapCounts[i] = int32(e.ChapterCount)
	}

	q := Psql.Insert("vod_catalog").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "source_name", PGType: "text[]", Values: sources},
			UnnestColumn{Name: "external_id", PGType: "text[]", Values: extIDs},
			UnnestColumn{Name: "canonical_id", PGType: "text[]", Values: canonIDs},
			UnnestColumn{Name: "twitch_vod_id", PGType: "text[]", Values: twitchIDs},
			UnnestColumn{Name: "title", PGType: "text[]", Values: titles},
			UnnestColumn{Name: "source_url", PGType: "text[]", Values: urls},
			UnnestColumn{Name: "started_at", PGType: "timestamptz[]", Values: startedAts},
			UnnestColumn{Name: "duration_ms", PGType: "bigint[]", Values: durMS},
			UnnestColumn{Name: "size_bytes", PGType: "bigint[]", Values: sizeBytes},
			UnnestColumn{Name: "chapter_count", PGType: "int[]", Values: chapCounts},
		)).
		Columns(
			"source_name", "external_id", "canonical_id", "twitch_vod_id",
			"title", "source_url", "started_at", "duration_ms", "size_bytes", "chapter_count",
		).
		Select(sq.Select(
			"source_name", "external_id", "canonical_id", "twitch_vod_id",
			"title", "source_url", "started_at", "duration_ms", "size_bytes", "chapter_count",
		).From("v")).
		Suffix(vodCatalogUpsertConflict)
	if _, err := s.Exec(ctx, q); err != nil {
		return 0, fmt.Errorf("db: bulk upsert %d vod_catalog rows: %w", n, err)
	}
	return n, nil
}

// HasVODCatalogEntries reports whether vod_catalog contains at least one entry for source.
func (s *Store) HasVODCatalogEntries(ctx context.Context, source string) (bool, error) {
	src := strings.ToLower(strings.TrimSpace(source))
	inner := sq.Select("1").From("vod_catalog")
	switch {
	case src == "archive_org":
		inner = inner.Where(sq.Eq{"source_name": []string{"archive_org_hls", "archive_org_ts"}})
	case src != "":
		inner = inner.Where(sq.Eq{"source_name": src})
	}
	var exists bool
	if err := s.QueryRow(ctx, ExistsQuery(inner)).Scan(&exists); err != nil {
		return false, fmt.Errorf("db: check vod_catalog entries for %q: %w", source, err)
	}
	return exists, nil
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
		like := "%" + EscapeLike(q) + "%"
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

	stateTotalExpr := "COUNT(*)"
	switch strings.ToLower(strings.TrimSpace(filter.State)) {
	case "missing":
		stateTotalExpr = "COUNT(*) FILTER (WHERE ma.id IS NULL)"
	case "archived":
		stateTotalExpr = "COUNT(*) FILTER (WHERE ma.id IS NOT NULL)"
	case "ready":
		stateTotalExpr = "COUNT(*) FILTER (WHERE ma.status = 'ready')"
	case "importing":
		stateTotalExpr = "COUNT(*) FILTER (WHERE ma.status IN ('importing', 'recorded', 'transcoding', 'recording'))"
	case "failed":
		stateTotalExpr = "COUNT(*) FILTER (WHERE ma.status = 'failed')"
	}

	summaryQ := applyVODCatalogFilter(
		Psql.Select(
			"COUNT(*)",
			"COUNT(*) FILTER (WHERE ma.id IS NULL)",
			"COUNT(*) FILTER (WHERE ma.id IS NOT NULL)",
			"MAX(c.updated_at)",
			stateTotalExpr,
		).From("vod_catalog c").JoinClause(lateralJoin),
		filter, false,
	)
	if err := s.QueryRow(ctx, summaryQ).Scan(
		&res.TotalCatalogCount, &res.MissingCount, &res.ArchivedCount, &res.LastSyncedAt, &res.Total,
	); err != nil {
		return nil, fmt.Errorf("db: vod_catalog summary query: %w", err)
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

// FindArchiveOrgHLSMatch finds the Archive.org HLS identifier matching archive from either
// archive.ExternalID (for archive_org_hls imports) or vod_catalog (by twitch_vod_id or started_at).
// Returns ("", nil) when no matching archive_org_hls entry exists.
func (s *Store) FindArchiveOrgHLSMatch(ctx context.Context, archive *Archive) (string, error) {
	if archive == nil {
		return "", nil
	}
	if strings.EqualFold(strings.TrimSpace(archive.ExternalSource), "archive_org_hls") && archive.ExternalID != nil {
		raw := strings.TrimSpace(*archive.ExternalID)
		raw = strings.TrimPrefix(raw, "archive_org_hls:")
		if raw != "" {
			return raw, nil
		}
	}

	conds := sq.Or{
		sq.Expr("ABS(EXTRACT(EPOCH FROM (started_at - ?))) < 7200", archive.StartedAt.UTC()),
	}
	q := Psql.Select("external_id").
		From("vod_catalog").
		Where(sq.Eq{"source_name": "archive_org_hls"})

	if archive.TwitchVODID != nil && strings.TrimSpace(*archive.TwitchVODID) != "" {
		vodID := strings.TrimSpace(*archive.TwitchVODID)
		conds = append(conds, sq.Eq{"twitch_vod_id": vodID})
		q = q.Where(conds).
			OrderByClause(sq.Expr("(twitch_vod_id = ?) DESC, ABS(EXTRACT(EPOCH FROM (started_at - ?))) ASC", vodID, archive.StartedAt.UTC()))
	} else {
		q = q.Where(conds).
			OrderByClause(sq.Expr("ABS(EXTRACT(EPOCH FROM (started_at - ?))) ASC", archive.StartedAt.UTC()))
	}
	q = q.Limit(1)

	var extID string
	if err := s.QueryRow(ctx, q).Scan(&extID); err != nil {
		if errors.Is(err, ErrNotFound) {
			return "", nil
		}
		return "", fmt.Errorf("db: find archive_org_hls match for archive %s: %w", archive.ID, err)
	}
	return strings.TrimSpace(extID), nil
}

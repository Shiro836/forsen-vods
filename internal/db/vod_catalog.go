package db

import (
	"context"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

const (
	VODCatalogDispositionActive     = "active"
	VODCatalogDispositionSuperseded = "superseded"
	VODCatalogDispositionFragment   = "fragment"
)

type VODCatalogEntry struct {
	ID           uuid.UUID  `json:"id"`
	SourceName   string     `json:"source_name"`
	ExternalID   string     `json:"external_id"`
	CanonicalID  string     `json:"canonical_id,omitempty"`
	TwitchVODID  string     `json:"twitch_vod_id,omitempty"`
	Title        string     `json:"title"`
	SourceURL    string     `json:"source_url"`
	StartedAt    time.Time  `json:"started_at"`
	DurationMS   int64      `json:"duration_ms"`
	SizeBytes    int64      `json:"size_bytes"`
	ChapterCount int        `json:"chapter_count"`
	ArchiveID    *uuid.UUID `json:"archive_id,omitempty"`
	Disposition  string     `json:"disposition"`
	GroupKey     string     `json:"group_key,omitempty"`
	DiscoveredAt time.Time  `json:"discovered_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

type VODCatalogRow struct {
	VODCatalogEntry
	ArchiveStatus   string `json:"archive_status,omitempty"`
	ArchiveCodec    string `json:"archive_codec,omitempty"`
	ArchiveTitle    string `json:"archive_title,omitempty"`
	ArchiveHasMedia bool   `json:"-"`
}

func (r VODCatalogRow) effectiveDisposition() string {
	d := strings.ToLower(strings.TrimSpace(r.Disposition))
	if d == "" {
		return VODCatalogDispositionActive
	}
	return d
}

// State returns the normalized display & filter state aligned with ListVODCatalog SQL filters:
// missing, importing, ready, failed, superseded, or fragment.
func (r VODCatalogRow) State() string {
	switch r.effectiveDisposition() {
	case VODCatalogDispositionSuperseded:
		return VODCatalogDispositionSuperseded
	case VODCatalogDispositionFragment:
		return VODCatalogDispositionFragment
	}
	if r.ArchiveID == nil || r.ArchiveStatus == "" {
		return "missing"
	}
	switch r.ArchiveStatus {
	case StatusReady:
		return "ready"
	case StatusImporting, StatusRecorded, StatusTranscoding, StatusRecording:
		return "importing"
	case StatusFailed:
		return "failed"
	default:
		return "importing"
	}
}

// CanImport reports whether this catalog row is eligible for backfill/retry import.
func (r VODCatalogRow) CanImport() bool {
	if r.effectiveDisposition() != VODCatalogDispositionActive {
		return false
	}
	if r.ArchiveID == nil {
		return true
	}
	return r.ArchiveStatus == StatusFailed && !r.ArchiveHasMedia
}

type VODCatalogFilter struct {
	Sources []string
	Source  string // Optional single exact source_name (never expanded by db; prefer Sources)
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

type VODCatalogReconcileUpdate struct {
	ID          uuid.UUID
	ArchiveID   *uuid.UUID
	Disposition string
	GroupKey    string
}

type VODCatalogBackfillQuery struct {
	Sources []string
	VODID   string
	From    *time.Time
	To      *time.Time
	SortAsc bool
	Limit   int
}

var (
	vodCatalogColumns = []string{
		"id", "source_name", "external_id", "canonical_id", "twitch_vod_id",
		"title", "source_url", "started_at", "duration_ms", "size_bytes", "chapter_count",
		"archive_id", "disposition", "group_key",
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

const (
	vodCatalogMissingConditionSQL  = "c.disposition = 'active' AND (c.archive_id IS NULL OR (a.status = 'failed' AND a.hls_h264_key = '' AND a.hls_av1_key = ''))"
	vodCatalogArchivedConditionSQL = "c.disposition = 'active' AND c.archive_id IS NOT NULL AND NOT (a.status = 'failed' AND a.hls_h264_key = '' AND a.hls_av1_key = '')"
)

func scanVODCatalogEntry(r Row) (VODCatalogEntry, error) {
	var e VODCatalogEntry
	err := r.Scan(
		&e.ID, &e.SourceName, &e.ExternalID, &e.CanonicalID, &e.TwitchVODID,
		&e.Title, &e.SourceURL, &e.StartedAt, &e.DurationMS, &e.SizeBytes, &e.ChapterCount,
		&e.ArchiveID, &e.Disposition, &e.GroupKey,
		&e.DiscoveredAt, &e.UpdatedAt,
	)
	return e, err
}

func scanVODCatalogRow(r Row) (VODCatalogRow, error) {
	var row VODCatalogRow
	err := r.Scan(
		&row.ID, &row.SourceName, &row.ExternalID, &row.CanonicalID, &row.TwitchVODID,
		&row.Title, &row.SourceURL, &row.StartedAt, &row.DurationMS, &row.SizeBytes, &row.ChapterCount,
		&row.ArchiveID, &row.Disposition, &row.GroupKey,
		&row.DiscoveredAt, &row.UpdatedAt,
		&row.ArchiveStatus, &row.ArchiveCodec, &row.ArchiveTitle, &row.ArchiveHasMedia,
	)
	return row, err
}

func vodCatalogRowSelectColumns() []string {
	return append(
		PrefixColumns("c", vodCatalogColumns),
		"COALESCE(a.status, '')",
		"COALESCE(a.active_codec, '')",
		"COALESCE(a.title, '')",
		"(COALESCE(a.hls_h264_key, '') <> '' OR COALESCE(a.hls_av1_key, '') <> '')",
	)
}

func normalizeSourceList(sources []string, single string) []string {
	seen := make(map[string]struct{}, len(sources)+1)
	out := make([]string, 0, len(sources)+1)
	for _, s := range sources {
		v := strings.ToLower(strings.TrimSpace(s))
		if v == "" {
			continue
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	if len(out) == 0 {
		if v := strings.ToLower(strings.TrimSpace(single)); v != "" {
			out = append(out, v)
		}
	}
	return out
}

// ListMissingVODCatalogCandidates queries active vod_catalog rows linked via c.archive_id
// for importable candidates (unarchived or empty failed rows) matching the backfill filter.
func (s *Store) ListMissingVODCatalogCandidates(ctx context.Context, filter VODCatalogBackfillQuery) ([]VODCatalogRow, error) {
	q := Psql.Select(vodCatalogRowSelectColumns()...).
		From("vod_catalog c").
		LeftJoin("archives a ON a.id = c.archive_id").
		Where(sq.Eq{"c.disposition": VODCatalogDispositionActive}).
		Where(sq.Or{
			sq.Eq{"c.archive_id": nil},
			sq.And{
				sq.Eq{"a.status": StatusFailed},
				sq.Eq{"a.hls_h264_key": ""},
				sq.Eq{"a.hls_av1_key": ""},
			},
		})

	if sources := normalizeSourceList(filter.Sources, ""); len(sources) > 0 {
		q = q.Where(sq.Eq{"c.source_name": sources})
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
		q = q.OrderBy("c.started_at ASC", "c.external_id ASC")
	} else {
		q = q.OrderBy("c.started_at DESC", "c.external_id DESC")
	}
	if filter.Limit > 0 {
		q = q.Limit(uint64(filter.Limit))
	}

	items, err := CollectRows(ctx, s, q, scanVODCatalogRow)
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

// UpdateVODCatalogReconcileBatch bulk-updates archive_id, disposition, and group_key
// on vod_catalog rows via UNNEST.
func (s *Store) UpdateVODCatalogReconcileBatch(ctx context.Context, updates []VODCatalogReconcileUpdate) error {
	if len(updates) == 0 {
		return nil
	}
	n := len(updates)
	ids := make([]uuid.UUID, 0, n)
	archiveIDs := make([]*uuid.UUID, 0, n)
	dispositions := make([]string, 0, n)
	groupKeys := make([]string, 0, n)
	for _, u := range updates {
		if u.ID == uuid.Nil {
			continue
		}
		disp := strings.ToLower(strings.TrimSpace(u.Disposition))
		if disp == "" {
			disp = VODCatalogDispositionActive
		}
		var archPtr *uuid.UUID
		if u.ArchiveID != nil && *u.ArchiveID != uuid.Nil {
			cp := *u.ArchiveID
			archPtr = &cp
		}
		ids = append(ids, u.ID)
		archiveIDs = append(archiveIDs, archPtr)
		dispositions = append(dispositions, disp)
		groupKeys = append(groupKeys, strings.TrimSpace(u.GroupKey))
	}
	if len(ids) == 0 {
		return nil
	}

	q := Psql.Update("vod_catalog AS c").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "id", PGType: "uuid[]", Values: ids},
			UnnestColumn{Name: "archive_id", PGType: "uuid[]", Values: archiveIDs},
			UnnestColumn{Name: "disposition", PGType: "text[]", Values: dispositions},
			UnnestColumn{Name: "group_key", PGType: "text[]", Values: groupKeys},
		)).
		Set("archive_id", sq.Expr("v.archive_id")).
		Set("disposition", sq.Expr("v.disposition")).
		Set("group_key", sq.Expr("v.group_key")).
		Set("updated_at", NowExpr).
		From("v").
		Where("c.id = v.id").
		Where(sq.Or{
			sq.Expr("c.archive_id IS DISTINCT FROM v.archive_id"),
			sq.Expr("c.disposition IS DISTINCT FROM v.disposition"),
			sq.Expr("c.group_key IS DISTINCT FROM v.group_key"),
		})
	if _, err := s.Exec(ctx, q); err != nil {
		return fmt.Errorf("db: bulk reconcile %d vod_catalog rows: %w", len(ids), err)
	}
	return nil
}

// LinkVODCatalogArchive sets archive_id on the catalog row identified by (sourceName, externalID).
func (s *Store) LinkVODCatalogArchive(ctx context.Context, sourceName, externalID string, archiveID uuid.UUID) error {
	src := strings.TrimSpace(sourceName)
	extID := strings.TrimSpace(externalID)
	if src == "" || extID == "" {
		return nil
	}
	var archVal any
	if archiveID != uuid.Nil {
		archVal = archiveID
	}
	q := Psql.Update("vod_catalog").
		Set("archive_id", archVal).
		Set("updated_at", NowExpr).
		Where(sq.Eq{
			"source_name": src,
			"external_id": extID,
		})
	if _, err := s.Exec(ctx, q); err != nil {
		return fmt.Errorf("db: link vod_catalog (%s, %s) -> archive %s: %w", src, extID, archiveID, err)
	}
	return nil
}

// ListVODCatalogEntriesInRange loads vod_catalog entries filtered by optional sources and [from, to)
// ordered by started_at ASC, external_id ASC.
func (s *Store) ListVODCatalogEntriesInRange(ctx context.Context, sources []string, from, to time.Time) ([]VODCatalogEntry, error) {
	q := Psql.Select(vodCatalogColumns...).From("vod_catalog")
	if norm := normalizeSourceList(sources, ""); len(norm) > 0 {
		q = q.Where(sq.Eq{"source_name": norm})
	}
	if !from.IsZero() {
		q = q.Where(sq.GtOrEq{"started_at": from.UTC()})
	}
	if !to.IsZero() {
		q = q.Where(sq.Lt{"started_at": to.UTC()})
	}
	q = q.OrderBy("started_at ASC", "external_id ASC")

	entries, err := CollectRows(ctx, s, q, scanVODCatalogEntry)
	if err != nil {
		return nil, fmt.Errorf("db: list vod_catalog entries in range: %w", err)
	}
	return entries, nil
}

// ListVODCatalogInTimeWindow loads vod_catalog entries for sourceName within [from, to).
func (s *Store) ListVODCatalogInTimeWindow(ctx context.Context, sourceName string, from, to time.Time) ([]VODCatalogEntry, error) {
	var sources []string
	if src := strings.TrimSpace(sourceName); src != "" {
		sources = []string{src}
	}
	return s.ListVODCatalogEntriesInRange(ctx, sources, from, to)
}

// ListVODCatalogByTwitchVODID loads vod_catalog entries matching twitchVODID (and optional sourceName).
func (s *Store) ListVODCatalogByTwitchVODID(ctx context.Context, sourceName, twitchVODID string) ([]VODCatalogEntry, error) {
	vodID := strings.TrimSpace(twitchVODID)
	if vodID == "" {
		return nil, nil
	}
	q := Psql.Select(vodCatalogColumns...).
		From("vod_catalog").
		Where(sq.Eq{"twitch_vod_id": vodID}).
		OrderBy("started_at ASC", "external_id ASC")
	if src := strings.TrimSpace(sourceName); src != "" {
		q = q.Where(sq.Eq{"source_name": src})
	}
	entries, err := CollectRows(ctx, s, q, scanVODCatalogEntry)
	if err != nil {
		return nil, fmt.Errorf("db: list vod_catalog by twitch_vod_id %q: %w", vodID, err)
	}
	return entries, nil
}

// GetVODCatalogByArchiveID returns the first vod_catalog entry linked to archiveID (and optional sourceName).
func (s *Store) GetVODCatalogByArchiveID(ctx context.Context, sourceName string, archiveID uuid.UUID) (*VODCatalogEntry, error) {
	if archiveID == uuid.Nil {
		return nil, ErrNotFound
	}
	q := Psql.Select(vodCatalogColumns...).
		From("vod_catalog").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("started_at ASC", "external_id ASC").
		Limit(1)
	if src := strings.TrimSpace(sourceName); src != "" {
		q = q.Where(sq.Eq{"source_name": src})
	}
	e, err := scanVODCatalogEntry(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get vod_catalog by archive_id %s: %w", archiveID, err)
	}
	return &e, nil
}

// HasVODCatalogEntries reports whether vod_catalog contains at least one entry for any of sources
// within the optional [from, to) UTC window.
func (s *Store) HasVODCatalogEntries(ctx context.Context, sources []string, from, to *time.Time) (bool, error) {
	inner := sq.Select("1").From("vod_catalog")
	if norm := normalizeSourceList(sources, ""); len(norm) > 0 {
		inner = inner.Where(sq.Eq{"source_name": norm})
	}
	if from != nil && !from.IsZero() {
		inner = inner.Where(sq.GtOrEq{"started_at": from.UTC()})
	}
	if to != nil && !to.IsZero() {
		inner = inner.Where(sq.Lt{"started_at": to.UTC()})
	}
	var exists bool
	if err := s.QueryRow(ctx, ExistsQuery(inner)).Scan(&exists); err != nil {
		return false, fmt.Errorf("db: check vod_catalog entries for %v: %w", sources, err)
	}
	return exists, nil
}

func (s *Store) GetVODCatalogMap(ctx context.Context) (map[string]VODCatalogEntry, error) {
	q := Psql.Select(vodCatalogColumns...).From("vod_catalog")
	entries, err := CollectRows(ctx, s, q, scanVODCatalogEntry)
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
	if sources := normalizeSourceList(f.Sources, f.Source); len(sources) > 0 {
		b = b.Where(sq.Eq{"c.source_name": sources})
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
			b = b.Where(sq.Expr(vodCatalogMissingConditionSQL))
		case "archived":
			b = b.Where(sq.Expr(vodCatalogArchivedConditionSQL))
		case "ready":
			b = b.Where(sq.Eq{"c.disposition": VODCatalogDispositionActive, "a.status": StatusReady})
		case "importing":
			b = b.Where(sq.Eq{
				"c.disposition": VODCatalogDispositionActive,
				"a.status":      []string{StatusImporting, StatusRecorded, StatusTranscoding, StatusRecording},
			})
		case "failed":
			b = b.Where(sq.Eq{"c.disposition": VODCatalogDispositionActive, "a.status": StatusFailed})
		case VODCatalogDispositionSuperseded:
			b = b.Where(sq.Eq{"c.disposition": VODCatalogDispositionSuperseded})
		case VODCatalogDispositionFragment:
			b = b.Where(sq.Eq{"c.disposition": VODCatalogDispositionFragment})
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

	res := &VODCatalogListResult{
		Page:    page,
		PerPage: perPage,
	}

	stateTotalExpr := "COUNT(*)"
	switch strings.ToLower(strings.TrimSpace(filter.State)) {
	case "missing":
		stateTotalExpr = "COUNT(*) FILTER (WHERE " + vodCatalogMissingConditionSQL + ")"
	case "archived":
		stateTotalExpr = "COUNT(*) FILTER (WHERE " + vodCatalogArchivedConditionSQL + ")"
	case "ready":
		stateTotalExpr = "COUNT(*) FILTER (WHERE c.disposition = 'active' AND a.status = 'ready')"
	case "importing":
		stateTotalExpr = "COUNT(*) FILTER (WHERE c.disposition = 'active' AND a.status IN ('importing', 'recorded', 'transcoding', 'recording'))"
	case "failed":
		stateTotalExpr = "COUNT(*) FILTER (WHERE c.disposition = 'active' AND a.status = 'failed')"
	case VODCatalogDispositionSuperseded:
		stateTotalExpr = "COUNT(*) FILTER (WHERE c.disposition = 'superseded')"
	case VODCatalogDispositionFragment:
		stateTotalExpr = "COUNT(*) FILTER (WHERE c.disposition = 'fragment')"
	}

	summaryQ := applyVODCatalogFilter(
		Psql.Select(
			"COUNT(*)",
			"COUNT(*) FILTER (WHERE "+vodCatalogMissingConditionSQL+")",
			"COUNT(*) FILTER (WHERE "+vodCatalogArchivedConditionSQL+")",
			"MAX(c.updated_at)",
			stateTotalExpr,
		).From("vod_catalog c").LeftJoin("archives a ON a.id = c.archive_id"),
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
	rowsQ := applyVODCatalogFilter(
		Psql.Select(vodCatalogRowSelectColumns()...).
			From("vod_catalog c").
			LeftJoin("archives a ON a.id = c.archive_id"),
		filter, true,
	).OrderBy(orderBy...).
		Limit(uint64(perPage)).
		Offset(uint64((page - 1) * perPage))

	items, err := CollectRows(ctx, s, rowsQ, scanVODCatalogRow)
	if err != nil {
		return nil, fmt.Errorf("db: list vod_catalog rows: %w", err)
	}
	res.Items = items
	return res, nil
}

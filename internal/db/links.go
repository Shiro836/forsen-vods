package db

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const archiveLinkSelectColumns = `
	id, archive_id, kind, source, youtube_id, url, title,
	channel_name, channel_url, tag, thumbnail_key,
	start_ms, end_ms, watched_ms, yt_duration_ms, yt_start_sec,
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
		&l.Tag,
		&l.ThumbnailKey,
		&l.StartMS,
		&l.EndMS,
		&l.WatchedMS,
		&l.YTDurationMS,
		&l.YTStartSec,
		&l.CreatedBy,
		&l.CreatedAt,
		&l.UpdatedAt,
	)
	if err != nil {
		return nil, mapNotFound(err)
	}
	return &l, nil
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
		exIdx      int
		inIdx      int
		overlaps   bool
		overlapMS  int64
		startDiff  int64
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

	rows, err := tx.Query(ctx, `
		SELECT `+archiveLinkSelectColumns+`
		FROM archive_links
		WHERE archive_id = $1 AND source = $2
		ORDER BY start_ms ASC, created_at ASC
		FOR UPDATE
	`, archiveID, LinkSourceAuto)
	if err != nil {
		return fmt.Errorf("db: lock existing auto links for archive %s: %w", archiveID, err)
	}
	var existing []ArchiveLink
	for rows.Next() {
		l, scanErr := scanArchiveLink(rows)
		if scanErr != nil {
			rows.Close()
			return fmt.Errorf("db: scan existing auto link for archive %s: %w", archiveID, scanErr)
		}
		existing = append(existing, *l)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("db: iterate existing auto links for archive %s: %w", archiveID, err)
	}

	updates, inserts, deleteIDs := matchAutoLinks(existing, links)

	if len(deleteIDs) > 0 {
		if _, err := tx.Exec(ctx, `
			DELETE FROM archive_links
			WHERE id = ANY($1::uuid[])
		`, deleteIDs); err != nil {
			return fmt.Errorf("db: delete obsolete auto links for archive %s: %w", archiveID, err)
		}
	}

	for _, u := range updates {
		l := u.incoming
		if _, err := tx.Exec(ctx, `
			UPDATE archive_links
			SET kind = $2,
			    youtube_id = $3,
			    url = $4,
			    title = $5,
			    channel_name = $6,
			    channel_url = $7,
			    tag = $8,
			    thumbnail_key = $9,
			    start_ms = $10,
			    end_ms = $11,
			    watched_ms = $12,
			    yt_duration_ms = $13,
			    yt_start_sec = $14,
			    created_by = $15,
			    updated_at = NOW()
			WHERE id = $1
		`,
			u.existingID, l.Kind, l.YouTubeID, l.URL, l.Title,
			l.ChannelName, l.ChannelURL, l.Tag, l.ThumbnailKey,
			l.StartMS, l.EndMS, l.WatchedMS, l.YTDurationMS, l.YTStartSec,
			l.CreatedBy,
		); err != nil {
			return fmt.Errorf("db: update matched auto archive link %s for archive %s: %w", u.existingID, archiveID, err)
		}
	}

	for _, l := range inserts {
		if _, err := tx.Exec(ctx, `
			INSERT INTO archive_links (
				archive_id, kind, source, youtube_id, url, title,
				channel_name, channel_url, tag, thumbnail_key,
				start_ms, end_ms, watched_ms, yt_duration_ms, yt_start_sec,
				created_by
			) VALUES (
				$1, $2, $3, $4, $5, $6,
				$7, $8, $9, $10,
				$11, $12, $13, $14, $15,
				$16
			)
		`,
			archiveID, l.Kind, LinkSourceAuto, l.YouTubeID, l.URL, l.Title,
			l.ChannelName, l.ChannelURL, l.Tag, l.ThumbnailKey,
			l.StartMS, l.EndMS, l.WatchedMS, l.YTDurationMS, l.YTStartSec,
			l.CreatedBy,
		); err != nil {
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

	query := `
		INSERT INTO archive_links (
			archive_id, kind, source, youtube_id, url, title,
			channel_name, channel_url, tag, thumbnail_key,
			start_ms, end_ms, watched_ms, yt_duration_ms, yt_start_sec,
			created_by
		) VALUES (
			$1, $2, $3, $4, $5, $6,
			$7, $8, $9, $10,
			$11, $12, $13, $14, $15,
			$16
		)
		RETURNING ` + archiveLinkSelectColumns

	out, err := scanArchiveLink(s.pool.QueryRow(ctx, query,
		link.ArchiveID, link.Kind, link.Source, link.YouTubeID, link.URL, link.Title,
		link.ChannelName, link.ChannelURL, link.Tag, link.ThumbnailKey,
		link.StartMS, link.EndMS, link.WatchedMS, link.YTDurationMS, link.YTStartSec,
		link.CreatedBy,
	))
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
	query := `
		UPDATE archive_links
		SET end_ms = GREATEST(end_ms, $2),
		    watched_ms = GREATEST(watched_ms, $3),
		    yt_start_sec = CASE WHEN yt_start_sec = 0 AND $4 > 0 THEN $4 ELSE yt_start_sec END,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING ` + archiveLinkSelectColumns
	out, err := scanArchiveLink(s.pool.QueryRow(ctx, query, id, endMS, watchedMS, ytStartSec))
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

	query := `
		UPDATE archive_links
		SET youtube_id = $2,
		    url = $3,
		    title = $4,
		    channel_name = $5,
		    channel_url = $6,
		    thumbnail_key = CASE WHEN $7 <> '' THEN $7 ELSE thumbnail_key END,
		    start_ms = $8,
		    end_ms = $9,
		    watched_ms = $10,
		    yt_duration_ms = $11,
		    yt_start_sec = $12,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING ` + archiveLinkSelectColumns
	out, err := scanArchiveLink(s.pool.QueryRow(ctx, query,
		link.ID,
		strings.TrimSpace(link.YouTubeID),
		strings.TrimSpace(link.URL),
		strings.TrimSpace(link.Title),
		strings.TrimSpace(link.ChannelName),
		strings.TrimSpace(link.ChannelURL),
		strings.TrimSpace(link.ThumbnailKey),
		startMS,
		endMS,
		watchedMS,
		ytDurationMS,
		ytStartSec,
	))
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

	query := `
		UPDATE archive_links
		SET title = $2,
		    url = $3,
		    channel_name = $4,
		    channel_url = $5,
		    tag = $6,
		    start_ms = $7,
		    end_ms = $8,
		    watched_ms = $9,
		    yt_start_sec = $10,
		    thumbnail_key = CASE WHEN $11 THEN $12 ELSE thumbnail_key END,
		    updated_at = NOW()
		WHERE id = $1
		RETURNING ` + archiveLinkSelectColumns

	out, err := scanArchiveLink(s.pool.QueryRow(ctx, query,
		id,
		strings.TrimSpace(p.Title),
		strings.TrimSpace(p.URL),
		strings.TrimSpace(p.ChannelName),
		strings.TrimSpace(p.ChannelURL),
		strings.TrimSpace(p.Tag),
		p.StartMS,
		p.EndMS,
		watchedMS,
		ytStartSec,
		p.UpdateThumbnail,
		strings.TrimSpace(p.ThumbnailKey),
	))
	if err != nil {
		return nil, fmt.Errorf("db: update archive link %s: %w", id, err)
	}
	return out, nil
}

// GetArchiveLinkByID fetches a single archive link by UUID.
func (s *Store) GetArchiveLinkByID(ctx context.Context, id uuid.UUID) (*ArchiveLink, error) {
	query := `SELECT ` + archiveLinkSelectColumns + ` FROM archive_links WHERE id = $1`
	out, err := scanArchiveLink(s.pool.QueryRow(ctx, query, id))
	if err != nil {
		return nil, fmt.Errorf("db: get archive link %s: %w", id, err)
	}
	return out, nil
}

// DeleteArchiveLink removes an archive link by UUID.
func (s *Store) DeleteArchiveLink(ctx context.Context, id uuid.UUID) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM archive_links WHERE id = $1`, id)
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
	query := `
		SELECT ` + archiveLinkSelectColumns + `
		FROM archive_links
		WHERE archive_id = $1
		ORDER BY start_ms ASC, created_at ASC
	`
	rows, err := s.pool.Query(ctx, query, archiveID)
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

// ListLinksFeed returns a paginated global feed of archive links joined with parent VOD metadata,
// supporting case-insensitive search across link title, channel name, tag, YouTube ID, and VOD title.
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

	var (
		clauses []string
		args    []any
		argIdx  = 1
	)

	if q := strings.TrimSpace(filter.Query); q != "" {
		if ytID := extractYouTubeIDFromQuery(q); ytID != "" {
			clauses = append(clauses, fmt.Sprintf(
				`(l.youtube_id = $%d OR l.title ILIKE $%d OR l.channel_name ILIKE $%d OR l.tag ILIKE $%d OR l.youtube_id ILIKE $%d OR l.url ILIKE $%d OR a.title ILIKE $%d)`,
				argIdx, argIdx+1, argIdx+1, argIdx+1, argIdx+1, argIdx+1, argIdx+1,
			))
			args = append(args, ytID, "%"+q+"%")
			argIdx += 2
		} else {
			clauses = append(clauses, fmt.Sprintf(
				`(l.title ILIKE $%d OR l.channel_name ILIKE $%d OR l.tag ILIKE $%d OR l.youtube_id ILIKE $%d OR l.url ILIKE $%d OR a.title ILIKE $%d)`,
				argIdx, argIdx, argIdx, argIdx, argIdx, argIdx,
			))
			args = append(args, "%"+q+"%")
			argIdx++
		}
	}
	if kind := strings.TrimSpace(filter.Kind); kind != "" {
		clauses = append(clauses, fmt.Sprintf(`l.kind = $%d`, argIdx))
		args = append(args, kind)
		argIdx++
	}
	if filter.ArchiveID != nil {
		clauses = append(clauses, fmt.Sprintf(`l.archive_id = $%d`, argIdx))
		args = append(args, *filter.ArchiveID)
		argIdx++
	}

	whereSQL := ""
	if len(clauses) > 0 {
		whereSQL = "WHERE " + strings.Join(clauses, " AND ")
	}

	var totalCount int
	countSQL := `
		SELECT COUNT(*)
		FROM archive_links l
		JOIN archives a ON a.id = l.archive_id
		` + whereSQL
	if err := s.pool.QueryRow(ctx, countSQL, args...).Scan(&totalCount); err != nil {
		return nil, fmt.Errorf("db: count links feed: %w", err)
	}

	totalPages := 0
	if totalCount > 0 {
		totalPages = (totalCount + perPage - 1) / perPage
	}

	offset := (page - 1) * perPage
	listArgs := append(append([]any{}, args...), perPage, offset)
	listSQL := fmt.Sprintf(`
		SELECT %s, a.title, a.started_at, a.status
		FROM archive_links l
		JOIN archives a ON a.id = l.archive_id
		%s
		ORDER BY a.started_at DESC, l.start_ms ASC
		LIMIT $%d OFFSET $%d
	`, prefixColumns("l", archiveLinkSelectColumns), whereSQL, argIdx, argIdx+1)

	rows, err := s.pool.Query(ctx, listSQL, listArgs...)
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
			&item.Tag,
			&item.ThumbnailKey,
			&item.StartMS,
			&item.EndMS,
			&item.WatchedMS,
			&item.YTDurationMS,
			&item.YTStartSec,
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

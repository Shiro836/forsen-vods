package db

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// UpsertGame inserts or updates a Twitch game metadata cache record.
func (s *Store) UpsertGame(ctx context.Context, g Game) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO games (game_id, name, box_art_url, igdb_id, updated_at)
		VALUES ($1, $2, $3, $4, NOW())
		ON CONFLICT (game_id) DO UPDATE
		SET name = EXCLUDED.name,
		    box_art_url = EXCLUDED.box_art_url,
		    igdb_id = EXCLUDED.igdb_id,
		    updated_at = NOW()
	`, g.GameID, g.Name, g.BoxArtURL, g.IGDBID)
	if err != nil {
		return fmt.Errorf("db: upsert game %s: %w", g.GameID, err)
	}
	return nil
}

// GetGame retrieves a cached Twitch game by game_id.
func (s *Store) GetGame(ctx context.Context, gameID string) (*Game, error) {
	var g Game
	err := s.pool.QueryRow(ctx, `
		SELECT game_id, name, box_art_url, igdb_id, updated_at
		FROM games
		WHERE game_id = $1
	`, gameID).Scan(&g.GameID, &g.Name, &g.BoxArtURL, &g.IGDBID, &g.UpdatedAt)
	if err != nil {
		return nil, fmt.Errorf("db: get game %s: %w", gameID, mapNotFound(err))
	}
	return &g, nil
}

// InsertChapterAndClosePrevious atomically closes the duration of the immediately
// preceding chapter for the same archive (if any) and inserts or updates the new chapter.
func (s *Store) InsertChapterAndClosePrevious(ctx context.Context, ch ArchiveChapter) (*ArchiveChapter, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("db: insert chapter begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var prevID int64
	var prevOffsetMS int64
	err = tx.QueryRow(ctx, `
		SELECT id, offset_ms
		FROM archive_chapters
		WHERE archive_id = $1 AND offset_ms < $2
		ORDER BY offset_ms DESC
		LIMIT 1
		FOR UPDATE
	`, ch.ArchiveID, ch.OffsetMS).Scan(&prevID, &prevOffsetMS)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("db: find previous chapter for archive %s: %w", ch.ArchiveID, err)
	}
	if err == nil {
		durMS := ch.OffsetMS - prevOffsetMS
		if durMS < 0 {
			durMS = 0
		}
		if _, err := tx.Exec(ctx, `
			UPDATE archive_chapters
			SET duration_ms = $2
			WHERE id = $1
		`, prevID, durMS); err != nil {
			return nil, fmt.Errorf("db: close previous chapter %d: %w", prevID, err)
		}
	}

	var out ArchiveChapter
	err = tx.QueryRow(ctx, `
		INSERT INTO archive_chapters (archive_id, offset_ms, duration_ms, game_id, game_name, title, box_art_url)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (archive_id, offset_ms) DO UPDATE
		SET duration_ms = EXCLUDED.duration_ms,
		    game_id = EXCLUDED.game_id,
		    game_name = EXCLUDED.game_name,
		    title = EXCLUDED.title,
		    box_art_url = EXCLUDED.box_art_url
		RETURNING id, archive_id, offset_ms, duration_ms, game_id, game_name, title, box_art_url, created_at
	`, ch.ArchiveID, ch.OffsetMS, ch.DurationMS, ch.GameID, ch.GameName, ch.Title, ch.BoxArtURL).Scan(
		&out.ID, &out.ArchiveID, &out.OffsetMS, &out.DurationMS,
		&out.GameID, &out.GameName, &out.Title, &out.BoxArtURL, &out.CreatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("db: insert chapter for archive %s: %w", ch.ArchiveID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("db: insert chapter commit tx: %w", err)
	}
	return &out, nil
}

// InsertChapterIfAbsent inserts a chapter if no chapter already exists at (archive_id, offset_ms).
// Returns true if a new row was inserted, or false if a chapter at that offset already existed.
func (s *Store) InsertChapterIfAbsent(ctx context.Context, ch ArchiveChapter) (bool, error) {
	tag, err := s.pool.Exec(ctx, `
		INSERT INTO archive_chapters (archive_id, offset_ms, duration_ms, game_id, game_name, title, box_art_url)
		VALUES ($1, $2, $3, $4, $5, $6, $7)
		ON CONFLICT (archive_id, offset_ms) DO NOTHING
	`, ch.ArchiveID, ch.OffsetMS, ch.DurationMS, ch.GameID, ch.GameName, ch.Title, ch.BoxArtURL)
	if err != nil {
		return false, fmt.Errorf("db: insert chapter if absent for archive %s offset=%d: %w", ch.ArchiveID, ch.OffsetMS, err)
	}
	return tag.RowsAffected() > 0, nil
}

// ComputeShiftedOffset applies all incremental OffsetShifts whose PreStitchOffsetMS
// is <= offsetMS, clamping the result to >= 0.
func ComputeShiftedOffset(offsetMS int64, shifts []OffsetShift) int64 {
	var delta int64
	for _, sh := range shifts {
		if sh.DeltaMS == 0 {
			continue
		}
		if offsetMS >= sh.PreStitchOffsetMS {
			delta += sh.DeltaMS
		}
	}
	shifted := offsetMS + delta
	if shifted < 0 {
		return 0
	}
	return shifted
}

// ShiftArchiveTimelineOffsets atomically shifts offsets across archive_chapters,
// archive_viewer_samples, and archive_links (both start_ms and end_ms) for both
// prefix and mid-stream gaps inside a single transaction.
// Uses a two-phase disjoint staging shift on tables with UNIQUE/PRIMARY KEY on
// (archive_id, offset_ms) so PostgreSQL never hits mid-statement collisions.
func (s *Store) ShiftArchiveTimelineOffsets(ctx context.Context, archiveID uuid.UUID, shifts []OffsetShift) error {
	var totalAbsDelta int64
	activeShifts := make([]OffsetShift, 0, len(shifts))
	for _, sh := range shifts {
		if sh.DeltaMS == 0 {
			continue
		}
		activeShifts = append(activeShifts, sh)
		if sh.DeltaMS < 0 {
			totalAbsDelta += -sh.DeltaMS
		} else {
			totalAbsDelta += sh.DeltaMS
		}
	}
	if len(activeShifts) == 0 {
		return nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: shift archive timeline offsets begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// 1. Shift archive_chapters
	chRows, err := tx.Query(ctx, `
		SELECT id, offset_ms
		FROM archive_chapters
		WHERE archive_id = $1
		ORDER BY offset_ms ASC
		FOR UPDATE
	`, archiveID)
	if err != nil {
		return fmt.Errorf("db: lock archive chapters for shift %s: %w", archiveID, err)
	}
	var (
		chIDs        []int64
		chNewOffsets []int64
		maxChOffset  int64
	)
	for chRows.Next() {
		var id, off int64
		if err := chRows.Scan(&id, &off); err != nil {
			chRows.Close()
			return fmt.Errorf("db: scan chapter offset for shift %s: %w", archiveID, err)
		}
		if off > maxChOffset {
			maxChOffset = off
		}
		chIDs = append(chIDs, id)
		chNewOffsets = append(chNewOffsets, ComputeShiftedOffset(off, activeShifts))
	}
	chRows.Close()
	if err := chRows.Err(); err != nil {
		return fmt.Errorf("db: iterate chapter offsets for shift %s: %w", archiveID, err)
	}
	if len(chIDs) > 0 {
		chStage := maxChOffset + totalAbsDelta + 1
		if _, err := tx.Exec(ctx, `
			UPDATE archive_chapters
			SET offset_ms = offset_ms + $2
			WHERE archive_id = $1
		`, archiveID, chStage); err != nil {
			return fmt.Errorf("db: stage chapter offset shift for archive %s: %w", archiveID, err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE archive_chapters AS c
			SET offset_ms = v.new_offset
			FROM unnest($1::bigint[], $2::bigint[]) AS v(id, new_offset)
			WHERE c.id = v.id
		`, chIDs, chNewOffsets); err != nil {
			return fmt.Errorf("db: apply chapter offset shift for archive %s: %w", archiveID, err)
		}
	}

	// 2. Shift archive_viewer_samples
	vsRows, err := tx.Query(ctx, `
		SELECT offset_ms
		FROM archive_viewer_samples
		WHERE archive_id = $1
		ORDER BY offset_ms ASC
		FOR UPDATE
	`, archiveID)
	if err != nil {
		return fmt.Errorf("db: lock viewer samples for shift %s: %w", archiveID, err)
	}
	var (
		vsOldOffsets []int64
		vsNewOffsets []int64
		maxVSOffset  int64
	)
	for vsRows.Next() {
		var off int64
		if err := vsRows.Scan(&off); err != nil {
			vsRows.Close()
			return fmt.Errorf("db: scan viewer sample offset for shift %s: %w", archiveID, err)
		}
		if off > maxVSOffset {
			maxVSOffset = off
		}
		vsOldOffsets = append(vsOldOffsets, off)
		vsNewOffsets = append(vsNewOffsets, ComputeShiftedOffset(off, activeShifts))
	}
	vsRows.Close()
	if err := vsRows.Err(); err != nil {
		return fmt.Errorf("db: iterate viewer sample offsets for shift %s: %w", archiveID, err)
	}
	if len(vsOldOffsets) > 0 {
		vsStage := maxVSOffset + totalAbsDelta + 1
		stagedOffsets := make([]int64, len(vsOldOffsets))
		for i, off := range vsOldOffsets {
			stagedOffsets[i] = off + vsStage
		}
		if _, err := tx.Exec(ctx, `
			UPDATE archive_viewer_samples
			SET offset_ms = offset_ms + $2
			WHERE archive_id = $1
		`, archiveID, vsStage); err != nil {
			return fmt.Errorf("db: stage viewer sample offset shift for archive %s: %w", archiveID, err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE archive_viewer_samples AS s
			SET offset_ms = v.new_offset
			FROM unnest($2::bigint[], $3::bigint[]) AS v(staged_offset, new_offset)
			WHERE s.archive_id = $1
			  AND s.offset_ms = v.staged_offset
		`, archiveID, stagedOffsets, vsNewOffsets); err != nil {
			return fmt.Errorf("db: apply viewer sample offset shift for archive %s: %w", archiveID, err)
		}
	}

	// 3. Shift archive_links (both start_ms and end_ms)
	linkRows, err := tx.Query(ctx, `
		SELECT id, start_ms, end_ms
		FROM archive_links
		WHERE archive_id = $1
		FOR UPDATE
	`, archiveID)
	if err != nil {
		return fmt.Errorf("db: lock archive links for shift %s: %w", archiveID, err)
	}
	var (
		linkIDs    []uuid.UUID
		linkStarts []int64
		linkEnds   []int64
	)
	for linkRows.Next() {
		var (
			id              uuid.UUID
			startMS, endMS  int64
		)
		if err := linkRows.Scan(&id, &startMS, &endMS); err != nil {
			linkRows.Close()
			return fmt.Errorf("db: scan archive link for shift %s: %w", archiveID, err)
		}
		newStart := ComputeShiftedOffset(startMS, activeShifts)
		newEnd := ComputeShiftedOffset(endMS, activeShifts)
		if newEnd < newStart {
			newEnd = newStart
		}
		linkIDs = append(linkIDs, id)
		linkStarts = append(linkStarts, newStart)
		linkEnds = append(linkEnds, newEnd)
	}
	linkRows.Close()
	if err := linkRows.Err(); err != nil {
		return fmt.Errorf("db: iterate archive links for shift %s: %w", archiveID, err)
	}
	if len(linkIDs) > 0 {
		if _, err := tx.Exec(ctx, `
			UPDATE archive_links AS l
			SET start_ms = v.new_start,
			    end_ms = v.new_end,
			    updated_at = NOW()
			FROM unnest($1::uuid[], $2::bigint[], $3::bigint[]) AS v(id, new_start, new_end)
			WHERE l.id = v.id
		`, linkIDs, linkStarts, linkEnds); err != nil {
			return fmt.Errorf("db: apply archive link offset shift for archive %s: %w", archiveID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: shift archive timeline offsets commit tx: %w", err)
	}
	return nil
}

// ReplaceArchiveChapters atomically replaces all chapters for an archive (used by VOD backfill).
func (s *Store) ReplaceArchiveChapters(ctx context.Context, archiveID uuid.UUID, chapters []ArchiveChapter) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: replace chapters begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `DELETE FROM archive_chapters WHERE archive_id = $1`, archiveID); err != nil {
		return fmt.Errorf("db: delete existing chapters for archive %s: %w", archiveID, err)
	}

	for _, ch := range chapters {
		if _, err := tx.Exec(ctx, `
			INSERT INTO archive_chapters (archive_id, offset_ms, duration_ms, game_id, game_name, title, box_art_url)
			VALUES ($1, $2, $3, $4, $5, $6, $7)
			ON CONFLICT (archive_id, offset_ms) DO UPDATE
			SET duration_ms = EXCLUDED.duration_ms,
			    game_id = EXCLUDED.game_id,
			    game_name = EXCLUDED.game_name,
			    title = EXCLUDED.title,
			    box_art_url = EXCLUDED.box_art_url
		`, archiveID, ch.OffsetMS, ch.DurationMS, ch.GameID, ch.GameName, ch.Title, ch.BoxArtURL); err != nil {
			return fmt.Errorf("db: insert backfill chapter offset=%d for archive %s: %w", ch.OffsetMS, archiveID, err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: replace chapters commit tx: %w", err)
	}
	return nil
}

// ListChapters returns all chapters for an archive ordered by offset_ms ascending.
func (s *Store) ListChapters(ctx context.Context, archiveID uuid.UUID) ([]ArchiveChapter, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT id, archive_id, offset_ms, duration_ms, game_id, game_name, title, box_art_url, created_at
		FROM archive_chapters
		WHERE archive_id = $1
		ORDER BY offset_ms ASC
	`, archiveID)
	if err != nil {
		return nil, fmt.Errorf("db: list chapters for archive %s: %w", archiveID, err)
	}
	defer rows.Close()

	var out []ArchiveChapter
	for rows.Next() {
		var ch ArchiveChapter
		if err := rows.Scan(
			&ch.ID, &ch.ArchiveID, &ch.OffsetMS, &ch.DurationMS,
			&ch.GameID, &ch.GameName, &ch.Title, &ch.BoxArtURL, &ch.CreatedAt,
		); err != nil {
			return nil, fmt.Errorf("db: scan chapter: %w", err)
		}
		out = append(out, ch)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate chapters: %w", err)
	}
	return out, nil
}

// InsertViewerSample upserts a viewer count sample at the given archive offset.
func (s *Store) InsertViewerSample(ctx context.Context, sample ViewerSample) error {
	_, err := s.pool.Exec(ctx, `
		INSERT INTO archive_viewer_samples (archive_id, offset_ms, viewer_count)
		VALUES ($1, $2, $3)
		ON CONFLICT (archive_id, offset_ms) DO UPDATE
		SET viewer_count = EXCLUDED.viewer_count
	`, sample.ArchiveID, sample.OffsetMS, sample.ViewerCount)
	if err != nil {
		return fmt.Errorf("db: insert viewer sample for archive %s: %w", sample.ArchiveID, err)
	}
	return nil
}

// ListViewerSamples returns time-series viewer samples for an archive ordered by offset_ms ascending.
func (s *Store) ListViewerSamples(ctx context.Context, archiveID uuid.UUID) ([]ViewerSample, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT archive_id, offset_ms, viewer_count
		FROM archive_viewer_samples
		WHERE archive_id = $1
		ORDER BY offset_ms ASC
	`, archiveID)
	if err != nil {
		return nil, fmt.Errorf("db: list viewer samples for archive %s: %w", archiveID, err)
	}
	defer rows.Close()

	var out []ViewerSample
	for rows.Next() {
		var vs ViewerSample
		if err := rows.Scan(&vs.ArchiveID, &vs.OffsetMS, &vs.ViewerCount); err != nil {
			return nil, fmt.Errorf("db: scan viewer sample: %w", err)
		}
		out = append(out, vs)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate viewer samples: %w", err)
	}
	return out, nil
}

// GetViewerSampleStats returns the peak and rounded average viewer counts for an archive.
func (s *Store) GetViewerSampleStats(ctx context.Context, archiveID uuid.UUID) (peak int, avg int, err error) {
	if err := s.pool.QueryRow(ctx, `
		SELECT
			COALESCE(MAX(viewer_count), 0)::int,
			COALESCE(ROUND(AVG(viewer_count)), 0)::int
		FROM archive_viewer_samples
		WHERE archive_id = $1
	`, archiveID).Scan(&peak, &avg); err != nil {
		return 0, 0, fmt.Errorf("db: get viewer sample stats for archive %s: %w", archiveID, err)
	}
	return peak, avg, nil
}

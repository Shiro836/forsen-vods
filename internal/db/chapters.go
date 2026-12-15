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

// ShiftArchiveOffsets atomically shifts offset_ms for all archive_chapters and
// archive_viewer_samples belonging to archiveID by deltaMS inside a single transaction.
// Uses a two-phase disjoint shift so PostgreSQL UNIQUE/PRIMARY KEY checks on
// (archive_id, offset_ms) never collide mid-statement while preserving offset_ms >= 0.
func (s *Store) ShiftArchiveOffsets(ctx context.Context, archiveID uuid.UUID, deltaMS int64) error {
	if deltaMS == 0 {
		return nil
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: shift archive offsets begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	absDelta := deltaMS
	if absDelta < 0 {
		absDelta = -absDelta
	}

	var maxChapterOffset int64
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(offset_ms), 0)
		FROM archive_chapters
		WHERE archive_id = $1
	`, archiveID).Scan(&maxChapterOffset); err != nil {
		return fmt.Errorf("db: read max chapter offset for archive %s: %w", archiveID, err)
	}
	chapterStage := maxChapterOffset + absDelta + 1
	if _, err := tx.Exec(ctx, `
		UPDATE archive_chapters
		SET offset_ms = offset_ms + $2
		WHERE archive_id = $1
	`, archiveID, chapterStage); err != nil {
		return fmt.Errorf("db: stage chapter offset shift for archive %s: %w", archiveID, err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE archive_chapters
		SET offset_ms = offset_ms - $2
		WHERE archive_id = $1
	`, archiveID, chapterStage-deltaMS); err != nil {
		return fmt.Errorf("db: apply chapter offset shift for archive %s: %w", archiveID, err)
	}

	var maxSampleOffset int64
	if err := tx.QueryRow(ctx, `
		SELECT COALESCE(MAX(offset_ms), 0)
		FROM archive_viewer_samples
		WHERE archive_id = $1
	`, archiveID).Scan(&maxSampleOffset); err != nil {
		return fmt.Errorf("db: read max viewer sample offset for archive %s: %w", archiveID, err)
	}
	sampleStage := maxSampleOffset + absDelta + 1
	if _, err := tx.Exec(ctx, `
		UPDATE archive_viewer_samples
		SET offset_ms = offset_ms + $2
		WHERE archive_id = $1
	`, archiveID, sampleStage); err != nil {
		return fmt.Errorf("db: stage viewer sample offset shift for archive %s: %w", archiveID, err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE archive_viewer_samples
		SET offset_ms = offset_ms - $2
		WHERE archive_id = $1
	`, archiveID, sampleStage-deltaMS); err != nil {
		return fmt.Errorf("db: apply viewer sample offset shift for archive %s: %w", archiveID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: shift archive offsets commit tx: %w", err)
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

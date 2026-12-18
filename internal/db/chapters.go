package db

import (
	"context"
	"errors"
	"fmt"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// UpsertGame inserts or updates a Twitch game metadata cache record.
func (s *Store) UpsertGame(ctx context.Context, g Game) error {
	q := psql.Insert("games").
		Columns("game_id", "name", "box_art_url", "igdb_id", "updated_at").
		Values(g.GameID, g.Name, g.BoxArtURL, g.IGDBID, sq.Expr("NOW()")).
		Suffix(`ON CONFLICT (game_id) DO UPDATE
		SET name = EXCLUDED.name,
		    box_art_url = EXCLUDED.box_art_url,
		    igdb_id = EXCLUDED.igdb_id,
		    updated_at = NOW()`)
	if _, err := execSQL(ctx, s.pool, q); err != nil {
		return fmt.Errorf("db: upsert game %s: %w", g.GameID, err)
	}
	return nil
}

// GetGame retrieves a cached Twitch game by game_id.
func (s *Store) GetGame(ctx context.Context, gameID string) (*Game, error) {
	var g Game
	q := psql.Select("game_id", "name", "box_art_url", "igdb_id", "updated_at").
		From("games").
		Where(sq.Eq{"game_id": gameID})
	if err := queryRowSQL(ctx, s.pool, q).Scan(&g.GameID, &g.Name, &g.BoxArtURL, &g.IGDBID, &g.UpdatedAt); err != nil {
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
	prevQ := psql.Select("id", "offset_ms").
		From("archive_chapters").
		Where(sq.Eq{"archive_id": ch.ArchiveID}).
		Where(sq.Lt{"offset_ms": ch.OffsetMS}).
		OrderBy("offset_ms DESC").
		Limit(1).
		Suffix("FOR UPDATE")
	err = queryRowSQL(ctx, tx, prevQ).Scan(&prevID, &prevOffsetMS)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, fmt.Errorf("db: find previous chapter for archive %s: %w", ch.ArchiveID, err)
	}
	if err == nil {
		durMS := ch.OffsetMS - prevOffsetMS
		if durMS < 0 {
			durMS = 0
		}
		updPrevQ := psql.Update("archive_chapters").
			Set("duration_ms", durMS).
			Where(sq.Eq{"id": prevID})
		if _, err := execSQL(ctx, tx, updPrevQ); err != nil {
			return nil, fmt.Errorf("db: close previous chapter %d: %w", prevID, err)
		}
	}

	var out ArchiveChapter
	insQ := psql.Insert("archive_chapters").
		Columns("archive_id", "offset_ms", "duration_ms", "game_id", "game_name", "title", "box_art_url").
		Values(ch.ArchiveID, ch.OffsetMS, ch.DurationMS, ch.GameID, ch.GameName, ch.Title, ch.BoxArtURL).
		Suffix(`ON CONFLICT (archive_id, offset_ms) DO UPDATE
		SET duration_ms = EXCLUDED.duration_ms,
		    game_id = EXCLUDED.game_id,
		    game_name = EXCLUDED.game_name,
		    title = EXCLUDED.title,
		    box_art_url = EXCLUDED.box_art_url
		RETURNING id, archive_id, offset_ms, duration_ms, game_id, game_name, title, box_art_url, created_at`)
	if err := queryRowSQL(ctx, tx, insQ).Scan(
		&out.ID, &out.ArchiveID, &out.OffsetMS, &out.DurationMS,
		&out.GameID, &out.GameName, &out.Title, &out.BoxArtURL, &out.CreatedAt,
	); err != nil {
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
	q := psql.Insert("archive_chapters").
		Columns("archive_id", "offset_ms", "duration_ms", "game_id", "game_name", "title", "box_art_url").
		Values(ch.ArchiveID, ch.OffsetMS, ch.DurationMS, ch.GameID, ch.GameName, ch.Title, ch.BoxArtURL).
		Suffix("ON CONFLICT (archive_id, offset_ms) DO NOTHING")
	tag, err := execSQL(ctx, s.pool, q)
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
	chRows, err := querySQL(ctx, tx, psql.Select("id", "offset_ms").
		From("archive_chapters").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("offset_ms ASC").
		Suffix("FOR UPDATE"))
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
		if _, err := execSQL(ctx, tx, psql.Update("archive_chapters").
			Set("offset_ms", sq.Expr("offset_ms + ?", chStage)).
			Where(sq.Eq{"archive_id": archiveID})); err != nil {
			return fmt.Errorf("db: stage chapter offset shift for archive %s: %w", archiveID, err)
		}
		if _, err := execSQL(ctx, tx, psql.Update("archive_chapters AS c").
			Prefix("WITH v(id, new_offset) AS (SELECT * FROM unnest(?::bigint[], ?::bigint[]))", chIDs, chNewOffsets).
			Set("offset_ms", sq.Expr("v.new_offset")).
			From("v").
			Where("c.id = v.id")); err != nil {
			return fmt.Errorf("db: apply chapter offset shift for archive %s: %w", archiveID, err)
		}
	}

	// 2. Shift archive_viewer_samples
	vsRows, err := querySQL(ctx, tx, psql.Select("offset_ms").
		From("archive_viewer_samples").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("offset_ms ASC").
		Suffix("FOR UPDATE"))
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
		if _, err := execSQL(ctx, tx, psql.Update("archive_viewer_samples").
			Set("offset_ms", sq.Expr("offset_ms + ?", vsStage)).
			Where(sq.Eq{"archive_id": archiveID})); err != nil {
			return fmt.Errorf("db: stage viewer sample offset shift for archive %s: %w", archiveID, err)
		}
		if _, err := execSQL(ctx, tx, psql.Update("archive_viewer_samples AS s").
			Prefix("WITH v(staged_offset, new_offset) AS (SELECT * FROM unnest(?::bigint[], ?::bigint[]))", stagedOffsets, vsNewOffsets).
			Set("offset_ms", sq.Expr("v.new_offset")).
			From("v").
			Where(sq.Eq{"s.archive_id": archiveID}).
			Where("s.offset_ms = v.staged_offset")); err != nil {
			return fmt.Errorf("db: apply viewer sample offset shift for archive %s: %w", archiveID, err)
		}
	}

	// 3. Shift archive_links (both start_ms and end_ms)
	linkRows, err := querySQL(ctx, tx, psql.Select("id", "start_ms", "end_ms").
		From("archive_links").
		Where(sq.Eq{"archive_id": archiveID}).
		Suffix("FOR UPDATE"))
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
			id             uuid.UUID
			startMS, endMS int64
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
		if _, err := execSQL(ctx, tx, psql.Update("archive_links AS l").
			Prefix("WITH v(id, new_start, new_end) AS (SELECT * FROM unnest(?::uuid[], ?::bigint[], ?::bigint[]))", linkIDs, linkStarts, linkEnds).
			Set("start_ms", sq.Expr("v.new_start")).
			Set("end_ms", sq.Expr("v.new_end")).
			Set("updated_at", sq.Expr("NOW()")).
			From("v").
			Where("l.id = v.id")); err != nil {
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

	if _, err := execSQL(ctx, tx, psql.Delete("archive_chapters").Where(sq.Eq{"archive_id": archiveID})); err != nil {
		return fmt.Errorf("db: delete existing chapters for archive %s: %w", archiveID, err)
	}

	for _, ch := range chapters {
		q := psql.Insert("archive_chapters").
			Columns("archive_id", "offset_ms", "duration_ms", "game_id", "game_name", "title", "box_art_url").
			Values(archiveID, ch.OffsetMS, ch.DurationMS, ch.GameID, ch.GameName, ch.Title, ch.BoxArtURL).
			Suffix(`ON CONFLICT (archive_id, offset_ms) DO UPDATE
			SET duration_ms = EXCLUDED.duration_ms,
			    game_id = EXCLUDED.game_id,
			    game_name = EXCLUDED.game_name,
			    title = EXCLUDED.title,
			    box_art_url = EXCLUDED.box_art_url`)
		if _, err := execSQL(ctx, tx, q); err != nil {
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
	q := psql.Select("id", "archive_id", "offset_ms", "duration_ms", "game_id", "game_name", "title", "box_art_url", "created_at").
		From("archive_chapters").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("offset_ms ASC")
	rows, err := querySQL(ctx, s.pool, q)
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
	q := psql.Insert("archive_viewer_samples").
		Columns("archive_id", "offset_ms", "viewer_count").
		Values(sample.ArchiveID, sample.OffsetMS, sample.ViewerCount).
		Suffix(`ON CONFLICT (archive_id, offset_ms) DO UPDATE
		SET viewer_count = EXCLUDED.viewer_count`)
	if _, err := execSQL(ctx, s.pool, q); err != nil {
		return fmt.Errorf("db: insert viewer sample for archive %s: %w", sample.ArchiveID, err)
	}
	return nil
}

// ListViewerSamples returns time-series viewer samples for an archive ordered by offset_ms ascending.
func (s *Store) ListViewerSamples(ctx context.Context, archiveID uuid.UUID) ([]ViewerSample, error) {
	q := psql.Select("archive_id", "offset_ms", "viewer_count").
		From("archive_viewer_samples").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("offset_ms ASC")
	rows, err := querySQL(ctx, s.pool, q)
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
	q := psql.Select(
		"COALESCE(MAX(viewer_count), 0)::int",
		"COALESCE(ROUND(AVG(viewer_count)), 0)::int",
	).From("archive_viewer_samples").Where(sq.Eq{"archive_id": archiveID})
	if err := queryRowSQL(ctx, s.pool, q).Scan(&peak, &avg); err != nil {
		return 0, 0, fmt.Errorf("db: get viewer sample stats for archive %s: %w", archiveID, err)
	}
	return peak, avg, nil
}

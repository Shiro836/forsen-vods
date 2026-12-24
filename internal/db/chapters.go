package db

import (
	"context"
	"errors"
	"fmt"
	"strings"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/dbtx"
)

var (
	archiveChapterColumns = []string{
		"id", "archive_id", "offset_ms", "duration_ms", "game_id", "game_name", "title", "box_art_url", "created_at",
	}
	archiveChapterInsertColumns = []string{
		"archive_id", "offset_ms", "duration_ms", "game_id", "game_name", "title", "box_art_url",
	}
	archiveChapterUpsertConflict = OnConflictDoUpdate(
		[]string{"archive_id", "offset_ms"},
		"duration_ms = EXCLUDED.duration_ms",
		"game_id = EXCLUDED.game_id",
		"game_name = EXCLUDED.game_name",
		"title = EXCLUDED.title",
		"box_art_url = EXCLUDED.box_art_url",
	)
)

func scanArchiveChapter(row Row) (ArchiveChapter, error) {
	var ch ArchiveChapter
	err := row.Scan(
		&ch.ID, &ch.ArchiveID, &ch.OffsetMS, &ch.DurationMS,
		&ch.GameID, &ch.GameName, &ch.Title, &ch.BoxArtURL, &ch.CreatedAt,
	)
	return ch, err
}

func (s *Store) UpsertGame(ctx context.Context, g Game) error {
	q := Psql.Insert("games").
		Columns("game_id", "name", "box_art_url", "igdb_id", "updated_at").
		Values(g.GameID, g.Name, g.BoxArtURL, g.IGDBID, NowExpr).
		Suffix(OnConflictDoUpdate(
			[]string{"game_id"},
			"name = EXCLUDED.name",
			"box_art_url = EXCLUDED.box_art_url",
			"igdb_id = EXCLUDED.igdb_id",
			"updated_at = NOW()",
		))
	if _, err := s.Exec(ctx, q); err != nil {
		return fmt.Errorf("db: upsert game %s: %w", g.GameID, err)
	}
	return nil
}

func (s *Store) GetGame(ctx context.Context, gameID string) (*Game, error) {
	var g Game
	q := Psql.Select("game_id", "name", "box_art_url", "igdb_id", "updated_at").
		From("games").
		Where(sq.Eq{"game_id": gameID})
	if err := s.QueryRow(ctx, q).Scan(&g.GameID, &g.Name, &g.BoxArtURL, &g.IGDBID, &g.UpdatedAt); err != nil {
		return nil, fmt.Errorf("db: get game %s: %w", gameID, err)
	}
	return &g, nil
}

func (s *Store) InsertChapterAndClosePrevious(ctx context.Context, ch ArchiveChapter) (*ArchiveChapter, error) {
	return dbtx.Do(ctx, s, dbtx.ReadCommitted, func(ctx context.Context) (*ArchiveChapter, error) {
		var prevID, prevOffsetMS int64
		prevQ := Psql.Select("id", "offset_ms").
			From("archive_chapters").
			Where(sq.Eq{"archive_id": ch.ArchiveID}).
			Where(sq.Lt{"offset_ms": ch.OffsetMS}).
			OrderBy("offset_ms DESC").
			Limit(1).
			Suffix("FOR UPDATE")
		err := s.QueryRow(ctx, prevQ).Scan(&prevID, &prevOffsetMS)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, fmt.Errorf("db: find previous chapter for archive %s: %w", ch.ArchiveID, err)
		}
		if err == nil {
			durMS := max(int64(0), ch.OffsetMS-prevOffsetMS)
			updPrevQ := Psql.Update("archive_chapters").
				Set("duration_ms", durMS).
				Where(sq.Eq{"id": prevID})
			if _, err := s.Exec(ctx, updPrevQ); err != nil {
				return nil, fmt.Errorf("db: close previous chapter %d: %w", prevID, err)
			}
		}

		insQ := Psql.Insert("archive_chapters").
			Columns(archiveChapterInsertColumns...).
			Values(ch.ArchiveID, ch.OffsetMS, ch.DurationMS, ch.GameID, ch.GameName, ch.Title, ch.BoxArtURL).
			Suffix(archiveChapterUpsertConflict + " " + Returning(archiveChapterColumns...))
		out, err := scanArchiveChapter(s.QueryRow(ctx, insQ))
		if err != nil {
			return nil, fmt.Errorf("db: insert chapter for archive %s: %w", ch.ArchiveID, err)
		}
		return &out, nil
	})
}

func (s *Store) InsertChapterIfAbsent(ctx context.Context, ch ArchiveChapter) (bool, error) {
	q := Psql.Insert("archive_chapters").
		Columns(archiveChapterInsertColumns...).
		Values(ch.ArchiveID, ch.OffsetMS, ch.DurationMS, ch.GameID, ch.GameName, ch.Title, ch.BoxArtURL).
		Suffix(OnConflictDoNothing("archive_id", "offset_ms"))
	affected, err := s.Exec(ctx, q)
	if err != nil {
		return false, fmt.Errorf("db: insert chapter if absent for archive %s offset=%d: %w", ch.ArchiveID, ch.OffsetMS, err)
	}
	return affected > 0, nil
}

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
	return max(int64(0), offsetMS+delta)
}

// ShiftArchiveTimelineOffsets atomically shifts offsets across chapters, viewer samples,
// and links. Tables with UNIQUE/PK on (archive_id, offset_ms) use a two-phase disjoint
// staging shift so PostgreSQL never hits mid-statement uniqueness collisions.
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

	return dbtx.Execute(ctx, s, dbtx.ReadCommitted, func(ctx context.Context) error {
		if err := s.shiftChapterOffsets(ctx, archiveID, activeShifts, totalAbsDelta); err != nil {
			return err
		}
		if err := s.shiftViewerSampleOffsets(ctx, archiveID, activeShifts, totalAbsDelta); err != nil {
			return err
		}
		return s.shiftLinkOffsets(ctx, archiveID, activeShifts)
	})
}

func (s *Store) shiftChapterOffsets(ctx context.Context, archiveID uuid.UUID, shifts []OffsetShift, totalAbsDelta int64) error {
	type chOffset struct {
		id     int64
		offset int64
	}
	q := Psql.Select("id", "offset_ms").
		From("archive_chapters").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("offset_ms ASC").
		Suffix("FOR UPDATE")
	rows, err := CollectRows(ctx, s, q, func(r Row) (chOffset, error) {
		var row chOffset
		err := r.Scan(&row.id, &row.offset)
		return row, err
	})
	if err != nil {
		return fmt.Errorf("db: load archive chapters for shift %s: %w", archiveID, err)
	}
	if len(rows) == 0 {
		return nil
	}

	ids := make([]int64, len(rows))
	newOffsets := make([]int64, len(rows))
	var maxOffset int64
	for i, row := range rows {
		maxOffset = max(maxOffset, row.offset)
		ids[i] = row.id
		newOffsets[i] = ComputeShiftedOffset(row.offset, shifts)
	}

	stage := maxOffset + totalAbsDelta + 1
	stageQ := Psql.Update("archive_chapters").
		Set("offset_ms", sq.Expr("offset_ms + ?", stage)).
		Where(sq.Eq{"archive_id": archiveID})
	if _, err := s.Exec(ctx, stageQ); err != nil {
		return fmt.Errorf("db: stage chapter offset shift for archive %s: %w", archiveID, err)
	}

	applyQ := Psql.Update("archive_chapters AS c").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "id", PGType: "bigint[]", Values: ids},
			UnnestColumn{Name: "new_offset", PGType: "bigint[]", Values: newOffsets},
		)).
		Set("offset_ms", sq.Expr("v.new_offset")).
		From("v").
		Where("c.id = v.id")
	if _, err := s.Exec(ctx, applyQ); err != nil {
		return fmt.Errorf("db: apply chapter offset shift for archive %s: %w", archiveID, err)
	}
	return nil
}

func (s *Store) shiftViewerSampleOffsets(ctx context.Context, archiveID uuid.UUID, shifts []OffsetShift, totalAbsDelta int64) error {
	q := Psql.Select("offset_ms").
		From("archive_viewer_samples").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("offset_ms ASC").
		Suffix("FOR UPDATE")
	oldOffsets, err := CollectRows(ctx, s, q, func(r Row) (int64, error) {
		var off int64
		err := r.Scan(&off)
		return off, err
	})
	if err != nil {
		return fmt.Errorf("db: load viewer samples for shift %s: %w", archiveID, err)
	}
	if len(oldOffsets) == 0 {
		return nil
	}

	var maxOffset int64
	newOffsets := make([]int64, len(oldOffsets))
	for i, off := range oldOffsets {
		maxOffset = max(maxOffset, off)
		newOffsets[i] = ComputeShiftedOffset(off, shifts)
	}

	stage := maxOffset + totalAbsDelta + 1
	stagedOffsets := make([]int64, len(oldOffsets))
	for i, off := range oldOffsets {
		stagedOffsets[i] = off + stage
	}

	stageQ := Psql.Update("archive_viewer_samples").
		Set("offset_ms", sq.Expr("offset_ms + ?", stage)).
		Where(sq.Eq{"archive_id": archiveID})
	if _, err := s.Exec(ctx, stageQ); err != nil {
		return fmt.Errorf("db: stage viewer sample offset shift for archive %s: %w", archiveID, err)
	}

	applyQ := Psql.Update("archive_viewer_samples AS s").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "staged_offset", PGType: "bigint[]", Values: stagedOffsets},
			UnnestColumn{Name: "new_offset", PGType: "bigint[]", Values: newOffsets},
		)).
		Set("offset_ms", sq.Expr("v.new_offset")).
		From("v").
		Where(sq.Eq{"s.archive_id": archiveID}).
		Where("s.offset_ms = v.staged_offset")
	if _, err := s.Exec(ctx, applyQ); err != nil {
		return fmt.Errorf("db: apply viewer sample offset shift for archive %s: %w", archiveID, err)
	}
	return nil
}

func (s *Store) shiftLinkOffsets(ctx context.Context, archiveID uuid.UUID, shifts []OffsetShift) error {
	type linkBounds struct {
		id      uuid.UUID
		startMS int64
		endMS   int64
	}
	q := Psql.Select("id", "start_ms", "end_ms").
		From("archive_links").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("id ASC").
		Suffix("FOR UPDATE")
	rows, err := CollectRows(ctx, s, q, func(r Row) (linkBounds, error) {
		var row linkBounds
		err := r.Scan(&row.id, &row.startMS, &row.endMS)
		return row, err
	})
	if err != nil {
		return fmt.Errorf("db: load archive links for shift %s: %w", archiveID, err)
	}
	if len(rows) == 0 {
		return nil
	}

	ids := make([]uuid.UUID, len(rows))
	starts := make([]int64, len(rows))
	ends := make([]int64, len(rows))
	for i, row := range rows {
		newStart := ComputeShiftedOffset(row.startMS, shifts)
		newEnd := max(newStart, ComputeShiftedOffset(row.endMS, shifts))
		ids[i] = row.id
		starts[i] = newStart
		ends[i] = newEnd
	}

	applyQ := Psql.Update("archive_links AS l").
		PrefixExpr(UnnestCTE("v",
			UnnestColumn{Name: "id", PGType: "uuid[]", Values: ids},
			UnnestColumn{Name: "new_start", PGType: "bigint[]", Values: starts},
			UnnestColumn{Name: "new_end", PGType: "bigint[]", Values: ends},
		)).
		Set("start_ms", sq.Expr("v.new_start")).
		Set("end_ms", sq.Expr("v.new_end")).
		Set("updated_at", NowExpr).
		From("v").
		Where("l.id = v.id")
	if _, err := s.Exec(ctx, applyQ); err != nil {
		return fmt.Errorf("db: apply archive link offset shift for archive %s: %w", archiveID, err)
	}
	return nil
}

func (s *Store) ReplaceArchiveChapters(ctx context.Context, archiveID uuid.UUID, chapters []ArchiveChapter) error {
	return dbtx.Execute(ctx, s, dbtx.ReadCommitted, func(ctx context.Context) error {
		if _, err := s.Exec(ctx, Psql.Delete("archive_chapters").Where(sq.Eq{"archive_id": archiveID})); err != nil {
			return fmt.Errorf("db: delete existing chapters for archive %s: %w", archiveID, err)
		}
		if len(chapters) == 0 {
			return nil
		}

		// Deduplicate by offset_ms (last-write-wins) so bulk INSERT ... ON CONFLICT DO UPDATE is valid.
		dedupIdx := make(map[int64]int, len(chapters))
		cleaned := make([]ArchiveChapter, 0, len(chapters))
		for _, ch := range chapters {
			if idx, exists := dedupIdx[ch.OffsetMS]; exists {
				cleaned[idx] = ch
			} else {
				dedupIdx[ch.OffsetMS] = len(cleaned)
				cleaned = append(cleaned, ch)
			}
		}

		n := len(cleaned)
		archiveIDs := make([]uuid.UUID, n)
		offsets := make([]int64, n)
		durations := make([]int64, n)
		gameIDs := make([]string, n)
		gameNames := make([]string, n)
		titles := make([]string, n)
		boxArts := make([]string, n)
		for i, ch := range cleaned {
			archiveIDs[i] = archiveID
			offsets[i] = ch.OffsetMS
			durations[i] = ch.DurationMS
			gameIDs[i] = ch.GameID
			gameNames[i] = ch.GameName
			titles[i] = ch.Title
			boxArts[i] = ch.BoxArtURL
		}

		q := Psql.Insert("archive_chapters").
			PrefixExpr(UnnestCTE("v",
				UnnestColumn{Name: "archive_id", PGType: "uuid[]", Values: archiveIDs},
				UnnestColumn{Name: "offset_ms", PGType: "bigint[]", Values: offsets},
				UnnestColumn{Name: "duration_ms", PGType: "bigint[]", Values: durations},
				UnnestColumn{Name: "game_id", PGType: "text[]", Values: gameIDs},
				UnnestColumn{Name: "game_name", PGType: "text[]", Values: gameNames},
				UnnestColumn{Name: "title", PGType: "text[]", Values: titles},
				UnnestColumn{Name: "box_art_url", PGType: "text[]", Values: boxArts},
			)).
			Columns(archiveChapterInsertColumns...).
			Select(sq.Select(archiveChapterInsertColumns...).From("v")).
			Suffix(archiveChapterUpsertConflict)
		if _, err := s.Exec(ctx, q); err != nil {
			return fmt.Errorf("db: bulk insert %d chapters for archive %s: %w", n, archiveID, err)
		}
		return nil
	})
}

// HasChapterGameData reports whether chapters hold real game metadata instead of only
// the single placeholder chapter created when no chapter source was available.
func HasChapterGameData(chapters []ArchiveChapter) bool {
	for _, ch := range chapters {
		if strings.TrimSpace(ch.GameID) != "" ||
			strings.TrimSpace(ch.GameName) != "" ||
			strings.TrimSpace(ch.BoxArtURL) != "" {
			return true
		}
	}
	return false
}

// ListArchivesMissingChapterData returns finished archives whose chapters lack game metadata.
func (s *Store) ListArchivesMissingChapterData(ctx context.Context, limit int) ([]Archive, error) {
	hasGameData := sq.Select("1").
		From("archive_chapters c").
		Where("c.archive_id = archives.id").
		Where(sq.Or{
			sq.NotEq{"c.game_id": ""},
			sq.NotEq{"c.game_name": ""},
			sq.NotEq{"c.box_art_url": ""},
		})
	q := selectArchives().
		Where(sq.Eq{"status": []string{StatusRecorded, StatusReady, StatusTranscoding}}).
		Where(sq.Gt{"duration_ms": 0}).
		Where(NotExistsExpr(hasGameData)).
		OrderBy("started_at DESC")
	if limit > 0 {
		q = q.Limit(uint64(limit))
	}
	out, err := CollectRows(ctx, s, q, scanArchiveValue)
	if err != nil {
		return nil, fmt.Errorf("db: list archives missing chapter data: %w", err)
	}
	return out, nil
}

func (s *Store) ListChapters(ctx context.Context, archiveID uuid.UUID) ([]ArchiveChapter, error) {
	q := Psql.Select(archiveChapterColumns...).
		From("archive_chapters").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("offset_ms ASC")
	out, err := CollectRows(ctx, s, q, scanArchiveChapter)
	if err != nil {
		return nil, fmt.Errorf("db: list chapters for archive %s: %w", archiveID, err)
	}
	return out, nil
}

func (s *Store) InsertViewerSample(ctx context.Context, sample ViewerSample) error {
	q := Psql.Insert("archive_viewer_samples").
		Columns("archive_id", "offset_ms", "viewer_count").
		Values(sample.ArchiveID, sample.OffsetMS, sample.ViewerCount).
		Suffix(OnConflictDoUpdate([]string{"archive_id", "offset_ms"}, "viewer_count = EXCLUDED.viewer_count"))
	if _, err := s.Exec(ctx, q); err != nil {
		return fmt.Errorf("db: insert viewer sample for archive %s: %w", sample.ArchiveID, err)
	}
	return nil
}

func (s *Store) ListViewerSamples(ctx context.Context, archiveID uuid.UUID) ([]ViewerSample, error) {
	q := Psql.Select("archive_id", "offset_ms", "viewer_count").
		From("archive_viewer_samples").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("offset_ms ASC")
	out, err := CollectRows(ctx, s, q, func(r Row) (ViewerSample, error) {
		var vs ViewerSample
		err := r.Scan(&vs.ArchiveID, &vs.OffsetMS, &vs.ViewerCount)
		return vs, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list viewer samples for archive %s: %w", archiveID, err)
	}
	return out, nil
}

func (s *Store) GetViewerSampleStats(ctx context.Context, archiveID uuid.UUID) (peak int, avg int, err error) {
	q := Psql.Select(
		"COALESCE(MAX(viewer_count), 0)::int",
		"COALESCE(ROUND(AVG(viewer_count)), 0)::int",
	).From("archive_viewer_samples").Where(sq.Eq{"archive_id": archiveID})
	if err := s.QueryRow(ctx, q).Scan(&peak, &avg); err != nil {
		return 0, 0, fmt.Errorf("db: get viewer sample stats for archive %s: %w", archiveID, err)
	}
	return peak, avg, nil
}

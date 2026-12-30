package db

import (
	"context"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

var clipColumns = []string{
	"id", "archive_id", "job_id", "created_by", "start_ms", "end_ms", "format", "status",
	"snapped_start_ms", "snapped_end_ms", "file_path", "file_size_bytes",
	"error_message", "created_at", "updated_at", "expires_at",
}

type CreateClipParams struct {
	ID        uuid.UUID
	ArchiveID uuid.UUID
	JobID     uuid.UUID
	CreatedBy string
	StartMS   int64
	EndMS     int64
	Format    string
	ExpiresAt time.Time
}

func scanClip(row Row) (*Clip, error) {
	var c Clip
	err := row.Scan(
		&c.ID, &c.ArchiveID, &c.JobID, &c.CreatedBy, &c.StartMS, &c.EndMS, &c.Format, &c.Status,
		&c.SnappedStartMS, &c.SnappedEndMS, &c.FilePath, &c.FileSizeBytes,
		&c.ErrorMessage, &c.CreatedAt, &c.UpdatedAt, &c.ExpiresAt,
	)
	if err != nil {
		return nil, err
	}
	return &c, nil
}

func scanClipValue(row Row) (Clip, error) {
	c, err := scanClip(row)
	if err != nil {
		return Clip{}, err
	}
	return *c, nil
}

func updateClipByID(id uuid.UUID) sq.UpdateBuilder {
	return Psql.Update("clips").
		Set("updated_at", NowExpr).
		Where(sq.Eq{"id": id})
}

func buildFindReusableClipQuery(archiveID uuid.UUID, startMS, endMS int64, format string) sq.SelectBuilder {
	return Psql.Select(clipColumns...).
		From("clips").
		Where(sq.Eq{
			"archive_id": archiveID,
			"start_ms":   startMS,
			"end_ms":     endMS,
			"format":     format,
		}).
		Where(sq.Or{
			sq.Eq{"status": []string{ClipQueued, ClipRunning}},
			sq.And{
				sq.Eq{"status": ClipReady},
				sq.NotEq{"file_path": ""},
				sq.Expr("expires_at > NOW() + interval '1 hour'"),
			},
		}).
		OrderBy("CASE status WHEN 'ready' THEN 0 WHEN 'running' THEN 1 ELSE 2 END", "created_at DESC").
		Limit(1)
}

func (s *Store) CreateClip(ctx context.Context, p CreateClipParams) (*Clip, error) {
	if p.ArchiveID == uuid.Nil {
		return nil, fmt.Errorf("db: create clip: archive_id is required")
	}
	if p.JobID == uuid.Nil {
		return nil, fmt.Errorf("db: create clip: job_id is required")
	}
	clipID := p.ID
	if clipID == uuid.Nil {
		clipID = uuid.New()
	}
	clipQ := Psql.Insert("clips").
		Columns("id", "archive_id", "job_id", "created_by", "start_ms", "end_ms", "format", "status", "expires_at").
		Values(clipID, p.ArchiveID, p.JobID, strings.TrimSpace(p.CreatedBy), p.StartMS, p.EndMS, p.Format, ClipQueued, p.ExpiresAt.UTC()).
		Suffix(Returning(clipColumns...))
	clip, err := scanClip(s.QueryRow(ctx, clipQ))
	if err != nil {
		return nil, fmt.Errorf("db: insert clip: %w", err)
	}
	return clip, nil
}

func (s *Store) GetClip(ctx context.Context, id uuid.UUID) (*Clip, error) {
	q := Psql.Select(clipColumns...).From("clips").Where(sq.Eq{"id": id})
	c, err := scanClip(s.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("db: get clip %s: %w", id, err)
	}
	return c, nil
}

func (s *Store) FindReusableClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, format string) (*Clip, error) {
	format = strings.TrimSpace(format)
	if archiveID == uuid.Nil || startMS < 0 || endMS <= startMS || format == "" {
		return nil, ErrNotFound
	}
	c, err := scanClip(s.QueryRow(ctx, buildFindReusableClipQuery(archiveID, startMS, endMS, format)))
	if err != nil {
		return nil, fmt.Errorf("db: find reusable clip %s [%d,%d) %s: %w", archiveID, startMS, endMS, format, err)
	}
	return c, nil
}

func (s *Store) MarkClipRunning(ctx context.Context, id uuid.UUID) error {
	q := updateClipByID(id).
		Set("status", ClipRunning).
		Set("error_message", "")
	if err := s.execRequired(ctx, q); err != nil {
		return fmt.Errorf("db: mark clip running %s: %w", id, err)
	}
	return nil
}

func (s *Store) CompleteClip(ctx context.Context, id uuid.UUID, snappedStartMS, snappedEndMS *int64, filePath string, fileSizeBytes int64) error {
	q := updateClipByID(id).
		Set("status", ClipReady).
		Set("snapped_start_ms", snappedStartMS).
		Set("snapped_end_ms", snappedEndMS).
		Set("file_path", filePath).
		Set("file_size_bytes", fileSizeBytes).
		Set("error_message", "")
	if err := s.execRequired(ctx, q); err != nil {
		return fmt.Errorf("db: complete clip %s: %w", id, err)
	}
	if err := s.IncrementSiteCounter(ctx, SiteCounterClipsCreated, 1); err != nil {
		return fmt.Errorf("db: complete clip %s counter: %w", id, err)
	}
	return nil
}

func (s *Store) FailClip(ctx context.Context, id uuid.UUID, errMsg string) error {
	q := updateClipByID(id).
		Set("status", ClipFailed).
		Set("error_message", errMsg)
	if err := s.execRequired(ctx, q); err != nil {
		return fmt.Errorf("db: fail clip %s: %w", id, err)
	}
	return nil
}

func (s *Store) ClearClipFilePath(ctx context.Context, id uuid.UUID) error {
	q := updateClipByID(id).
		Set("file_path", "").
		Set("file_size_bytes", 0)
	if err := s.execRequired(ctx, q); err != nil {
		return fmt.Errorf("db: clear clip file path %s: %w", id, err)
	}
	return nil
}

func (s *Store) ListRecentClips(ctx context.Context, limit int) ([]ClipWithArchive, error) {
	if limit <= 0 {
		limit = 50
	}
	cols := append(PrefixColumns("c", clipColumns), "COALESCE(a.title, '')")
	q := Psql.Select(cols...).
		From("clips c").
		LeftJoin("archives a ON a.id = c.archive_id").
		OrderBy("c.created_at DESC").
		Limit(uint64(limit))
	out, err := CollectRows(ctx, s, q, func(r Row) (ClipWithArchive, error) {
		var item ClipWithArchive
		err := r.Scan(
			&item.ID, &item.ArchiveID, &item.JobID, &item.CreatedBy, &item.StartMS, &item.EndMS,
			&item.Format, &item.Status, &item.SnappedStartMS, &item.SnappedEndMS,
			&item.FilePath, &item.FileSizeBytes, &item.ErrorMessage,
			&item.CreatedAt, &item.UpdatedAt, &item.ExpiresAt,
			&item.ArchiveTitle,
		)
		return item, err
	})
	if err != nil {
		return nil, fmt.Errorf("db: list recent clips: %w", err)
	}
	return out, nil
}

func (s *Store) ListClipsByArchive(ctx context.Context, archiveID uuid.UUID, limit int) ([]Clip, error) {
	if limit <= 0 {
		limit = 20
	}
	q := Psql.Select(clipColumns...).
		From("clips").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("created_at DESC").
		Limit(uint64(limit))
	out, err := CollectRows(ctx, s, q, scanClipValue)
	if err != nil {
		return nil, fmt.Errorf("db: list clips by archive %s: %w", archiveID, err)
	}
	return out, nil
}

func (s *Store) CountActiveClipsByUser(ctx context.Context, createdBy string) (int, error) {
	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		return 0, nil
	}
	q := Psql.Select("COUNT(*)::int").
		From("clips").
		Where(sq.Eq{"created_by": createdBy, "status": []string{ClipQueued, ClipRunning}})
	var count int
	if err := s.QueryRow(ctx, q).Scan(&count); err != nil {
		return 0, fmt.Errorf("db: count active clips for %q: %w", createdBy, err)
	}
	return count, nil
}

func (s *Store) ListExpiredClips(ctx context.Context, now time.Time) ([]Clip, error) {
	q := Psql.Select(clipColumns...).
		From("clips").
		Where(sq.LtOrEq{"expires_at": now.UTC()}).
		OrderBy("expires_at ASC")
	out, err := CollectRows(ctx, s, q, scanClipValue)
	if err != nil {
		return nil, fmt.Errorf("db: list expired clips: %w", err)
	}
	return out, nil
}

func (s *Store) ListFailedClipsWithFilePath(ctx context.Context) ([]Clip, error) {
	q := Psql.Select(clipColumns...).
		From("clips").
		Where(sq.Eq{"status": ClipFailed}).
		Where(sq.NotEq{"file_path": ""}).
		OrderBy("updated_at ASC")
	out, err := CollectRows(ctx, s, q, scanClipValue)
	if err != nil {
		return nil, fmt.Errorf("db: list failed clips with file path: %w", err)
	}
	return out, nil
}

func (s *Store) ListReadyClipPaths(ctx context.Context) (map[string]struct{}, error) {
	q := Psql.Select("file_path").
		From("clips").
		Where(sq.Eq{"status": ClipReady}).
		Where(sq.NotEq{"file_path": ""})
	list, err := CollectRows(ctx, s, q, scanString)
	if err != nil {
		return nil, fmt.Errorf("db: list ready clip paths: %w", err)
	}
	paths := make(map[string]struct{}, len(list))
	for _, p := range list {
		paths[p] = struct{}{}
	}
	return paths, nil
}

func (s *Store) DeleteClip(ctx context.Context, id uuid.UUID) error {
	if _, err := s.Exec(ctx, Psql.Delete("clips").Where(sq.Eq{"id": id})); err != nil {
		return fmt.Errorf("db: delete clip %s: %w", id, err)
	}
	return nil
}

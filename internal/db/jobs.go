package db

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const clipSelectColumns = `
	id, archive_id, job_id, created_by, start_ms, end_ms, format, status,
	snapped_start_ms, snapped_end_ms, file_path, file_size_bytes,
	error_message, created_at, updated_at, expires_at
`

func buildFindReusableClipQuery(archiveID uuid.UUID, startMS, endMS int64, format string) sq.SelectBuilder {
	return psql.Select(clipSelectColumns).
		From("clips").
		Where(sq.Eq{
			"archive_id": archiveID,
			"start_ms":   startMS,
			"end_ms":     endMS,
			"format":     format,
		}).
		Where(sq.Or{
			sq.Expr("status IN ('queued', 'running')"),
			sq.Expr("(status = 'ready' AND file_path <> '' AND expires_at > NOW() + interval '1 hour')"),
		}).
		OrderBy("CASE status WHEN 'ready' THEN 0 WHEN 'running' THEN 1 ELSE 2 END", "created_at DESC").
		Limit(1)
}

// CreateClipWithJobParams holds inputs for atomically inserting a clip row and
// its backing DAG job in a single PostgreSQL transaction.
type CreateClipWithJobParams struct {
	ArchiveID      uuid.UUID
	CreatedBy      string
	StartMS        int64
	EndMS          int64
	Format         string
	ExpiresAt      time.Time
	JobType        string
	JobLabel       string
	Priority       int
	MaxRetries     int
	TimeoutSeconds int
}

func scanClip(row pgx.Row) (*Clip, error) {
	var c Clip
	err := row.Scan(
		&c.ID, &c.ArchiveID, &c.JobID, &c.CreatedBy, &c.StartMS, &c.EndMS, &c.Format, &c.Status,
		&c.SnappedStartMS, &c.SnappedEndMS, &c.FilePath, &c.FileSizeBytes,
		&c.ErrorMessage, &c.CreatedAt, &c.UpdatedAt, &c.ExpiresAt,
	)
	if err != nil {
		return nil, mapNotFound(err)
	}
	return &c, nil
}

// CountRunningJobs returns the number of currently running AV1 transcode and clip DAG jobs.
func (s *Store) CountRunningJobs(ctx context.Context) (transcodeRunning int, clipsRunning int, err error) {
	transcodeSub := sq.Select("COUNT(*)::int").From("jobs").Where(sq.Eq{"status": "running", "job_type": "transcode_av1"})
	clipsSub := sq.Select("COUNT(*)::int").From("jobs").Where(sq.Eq{"status": "running", "job_type": []string{"cut_clip_copy", "cut_clip_h264"}})
	q := psql.Select().
		Column(sq.Alias(transcodeSub, "transcode_running")).
		Column(sq.Alias(clipsSub, "clips_running"))
	if err := queryRowSQL(ctx, s.pool, q).Scan(&transcodeRunning, &clipsRunning); err != nil {
		return 0, 0, fmt.Errorf("db: count running jobs: %w", err)
	}
	return transcodeRunning, clipsRunning, nil
}

// CreateClipWithJob atomically inserts both a pending DAG job and its linked clips row
// in a single PostgreSQL transaction.
func (s *Store) CreateClipWithJob(ctx context.Context, p CreateClipWithJobParams) (*Clip, error) {
	if strings.TrimSpace(p.JobType) == "" {
		return nil, fmt.Errorf("db: create clip with job: job_type is required")
	}
	maxRetries := p.MaxRetries
	if maxRetries < 1 {
		maxRetries = 1
	}
	timeoutSec := p.TimeoutSeconds
	if timeoutSec <= 0 {
		timeoutSec = 300
	}

	clipID := uuid.New()
	payloadBytes, err := json.Marshal(struct {
		ClipID    uuid.UUID `json:"clip_id"`
		ArchiveID uuid.UUID `json:"archive_id"`
	}{
		ClipID:    clipID,
		ArchiveID: p.ArchiveID,
	})
	if err != nil {
		return nil, fmt.Errorf("db: marshal clip job payload: %w", err)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("db: create clip with job begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	jobQ := psql.Insert("jobs").
		Columns("archive_id", "job_type", "label", "payload", "status", "priority", "max_retries", "timeout_seconds", "scheduled_at").
		Values(p.ArchiveID, p.JobType, p.JobLabel, sq.Expr("?::jsonb", payloadBytes), "pending", p.Priority, maxRetries, timeoutSec, sq.Expr("NOW()")).
		Suffix("RETURNING id")
	var jobID uuid.UUID
	if err := queryRowSQL(ctx, tx, jobQ).Scan(&jobID); err != nil {
		return nil, fmt.Errorf("db: insert clip dag job: %w", err)
	}

	clipQ := psql.Insert("clips").
		Columns("id", "archive_id", "job_id", "created_by", "start_ms", "end_ms", "format", "status", "expires_at").
		Values(clipID, p.ArchiveID, jobID, strings.TrimSpace(p.CreatedBy), p.StartMS, p.EndMS, p.Format, "queued", p.ExpiresAt.UTC()).
		Suffix("RETURNING " + clipSelectColumns)
	clip, err := scanClip(queryRowSQL(ctx, tx, clipQ))
	if err != nil {
		return nil, fmt.Errorf("db: insert clip: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("db: create clip with job commit tx: %w", err)
	}
	return clip, nil
}

// GetClip retrieves a clip by UUID.
func (s *Store) GetClip(ctx context.Context, id uuid.UUID) (*Clip, error) {
	q := psql.Select(clipSelectColumns).From("clips").Where(sq.Eq{"id": id})
	c, err := scanClip(queryRowSQL(ctx, s.pool, q))
	if err != nil {
		return nil, fmt.Errorf("db: get clip %s: %w", id, err)
	}
	return c, nil
}

// FindReusableClip returns an existing queued, running, or non-expiring ready clip
// matching the exact archive, time range, and format, preferring ready > running > queued.
// Returns ErrNotFound when no reusable clip exists.
func (s *Store) FindReusableClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, format string) (*Clip, error) {
	format = strings.TrimSpace(format)
	if archiveID == uuid.Nil || startMS < 0 || endMS <= startMS || format == "" {
		return nil, ErrNotFound
	}
	c, err := scanClip(queryRowSQL(ctx, s.pool, buildFindReusableClipQuery(archiveID, startMS, endMS, format)))
	if err != nil {
		return nil, fmt.Errorf("db: find reusable clip %s [%d,%d) %s: %w", archiveID, startMS, endMS, format, err)
	}
	return c, nil
}

// MarkClipRunning marks a clip as running and clears any prior error message.
func (s *Store) MarkClipRunning(ctx context.Context, id uuid.UUID) error {
	q := psql.Update("clips").
		Set("status", "running").
		Set("error_message", "").
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: mark clip running %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: mark clip running %s: %w", id, ErrNotFound)
	}
	return nil
}

// CompleteClip marks a clip as ready with its output storage path, byte size, and optional snapped bounds.
func (s *Store) CompleteClip(ctx context.Context, id uuid.UUID, snappedStartMS, snappedEndMS *int64, filePath string, fileSizeBytes int64) error {
	q := psql.Update("clips").
		Set("status", "ready").
		Set("snapped_start_ms", snappedStartMS).
		Set("snapped_end_ms", snappedEndMS).
		Set("file_path", filePath).
		Set("file_size_bytes", fileSizeBytes).
		Set("error_message", "").
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: complete clip %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: complete clip %s: %w", id, ErrNotFound)
	}
	return nil
}

// FailClip marks a clip as failed with an error message.
func (s *Store) FailClip(ctx context.Context, id uuid.UUID, errMsg string) error {
	q := psql.Update("clips").
		Set("status", "failed").
		Set("error_message", errMsg).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: fail clip %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: fail clip %s: %w", id, ErrNotFound)
	}
	return nil
}

// ClearClipFilePath clears file_path and file_size_bytes on a clip row after removing its orphaned object.
func (s *Store) ClearClipFilePath(ctx context.Context, id uuid.UUID) error {
	q := psql.Update("clips").
		Set("file_path", "").
		Set("file_size_bytes", 0).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id})
	tag, err := execSQL(ctx, s.pool, q)
	if err != nil {
		return fmt.Errorf("db: clear clip file path %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: clear clip file path %s: %w", id, ErrNotFound)
	}
	return nil
}

// ListRecentClips returns the most recent clips joined with their parent archive title,
// ordered by created_at DESC in a single query.
func (s *Store) ListRecentClips(ctx context.Context, limit int) ([]ClipWithArchive, error) {
	if limit <= 0 {
		limit = 50
	}
	q := psql.Select(prefixColumns("c", clipSelectColumns), "COALESCE(a.title, '')").
		From("clips c").
		LeftJoin("archives a ON a.id = c.archive_id").
		OrderBy("c.created_at DESC").
		Limit(uint64(limit))
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list recent clips: %w", err)
	}
	defer rows.Close()

	var out []ClipWithArchive
	for rows.Next() {
		var item ClipWithArchive
		if err := rows.Scan(
			&item.ID, &item.ArchiveID, &item.JobID, &item.CreatedBy, &item.StartMS, &item.EndMS,
			&item.Format, &item.Status, &item.SnappedStartMS, &item.SnappedEndMS,
			&item.FilePath, &item.FileSizeBytes, &item.ErrorMessage,
			&item.CreatedAt, &item.UpdatedAt, &item.ExpiresAt,
			&item.ArchiveTitle,
		); err != nil {
			return nil, fmt.Errorf("db: scan recent clip: %w", err)
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate recent clips: %w", err)
	}
	return out, nil
}

// ListClipsByArchive returns recent clips belonging to archiveID ordered by created_at DESC.
func (s *Store) ListClipsByArchive(ctx context.Context, archiveID uuid.UUID, limit int) ([]Clip, error) {
	if limit <= 0 {
		limit = 20
	}
	q := psql.Select(clipSelectColumns).
		From("clips").
		Where(sq.Eq{"archive_id": archiveID}).
		OrderBy("created_at DESC").
		Limit(uint64(limit))
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list clips by archive %s: %w", archiveID, err)
	}
	defer rows.Close()

	var out []Clip
	for rows.Next() {
		c, err := scanClip(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan archive clip: %w", err)
		}
		out = append(out, *c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate archive clips: %w", err)
	}
	return out, nil
}

// CountActiveClipsByUser returns the count of queued or running clips submitted by createdBy.
func (s *Store) CountActiveClipsByUser(ctx context.Context, createdBy string) (int, error) {
	createdBy = strings.TrimSpace(createdBy)
	if createdBy == "" {
		return 0, nil
	}
	q := psql.Select("COUNT(*)::int").
		From("clips").
		Where(sq.Eq{"created_by": createdBy, "status": []string{"queued", "running"}})
	var count int
	if err := queryRowSQL(ctx, s.pool, q).Scan(&count); err != nil {
		return 0, fmt.Errorf("db: count active clips for %q: %w", createdBy, err)
	}
	return count, nil
}

// ListExpiredClips returns clips whose expires_at <= now.
func (s *Store) ListExpiredClips(ctx context.Context, now time.Time) ([]Clip, error) {
	q := psql.Select(clipSelectColumns).
		From("clips").
		Where(sq.LtOrEq{"expires_at": now.UTC()}).
		OrderBy("expires_at ASC")
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list expired clips: %w", err)
	}
	defer rows.Close()

	var out []Clip
	for rows.Next() {
		c, err := scanClip(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan expired clip: %w", err)
		}
		out = append(out, *c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate expired clips: %w", err)
	}
	return out, nil
}

// ListFailedClipsWithFilePath returns failed clips that still reference a non-empty storage object key.
func (s *Store) ListFailedClipsWithFilePath(ctx context.Context) ([]Clip, error) {
	q := psql.Select(clipSelectColumns).
		From("clips").
		Where(sq.Eq{"status": "failed"}).
		Where(sq.NotEq{"file_path": ""}).
		OrderBy("updated_at ASC")
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list failed clips with file path: %w", err)
	}
	defer rows.Close()

	var out []Clip
	for rows.Next() {
		c, err := scanClip(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan failed clip with file path: %w", err)
		}
		out = append(out, *c)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate failed clips with file path: %w", err)
	}
	return out, nil
}

// ListReadyClipPaths returns the set of storage keys referenced by non-expired ready clips.
func (s *Store) ListReadyClipPaths(ctx context.Context) (map[string]struct{}, error) {
	q := psql.Select("file_path").
		From("clips").
		Where(sq.Eq{"status": "ready"}).
		Where(sq.NotEq{"file_path": ""})
	rows, err := querySQL(ctx, s.pool, q)
	if err != nil {
		return nil, fmt.Errorf("db: list ready clip paths: %w", err)
	}
	defer rows.Close()

	paths := make(map[string]struct{})
	for rows.Next() {
		var p string
		if err := rows.Scan(&p); err != nil {
			return nil, fmt.Errorf("db: scan ready clip path: %w", err)
		}
		paths[p] = struct{}{}
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate ready clip paths: %w", err)
	}
	return paths, nil
}

// DeleteClip deletes a clip row by UUID.
func (s *Store) DeleteClip(ctx context.Context, id uuid.UUID) error {
	q := psql.Delete("clips").Where(sq.Eq{"id": id})
	if _, err := execSQL(ctx, s.pool, q); err != nil {
		return fmt.Errorf("db: delete clip %s: %w", id, err)
	}
	return nil
}

package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const clipJobSelectColumns = `
	id, archive_id, start_ms, end_ms, mode, status,
	snapped_start_ms, snapped_end_ms, file_path, file_size_bytes,
	error_message, created_at, expires_at
`

// CreateClipJobParams holds inputs for enqueueing a user-requested clip export.
type CreateClipJobParams struct {
	ArchiveID uuid.UUID
	StartMS   int64
	EndMS     int64
	Mode      string
	ExpiresAt time.Time
}

func scanClipJob(row pgx.Row) (*ClipJob, error) {
	var j ClipJob
	err := row.Scan(
		&j.ID, &j.ArchiveID, &j.StartMS, &j.EndMS, &j.Mode, &j.Status,
		&j.SnappedStartMS, &j.SnappedEndMS, &j.FilePath, &j.FileSizeBytes,
		&j.ErrorMessage, &j.CreatedAt, &j.ExpiresAt,
	)
	if err != nil {
		return nil, mapNotFound(err)
	}
	return &j, nil
}

// ResetOrphanedJobs resets any in-flight 'running' clip jobs back to 'queued'
// and resets archives stuck in 'transcoding' back to 'recorded' on daemon startup
// so interrupted work resumes cleanly via the DAG job pool.
func (s *Store) ResetOrphanedJobs(ctx context.Context) (clipsReset int64, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("db: reset orphaned jobs begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		UPDATE archives
		SET status = 'recorded',
		    updated_at = NOW()
		WHERE status = 'transcoding'
	`); err != nil {
		return 0, fmt.Errorf("db: reset orphaned transcoding archives: %w", err)
	}

	cTag, err := tx.Exec(ctx, `
		UPDATE clip_jobs
		SET status = 'queued'
		WHERE status = 'running'
	`)
	if err != nil {
		return 0, fmt.Errorf("db: reset orphaned clip jobs: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("db: reset orphaned jobs commit tx: %w", err)
	}
	return cTag.RowsAffected(), nil
}

// CountRunningJobs returns the number of currently running AV1 transcode DAG jobs and clip jobs.
func (s *Store) CountRunningJobs(ctx context.Context) (transcodeRunning int, clipsRunning int, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*)::int FROM jobs WHERE status = 'running' AND job_type = 'transcode_av1'),
			(SELECT COUNT(*)::int FROM clip_jobs WHERE status = 'running')
	`).Scan(&transcodeRunning, &clipsRunning)
	if err != nil {
		return 0, 0, fmt.Errorf("db: count running jobs: %w", err)
	}
	return transcodeRunning, clipsRunning, nil
}

// CreateClipJob inserts a new queued clip export job.
func (s *Store) CreateClipJob(ctx context.Context, p CreateClipJobParams) (*ClipJob, error) {
	j, err := scanClipJob(s.pool.QueryRow(ctx, `
		INSERT INTO clip_jobs (archive_id, start_ms, end_ms, mode, status, expires_at)
		VALUES ($1, $2, $3, $4, 'queued', $5)
		RETURNING `+clipJobSelectColumns,
		p.ArchiveID, p.StartMS, p.EndMS, p.Mode, p.ExpiresAt.UTC(),
	))
	if err != nil {
		return nil, fmt.Errorf("db: create clip job: %w", err)
	}
	return j, nil
}

// GetClipJob retrieves a clip job by UUID.
func (s *Store) GetClipJob(ctx context.Context, id uuid.UUID) (*ClipJob, error) {
	j, err := scanClipJob(s.pool.QueryRow(ctx, `
		SELECT `+clipJobSelectColumns+`
		FROM clip_jobs
		WHERE id = $1
	`, id))
	if err != nil {
		return nil, fmt.Errorf("db: get clip job %s: %w", id, err)
	}
	return j, nil
}

// ClaimNextClipJob atomically claims the oldest queued clip job using FOR UPDATE SKIP LOCKED.
// If mode is non-empty ("copy" or "h264"), only jobs of that mode are considered.
// Returns ErrNotFound when no matching queued job is available.
func (s *Store) ClaimNextClipJob(ctx context.Context, mode string) (*ClipJob, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("db: claim clip job begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var clipID uuid.UUID
	if mode == "" {
		err = tx.QueryRow(ctx, `
			SELECT id
			FROM clip_jobs
			WHERE status = 'queued'
			ORDER BY created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		`).Scan(&clipID)
	} else {
		err = tx.QueryRow(ctx, `
			SELECT id
			FROM clip_jobs
			WHERE status = 'queued' AND mode = $1
			ORDER BY created_at ASC
			FOR UPDATE SKIP LOCKED
			LIMIT 1
		`, mode).Scan(&clipID)
	}
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("db: select next clip job: %w", err)
	}

	job, err := scanClipJob(tx.QueryRow(ctx, `
		UPDATE clip_jobs
		SET status = 'running',
		    error_message = ''
		WHERE id = $1
		RETURNING `+clipJobSelectColumns,
		clipID,
	))
	if err != nil {
		return nil, fmt.Errorf("db: mark clip job %s running: %w", clipID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("db: claim clip job commit tx: %w", err)
	}
	return job, nil
}

// CompleteClipJob marks a clip job as ready with its output storage path, byte size, and optional snapped bounds.
func (s *Store) CompleteClipJob(ctx context.Context, id uuid.UUID, snappedStartMS, snappedEndMS *int64, filePath string, fileSizeBytes int64) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE clip_jobs
		SET status = 'ready',
		    snapped_start_ms = $2,
		    snapped_end_ms = $3,
		    file_path = $4,
		    file_size_bytes = $5,
		    error_message = ''
		WHERE id = $1
	`, id, snappedStartMS, snappedEndMS, filePath, fileSizeBytes)
	if err != nil {
		return fmt.Errorf("db: complete clip job %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: complete clip job %s: %w", id, ErrNotFound)
	}
	return nil
}

// FailClipJob marks a clip job as failed with an error message.
func (s *Store) FailClipJob(ctx context.Context, id uuid.UUID, errMsg string) error {
	tag, err := s.pool.Exec(ctx, `
		UPDATE clip_jobs
		SET status = 'failed',
		    error_message = $2
		WHERE id = $1
	`, id, errMsg)
	if err != nil {
		return fmt.Errorf("db: fail clip job %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: fail clip job %s: %w", id, ErrNotFound)
	}
	return nil
}

// ListRecentClips returns the most recent clip jobs ordered by created_at DESC.
func (s *Store) ListRecentClips(ctx context.Context, limit int) ([]ClipJob, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+clipJobSelectColumns+`
		FROM clip_jobs
		ORDER BY created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("db: list recent clips: %w", err)
	}
	defer rows.Close()

	var out []ClipJob
	for rows.Next() {
		j, err := scanClipJob(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan clip job: %w", err)
		}
		out = append(out, *j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate clip jobs: %w", err)
	}
	return out, nil
}

// ListExpiredClips returns clip jobs whose expires_at <= now.
func (s *Store) ListExpiredClips(ctx context.Context, now time.Time) ([]ClipJob, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT `+clipJobSelectColumns+`
		FROM clip_jobs
		WHERE expires_at <= $1
		ORDER BY expires_at ASC
	`, now.UTC())
	if err != nil {
		return nil, fmt.Errorf("db: list expired clips: %w", err)
	}
	defer rows.Close()

	var out []ClipJob
	for rows.Next() {
		j, err := scanClipJob(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan expired clip job: %w", err)
		}
		out = append(out, *j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate expired clip jobs: %w", err)
	}
	return out, nil
}

// DeleteClipJob deletes a clip job row by UUID.
func (s *Store) DeleteClipJob(ctx context.Context, id uuid.UUID) error {
	_, err := s.pool.Exec(ctx, `DELETE FROM clip_jobs WHERE id = $1`, id)
	if err != nil {
		return fmt.Errorf("db: delete clip job %s: %w", id, err)
	}
	return nil
}

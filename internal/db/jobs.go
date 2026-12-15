package db

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const transcodeJobSelectColumns = `
	id, archive_id, status, codec, preset, progress_pct,
	chunks_total, chunks_done, avg_vmaf, input_bytes, output_bytes,
	started_at, finished_at, error_message, created_at
`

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

func scanTranscodeJob(row pgx.Row) (*TranscodeJob, error) {
	var j TranscodeJob
	err := row.Scan(
		&j.ID, &j.ArchiveID, &j.Status, &j.Codec, &j.Preset, &j.ProgressPct,
		&j.ChunksTotal, &j.ChunksDone, &j.AvgVMAF, &j.InputBytes, &j.OutputBytes,
		&j.StartedAt, &j.FinishedAt, &j.ErrorMessage, &j.CreatedAt,
	)
	if err != nil {
		return nil, mapNotFound(err)
	}
	return &j, nil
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

// EnqueueTranscodeJob inserts a new queued transcode job for an archive.
func (s *Store) EnqueueTranscodeJob(ctx context.Context, archiveID uuid.UUID, codec string, preset int, inputBytes int64) (*TranscodeJob, error) {
	if codec == "" {
		codec = CodecAV1
	}
	if preset <= 0 {
		preset = 5
	}
	j, err := scanTranscodeJob(s.pool.QueryRow(ctx, `
		INSERT INTO transcode_jobs (archive_id, status, codec, preset, input_bytes)
		VALUES ($1, 'queued', $2, $3, $4)
		RETURNING `+transcodeJobSelectColumns,
		archiveID, codec, preset, inputBytes,
	))
	if err != nil {
		return nil, fmt.Errorf("db: enqueue transcode job for archive %s: %w", archiveID, err)
	}
	return j, nil
}

// ClaimNextTranscodeJob atomically claims the oldest queued transcode job using
// FOR UPDATE SKIP LOCKED, marking the job 'running' and its archive 'transcoding'.
// Returns ErrNotFound when no queued jobs are available.
func (s *Store) ClaimNextTranscodeJob(ctx context.Context) (*TranscodeJob, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("db: claim transcode job begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var jobID uuid.UUID
	var archiveID uuid.UUID
	err = tx.QueryRow(ctx, `
		SELECT id, archive_id
		FROM transcode_jobs
		WHERE status = 'queued'
		ORDER BY created_at ASC
		FOR UPDATE SKIP LOCKED
		LIMIT 1
	`).Scan(&jobID, &archiveID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("db: select next transcode job: %w", err)
	}

	job, err := scanTranscodeJob(tx.QueryRow(ctx, `
		UPDATE transcode_jobs
		SET status = 'running',
		    started_at = NOW(),
		    error_message = ''
		WHERE id = $1
		RETURNING `+transcodeJobSelectColumns,
		jobID,
	))
	if err != nil {
		return nil, fmt.Errorf("db: mark transcode job %s running: %w", jobID, err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE archives
		SET status = 'transcoding',
		    updated_at = NOW()
		WHERE id = $1
	`, archiveID); err != nil {
		return nil, fmt.Errorf("db: mark archive %s transcoding: %w", archiveID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("db: claim transcode job commit tx: %w", err)
	}
	return job, nil
}

// UpdateTranscodeProgress updates chunk completion counts and percentage progress on a running job.
func (s *Store) UpdateTranscodeProgress(ctx context.Context, jobID uuid.UUID, chunksTotal, chunksDone int, progressPct int16) error {
	if progressPct < 0 {
		progressPct = 0
	}
	if progressPct > 100 {
		progressPct = 100
	}
	tag, err := s.pool.Exec(ctx, `
		UPDATE transcode_jobs
		SET chunks_total = $2,
		    chunks_done = $3,
		    progress_pct = $4
		WHERE id = $1
	`, jobID, chunksTotal, chunksDone, progressPct)
	if err != nil {
		return fmt.Errorf("db: update transcode progress %s: %w", jobID, err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("db: update transcode progress %s: %w", jobID, ErrNotFound)
	}
	return nil
}

// FailTranscodeJob atomically marks a transcode job and its archive as failed.
func (s *Store) FailTranscodeJob(ctx context.Context, jobID uuid.UUID, errMsg string) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("db: fail transcode job begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var archiveID uuid.UUID
	err = tx.QueryRow(ctx, `
		UPDATE transcode_jobs
		SET status = 'failed',
		    finished_at = NOW(),
		    error_message = $2
		WHERE id = $1
		RETURNING archive_id
	`, jobID, errMsg).Scan(&archiveID)
	if err != nil {
		return fmt.Errorf("db: fail transcode job %s: %w", jobID, mapNotFound(err))
	}

	if _, err := tx.Exec(ctx, `
		UPDATE archives
		SET status = 'failed',
		    error_message = $2,
		    updated_at = NOW()
		WHERE id = $1
	`, archiveID, errMsg); err != nil {
		return fmt.Errorf("db: mark archive %s failed: %w", archiveID, err)
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("db: fail transcode job commit tx: %w", err)
	}
	return nil
}

// ResetOrphanedJobs resets any in-flight 'running' transcode and clip jobs back
// to 'queued' on clean daemon startup so interrupted work resumes safely.
func (s *Store) ResetOrphanedJobs(ctx context.Context) (transcodeReset int64, clipsReset int64, err error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return 0, 0, fmt.Errorf("db: reset orphaned jobs begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Reset archives stuck in 'transcoding' whose jobs are being re-queued.
	if _, err := tx.Exec(ctx, `
		UPDATE archives
		SET status = 'recorded',
		    updated_at = NOW()
		WHERE status = 'transcoding'
		  AND id IN (SELECT archive_id FROM transcode_jobs WHERE status = 'running')
	`); err != nil {
		return 0, 0, fmt.Errorf("db: reset orphaned transcoding archives: %w", err)
	}

	tTag, err := tx.Exec(ctx, `
		UPDATE transcode_jobs
		SET status = 'queued',
		    started_at = NULL,
		    progress_pct = 0,
		    chunks_done = 0
		WHERE status = 'running'
	`)
	if err != nil {
		return 0, 0, fmt.Errorf("db: reset orphaned transcode jobs: %w", err)
	}

	cTag, err := tx.Exec(ctx, `
		UPDATE clip_jobs
		SET status = 'queued'
		WHERE status = 'running'
	`)
	if err != nil {
		return 0, 0, fmt.Errorf("db: reset orphaned clip jobs: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, 0, fmt.Errorf("db: reset orphaned jobs commit tx: %w", err)
	}
	return tTag.RowsAffected(), cTag.RowsAffected(), nil
}

// ListRecentTranscodeJobs returns the most recent transcode jobs ordered by created_at DESC.
func (s *Store) ListRecentTranscodeJobs(ctx context.Context, limit int) ([]TranscodeJob, error) {
	if limit <= 0 {
		limit = 25
	}
	rows, err := s.pool.Query(ctx, `
		SELECT `+transcodeJobSelectColumns+`
		FROM transcode_jobs
		ORDER BY created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("db: list recent transcode jobs: %w", err)
	}
	defer rows.Close()

	var out []TranscodeJob
	for rows.Next() {
		j, err := scanTranscodeJob(rows)
		if err != nil {
			return nil, fmt.Errorf("db: scan transcode job: %w", err)
		}
		out = append(out, *j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("db: iterate transcode jobs: %w", err)
	}
	return out, nil
}

// CountRunningJobs returns the number of currently running transcode and clip jobs.
func (s *Store) CountRunningJobs(ctx context.Context) (transcodeRunning int, clipsRunning int, err error) {
	err = s.pool.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*)::int FROM transcode_jobs WHERE status = 'running'),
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

package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Claim atomically claims the next claimable pending job using FOR UPDATE SKIP LOCKED
// and grants a 120-second lease. Returns (nil, nil) when no job is ready to run.
func (r *PGRepo) Claim(ctx context.Context, workerID string, jobTypes []string) (*Job, error) {
	var row pgx.Row
	if len(jobTypes) > 0 {
		row = r.pool.QueryRow(ctx, `
			WITH next_job AS (
				SELECT j.id AS next_id
				FROM jobs j
				WHERE j.status = 'pending'
				  AND j.scheduled_at <= NOW()
				  AND j.job_type = ANY($2::text[])
				  AND NOT EXISTS (
					  SELECT 1
					  FROM job_dependencies d
					  JOIN jobs dep ON dep.id = d.depends_on
					  WHERE d.job_id = j.id
					    AND dep.status <> 'completed'
				  )
				ORDER BY j.priority DESC, j.scheduled_at ASC, j.created_at ASC
				FOR UPDATE OF j SKIP LOCKED
				LIMIT 1
			)
			UPDATE jobs
			SET status = 'running',
			    worker_id = $1,
			    attempts = attempts + 1,
			    claimed_at = NOW(),
			    lease_expires_at = NOW() + interval '120 seconds',
			    updated_at = NOW()
			FROM next_job
			WHERE jobs.id = next_job.next_id
			RETURNING `+jobsTableSelectColumns,
			workerID, jobTypes,
		)
	} else {
		row = r.pool.QueryRow(ctx, `
			WITH next_job AS (
				SELECT j.id AS next_id
				FROM jobs j
				WHERE j.status = 'pending'
				  AND j.scheduled_at <= NOW()
				  AND NOT EXISTS (
					  SELECT 1
					  FROM job_dependencies d
					  JOIN jobs dep ON dep.id = d.depends_on
					  WHERE d.job_id = j.id
					    AND dep.status <> 'completed'
				  )
				ORDER BY j.priority DESC, j.scheduled_at ASC, j.created_at ASC
				FOR UPDATE OF j SKIP LOCKED
				LIMIT 1
			)
			UPDATE jobs
			SET status = 'running',
			    worker_id = $1,
			    attempts = attempts + 1,
			    claimed_at = NOW(),
			    lease_expires_at = NOW() + interval '120 seconds',
			    updated_at = NOW()
			FROM next_job
			WHERE jobs.id = next_job.next_id
			RETURNING `+jobsTableSelectColumns,
			workerID,
		)
	}

	j, err := scanJob(row)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("jobs: claim job: %w", err)
	}
	return j, nil
}

// Complete marks a running job completed (fenced on workerID & attempts) and promotes
// any blocked downstream jobs whose dependencies have all completed.
// Returns (false, nil, ErrLeaseLost) if the lease is no longer held by this worker/attempt.
func (r *PGRepo) Complete(ctx context.Context, id uuid.UUID, workerID string, attempts int) (bool, []*Job, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: complete begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'completed',
		    completed_at = NOW(),
		    lease_expires_at = NULL,
		    updated_at = NOW(),
		    error = NULL,
		    error_class = NULL
		WHERE id = $1
		  AND status = 'running'
		  AND worker_id = $2
		  AND attempts = $3
	`, id, workerID, attempts)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: mark completed %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil, ErrLeaseLost
	}

	// Lock candidate blocked dependents in deterministic UUID order so concurrent
	// completions of sibling parents serialize cleanly on the shared child.
	candRows, err := tx.Query(ctx, `
		SELECT j.id
		FROM jobs j
		WHERE j.status = 'blocked'
		  AND j.id IN (
			  SELECT d.job_id
			  FROM job_dependencies d
			  WHERE d.depends_on = $1
		  )
		ORDER BY j.id
		FOR UPDATE
	`, id)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: lock candidate dependents of %s: %w", id, err)
	}
	var candidateIDs []uuid.UUID
	for candRows.Next() {
		var cid uuid.UUID
		if err := candRows.Scan(&cid); err != nil {
			candRows.Close()
			return false, nil, fmt.Errorf("jobs: scan candidate dependent: %w", err)
		}
		candidateIDs = append(candidateIDs, cid)
	}
	candRows.Close()
	if err := candRows.Err(); err != nil {
		return false, nil, fmt.Errorf("jobs: iterate candidate dependents: %w", err)
	}

	var promoted []*Job
	if len(candidateIDs) > 0 {
		promoRows, err := tx.Query(ctx, `
			UPDATE jobs
			SET status = 'pending',
			    updated_at = NOW()
			WHERE id = ANY($1::uuid[])
			  AND status = 'blocked'
			  AND NOT EXISTS (
				  SELECT 1
				  FROM job_dependencies d
				  JOIN jobs dep ON dep.id = d.depends_on
				  WHERE d.job_id = jobs.id
				    AND dep.status <> 'completed'
			  )
			RETURNING `+jobSelectColumns,
			candidateIDs,
		)
		if err != nil {
			return false, nil, fmt.Errorf("jobs: promote dependents of %s: %w", id, err)
		}
		promoted, err = scanJobs(promoRows, "scan promoted job", "iterate promoted jobs")
		if err != nil {
			return false, nil, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, nil, fmt.Errorf("jobs: complete commit %s: %w", id, err)
	}
	return true, promoted, nil
}

// Fail marks a running job as failed (fenced on workerID & attempts) and cascades
// permanent failure to all transitive 'blocked' descendants inside a single transaction.
func (r *PGRepo) Fail(ctx context.Context, id uuid.UUID, workerID string, attempts int, errClass, errMsg string) ([]*Job, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("jobs: fail begin tx %s: %w", id, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'failed',
		    error_class = NULLIF($4, ''),
		    error = $5,
		    lease_expires_at = NULL,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
		  AND worker_id = $2
		  AND attempts = $3
	`, id, workerID, attempts, errClass, errMsg)
	if err != nil {
		return nil, fmt.Errorf("jobs: fail job %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrLeaseLost
	}

	cascRows, err := tx.Query(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT d.job_id
			FROM job_dependencies d
			WHERE d.depends_on = $1
			UNION
			SELECT d.job_id
			FROM job_dependencies d
			INNER JOIN descendants anc ON d.depends_on = anc.job_id
		)
		UPDATE jobs
		SET status = 'failed',
		    error_class = 'permanent',
		    error = 'upstream job failed',
		    lease_expires_at = NULL,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id IN (SELECT job_id FROM descendants)
		  AND status = 'blocked'
		RETURNING `+jobSelectColumns,
		id,
	)
	if err != nil {
		return nil, fmt.Errorf("jobs: cascade fail descendants of %s: %w", id, err)
	}
	cascaded, err := scanJobs(cascRows, "scan cascaded failed job", "iterate cascaded failed jobs")
	if err != nil {
		return nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("jobs: fail commit %s: %w", id, err)
	}
	return cascaded, nil
}

// RetryScheduled reschedules a running job for automatic transient backoff retry
// (fenced on workerID & attempts), preserving the incremented attempts count and
// persisting the transient error message for admin visibility.
func (r *PGRepo) RetryScheduled(ctx context.Context, id uuid.UUID, workerID string, attempts int, errMsg string, scheduledAt time.Time) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending',
		    worker_id = NULL,
		    claimed_at = NULL,
		    lease_expires_at = NULL,
		    error_class = 'transient',
		    error = NULLIF($4, ''),
		    scheduled_at = $5,
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
		  AND worker_id = $2
		  AND attempts = $3
	`, id, workerID, attempts, errMsg, scheduledAt)
	if err != nil {
		return fmt.Errorf("jobs: retry scheduled %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// RetryJob manually resets a failed or cancelled job back to pending (or blocked
// if any dependency is not yet completed), clearing attempts and errors.
func (r *PGRepo) RetryJob(ctx context.Context, id uuid.UUID) (*Job, error) {
	j, err := scanJob(r.pool.QueryRow(ctx, `
		UPDATE jobs
		SET status = CASE
				WHEN EXISTS (
					SELECT 1
					FROM job_dependencies d
					JOIN jobs dep ON dep.id = d.depends_on
					WHERE d.job_id = jobs.id
					  AND dep.status <> 'completed'
				) THEN 'blocked'
				ELSE 'pending'
			END,
			attempts = 0,
			scheduled_at = NOW(),
			worker_id = NULL,
			claimed_at = NULL,
			lease_expires_at = NULL,
			completed_at = NULL,
			error = NULL,
			error_class = NULL,
			progress = NULL,
			updated_at = NOW()
		WHERE id = $1
		  AND status IN ('failed', 'cancelled')
		RETURNING `+jobSelectColumns,
		id,
	))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("jobs: retry job %s: %w", id, err)
	}
	if err := r.attachDependencies(ctx, []*Job{j}); err != nil {
		return nil, err
	}
	return j, nil
}

// RetryBatch resets all failed jobs in batchID back to pending or blocked
// depending on their upstream dependencies, with attempts=0 and scheduled_at=NOW().
func (r *PGRepo) RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	rows, err := r.pool.Query(ctx, `
		UPDATE jobs
		SET status = CASE
				WHEN EXISTS (
					SELECT 1
					FROM job_dependencies d
					JOIN jobs dep ON dep.id = d.depends_on
					WHERE d.job_id = jobs.id
					  AND dep.status <> 'completed'
				) THEN 'blocked'
				ELSE 'pending'
			END,
			attempts = 0,
			scheduled_at = NOW(),
			worker_id = NULL,
			claimed_at = NULL,
			lease_expires_at = NULL,
			completed_at = NULL,
			error = NULL,
			error_class = NULL,
			progress = NULL,
			updated_at = NOW()
		WHERE batch_id = $1
		  AND status = 'failed'
		RETURNING `+jobSelectColumns,
		batchID,
	)
	if err != nil {
		return nil, fmt.Errorf("jobs: retry batch %s: %w", batchID, err)
	}
	retried, err := scanJobs(rows, "scan retried batch job", "iterate retried batch jobs")
	if err != nil {
		return nil, err
	}
	if err := r.attachDependencies(ctx, retried); err != nil {
		return nil, err
	}
	return retried, nil
}

// CancelJob cancels a pending, blocked, or running job and cascades cancellation
// to all transitive 'blocked' descendants inside a single transaction.
func (r *PGRepo) CancelJob(ctx context.Context, id uuid.UUID) (bool, []*Job, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: cancel job begin tx %s: %w", id, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'cancelled',
		    lease_expires_at = NULL,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id = $1
		  AND status IN ('pending', 'blocked', 'running')
	`, id)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: cancel job %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil, nil
	}

	cascRows, err := tx.Query(ctx, `
		WITH RECURSIVE descendants AS (
			SELECT d.job_id
			FROM job_dependencies d
			WHERE d.depends_on = $1
			UNION
			SELECT d.job_id
			FROM job_dependencies d
			INNER JOIN descendants anc ON d.depends_on = anc.job_id
		)
		UPDATE jobs
		SET status = 'cancelled',
		    lease_expires_at = NULL,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id IN (SELECT job_id FROM descendants)
		  AND status = 'blocked'
		RETURNING `+jobSelectColumns,
		id,
	)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: cascade cancel descendants of %s: %w", id, err)
	}
	cascaded, err := scanJobs(cascRows, "scan cascaded cancelled job", "iterate cascaded cancelled jobs")
	if err != nil {
		return false, nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return false, nil, fmt.Errorf("jobs: cancel job commit %s: %w", id, err)
	}
	return true, cascaded, nil
}

// CancelBatch cancels all pending, blocked, and running jobs in a batch.
func (r *PGRepo) CancelBatch(ctx context.Context, batchID uuid.UUID) (int, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'cancelled',
		    lease_expires_at = NULL,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE batch_id = $1
		  AND status IN ('pending', 'blocked', 'running')
	`, batchID)
	if err != nil {
		return 0, fmt.Errorf("jobs: cancel batch %s: %w", batchID, err)
	}
	return int(tag.RowsAffected()), nil
}

// Heartbeat refreshes lease_expires_at and updated_at (and optional progress JSONB)
// on a running job fenced by workerID & attempts. Returns ErrLeaseLost if ownership was lost.
func (r *PGRepo) Heartbeat(ctx context.Context, id uuid.UUID, workerID string, attempts int, progress *JobProgress) error {
	if progress == nil {
		tag, err := r.pool.Exec(ctx, `
			UPDATE jobs
			SET lease_expires_at = NOW() + interval '120 seconds',
			    updated_at = NOW()
			WHERE id = $1
			  AND status = 'running'
			  AND worker_id = $2
			  AND attempts = $3
		`, id, workerID, attempts)
		if err != nil {
			return fmt.Errorf("jobs: heartbeat %s: %w", id, err)
		}
		if tag.RowsAffected() == 0 {
			return ErrLeaseLost
		}
		return nil
	}

	b, err := json.Marshal(progress)
	if err != nil {
		return fmt.Errorf("jobs: marshal heartbeat progress %s: %w", id, err)
	}
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET progress = $4::jsonb,
		    lease_expires_at = NOW() + interval '120 seconds',
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
		  AND worker_id = $2
		  AND attempts = $3
	`, id, workerID, attempts, b)
	if err != nil {
		return fmt.Errorf("jobs: heartbeat progress %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Unclaim returns a running job to pending during graceful shutdown (fenced on workerID & attempts)
// and decrements attempts (floored at 0) so restarts do not consume retry budget.
func (r *PGRepo) Unclaim(ctx context.Context, id uuid.UUID, workerID string, attempts int) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending',
		    worker_id = NULL,
		    claimed_at = NULL,
		    lease_expires_at = NULL,
		    attempts = GREATEST(attempts - 1, 0),
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
		  AND worker_id = $2
		  AND attempts = $3
	`, id, workerID, attempts)
	if err != nil {
		return fmt.Errorf("jobs: unclaim job %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// ResetOrphanedJobs resets running jobs owned by workerPrefix back to pending on daemon startup,
// cleanly decrementing attempts so crashes do not burn retries.
func (r *PGRepo) ResetOrphanedJobs(ctx context.Context, workerPrefix string) (int, error) {
	prefix := strings.TrimSpace(workerPrefix)
	if prefix == "" {
		tag, err := r.pool.Exec(ctx, `
			UPDATE jobs
			SET status = 'pending',
			    worker_id = NULL,
			    claimed_at = NULL,
			    lease_expires_at = NULL,
			    attempts = GREATEST(attempts - 1, 0),
			    updated_at = NOW()
			WHERE status = 'running'
		`)
		if err != nil {
			return 0, fmt.Errorf("jobs: reset orphaned jobs: %w", err)
		}
		return int(tag.RowsAffected()), nil
	}

	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending',
		    worker_id = NULL,
		    claimed_at = NULL,
		    lease_expires_at = NULL,
		    attempts = GREATEST(attempts - 1, 0),
		    updated_at = NOW()
		WHERE status = 'running'
		  AND starts_with(COALESCE(worker_id, ''), $1 || ':')
	`, prefix)
	if err != nil {
		return 0, fmt.Errorf("jobs: reset orphaned jobs for prefix %q: %w", prefix, err)
	}
	return int(tag.RowsAffected()), nil
}

// ReapStale checks running jobs whose lease has expired, returning them to pending
// when retries remain or failing them (and cascading failure to blocked descendants) otherwise.
func (r *PGRepo) ReapStale(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("jobs: reap stale begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		UPDATE jobs
		SET status = CASE
				WHEN attempts < max_retries THEN 'pending'
				ELSE 'failed'
			END,
			worker_id = NULL,
			claimed_at = NULL,
			lease_expires_at = NULL,
			completed_at = CASE
				WHEN attempts < max_retries THEN NULL
				ELSE NOW()
			END,
			error_class = CASE
				WHEN attempts < max_retries THEN 'transient'
				ELSE 'transient'
			END,
			error = CASE
				WHEN attempts < max_retries THEN 'job lease expired (retrying)'
				ELSE 'job timed out (stale lease)'
			END,
			updated_at = NOW()
		WHERE status = 'running'
		  AND COALESCE(lease_expires_at, updated_at + make_interval(secs => timeout_seconds)) < NOW()
		RETURNING id, status
	`)
	if err != nil {
		return 0, fmt.Errorf("jobs: reap stale jobs: %w", err)
	}

	var (
		reaped    int
		failedIDs []uuid.UUID
	)
	for rows.Next() {
		var (
			id     uuid.UUID
			status string
		)
		if scanErr := rows.Scan(&id, &status); scanErr != nil {
			rows.Close()
			return 0, fmt.Errorf("jobs: scan reaped job: %w", scanErr)
		}
		reaped++
		if status == StatusFailed {
			failedIDs = append(failedIDs, id)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("jobs: iterate reaped jobs: %w", err)
	}

	if len(failedIDs) > 0 {
		if _, err := tx.Exec(ctx, `
			WITH RECURSIVE descendants AS (
				SELECT d.job_id
				FROM job_dependencies d
				WHERE d.depends_on = ANY($1::uuid[])
				UNION
				SELECT d.job_id
				FROM job_dependencies d
				INNER JOIN descendants anc ON d.depends_on = anc.job_id
			)
			UPDATE jobs
			SET status = 'failed',
			    error_class = 'permanent',
			    error = 'upstream job failed',
			    lease_expires_at = NULL,
			    completed_at = NOW(),
			    updated_at = NOW()
			WHERE id IN (SELECT job_id FROM descendants)
			  AND status = 'blocked'
		`, failedIDs); err != nil {
			return 0, fmt.Errorf("jobs: cascade reap stale failures: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("jobs: reap stale commit tx: %w", err)
	}
	return reaped, nil
}

package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
)

const uncompletedDepsSubquery = `SELECT 1
	FROM job_dependencies d
	JOIN jobs dep ON dep.id = d.depends_on
	WHERE d.job_id = %s
	  AND dep.status <> 'completed'`

func buildRetryJobsUpdate() sq.UpdateBuilder {
	return psql.Update("jobs").
		Set("status", sq.Expr(`CASE
			WHEN EXISTS (`+fmt.Sprintf(uncompletedDepsSubquery, "jobs.id")+`) THEN 'blocked'
			ELSE 'pending'
		END`)).
		Set("attempts", 0).
		Set("scheduled_at", sq.Expr("NOW()")).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("completed_at", nil).
		Set("error", nil).
		Set("error_class", nil).
		Set("progress", nil).
		Set("updated_at", sq.Expr("NOW()"))
}

func descendantsCTE(rootPredicate string) string {
	return `WITH RECURSIVE descendants AS (
		SELECT d.job_id
		FROM job_dependencies d
		WHERE ` + rootPredicate + `
		UNION
		SELECT d.job_id
		FROM job_dependencies d
		INNER JOIN descendants anc ON d.depends_on = anc.job_id
	)`
}

// Claim atomically claims the next claimable pending job using FOR UPDATE SKIP LOCKED
// and grants a 120-second lease. Returns (nil, nil) when no job is ready to run.
func (r *PGRepo) Claim(ctx context.Context, workerID string, jobTypes []string) (*Job, error) {
	nextJob := sq.Select("j.id AS next_id").
		From("jobs j").
		Where(sq.Eq{"j.status": StatusPending}).
		Where("j.scheduled_at <= NOW()").
		Where("NOT EXISTS (" + fmt.Sprintf(uncompletedDepsSubquery, "j.id") + ")").
		OrderBy("j.priority DESC", "j.scheduled_at ASC", "j.created_at ASC").
		Limit(1).
		Suffix("FOR UPDATE OF j SKIP LOCKED")
	if len(jobTypes) > 0 {
		nextJob = nextJob.Where(sq.Expr("j.job_type = ANY(?::text[])", jobTypes))
	}
	nextSQL, nextArgs, err := nextJob.ToSql()
	if err != nil {
		return nil, fmt.Errorf("jobs: build claim cte: %w", err)
	}

	claimQ := psql.Update("jobs").
		Prefix("WITH next_job AS ("+nextSQL+")", nextArgs...).
		Set("status", StatusRunning).
		Set("worker_id", workerID).
		Set("attempts", sq.Expr("attempts + 1")).
		Set("claimed_at", sq.Expr("NOW()")).
		Set("lease_expires_at", sq.Expr("NOW() + interval '120 seconds'")).
		Set("updated_at", sq.Expr("NOW()")).
		From("next_job").
		Where("jobs.id = next_job.next_id").
		Suffix("RETURNING " + jobsTableSelectColumns)

	j, err := scanJob(queryRowSQL(ctx, r.pool, claimQ))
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

	completeQ := psql.Update("jobs").
		Set("status", StatusCompleted).
		Set("completed_at", sq.Expr("NOW()")).
		Set("lease_expires_at", nil).
		Set("updated_at", sq.Expr("NOW()")).
		Set("error", nil).
		Set("error_class", nil).
		Where(sq.Eq{"id": id, "status": StatusRunning, "worker_id": workerID, "attempts": attempts})
	tag, err := execSQL(ctx, tx, completeQ)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: mark completed %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil, ErrLeaseLost
	}

	// Lock candidate blocked dependents in deterministic UUID order so concurrent
	// completions of sibling parents serialize cleanly on the shared child.
	candQ := psql.Select("j.id").
		From("jobs j").
		Where(sq.Eq{"j.status": StatusBlocked}).
		Where("j.id IN (SELECT d.job_id FROM job_dependencies d WHERE d.depends_on = ?)", id).
		OrderBy("j.id").
		Suffix("FOR UPDATE")
	candRows, err := querySQL(ctx, tx, candQ)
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
		promoQ := psql.Update("jobs").
			Set("status", StatusPending).
			Set("updated_at", sq.Expr("NOW()")).
			Where(sq.Expr("id = ANY(?::uuid[])", candidateIDs)).
			Where(sq.Eq{"status": StatusBlocked}).
			Where("NOT EXISTS (" + fmt.Sprintf(uncompletedDepsSubquery, "jobs.id") + ")").
			Suffix("RETURNING " + jobSelectColumns)
		promoRows, err := querySQL(ctx, tx, promoQ)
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

	failQ := psql.Update("jobs").
		Set("status", StatusFailed).
		Set("error_class", sq.Expr("NULLIF(?, '')", errClass)).
		Set("error", errMsg).
		Set("lease_expires_at", nil).
		Set("completed_at", sq.Expr("NOW()")).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id, "status": StatusRunning, "worker_id": workerID, "attempts": attempts})
	tag, err := execSQL(ctx, tx, failQ)
	if err != nil {
		return nil, fmt.Errorf("jobs: fail job %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return nil, ErrLeaseLost
	}

	cascQ := psql.Update("jobs").
		Prefix(descendantsCTE("d.depends_on = ?"), id).
		Set("status", StatusFailed).
		Set("error_class", ErrClassPermanent).
		Set("error", "upstream job failed").
		Set("lease_expires_at", nil).
		Set("completed_at", sq.Expr("NOW()")).
		Set("updated_at", sq.Expr("NOW()")).
		Where("id IN (SELECT job_id FROM descendants)").
		Where(sq.Eq{"status": StatusBlocked}).
		Suffix("RETURNING " + jobSelectColumns)
	cascRows, err := querySQL(ctx, tx, cascQ)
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
	q := psql.Update("jobs").
		Set("status", StatusPending).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("error_class", ErrClassTransient).
		Set("error", sq.Expr("NULLIF(?, '')", errMsg)).
		Set("scheduled_at", scheduledAt).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id, "status": StatusRunning, "worker_id": workerID, "attempts": attempts})
	tag, err := execSQL(ctx, r.pool, q)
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
	q := buildRetryJobsUpdate().
		Where(sq.Eq{"id": id, "status": []string{StatusFailed, StatusCancelled}}).
		Suffix("RETURNING " + jobSelectColumns)
	j, err := scanJob(queryRowSQL(ctx, r.pool, q))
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
	q := buildRetryJobsUpdate().
		Where(sq.Eq{"batch_id": batchID, "status": StatusFailed}).
		Suffix("RETURNING " + jobSelectColumns)
	rows, err := querySQL(ctx, r.pool, q)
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

	cancelQ := psql.Update("jobs").
		Set("status", StatusCancelled).
		Set("lease_expires_at", nil).
		Set("completed_at", sq.Expr("NOW()")).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id, "status": []string{StatusPending, StatusBlocked, StatusRunning}})
	tag, err := execSQL(ctx, tx, cancelQ)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: cancel job %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil, nil
	}

	cascQ := psql.Update("jobs").
		Prefix(descendantsCTE("d.depends_on = ?"), id).
		Set("status", StatusCancelled).
		Set("lease_expires_at", nil).
		Set("completed_at", sq.Expr("NOW()")).
		Set("updated_at", sq.Expr("NOW()")).
		Where("id IN (SELECT job_id FROM descendants)").
		Where(sq.Eq{"status": StatusBlocked}).
		Suffix("RETURNING " + jobSelectColumns)
	cascRows, err := querySQL(ctx, tx, cascQ)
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
	q := psql.Update("jobs").
		Set("status", StatusCancelled).
		Set("lease_expires_at", nil).
		Set("completed_at", sq.Expr("NOW()")).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"batch_id": batchID, "status": []string{StatusPending, StatusBlocked, StatusRunning}})
	tag, err := execSQL(ctx, r.pool, q)
	if err != nil {
		return 0, fmt.Errorf("jobs: cancel batch %s: %w", batchID, err)
	}
	return int(tag.RowsAffected()), nil
}

// Heartbeat refreshes lease_expires_at and updated_at (and optional progress JSONB)
// on a running job fenced by workerID & attempts. Returns ErrLeaseLost if ownership was lost.
func (r *PGRepo) Heartbeat(ctx context.Context, id uuid.UUID, workerID string, attempts int, progress *JobProgress) error {
	q := psql.Update("jobs").
		Set("lease_expires_at", sq.Expr("NOW() + interval '120 seconds'")).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id, "status": StatusRunning, "worker_id": workerID, "attempts": attempts})

	if progress != nil {
		b, err := json.Marshal(progress)
		if err != nil {
			return fmt.Errorf("jobs: marshal heartbeat progress %s: %w", id, err)
		}
		q = q.Set("progress", sq.Expr("?::jsonb", b))
	}

	tag, err := execSQL(ctx, r.pool, q)
	if err != nil {
		return fmt.Errorf("jobs: heartbeat %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return ErrLeaseLost
	}
	return nil
}

// Unclaim returns a running job to pending during graceful shutdown (fenced on workerID & attempts)
// and decrements attempts (floored at 0) so restarts do not consume retry budget.
func (r *PGRepo) Unclaim(ctx context.Context, id uuid.UUID, workerID string, attempts int) error {
	q := psql.Update("jobs").
		Set("status", StatusPending).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("attempts", sq.Expr("GREATEST(attempts - 1, 0)")).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"id": id, "status": StatusRunning, "worker_id": workerID, "attempts": attempts})
	tag, err := execSQL(ctx, r.pool, q)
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
	q := psql.Update("jobs").
		Set("status", StatusPending).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("attempts", sq.Expr("GREATEST(attempts - 1, 0)")).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"status": StatusRunning})
	if prefix != "" {
		q = q.Where("starts_with(COALESCE(worker_id, ''), ? || ':')", prefix)
	}
	tag, err := execSQL(ctx, r.pool, q)
	if err != nil {
		if prefix != "" {
			return 0, fmt.Errorf("jobs: reset orphaned jobs for prefix %q: %w", prefix, err)
		}
		return 0, fmt.Errorf("jobs: reset orphaned jobs: %w", err)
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

	reapQ := psql.Update("jobs").
		Set("status", sq.Expr("CASE WHEN attempts < max_retries THEN 'pending' ELSE 'failed' END")).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("completed_at", sq.Expr("CASE WHEN attempts < max_retries THEN NULL ELSE NOW() END")).
		Set("error_class", ErrClassTransient).
		Set("error", sq.Expr("CASE WHEN attempts < max_retries THEN 'job lease expired (retrying)' ELSE 'job timed out (stale lease)' END")).
		Set("updated_at", sq.Expr("NOW()")).
		Where(sq.Eq{"status": StatusRunning}).
		Where("COALESCE(lease_expires_at, updated_at + make_interval(secs => timeout_seconds)) < NOW()").
		Suffix("RETURNING id, status")
	rows, err := querySQL(ctx, tx, reapQ)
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
		cascQ := psql.Update("jobs").
			Prefix(descendantsCTE("d.depends_on = ANY(?::uuid[])"), failedIDs).
			Set("status", StatusFailed).
			Set("error_class", ErrClassPermanent).
			Set("error", "upstream job failed").
			Set("lease_expires_at", nil).
			Set("completed_at", sq.Expr("NOW()")).
			Set("updated_at", sq.Expr("NOW()")).
			Where("id IN (SELECT job_id FROM descendants)").
			Where(sq.Eq{"status": StatusBlocked})
		if _, err := execSQL(ctx, tx, cascQ); err != nil {
			return 0, fmt.Errorf("jobs: cascade reap stale failures: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("jobs: reap stale commit tx: %w", err)
	}
	return reaped, nil
}

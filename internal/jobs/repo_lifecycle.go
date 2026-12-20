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

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/dbtx"
)

func uncompletedDepsSelect(jobIDCol string) sq.SelectBuilder {
	return sq.Select("1").
		From("job_dependencies d").
		Join("jobs dep ON dep.id = d.depends_on").
		Where("d.job_id = " + jobIDCol).
		Where(sq.NotEq{"dep.status": StatusCompleted})
}

func fencedRunningJobFilter(id uuid.UUID, workerID string, attempts int) sq.Eq {
	return sq.Eq{
		"id":        id,
		"status":    StatusRunning,
		"worker_id": workerID,
		"attempts":  attempts,
	}
}

func buildRetryJobsUpdate() sq.UpdateBuilder {
	statusCase := sq.Case().
		When(db.ExistsExpr(uncompletedDepsSelect("jobs.id")), sq.Expr("?", StatusBlocked)).
		Else(sq.Expr("?", StatusPending))
	return db.Psql.Update("jobs").
		Set("status", statusCase).
		Set("attempts", 0).
		Set("scheduled_at", db.NowExpr).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("completed_at", nil).
		Set("error", nil).
		Set("error_class", nil).
		Set("progress", nil).
		Set("updated_at", db.NowExpr)
}

func buildUnclaimJobsUpdate() sq.UpdateBuilder {
	return db.Psql.Update("jobs").
		Set("status", StatusPending).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("attempts", sq.Expr("GREATEST(attempts - 1, 0)")).
		Set("updated_at", db.NowExpr)
}

func buildDescendantsCTE(rootCond sq.Sqlizer) sq.Sqlizer {
	base := sq.Select("d.job_id").
		From("job_dependencies d").
		Where(rootCond)
	recursive := sq.Select("d.job_id").
		From("job_dependencies d").
		InnerJoin("descendants anc ON d.depends_on = anc.job_id")
	return db.WithRecursiveCTE("descendants", base, recursive)
}

func buildCascadeDescendantsUpdate(rootCond sq.Sqlizer, status string) sq.UpdateBuilder {
	return db.Psql.Update("jobs").
		PrefixExpr(buildDescendantsCTE(rootCond)).
		Set("status", status).
		Set("lease_expires_at", nil).
		Set("completed_at", db.NowExpr).
		Set("updated_at", db.NowExpr).
		Where(db.InSubquery("id", sq.Select("job_id").From("descendants"))).
		Where(sq.Eq{"status": StatusBlocked})
}

func buildClaimQuery(workerID string, jobTypes []string) sq.UpdateBuilder {
	nextJob := sq.Select("j.id AS next_id").
		From("jobs j").
		Where(sq.Eq{"j.status": StatusPending}).
		Where("j.scheduled_at <= NOW()").
		Where(db.NotExistsExpr(uncompletedDepsSelect("j.id"))).
		OrderBy("j.priority DESC", "j.scheduled_at ASC", "j.created_at ASC").
		Limit(1).
		Suffix("FOR UPDATE OF j SKIP LOCKED")
	if len(jobTypes) > 0 {
		nextJob = nextJob.Where(sq.Expr("j.job_type = ANY(?::text[])", jobTypes))
	}
	return db.Psql.Update("jobs").
		PrefixExpr(db.WithCTE("next_job", nextJob)).
		Set("status", StatusRunning).
		Set("worker_id", workerID).
		Set("attempts", sq.Expr("attempts + 1")).
		Set("claimed_at", db.NowExpr).
		Set("lease_expires_at", sq.Expr("NOW() + interval '120 seconds'")).
		Set("updated_at", db.NowExpr).
		From("next_job").
		Where("jobs.id = next_job.next_id").
		Suffix(db.Returning(db.PrefixColumns("jobs", jobColumns)...))
}

func (r *PGRepo) Claim(ctx context.Context, workerID string, jobTypes []string) (*Job, error) {
	j, err := scanJob(r.store.QueryRow(ctx, buildClaimQuery(workerID, jobTypes)))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("jobs: claim job: %w", err)
	}
	return j, nil
}

func (r *PGRepo) Complete(ctx context.Context, id uuid.UUID, workerID string, attempts int) (bool, []*Job, error) {
	var promoted []*Job
	err := dbtx.Execute(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) error {
		completeQ := db.Psql.Update("jobs").
			Set("status", StatusCompleted).
			Set("completed_at", db.NowExpr).
			Set("lease_expires_at", nil).
			Set("updated_at", db.NowExpr).
			Set("error", nil).
			Set("error_class", nil).
			Where(fencedRunningJobFilter(id, workerID, attempts))
		affected, err := r.store.Exec(ctx, completeQ)
		if err != nil {
			return fmt.Errorf("jobs: mark completed %s: %w", id, err)
		}
		if affected == 0 {
			return ErrLeaseLost
		}

		// Lock candidate blocked dependents in deterministic UUID order so concurrent
		// completions of sibling parents serialize cleanly on the shared child.
		depSub := sq.Select("d.job_id").
			From("job_dependencies d").
			Where(sq.Eq{"d.depends_on": id})
		candQ := db.Psql.Select("j.id").
			From("jobs j").
			Where(sq.Eq{"j.status": StatusBlocked}).
			Where(db.InSubquery("j.id", depSub)).
			OrderBy("j.id").
			Suffix("FOR UPDATE")
		candidateIDs, err := db.CollectRows(ctx, r.store, candQ, func(row db.Row) (uuid.UUID, error) {
			var cid uuid.UUID
			err := row.Scan(&cid)
			return cid, err
		})
		if err != nil {
			return fmt.Errorf("jobs: lock candidate dependents of %s: %w", id, err)
		}

		if len(candidateIDs) > 0 {
			promoQ := db.Psql.Update("jobs").
				Set("status", StatusPending).
				Set("updated_at", db.NowExpr).
				Where(sq.Expr("id = ANY(?::uuid[])", candidateIDs)).
				Where(sq.Eq{"status": StatusBlocked}).
				Where(db.NotExistsExpr(uncompletedDepsSelect("jobs.id"))).
				Suffix(db.Returning(jobColumns...))
			promoted, err = db.CollectRows(ctx, r.store, promoQ, scanJob)
			if err != nil {
				return fmt.Errorf("jobs: promote dependents of %s: %w", id, err)
			}
		}
		return nil
	})
	if err != nil {
		return false, nil, err
	}
	return true, promoted, nil
}

func (r *PGRepo) Fail(ctx context.Context, id uuid.UUID, workerID string, attempts int, errClass, errMsg string) ([]*Job, error) {
	return dbtx.Do(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) ([]*Job, error) {
		failQ := db.Psql.Update("jobs").
			Set("status", StatusFailed).
			Set("error_class", sq.Expr("NULLIF(?, '')", errClass)).
			Set("error", errMsg).
			Set("lease_expires_at", nil).
			Set("completed_at", db.NowExpr).
			Set("updated_at", db.NowExpr).
			Where(fencedRunningJobFilter(id, workerID, attempts))
		affected, err := r.store.Exec(ctx, failQ)
		if err != nil {
			return nil, fmt.Errorf("jobs: fail job %s: %w", id, err)
		}
		if affected == 0 {
			return nil, ErrLeaseLost
		}

		cascQ := buildCascadeDescendantsUpdate(sq.Eq{"d.depends_on": id}, StatusFailed).
			Set("error_class", ErrClassPermanent).
			Set("error", cascadedFailureErrorMsg).
			Suffix(db.Returning(jobColumns...))
		cascaded, err := db.CollectRows(ctx, r.store, cascQ, scanJob)
		if err != nil {
			return nil, fmt.Errorf("jobs: cascade fail descendants of %s: %w", id, err)
		}
		return cascaded, nil
	})
}

func (r *PGRepo) RetryScheduled(ctx context.Context, id uuid.UUID, workerID string, attempts int, errMsg string, scheduledAt time.Time) error {
	q := db.Psql.Update("jobs").
		Set("status", StatusPending).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("error_class", ErrClassTransient).
		Set("error", sq.Expr("NULLIF(?, '')", errMsg)).
		Set("scheduled_at", scheduledAt).
		Set("updated_at", db.NowExpr).
		Where(fencedRunningJobFilter(id, workerID, attempts))
	affected, err := r.store.Exec(ctx, q)
	if err != nil {
		return fmt.Errorf("jobs: retry scheduled %s: %w", id, err)
	}
	if affected == 0 {
		return ErrLeaseLost
	}
	return nil
}

const cascadedFailureErrorMsg = "upstream job failed"

func (r *PGRepo) RetryJob(ctx context.Context, id uuid.UUID) (*Job, error) {
	j, err := dbtx.Do(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) (*Job, error) {
		q := buildRetryJobsUpdate().
			Where(sq.Eq{"id": id, "status": []string{StatusFailed, StatusCancelled}}).
			Suffix(db.Returning(jobColumns...))
		retried, err := scanJob(r.store.QueryRow(ctx, q))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil, ErrNotFound
			}
			return nil, fmt.Errorf("jobs: retry job %s: %w", id, err)
		}

		// Revive transitive descendants that only failed due to upstream cascade so they
		// wait cleanly in 'blocked' until this retried root completes.
		reviveQ := db.Psql.Update("jobs").
			PrefixExpr(buildDescendantsCTE(sq.Eq{"d.depends_on": id})).
			Set("status", StatusBlocked).
			Set("attempts", 0).
			Set("scheduled_at", db.NowExpr).
			Set("worker_id", nil).
			Set("claimed_at", nil).
			Set("lease_expires_at", nil).
			Set("completed_at", nil).
			Set("error", nil).
			Set("error_class", nil).
			Set("progress", nil).
			Set("updated_at", db.NowExpr).
			Where(db.InSubquery("id", sq.Select("job_id").From("descendants"))).
			Where(sq.Eq{"status": StatusFailed, "error": cascadedFailureErrorMsg})
		if _, err := r.store.Exec(ctx, reviveQ); err != nil {
			return nil, fmt.Errorf("jobs: revive cascaded descendants of %s: %w", id, err)
		}

		return retried, nil
	})
	if err != nil {
		return nil, err
	}
	if err := r.attachDependencies(ctx, []*Job{j}); err != nil {
		return nil, err
	}
	return j, nil
}

func (r *PGRepo) RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	q := buildRetryJobsUpdate().
		Where(sq.Eq{"batch_id": batchID, "status": StatusFailed}).
		Suffix(db.Returning(jobColumns...))
	retried, err := db.CollectRows(ctx, r.store, q, scanJob)
	if err != nil {
		return nil, fmt.Errorf("jobs: retry batch %s: %w", batchID, err)
	}
	if err := r.attachDependencies(ctx, retried); err != nil {
		return nil, err
	}
	return retried, nil
}

func (r *PGRepo) CancelJob(ctx context.Context, id uuid.UUID) (bool, []*Job, error) {
	var (
		cancelled bool
		cascaded  []*Job
	)
	err := dbtx.Execute(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) error {
		cancelQ := db.Psql.Update("jobs").
			Set("status", StatusCancelled).
			Set("lease_expires_at", nil).
			Set("completed_at", db.NowExpr).
			Set("updated_at", db.NowExpr).
			Where(sq.Eq{"id": id, "status": []string{StatusPending, StatusBlocked, StatusRunning}})
		affected, err := r.store.Exec(ctx, cancelQ)
		if err != nil {
			return fmt.Errorf("jobs: cancel job %s: %w", id, err)
		}
		if affected == 0 {
			return nil
		}
		cancelled = true

		cascQ := buildCascadeDescendantsUpdate(sq.Eq{"d.depends_on": id}, StatusCancelled).
			Suffix(db.Returning(jobColumns...))
		cascaded, err = db.CollectRows(ctx, r.store, cascQ, scanJob)
		if err != nil {
			return fmt.Errorf("jobs: cascade cancel descendants of %s: %w", id, err)
		}
		return nil
	})
	if err != nil {
		return false, nil, err
	}
	return cancelled, cascaded, nil
}

func (r *PGRepo) CancelBatch(ctx context.Context, batchID uuid.UUID) (int, error) {
	q := db.Psql.Update("jobs").
		Set("status", StatusCancelled).
		Set("lease_expires_at", nil).
		Set("completed_at", db.NowExpr).
		Set("updated_at", db.NowExpr).
		Where(sq.Eq{"batch_id": batchID, "status": []string{StatusPending, StatusBlocked, StatusRunning}})
	affected, err := r.store.Exec(ctx, q)
	if err != nil {
		return 0, fmt.Errorf("jobs: cancel batch %s: %w", batchID, err)
	}
	return int(affected), nil
}

func (r *PGRepo) Heartbeat(ctx context.Context, id uuid.UUID, workerID string, attempts int, progress *JobProgress) error {
	q := db.Psql.Update("jobs").
		Set("lease_expires_at", sq.Expr("NOW() + interval '120 seconds'")).
		Set("updated_at", db.NowExpr).
		Where(fencedRunningJobFilter(id, workerID, attempts))

	if progress != nil {
		b, err := json.Marshal(progress)
		if err != nil {
			return fmt.Errorf("jobs: marshal heartbeat progress %s: %w", id, err)
		}
		q = q.Set("progress", sq.Expr("?::jsonb", b))
	}

	affected, err := r.store.Exec(ctx, q)
	if err != nil {
		return fmt.Errorf("jobs: heartbeat %s: %w", id, err)
	}
	if affected == 0 {
		return ErrLeaseLost
	}
	return nil
}

func (r *PGRepo) Unclaim(ctx context.Context, id uuid.UUID, workerID string, attempts int) error {
	q := buildUnclaimJobsUpdate().Where(fencedRunningJobFilter(id, workerID, attempts))
	affected, err := r.store.Exec(ctx, q)
	if err != nil {
		return fmt.Errorf("jobs: unclaim job %s: %w", id, err)
	}
	if affected == 0 {
		return ErrLeaseLost
	}
	return nil
}

func (r *PGRepo) ResetOrphanedJobs(ctx context.Context, workerPrefix string) (int, error) {
	prefix := strings.TrimSpace(workerPrefix)
	q := buildUnclaimJobsUpdate().Where(sq.Eq{"status": StatusRunning})
	if prefix != "" {
		q = q.Where("starts_with(COALESCE(worker_id, ''), ? || ':')", prefix)
	}
	affected, err := r.store.Exec(ctx, q)
	if err != nil {
		if prefix != "" {
			return 0, fmt.Errorf("jobs: reset orphaned jobs for prefix %q: %w", prefix, err)
		}
		return 0, fmt.Errorf("jobs: reset orphaned jobs: %w", err)
	}
	return int(affected), nil
}

func (r *PGRepo) ReapStale(ctx context.Context) (int, error) {
	type reapedJob struct {
		id     uuid.UUID
		status string
	}
	return dbtx.Do(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) (int, error) {
		reapQ := db.Psql.Update("jobs").
			Set("status", sq.Case().When("attempts < max_retries", sq.Expr("?", StatusPending)).Else(sq.Expr("?", StatusFailed))).
			Set("worker_id", nil).
			Set("claimed_at", nil).
			Set("lease_expires_at", nil).
			Set("completed_at", sq.Case().When("attempts < max_retries", sq.Expr("NULL")).Else(db.NowExpr)).
			Set("error_class", ErrClassTransient).
			Set("error", sq.Case().When("attempts < max_retries", sq.Expr("?", "job lease expired (retrying)")).Else(sq.Expr("?", "job timed out (stale lease)"))).
			Set("updated_at", db.NowExpr).
			Where(sq.Eq{"status": StatusRunning}).
			Where("COALESCE(lease_expires_at, updated_at + make_interval(secs => timeout_seconds)) < NOW()").
			Suffix(db.Returning("id", "status"))
		reapedRows, err := db.CollectRows(ctx, r.store, reapQ, func(row db.Row) (reapedJob, error) {
			var rj reapedJob
			err := row.Scan(&rj.id, &rj.status)
			return rj, err
		})
		if err != nil {
			return 0, fmt.Errorf("jobs: reap stale jobs: %w", err)
		}

		var failedIDs []uuid.UUID
		for _, rj := range reapedRows {
			if rj.status == StatusFailed {
				failedIDs = append(failedIDs, rj.id)
			}
		}

		if len(failedIDs) > 0 {
			cascQ := buildCascadeDescendantsUpdate(sq.Expr("d.depends_on = ANY(?::uuid[])", failedIDs), StatusFailed).
				Set("error_class", ErrClassPermanent).
				Set("error", cascadedFailureErrorMsg)
			if _, err := r.store.Exec(ctx, cascQ); err != nil {
				return 0, fmt.Errorf("jobs: cascade reap stale failures: %w", err)
			}
		}
		return len(reapedRows), nil
	})
}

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

	"github.com/Shiro836/forsen-vods/internal/dbtx"
	"github.com/Shiro836/forsen-vods/internal/sqlutil"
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
		When(sqlutil.ExistsExpr(uncompletedDepsSelect("jobs.id")), sq.Expr("?", StatusBlocked)).
		Else(sq.Expr("?", StatusPending))
	return sqlutil.Psql.Update("jobs").
		Set("status", statusCase).
		Set("attempts", 0).
		Set("scheduled_at", sqlutil.NowExpr).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("completed_at", nil).
		Set("error", nil).
		Set("error_class", nil).
		Set("progress", nil).
		Set("updated_at", sqlutil.NowExpr)
}

func buildUnclaimJobsUpdate() sq.UpdateBuilder {
	return sqlutil.Psql.Update("jobs").
		Set("status", StatusPending).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("attempts", sq.Expr("GREATEST(attempts - 1, 0)")).
		Set("updated_at", sqlutil.NowExpr)
}

func buildDescendantsCTE(rootCond sq.Sqlizer) sq.Sqlizer {
	base := sq.Select("d.job_id").
		From("job_dependencies d").
		Where(rootCond)
	recursive := sq.Select("d.job_id").
		From("job_dependencies d").
		InnerJoin("descendants anc ON d.depends_on = anc.job_id")
	return sqlutil.WithRecursiveCTE("descendants", base, recursive)
}

func buildCascadeDescendantsUpdate(rootCond sq.Sqlizer, status string) sq.UpdateBuilder {
	return sqlutil.Psql.Update("jobs").
		PrefixExpr(buildDescendantsCTE(rootCond)).
		Set("status", status).
		Set("lease_expires_at", nil).
		Set("completed_at", sqlutil.NowExpr).
		Set("updated_at", sqlutil.NowExpr).
		Where(sqlutil.InSubquery("id", sq.Select("job_id").From("descendants"))).
		Where(sq.Eq{"status": StatusBlocked})
}

func buildClaimQuery(workerID string, jobTypes []string) sq.UpdateBuilder {
	nextJob := sq.Select("j.id AS next_id").
		From("jobs j").
		Where(sq.Eq{"j.status": StatusPending}).
		Where("j.scheduled_at <= NOW()").
		Where(sqlutil.NotExistsExpr(uncompletedDepsSelect("j.id"))).
		OrderBy("j.priority DESC", "j.scheduled_at ASC", "j.created_at ASC").
		Limit(1).
		Suffix("FOR UPDATE OF j SKIP LOCKED")
	if len(jobTypes) > 0 {
		nextJob = nextJob.Where(sq.Expr("j.job_type = ANY(?::text[])", jobTypes))
	}
	return sqlutil.Psql.Update("jobs").
		PrefixExpr(sqlutil.WithCTE("next_job", nextJob)).
		Set("status", StatusRunning).
		Set("worker_id", workerID).
		Set("attempts", sq.Expr("attempts + 1")).
		Set("claimed_at", sqlutil.NowExpr).
		Set("lease_expires_at", sq.Expr("NOW() + make_interval(secs => ?)", int(DefaultLeaseDuration.Seconds()))).
		Set("updated_at", sqlutil.NowExpr).
		From("next_job").
		Where("jobs.id = next_job.next_id").
		Suffix(sqlutil.Returning(sqlutil.PrefixColumns("jobs", jobColumns)...))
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
		completeQ := sqlutil.Psql.Update("jobs").
			Set("status", StatusCompleted).
			Set("completed_at", sqlutil.NowExpr).
			Set("lease_expires_at", nil).
			Set("updated_at", sqlutil.NowExpr).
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
		candQ := sqlutil.Psql.Select("j.id").
			From("jobs j").
			Where(sq.Eq{"j.status": StatusBlocked}).
			Where(sqlutil.InSubquery("j.id", depSub)).
			OrderBy("j.id").
			Suffix("FOR UPDATE")
		candidateIDs, err := sqlutil.CollectRows(ctx, r.store, candQ, func(row sqlutil.Row) (uuid.UUID, error) {
			var cid uuid.UUID
			err := row.Scan(&cid)
			return cid, err
		})
		if err != nil {
			return fmt.Errorf("jobs: lock candidate dependents of %s: %w", id, err)
		}

		if len(candidateIDs) > 0 {
			promoQ := sqlutil.Psql.Update("jobs").
				Set("status", StatusPending).
				Set("updated_at", sqlutil.NowExpr).
				Where(sq.Expr("id = ANY(?::uuid[])", candidateIDs)).
				Where(sq.Eq{"status": StatusBlocked}).
				Where(sqlutil.NotExistsExpr(uncompletedDepsSelect("jobs.id"))).
				Suffix(sqlutil.Returning(jobColumns...))
			promoted, err = sqlutil.CollectRows(ctx, r.store, promoQ, scanJob)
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
		failQ := sqlutil.Psql.Update("jobs").
			Set("status", StatusFailed).
			Set("error_class", sq.Expr("NULLIF(?, '')", errClass)).
			Set("error", errMsg).
			Set("lease_expires_at", nil).
			Set("completed_at", sqlutil.NowExpr).
			Set("updated_at", sqlutil.NowExpr).
			Where(fencedRunningJobFilter(id, workerID, attempts))
		affected, err := r.store.Exec(ctx, failQ)
		if err != nil {
			return nil, fmt.Errorf("jobs: fail job %s: %w", id, err)
		}
		if affected == 0 {
			return nil, ErrLeaseLost
		}

		cascQ := buildCascadeDescendantsUpdate(sq.Eq{"d.depends_on": id}, StatusFailed).
			Set("error_class", ErrClassCascaded).
			Set("error", cascadedFailureErrorMsg).
			Suffix(sqlutil.Returning(jobColumns...))
		cascaded, err := sqlutil.CollectRows(ctx, r.store, cascQ, scanJob)
		if err != nil {
			return nil, fmt.Errorf("jobs: cascade fail descendants of %s: %w", id, err)
		}
		return cascaded, nil
	})
}

func (r *PGRepo) RetryScheduled(ctx context.Context, id uuid.UUID, workerID string, attempts int, errMsg string, scheduledAt time.Time) error {
	q := sqlutil.Psql.Update("jobs").
		Set("status", StatusPending).
		Set("worker_id", nil).
		Set("claimed_at", nil).
		Set("lease_expires_at", nil).
		Set("error_class", ErrClassTransient).
		Set("error", sq.Expr("NULLIF(?, '')", errMsg)).
		Set("scheduled_at", scheduledAt).
		Set("updated_at", sqlutil.NowExpr).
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

func (r *PGRepo) Defer(ctx context.Context, id uuid.UUID, workerID string, attempts int, scheduledAt time.Time, progress *JobProgress) error {
	q := buildUnclaimJobsUpdate().
		Set("scheduled_at", scheduledAt).
		Set("error", nil).
		Set("error_class", nil).
		Where(fencedRunningJobFilter(id, workerID, attempts))
	if progress != nil {
		b, err := json.Marshal(progress)
		if err != nil {
			return fmt.Errorf("jobs: marshal defer progress %s: %w", id, err)
		}
		q = q.Set("progress", sq.Expr("?::jsonb", b))
	}
	affected, err := r.store.Exec(ctx, q)
	if err != nil {
		return fmt.Errorf("jobs: defer %s: %w", id, err)
	}
	if affected == 0 {
		return ErrLeaseLost
	}
	return nil
}

const cascadedFailureErrorMsg = "upstream job failed"

func (r *PGRepo) RetryJob(ctx context.Context, id uuid.UUID) (*Job, []*Job, error) {
	var (
		retried *Job
		revived []*Job
	)
	err := dbtx.Execute(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) error {
		q := buildRetryJobsUpdate().
			Where(sq.Eq{"id": id, "status": []string{StatusFailed, StatusCancelled}}).
			Suffix(sqlutil.Returning(jobColumns...))
		j, err := scanJob(r.store.QueryRow(ctx, q))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return ErrNotFound
			}
			return fmt.Errorf("jobs: retry job %s: %w", id, err)
		}
		retried = j

		// Revive transitive descendants that only failed due to upstream cascade so they
		// wait cleanly in 'blocked' until this retried root completes.
		reviveQ := sqlutil.Psql.Update("jobs").
			PrefixExpr(buildDescendantsCTE(sq.Eq{"d.depends_on": id})).
			Set("status", StatusBlocked).
			Set("attempts", 0).
			Set("scheduled_at", sqlutil.NowExpr).
			Set("worker_id", nil).
			Set("claimed_at", nil).
			Set("lease_expires_at", nil).
			Set("completed_at", nil).
			Set("error", nil).
			Set("error_class", nil).
			Set("progress", nil).
			Set("updated_at", sqlutil.NowExpr).
			Where(sqlutil.InSubquery("id", sq.Select("job_id").From("descendants"))).
			Where(sq.Eq{"status": StatusFailed, "error_class": ErrClassCascaded}).
			Suffix(sqlutil.Returning(jobColumns...))
		revived, err = sqlutil.CollectRows(ctx, r.store, reviveQ, scanJob)
		if err != nil {
			return fmt.Errorf("jobs: revive cascaded descendants of %s: %w", id, err)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	all := make([]*Job, 0, 1+len(revived))
	all = append(all, retried)
	all = append(all, revived...)
	if err := r.attachDependencies(ctx, all); err != nil {
		return nil, nil, err
	}
	return retried, revived, nil
}

func (r *PGRepo) RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	q := buildRetryJobsUpdate().
		Where(sq.Eq{"batch_id": batchID, "status": StatusFailed}).
		Suffix(sqlutil.Returning(jobColumns...))
	retried, err := sqlutil.CollectRows(ctx, r.store, q, scanJob)
	if err != nil {
		return nil, fmt.Errorf("jobs: retry batch %s: %w", batchID, err)
	}
	if err := r.attachDependencies(ctx, retried); err != nil {
		return nil, err
	}
	return retried, nil
}

func (r *PGRepo) CancelJob(ctx context.Context, id uuid.UUID) (*Job, []*Job, error) {
	var (
		cancelled *Job
		cascaded  []*Job
	)
	err := dbtx.Execute(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) error {
		cancelQ := sqlutil.Psql.Update("jobs").
			Set("status", StatusCancelled).
			Set("lease_expires_at", nil).
			Set("completed_at", sqlutil.NowExpr).
			Set("updated_at", sqlutil.NowExpr).
			Where(sq.Eq{"id": id, "status": []string{StatusPending, StatusBlocked, StatusRunning}}).
			Suffix(sqlutil.Returning(jobColumns...))
		j, err := scanJob(r.store.QueryRow(ctx, cancelQ))
		if err != nil {
			if errors.Is(err, ErrNotFound) {
				return nil
			}
			return fmt.Errorf("jobs: cancel job %s: %w", id, err)
		}
		cancelled = j

		cascQ := buildCascadeDescendantsUpdate(sq.Eq{"d.depends_on": id}, StatusCancelled).
			Suffix(sqlutil.Returning(jobColumns...))
		cascaded, err = sqlutil.CollectRows(ctx, r.store, cascQ, scanJob)
		if err != nil {
			return fmt.Errorf("jobs: cascade cancel descendants of %s: %w", id, err)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return cancelled, cascaded, nil
}

func (r *PGRepo) CancelBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	q := sqlutil.Psql.Update("jobs").
		Set("status", StatusCancelled).
		Set("lease_expires_at", nil).
		Set("completed_at", sqlutil.NowExpr).
		Set("updated_at", sqlutil.NowExpr).
		Where(sq.Eq{"batch_id": batchID, "status": []string{StatusPending, StatusBlocked, StatusRunning}}).
		Suffix(sqlutil.Returning(jobColumns...))
	cancelled, err := sqlutil.CollectRows(ctx, r.store, q, scanJob)
	if err != nil {
		return nil, fmt.Errorf("jobs: cancel batch %s: %w", batchID, err)
	}
	return cancelled, nil
}

func (r *PGRepo) Heartbeat(ctx context.Context, id uuid.UUID, workerID string, attempts int, progress *JobProgress) error {
	q := sqlutil.Psql.Update("jobs").
		Set("lease_expires_at", sq.Expr("NOW() + make_interval(secs => ?)", int(DefaultLeaseDuration.Seconds()))).
		Set("updated_at", sqlutil.NowExpr).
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

func (r *PGRepo) ReapStale(ctx context.Context) (*ReapResult, error) {
	return dbtx.Do(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) (*ReapResult, error) {
		reapQ := sqlutil.Psql.Update("jobs").
			Set("status", sq.Case().When("attempts < max_retries", sq.Expr("?", StatusPending)).Else(sq.Expr("?", StatusFailed))).
			Set("worker_id", nil).
			Set("claimed_at", nil).
			Set("lease_expires_at", nil).
			Set("completed_at", sq.Case().When("attempts < max_retries", sq.Expr("NULL")).Else(sqlutil.NowExpr)).
			Set("error_class", ErrClassTransient).
			Set("error", sq.Case().When("attempts < max_retries", sq.Expr("?", "job lease expired (retrying)")).Else(sq.Expr("?", "job timed out (stale lease)"))).
			Set("updated_at", sqlutil.NowExpr).
			Where(sq.Eq{"status": StatusRunning}).
			Where("COALESCE(lease_expires_at, updated_at + make_interval(secs => timeout_seconds)) < NOW()").
			Suffix(sqlutil.Returning(jobColumns...))
		reapedJobs, err := sqlutil.CollectRows(ctx, r.store, reapQ, scanJob)
		if err != nil {
			return nil, fmt.Errorf("jobs: reap stale jobs: %w", err)
		}

		res := &ReapResult{}
		var failedIDs []uuid.UUID
		for _, rj := range reapedJobs {
			if rj.Status == StatusFailed {
				res.Failed = append(res.Failed, rj)
				failedIDs = append(failedIDs, rj.ID)
			} else {
				res.Retried = append(res.Retried, rj)
			}
		}

		if len(failedIDs) > 0 {
			cascQ := buildCascadeDescendantsUpdate(sq.Expr("d.depends_on = ANY(?::uuid[])", failedIDs), StatusFailed).
				Set("error_class", ErrClassCascaded).
				Set("error", cascadedFailureErrorMsg).
				Suffix(sqlutil.Returning(jobColumns...))
			cascaded, err := sqlutil.CollectRows(ctx, r.store, cascQ, scanJob)
			if err != nil {
				return nil, fmt.Errorf("jobs: cascade reap stale failures: %w", err)
			}
			res.Cascaded = cascaded
		}
		return res, nil
	})
}

package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/dbtx"
	"github.com/Shiro836/forsen-vods/internal/sqlutil"
)

type SQLStore interface {
	dbtx.Transact
	Exec(ctx context.Context, b sq.Sqlizer) (int64, error)
	Query(ctx context.Context, b sq.Sqlizer) (sqlutil.Rows, error)
	QueryRow(ctx context.Context, b sq.Sqlizer) sqlutil.Row
}

type Repository interface {
	EnqueueBatchTx(ctx context.Context, params *CreateBatchParams) (*JobBatch, []*Job, error)
	EnqueueBatchDedupTx(ctx context.Context, params *CreateBatchParams, dedupJobTypes []string) (*JobBatch, []*Job, error)
	HasActiveArchiveJobs(ctx context.Context, archiveID uuid.UUID, jobTypes ...string) (bool, error)
	CreateJob(ctx context.Context, p *CreateJobParams, batchID *uuid.UUID) (*Job, error)
	GetJob(ctx context.Context, id uuid.UUID) (*Job, error)
	GetJobStatus(ctx context.Context, id uuid.UUID) (string, error)
	GetBatch(ctx context.Context, id uuid.UUID) (*JobBatch, error)
	ListBatchSummaries(ctx context.Context, limit int) ([]*BatchSummary, error)
	ListJobsByBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error)
	ListRecentJobs(ctx context.Context, limit int) ([]*Job, error)

	// Claim atomically claims the highest-priority claimable pending job matching
	// jobTypes (or any type when empty). Returns (nil, nil) when none is claimable.
	Claim(ctx context.Context, workerID string, jobTypes []string) (*Job, error)

	// Complete marks a running job completed (fenced on workerID & attempts) and
	// promotes blocked dependents whose dependencies are now all completed.
	Complete(ctx context.Context, id uuid.UUID, workerID string, attempts int) (completed bool, promoted []*Job, err error)

	// Fail marks a running job failed (fenced on workerID & attempts) and cascades
	// permanent failure to transitive blocked descendants.
	Fail(ctx context.Context, id uuid.UUID, workerID string, attempts int, errClass, errMsg string) (cascaded []*Job, err error)

	// RetryScheduled reschedules a running job for automatic transient backoff retry
	// (fenced on workerID & attempts).
	RetryScheduled(ctx context.Context, id uuid.UUID, workerID string, attempts int, errMsg string, scheduledAt time.Time) error

	// Defer parks a running job back to pending at scheduledAt without consuming a retry
	// attempt or recording an error (fenced on workerID & attempts).
	Defer(ctx context.Context, id uuid.UUID, workerID string, attempts int, scheduledAt time.Time, progress *JobProgress) error

	RetryJob(ctx context.Context, id uuid.UUID) (retried *Job, revived []*Job, err error)
	RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error)

	CancelJob(ctx context.Context, id uuid.UUID) (cancelled *Job, cascaded []*Job, err error)
	CancelBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error)

	// Heartbeat refreshes lease_expires_at and optional progress fenced on workerID & attempts.
	Heartbeat(ctx context.Context, id uuid.UUID, workerID string, attempts int, progress *JobProgress) error

	// Unclaim returns a running job to pending during graceful shutdown without burning a retry.
	Unclaim(ctx context.Context, id uuid.UUID, workerID string, attempts int) error

	ResetOrphanedJobs(ctx context.Context, workerPrefix string) (int, error)
	ReapStale(ctx context.Context) (*ReapResult, error)
	CountRunning(ctx context.Context) (int, error)
}

// ReapResult reports jobs reclaimed by ReapStale.
type ReapResult struct {
	Retried  []*Job
	Failed   []*Job
	Cascaded []*Job
}

// TotalReaped returns the number of stale running jobs reclaimed (retried + failed).
func (r *ReapResult) TotalReaped() int {
	if r == nil {
		return 0
	}
	return len(r.Retried) + len(r.Failed)
}

type PGRepo struct {
	store SQLStore
}

var _ Repository = (*PGRepo)(nil)

func NewPGRepo(store SQLStore) *PGRepo {
	return &PGRepo{store: store}
}

func buildActiveArchiveJobsExistsQuery(archiveID uuid.UUID, jobTypes []string) sq.SelectBuilder {
	q := sq.Select("1").
		From("jobs").
		Where(sq.Eq{
			"archive_id": archiveID,
			"status":     []string{StatusPending, StatusBlocked, StatusRunning},
		})
	if len(jobTypes) > 0 {
		q = q.Where(sq.Expr("job_type = ANY(?::text[])", jobTypes))
	}
	return sqlutil.ExistsQuery(q)
}

func (r *PGRepo) EnqueueBatchTx(ctx context.Context, params *CreateBatchParams) (*JobBatch, []*Job, error) {
	if params == nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch: nil params")
	}
	if err := ValidateDAG(params.Jobs); err != nil {
		return nil, nil, err
	}

	var (
		batch   *JobBatch
		created []*Job
	)
	err := dbtx.Execute(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) error {
		var txErr error
		batch, created, txErr = r.insertBatch(ctx, params)
		return txErr
	})
	if err != nil {
		return nil, nil, err
	}
	return batch, created, nil
}

// EnqueueBatchDedupTx validates the DAG and atomically checks under an archive-scoped
// transaction advisory lock whether active jobs already exist for params.ArchiveID.
func (r *PGRepo) EnqueueBatchDedupTx(ctx context.Context, params *CreateBatchParams, dedupJobTypes []string) (*JobBatch, []*Job, error) {
	if params == nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch dedup: nil params")
	}
	if err := ValidateDAG(params.Jobs); err != nil {
		return nil, nil, err
	}

	var (
		batch   *JobBatch
		created []*Job
	)
	err := dbtx.Execute(ctx, r.store, dbtx.ReadCommitted, func(ctx context.Context) error {
		if params.ArchiveID != nil {
			// Serialize concurrent triggers for the same archive without blocking other archives.
			lockQ := sqlutil.Psql.Select().Column("pg_advisory_xact_lock(hashtextextended(?, 0))", params.ArchiveID.String())
			if _, err := r.store.Exec(ctx, lockQ); err != nil {
				return fmt.Errorf("jobs: enqueue batch dedup lock archive %s: %w", *params.ArchiveID, err)
			}

			var exists bool
			if err := r.store.QueryRow(ctx, buildActiveArchiveJobsExistsQuery(*params.ArchiveID, dedupJobTypes)).Scan(&exists); err != nil {
				return fmt.Errorf("jobs: enqueue batch dedup check archive %s: %w", *params.ArchiveID, err)
			}
			if exists {
				return ErrBatchAlreadyActive
			}
		}

		var txErr error
		batch, created, txErr = r.insertBatch(ctx, params)
		return txErr
	})
	if err != nil {
		return nil, nil, err
	}
	return batch, created, nil
}

func (r *PGRepo) HasActiveArchiveJobs(ctx context.Context, archiveID uuid.UUID, jobTypes ...string) (bool, error) {
	var exists bool
	if err := r.store.QueryRow(ctx, buildActiveArchiveJobsExistsQuery(archiveID, jobTypes)).Scan(&exists); err != nil {
		return false, fmt.Errorf("jobs: check active jobs for archive %s: %w", archiveID, err)
	}
	return exists, nil
}

func (r *PGRepo) insertBatch(ctx context.Context, params *CreateBatchParams) (*JobBatch, []*Job, error) {
	batchQ := sqlutil.Psql.Insert("job_batches").
		Columns("name", "archive_id", "created_by").
		Values(params.Name, params.ArchiveID, params.CreatedBy).
		Suffix(sqlutil.Returning(batchColumns...))
	batch, err := scanBatch(r.store.QueryRow(ctx, batchQ))
	if err != nil {
		return nil, nil, fmt.Errorf("jobs: insert job_batches: %w", err)
	}

	// Space created_at and default scheduled_at by 1µs per index so ORDER BY created_at ASC
	// preserves exact DAG insertion order within a single transaction.
	baseTime := time.Now().UTC()
	created := make([]*Job, len(params.Jobs))
	for i := range params.Jobs {
		jp := params.Jobs[i]
		payloadBytes, err := marshalPayload(jp.Payload)
		if err != nil {
			return nil, nil, fmt.Errorf("jobs: batch job %d: %w", i, err)
		}

		archiveID := jp.ArchiveID
		if archiveID == nil {
			archiveID = params.ArchiveID
		}
		status := StatusPending
		if len(jp.DependsOn) > 0 {
			status = StatusBlocked
		}
		maxRetries, timeoutSeconds, scheduledAt := normalizeJobDefaults(&jp.CreateJobParams)
		createdAt := baseTime.Add(time.Duration(i) * time.Microsecond)
		if jp.ScheduledAt == nil || jp.ScheduledAt.IsZero() {
			scheduledAt = createdAt
		}

		jobQ := sqlutil.Psql.Insert("jobs").
			Columns(append(jobInsertColumns, "created_at")...).
			Values(
				batch.ID, archiveID, jp.JobType, jp.Label, sq.Expr("?::jsonb", payloadBytes), status,
				jp.Priority, maxRetries, timeoutSeconds, scheduledAt, createdAt,
			).
			Suffix(sqlutil.Returning(jobColumns...))
		j, err := scanJob(r.store.QueryRow(ctx, jobQ))
		if err != nil {
			return nil, nil, fmt.Errorf("jobs: insert batch job %d: %w", i, err)
		}
		created[i] = j
	}

	for i, jp := range params.Jobs {
		if len(jp.DependsOn) == 0 {
			continue
		}
		seen := make(map[int]struct{}, len(jp.DependsOn))
		for _, depIdx := range jp.DependsOn {
			if _, dup := seen[depIdx]; dup {
				continue
			}
			seen[depIdx] = struct{}{}
			depID := created[depIdx].ID
			depQ := sqlutil.Psql.Insert("job_dependencies").
				Columns("job_id", "depends_on").
				Values(created[i].ID, depID)
			if _, err := r.store.Exec(ctx, depQ); err != nil {
				return nil, nil, fmt.Errorf("jobs: insert dependency (%d -> %d): %w", i, depIdx, err)
			}
			created[i].DependsOn = append(created[i].DependsOn, depID)
		}
	}

	return batch, created, nil
}

func (r *PGRepo) CreateJob(ctx context.Context, p *CreateJobParams, batchID *uuid.UUID) (*Job, error) {
	if p == nil {
		return nil, fmt.Errorf("jobs: create job: nil params")
	}
	payloadBytes, err := marshalPayload(p.Payload)
	if err != nil {
		return nil, err
	}
	maxRetries, timeoutSeconds, scheduledAt := normalizeJobDefaults(p)

	q := sqlutil.Psql.Insert("jobs").
		Columns(jobInsertColumns...).
		Values(
			batchID, p.ArchiveID, p.JobType, p.Label, sq.Expr("?::jsonb", payloadBytes), StatusPending,
			p.Priority, maxRetries, timeoutSeconds, scheduledAt,
		).
		Suffix(sqlutil.Returning(jobColumns...))
	j, err := scanJob(r.store.QueryRow(ctx, q))
	if err != nil {
		return nil, fmt.Errorf("jobs: create job: %w", err)
	}
	return j, nil
}

func (r *PGRepo) GetJob(ctx context.Context, id uuid.UUID) (*Job, error) {
	q := sqlutil.Psql.Select(jobColumns...).From("jobs").Where(sq.Eq{"id": id})
	j, err := scanJob(r.store.QueryRow(ctx, q))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("jobs: get job %s: %w", id, err)
	}
	if err := r.attachDependencies(ctx, []*Job{j}); err != nil {
		return nil, err
	}
	return j, nil
}

func (r *PGRepo) GetJobStatus(ctx context.Context, id uuid.UUID) (string, error) {
	var status string
	q := sqlutil.Psql.Select("status").From("jobs").Where(sq.Eq{"id": id})
	if err := r.store.QueryRow(ctx, q).Scan(&status); err != nil {
		if errors.Is(err, sqlutil.ErrNotFound) {
			return "", ErrNotFound
		}
		return "", fmt.Errorf("jobs: get job status %s: %w", id, err)
	}
	return status, nil
}

func (r *PGRepo) GetBatch(ctx context.Context, id uuid.UUID) (*JobBatch, error) {
	q := sqlutil.Psql.Select(batchColumns...).From("job_batches").Where(sq.Eq{"id": id})
	b, err := scanBatch(r.store.QueryRow(ctx, q))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("jobs: get batch %s: %w", id, err)
	}
	return b, nil
}

func buildListBatchSummariesQuery(limit int) sq.SelectBuilder {
	recentBatches := sq.Select(batchColumns...).
		From("job_batches").
		OrderBy("created_at DESC").
		Limit(uint64(limit))
	return sqlutil.Psql.Select(
		"b.id", "b.name", "b.archive_id", "b.created_by", "b.created_at",
		"COUNT(j.id)::int AS total",
		"COUNT(*) FILTER (WHERE j.status = 'pending')::int AS pending",
		"COUNT(*) FILTER (WHERE j.status = 'blocked')::int AS blocked",
		"COUNT(*) FILTER (WHERE j.status = 'running')::int AS running",
		"COUNT(*) FILTER (WHERE j.status = 'completed')::int AS completed",
		"COUNT(*) FILTER (WHERE j.status = 'failed')::int AS failed",
		"COUNT(*) FILTER (WHERE j.status = 'cancelled')::int AS cancelled",
	).PrefixExpr(sqlutil.WithCTE("recent_batches", recentBatches)).
		From("recent_batches b").
		LeftJoin("jobs j ON j.batch_id = b.id").
		GroupBy("b.id", "b.name", "b.archive_id", "b.created_by", "b.created_at").
		OrderBy("b.created_at DESC")
}

func (r *PGRepo) ListBatchSummaries(ctx context.Context, limit int) ([]*BatchSummary, error) {
	if limit <= 0 {
		limit = 50
	}
	summaries, err := sqlutil.CollectRows(ctx, r.store, buildListBatchSummariesQuery(limit), scanBatchSummary)
	if err != nil {
		return nil, fmt.Errorf("jobs: list batch summaries: %w", err)
	}
	return summaries, nil
}

func (r *PGRepo) ListJobsByBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	q := sqlutil.Psql.Select(jobColumns...).
		From("jobs").
		Where(sq.Eq{"batch_id": batchID}).
		OrderBy("created_at ASC", "id ASC")
	result, err := sqlutil.CollectRows(ctx, r.store, q, scanJob)
	if err != nil {
		return nil, fmt.Errorf("jobs: list jobs by batch %s: %w", batchID, err)
	}
	if err := r.attachDependencies(ctx, result); err != nil {
		return nil, err
	}
	return result, nil
}

func (r *PGRepo) ListRecentJobs(ctx context.Context, limit int) ([]*Job, error) {
	if limit <= 0 {
		limit = 100
	}
	q := sqlutil.Psql.Select(jobColumns...).
		From("jobs").
		OrderBy("created_at DESC", "id DESC").
		Limit(uint64(limit))
	result, err := sqlutil.CollectRows(ctx, r.store, q, scanJob)
	if err != nil {
		return nil, fmt.Errorf("jobs: list recent jobs: %w", err)
	}
	if err := r.attachDependencies(ctx, result); err != nil {
		return nil, err
	}
	return result, nil
}

func (r *PGRepo) CountRunning(ctx context.Context) (int, error) {
	var count int
	q := sqlutil.Psql.Select("COUNT(*)").From("jobs").Where(sq.Eq{"status": StatusRunning})
	if err := r.store.QueryRow(ctx, q).Scan(&count); err != nil {
		return 0, fmt.Errorf("jobs: count running jobs: %w", err)
	}
	return count, nil
}

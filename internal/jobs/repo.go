package jobs

import (
	"context"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var psql = sq.StatementBuilder.PlaceholderFormat(sq.Dollar)

type queryExecer interface {
	Exec(ctx context.Context, sql string, arguments ...any) (pgconn.CommandTag, error)
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

type errRow struct{ err error }

func (r errRow) Scan(...any) error { return r.err }

func execSQL(ctx context.Context, q queryExecer, b sq.Sqlizer) (pgconn.CommandTag, error) {
	query, args, err := b.ToSql()
	if err != nil {
		return pgconn.CommandTag{}, fmt.Errorf("build sql: %w", err)
	}
	return q.Exec(ctx, query, args...)
}

func querySQL(ctx context.Context, q queryExecer, b sq.Sqlizer) (pgx.Rows, error) {
	query, args, err := b.ToSql()
	if err != nil {
		return nil, fmt.Errorf("build sql: %w", err)
	}
	return q.Query(ctx, query, args...)
}

func queryRowSQL(ctx context.Context, q queryExecer, b sq.Sqlizer) pgx.Row {
	query, args, err := b.ToSql()
	if err != nil {
		return errRow{err: fmt.Errorf("build sql: %w", err)}
	}
	return q.QueryRow(ctx, query, args...)
}

// Repository defines the persistence operations required by Service and Pool.
// Implementations must be safe for concurrent use by multiple worker goroutines.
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
	// jobTypes (or any job type when jobTypes is empty). Returns (nil, nil) when
	// no claimable job is currently available.
	Claim(ctx context.Context, workerID string, jobTypes []string) (*Job, error)

	// Complete marks a running job completed (fenced on workerID & attempts) and
	// promotes any blocked dependents whose dependencies are now all completed.
	Complete(ctx context.Context, id uuid.UUID, workerID string, attempts int) (completed bool, promoted []*Job, err error)

	// Fail marks a running job failed (fenced on workerID & attempts) and cascades
	// permanent failure to transitive blocked descendants.
	Fail(ctx context.Context, id uuid.UUID, workerID string, attempts int, errClass, errMsg string) (cascaded []*Job, err error)

	// RetryScheduled reschedules a running job for automatic transient backoff retry
	// (fenced on workerID & attempts), persisting the transient error message.
	RetryScheduled(ctx context.Context, id uuid.UUID, workerID string, attempts int, errMsg string, scheduledAt time.Time) error

	RetryJob(ctx context.Context, id uuid.UUID) (*Job, error)
	RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error)

	// CancelJob cancels a pending, blocked, or running job and cascades cancellation
	// to transitive blocked descendants.
	CancelJob(ctx context.Context, id uuid.UUID) (cancelled bool, cascaded []*Job, err error)
	CancelBatch(ctx context.Context, batchID uuid.UUID) (int, error)

	// Heartbeat refreshes lease_expires_at and updated_at (and optional progress)
	// fenced on workerID & attempts. Returns ErrLeaseLost if ownership was lost.
	Heartbeat(ctx context.Context, id uuid.UUID, workerID string, attempts int, progress *JobProgress) error

	// Unclaim returns a running job to pending during graceful shutdown (fenced on
	// workerID & attempts) and decrements attempts so restarts do not burn retries.
	Unclaim(ctx context.Context, id uuid.UUID, workerID string, attempts int) error

	// ResetOrphanedJobs resets running jobs owned by workerPrefix back to pending on startup.
	ResetOrphanedJobs(ctx context.Context, workerPrefix string) (int, error)

	// ReapStale reaps running jobs whose lease has expired.
	ReapStale(ctx context.Context) (int, error)

	CountRunning(ctx context.Context) (int, error)
}

// PGRepo implements Repository backed by PostgreSQL via pgxpool.Pool.
type PGRepo struct {
	pool *pgxpool.Pool
}

var _ Repository = (*PGRepo)(nil)

// NewPGRepo constructs a PostgreSQL-backed Repository.
func NewPGRepo(pool *pgxpool.Pool) *PGRepo {
	return &PGRepo{pool: pool}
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
	return q.Prefix("SELECT EXISTS (").Suffix(")").PlaceholderFormat(sq.Dollar)
}

// EnqueueBatchTx validates the DAG and inserts the batch, all jobs, and all
// dependency edges atomically in a single PostgreSQL transaction.
func (r *PGRepo) EnqueueBatchTx(ctx context.Context, params *CreateBatchParams) (*JobBatch, []*Job, error) {
	if params == nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch: nil params")
	}
	if err := ValidateDAG(params.Jobs); err != nil {
		return nil, nil, err
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	batch, created, err := insertBatchInTx(ctx, tx, params)
	if err != nil {
		return nil, nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch commit: %w", err)
	}
	return batch, created, nil
}

// EnqueueBatchDedupTx validates the DAG and atomically checks under an archive-scoped
// transaction advisory lock whether any active jobs (matching dedupJobTypes, or any type
// if empty) already exist for params.ArchiveID. Returns ErrBatchAlreadyActive on conflict.
func (r *PGRepo) EnqueueBatchDedupTx(ctx context.Context, params *CreateBatchParams, dedupJobTypes []string) (*JobBatch, []*Job, error) {
	if params == nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch dedup: nil params")
	}
	if err := ValidateDAG(params.Jobs); err != nil {
		return nil, nil, err
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch dedup begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if params.ArchiveID != nil {
		// Serialize concurrent triggers for the same archive without blocking other archives.
		lockQ := psql.Select().Column("pg_advisory_xact_lock(hashtextextended(?, 0))", params.ArchiveID.String())
		if _, err := execSQL(ctx, tx, lockQ); err != nil {
			return nil, nil, fmt.Errorf("jobs: enqueue batch dedup lock archive %s: %w", *params.ArchiveID, err)
		}

		var exists bool
		if err := queryRowSQL(ctx, tx, buildActiveArchiveJobsExistsQuery(*params.ArchiveID, dedupJobTypes)).Scan(&exists); err != nil {
			return nil, nil, fmt.Errorf("jobs: enqueue batch dedup check archive %s: %w", *params.ArchiveID, err)
		}
		if exists {
			return nil, nil, ErrBatchAlreadyActive
		}
	}

	batch, created, err := insertBatchInTx(ctx, tx, params)
	if err != nil {
		return nil, nil, err
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch dedup commit: %w", err)
	}
	return batch, created, nil
}

// HasActiveArchiveJobs reports whether archiveID currently has any pending, blocked,
// or running jobs (optionally filtered to jobTypes when non-empty).
func (r *PGRepo) HasActiveArchiveJobs(ctx context.Context, archiveID uuid.UUID, jobTypes ...string) (bool, error) {
	var exists bool
	if err := queryRowSQL(ctx, r.pool, buildActiveArchiveJobsExistsQuery(archiveID, jobTypes)).Scan(&exists); err != nil {
		return false, fmt.Errorf("jobs: check active jobs for archive %s: %w", archiveID, err)
	}
	return exists, nil
}

func insertBatchInTx(ctx context.Context, tx pgx.Tx, params *CreateBatchParams) (*JobBatch, []*Job, error) {
	batchQ := psql.Insert("job_batches").
		Columns("name", "archive_id", "created_by").
		Values(params.Name, params.ArchiveID, params.CreatedBy).
		Suffix("RETURNING id, name, archive_id, created_by, created_at")
	batch, err := scanBatch(queryRowSQL(ctx, tx, batchQ))
	if err != nil {
		return nil, nil, fmt.Errorf("jobs: insert job_batches: %w", err)
	}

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

		jobQ := psql.Insert("jobs").
			Columns(
				"batch_id", "archive_id", "job_type", "label", "payload", "status",
				"priority", "max_retries", "timeout_seconds", "scheduled_at",
			).
			Values(
				batch.ID, archiveID, jp.JobType, jp.Label, sq.Expr("?::jsonb", payloadBytes), status,
				jp.Priority, maxRetries, timeoutSeconds, scheduledAt,
			).
			Suffix("RETURNING " + jobSelectColumns)
		j, err := scanJob(queryRowSQL(ctx, tx, jobQ))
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
			depQ := psql.Insert("job_dependencies").
				Columns("job_id", "depends_on").
				Values(created[i].ID, depID)
			if _, err := execSQL(ctx, tx, depQ); err != nil {
				return nil, nil, fmt.Errorf("jobs: insert dependency (%d -> %d): %w", i, depIdx, err)
			}
			created[i].DependsOn = append(created[i].DependsOn, depID)
		}
	}

	return batch, created, nil
}

// CreateJob inserts a standalone (or batch-associated) pending job.
func (r *PGRepo) CreateJob(ctx context.Context, p *CreateJobParams, batchID *uuid.UUID) (*Job, error) {
	if p == nil {
		return nil, fmt.Errorf("jobs: create job: nil params")
	}
	payloadBytes, err := marshalPayload(p.Payload)
	if err != nil {
		return nil, err
	}
	maxRetries, timeoutSeconds, scheduledAt := normalizeJobDefaults(p)

	q := psql.Insert("jobs").
		Columns(
			"batch_id", "archive_id", "job_type", "label", "payload", "status",
			"priority", "max_retries", "timeout_seconds", "scheduled_at",
		).
		Values(
			batchID, p.ArchiveID, p.JobType, p.Label, sq.Expr("?::jsonb", payloadBytes), StatusPending,
			p.Priority, maxRetries, timeoutSeconds, scheduledAt,
		).
		Suffix("RETURNING " + jobSelectColumns)
	j, err := scanJob(queryRowSQL(ctx, r.pool, q))
	if err != nil {
		return nil, fmt.Errorf("jobs: create job: %w", err)
	}
	return j, nil
}

// GetJob fetches a single job by ID along with its dependency IDs.
func (r *PGRepo) GetJob(ctx context.Context, id uuid.UUID) (*Job, error) {
	q := psql.Select(jobSelectColumns).From("jobs").Where(sq.Eq{"id": id})
	j, err := scanJob(queryRowSQL(ctx, r.pool, q))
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

// GetJobStatus returns only the current status string for a job.
func (r *PGRepo) GetJobStatus(ctx context.Context, id uuid.UUID) (string, error) {
	var status string
	q := psql.Select("status").From("jobs").Where(sq.Eq{"id": id})
	if err := queryRowSQL(ctx, r.pool, q).Scan(&status); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", ErrNotFound
		}
		return "", fmt.Errorf("jobs: get job status %s: %w", id, err)
	}
	return status, nil
}

// GetBatch returns a single JobBatch by ID.
func (r *PGRepo) GetBatch(ctx context.Context, id uuid.UUID) (*JobBatch, error) {
	q := psql.Select("id", "name", "archive_id", "created_by", "created_at").
		From("job_batches").
		Where(sq.Eq{"id": id})
	b, err := scanBatch(queryRowSQL(ctx, r.pool, q))
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("jobs: get batch %s: %w", id, err)
	}
	return b, nil
}

// ListBatchSummaries returns recent batches ordered newest-first with aggregated job counts,
// applying LIMIT to job_batches inside a CTE before joining jobs.
func (r *PGRepo) ListBatchSummaries(ctx context.Context, limit int) ([]*BatchSummary, error) {
	if limit <= 0 {
		limit = 50
	}
	cteSQL, cteArgs, err := sq.Select("id", "name", "archive_id", "created_by", "created_at").
		From("job_batches").
		OrderBy("created_at DESC").
		Limit(uint64(limit)).
		ToSql()
	if err != nil {
		return nil, fmt.Errorf("jobs: build batch summaries cte: %w", err)
	}
	q := psql.Select(
		"b.id", "b.name", "b.archive_id", "b.created_by", "b.created_at",
		"COUNT(j.id)::int AS total",
		"COUNT(*) FILTER (WHERE j.status = 'pending')::int AS pending",
		"COUNT(*) FILTER (WHERE j.status = 'blocked')::int AS blocked",
		"COUNT(*) FILTER (WHERE j.status = 'running')::int AS running",
		"COUNT(*) FILTER (WHERE j.status = 'completed')::int AS completed",
		"COUNT(*) FILTER (WHERE j.status = 'failed')::int AS failed",
		"COUNT(*) FILTER (WHERE j.status = 'cancelled')::int AS cancelled",
	).Prefix("WITH recent_batches AS ("+cteSQL+")", cteArgs...).
		From("recent_batches b").
		LeftJoin("jobs j ON j.batch_id = b.id").
		GroupBy("b.id", "b.name", "b.archive_id", "b.created_by", "b.created_at").
		OrderBy("b.created_at DESC")

	rows, err := querySQL(ctx, r.pool, q)
	if err != nil {
		return nil, fmt.Errorf("jobs: list batch summaries: %w", err)
	}
	defer rows.Close()

	var summaries []*BatchSummary
	for rows.Next() {
		s, err := scanBatchSummary(rows)
		if err != nil {
			return nil, fmt.Errorf("jobs: scan batch summary: %w", err)
		}
		summaries = append(summaries, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("jobs: iterate batch summaries: %w", err)
	}
	return summaries, nil
}

// ListJobsByBatch returns all jobs belonging to batchID with their DependsOn edges populated.
func (r *PGRepo) ListJobsByBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	q := psql.Select(jobSelectColumns).
		From("jobs").
		Where(sq.Eq{"batch_id": batchID}).
		OrderBy("created_at ASC", "id ASC")
	rows, err := querySQL(ctx, r.pool, q)
	if err != nil {
		return nil, fmt.Errorf("jobs: list jobs by batch %s: %w", batchID, err)
	}
	result, err := scanJobs(rows, "scan batch job", "iterate batch jobs")
	if err != nil {
		return nil, err
	}
	if err := r.attachDependencies(ctx, result); err != nil {
		return nil, err
	}
	return result, nil
}

// ListRecentJobs returns the most recently created jobs with their DependsOn edges populated.
func (r *PGRepo) ListRecentJobs(ctx context.Context, limit int) ([]*Job, error) {
	if limit <= 0 {
		limit = 100
	}
	q := psql.Select(jobSelectColumns).
		From("jobs").
		OrderBy("created_at DESC", "id DESC").
		Limit(uint64(limit))
	rows, err := querySQL(ctx, r.pool, q)
	if err != nil {
		return nil, fmt.Errorf("jobs: list recent jobs: %w", err)
	}
	result, err := scanJobs(rows, "scan recent job", "iterate recent jobs")
	if err != nil {
		return nil, err
	}
	if err := r.attachDependencies(ctx, result); err != nil {
		return nil, err
	}
	return result, nil
}

// CountRunning returns the current number of running jobs.
func (r *PGRepo) CountRunning(ctx context.Context) (int, error) {
	var count int
	q := psql.Select("COUNT(*)").From("jobs").Where(sq.Eq{"status": StatusRunning})
	if err := queryRowSQL(ctx, r.pool, q).Scan(&count); err != nil {
		return 0, fmt.Errorf("jobs: count running jobs: %w", err)
	}
	return count, nil
}

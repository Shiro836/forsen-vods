package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Repository defines the persistence operations required by Service and Pool.
// Implementations must be safe for concurrent use by multiple worker goroutines.
type Repository interface {
	EnqueueBatchTx(ctx context.Context, params *CreateBatchParams) (*JobBatch, []*Job, error)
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

	// Complete marks a running job completed and promotes any blocked dependents
	// whose dependencies are now all completed.
	Complete(ctx context.Context, id uuid.UUID) (completed bool, promoted []*Job, err error)

	Fail(ctx context.Context, id uuid.UUID, errClass, errMsg string) error
	RetryScheduled(ctx context.Context, id uuid.UUID, scheduledAt time.Time) error
	RetryJob(ctx context.Context, id uuid.UUID) (*Job, error)
	RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error)
	CancelJob(ctx context.Context, id uuid.UUID) (bool, error)
	CancelBatch(ctx context.Context, batchID uuid.UUID) (int, error)
	Heartbeat(ctx context.Context, id uuid.UUID, progress *JobProgress) error
	Unclaim(ctx context.Context, id uuid.UUID) error
	ResetOrphanedJobs(ctx context.Context) (int, error)
	ReapStale(ctx context.Context) (int, error)
	CountRunning(ctx context.Context) (int, error)
}

const jobSelectColumns = `
	id, batch_id, archive_id, job_type, label, payload, status,
	error_class, priority, progress, worker_id, attempts, max_retries,
	timeout_seconds, scheduled_at, claimed_at, completed_at, error,
	created_at, updated_at
`

const jobsTableSelectColumns = `
	jobs.id, jobs.batch_id, jobs.archive_id, jobs.job_type, jobs.label, jobs.payload, jobs.status,
	jobs.error_class, jobs.priority, jobs.progress, jobs.worker_id, jobs.attempts, jobs.max_retries,
	jobs.timeout_seconds, jobs.scheduled_at, jobs.claimed_at, jobs.completed_at, jobs.error,
	jobs.created_at, jobs.updated_at
`

// PGRepo implements Repository backed by PostgreSQL via pgxpool.Pool.
type PGRepo struct {
	pool *pgxpool.Pool
}

var _ Repository = (*PGRepo)(nil)

// NewPGRepo constructs a PostgreSQL-backed Repository.
func NewPGRepo(pool *pgxpool.Pool) *PGRepo {
	return &PGRepo{pool: pool}
}

func scanJob(row pgx.Row) (*Job, error) {
	var (
		j           Job
		payloadRaw  []byte
		progressRaw []byte
	)
	err := row.Scan(
		&j.ID, &j.BatchID, &j.ArchiveID, &j.JobType, &j.Label, &payloadRaw, &j.Status,
		&j.ErrorClass, &j.Priority, &progressRaw, &j.WorkerID, &j.Attempts, &j.MaxRetries,
		&j.TimeoutSeconds, &j.ScheduledAt, &j.ClaimedAt, &j.CompletedAt, &j.Error,
		&j.CreatedAt, &j.UpdatedAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	if len(payloadRaw) == 0 {
		j.Payload = json.RawMessage("{}")
	} else {
		j.Payload = json.RawMessage(payloadRaw)
	}
	if len(progressRaw) > 0 {
		var p JobProgress
		if err := json.Unmarshal(progressRaw, &p); err != nil {
			return nil, fmt.Errorf("jobs: unmarshal progress for job %s: %w", j.ID, err)
		}
		j.Progress = &p
	}
	return &j, nil
}

func normalizeJobDefaults(p *CreateJobParams) (maxRetries, timeoutSeconds int, scheduledAt time.Time) {
	maxRetries = p.MaxRetries
	if maxRetries <= 0 {
		maxRetries = DefaultMaxRetries
	}
	timeoutSeconds = p.TimeoutSeconds
	if timeoutSeconds <= 0 {
		timeoutSeconds = DefaultTimeoutSeconds
	}
	if p.ScheduledAt != nil && !p.ScheduledAt.IsZero() {
		scheduledAt = *p.ScheduledAt
	} else {
		scheduledAt = time.Now().UTC()
	}
	return maxRetries, timeoutSeconds, scheduledAt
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

	var batch JobBatch
	err = tx.QueryRow(ctx, `
		INSERT INTO job_batches (name, archive_id, created_by)
		VALUES ($1, $2, $3)
		RETURNING id, name, archive_id, created_by, created_at
	`, params.Name, params.ArchiveID, params.CreatedBy).Scan(
		&batch.ID, &batch.Name, &batch.ArchiveID, &batch.CreatedBy, &batch.CreatedAt,
	)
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

		j, err := scanJob(tx.QueryRow(ctx, `
			INSERT INTO jobs (
				batch_id, archive_id, job_type, label, payload, status,
				priority, max_retries, timeout_seconds, scheduled_at
			)
			VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10)
			RETURNING `+jobSelectColumns,
			batch.ID, archiveID, jp.JobType, jp.Label, payloadBytes, status,
			jp.Priority, maxRetries, timeoutSeconds, scheduledAt,
		))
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
			if _, err := tx.Exec(ctx, `
				INSERT INTO job_dependencies (job_id, depends_on)
				VALUES ($1, $2)
			`, created[i].ID, depID); err != nil {
				return nil, nil, fmt.Errorf("jobs: insert dependency (%d -> %d): %w", i, depIdx, err)
			}
			created[i].DependsOn = append(created[i].DependsOn, depID)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, nil, fmt.Errorf("jobs: enqueue batch commit: %w", err)
	}
	return &batch, created, nil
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

	j, err := scanJob(r.pool.QueryRow(ctx, `
		INSERT INTO jobs (
			batch_id, archive_id, job_type, label, payload, status,
			priority, max_retries, timeout_seconds, scheduled_at
		)
		VALUES ($1, $2, $3, $4, $5::jsonb, $6, $7, $8, $9, $10)
		RETURNING `+jobSelectColumns,
		batchID, p.ArchiveID, p.JobType, p.Label, payloadBytes, StatusPending,
		p.Priority, maxRetries, timeoutSeconds, scheduledAt,
	))
	if err != nil {
		return nil, fmt.Errorf("jobs: create job: %w", err)
	}
	return j, nil
}

// GetJob fetches a single job by ID along with its dependency IDs.
func (r *PGRepo) GetJob(ctx context.Context, id uuid.UUID) (*Job, error) {
	j, err := scanJob(r.pool.QueryRow(ctx, `
		SELECT `+jobSelectColumns+`
		FROM jobs
		WHERE id = $1
	`, id))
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
	err := r.pool.QueryRow(ctx, `SELECT status FROM jobs WHERE id = $1`, id).Scan(&status)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", ErrNotFound
		}
		return "", fmt.Errorf("jobs: get job status %s: %w", id, err)
	}
	return status, nil
}

// GetBatch returns a single JobBatch by ID.
func (r *PGRepo) GetBatch(ctx context.Context, id uuid.UUID) (*JobBatch, error) {
	var b JobBatch
	err := r.pool.QueryRow(ctx, `
		SELECT id, name, archive_id, created_by, created_at
		FROM job_batches
		WHERE id = $1
	`, id).Scan(&b.ID, &b.Name, &b.ArchiveID, &b.CreatedBy, &b.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("jobs: get batch %s: %w", id, err)
	}
	return &b, nil
}

// ListBatchSummaries returns recent batches ordered newest-first with aggregated job counts.
func (r *PGRepo) ListBatchSummaries(ctx context.Context, limit int) ([]*BatchSummary, error) {
	if limit <= 0 {
		limit = 50
	}
	rows, err := r.pool.Query(ctx, `
		SELECT
			b.id, b.name, b.archive_id, b.created_by, b.created_at,
			COUNT(j.id)::int AS total,
			COUNT(*) FILTER (WHERE j.status = 'pending')::int AS pending,
			COUNT(*) FILTER (WHERE j.status = 'blocked')::int AS blocked,
			COUNT(*) FILTER (WHERE j.status = 'running')::int AS running,
			COUNT(*) FILTER (WHERE j.status = 'completed')::int AS completed,
			COUNT(*) FILTER (WHERE j.status = 'failed')::int AS failed,
			COUNT(*) FILTER (WHERE j.status = 'cancelled')::int AS cancelled
		FROM job_batches b
		LEFT JOIN jobs j ON j.batch_id = b.id
		GROUP BY b.id
		ORDER BY b.created_at DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("jobs: list batch summaries: %w", err)
	}
	defer rows.Close()

	var summaries []*BatchSummary
	for rows.Next() {
		var s BatchSummary
		if err := rows.Scan(
			&s.ID, &s.Name, &s.ArchiveID, &s.CreatedBy, &s.CreatedAt,
			&s.Total, &s.Pending, &s.Blocked, &s.Running, &s.Completed, &s.Failed, &s.Cancelled,
		); err != nil {
			return nil, fmt.Errorf("jobs: scan batch summary: %w", err)
		}
		summaries = append(summaries, &s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("jobs: iterate batch summaries: %w", err)
	}
	return summaries, nil
}

// ListJobsByBatch returns all jobs belonging to batchID with their DependsOn edges populated.
func (r *PGRepo) ListJobsByBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT `+jobSelectColumns+`
		FROM jobs
		WHERE batch_id = $1
		ORDER BY created_at ASC, id ASC
	`, batchID)
	if err != nil {
		return nil, fmt.Errorf("jobs: list jobs by batch %s: %w", batchID, err)
	}
	defer rows.Close()

	var result []*Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("jobs: scan batch job: %w", err)
		}
		result = append(result, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("jobs: iterate batch jobs: %w", err)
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
	rows, err := r.pool.Query(ctx, `
		SELECT `+jobSelectColumns+`
		FROM jobs
		ORDER BY created_at DESC, id DESC
		LIMIT $1
	`, limit)
	if err != nil {
		return nil, fmt.Errorf("jobs: list recent jobs: %w", err)
	}
	defer rows.Close()

	var result []*Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("jobs: scan recent job: %w", err)
		}
		result = append(result, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("jobs: iterate recent jobs: %w", err)
	}

	if err := r.attachDependencies(ctx, result); err != nil {
		return nil, err
	}
	return result, nil
}

func (r *PGRepo) attachDependencies(ctx context.Context, list []*Job) error {
	if len(list) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(list))
	byID := make(map[uuid.UUID]*Job, len(list))
	for i, j := range list {
		ids[i] = j.ID
		byID[j.ID] = j
	}

	rows, err := r.pool.Query(ctx, `
		SELECT job_id, depends_on
		FROM job_dependencies
		WHERE job_id = ANY($1::uuid[])
		ORDER BY job_id, depends_on
	`, ids)
	if err != nil {
		return fmt.Errorf("jobs: fetch dependencies: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var jobID, depID uuid.UUID
		if err := rows.Scan(&jobID, &depID); err != nil {
			return fmt.Errorf("jobs: scan dependency: %w", err)
		}
		if j, ok := byID[jobID]; ok {
			j.DependsOn = append(j.DependsOn, depID)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("jobs: iterate dependencies: %w", err)
	}
	return nil
}

// Claim atomically claims the next claimable pending job using FOR UPDATE SKIP LOCKED.
// Returns (nil, nil) when no job is ready to run.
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

// Complete marks a running job completed and promotes any blocked downstream jobs
// whose dependencies have all completed. Candidate blocked dependents are locked in
// deterministic ID order to avoid missed promotions when sibling dependencies
// complete concurrently.
func (r *PGRepo) Complete(ctx context.Context, id uuid.UUID) (bool, []*Job, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: complete begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE jobs
		SET status = 'completed',
		    completed_at = NOW(),
		    updated_at = NOW(),
		    error = NULL,
		    error_class = NULL
		WHERE id = $1
		  AND status = 'running'
	`, id)
	if err != nil {
		return false, nil, fmt.Errorf("jobs: mark completed %s: %w", id, err)
	}
	if tag.RowsAffected() == 0 {
		return false, nil, nil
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
		for promoRows.Next() {
			j, err := scanJob(promoRows)
			if err != nil {
				promoRows.Close()
				return false, nil, fmt.Errorf("jobs: scan promoted job: %w", err)
			}
			promoted = append(promoted, j)
		}
		promoRows.Close()
		if err := promoRows.Err(); err != nil {
			return false, nil, fmt.Errorf("jobs: iterate promoted jobs: %w", err)
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return false, nil, fmt.Errorf("jobs: complete commit %s: %w", id, err)
	}
	return true, promoted, nil
}

// Fail marks a running job as failed with its error class and message.
func (r *PGRepo) Fail(ctx context.Context, id uuid.UUID, errClass, errMsg string) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'failed',
		    error_class = NULLIF($2, ''),
		    error = $3,
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
	`, id, errClass, errMsg)
	if err != nil {
		return fmt.Errorf("jobs: fail job %s: %w", id, err)
	}
	return nil
}

// RetryScheduled reschedules a running job for automatic transient backoff retry,
// preserving the incremented attempts count.
func (r *PGRepo) RetryScheduled(ctx context.Context, id uuid.UUID, scheduledAt time.Time) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending',
		    worker_id = NULL,
		    claimed_at = NULL,
		    scheduled_at = $2,
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
	`, id, scheduledAt)
	if err != nil {
		return fmt.Errorf("jobs: retry scheduled %s: %w", id, err)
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
	defer rows.Close()

	var retried []*Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("jobs: scan retried batch job: %w", err)
		}
		retried = append(retried, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("jobs: iterate retried batch jobs: %w", err)
	}
	if err := r.attachDependencies(ctx, retried); err != nil {
		return nil, err
	}
	return retried, nil
}

// CancelJob cancels a pending, blocked, or running job.
func (r *PGRepo) CancelJob(ctx context.Context, id uuid.UUID) (bool, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'cancelled',
		    completed_at = NOW(),
		    updated_at = NOW()
		WHERE id = $1
		  AND status IN ('pending', 'blocked', 'running')
	`, id)
	if err != nil {
		return false, fmt.Errorf("jobs: cancel job %s: %w", id, err)
	}
	return tag.RowsAffected() > 0, nil
}

// CancelBatch cancels all pending, blocked, and running jobs in a batch.
func (r *PGRepo) CancelBatch(ctx context.Context, batchID uuid.UUID) (int, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'cancelled',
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

// Heartbeat refreshes updated_at (and optional progress JSONB) on a running job so
// long-running active jobs are not reaped by ReapStale.
func (r *PGRepo) Heartbeat(ctx context.Context, id uuid.UUID, progress *JobProgress) error {
	if progress == nil {
		_, err := r.pool.Exec(ctx, `
			UPDATE jobs
			SET updated_at = NOW()
			WHERE id = $1
			  AND status = 'running'
		`, id)
		if err != nil {
			return fmt.Errorf("jobs: heartbeat %s: %w", id, err)
		}
		return nil
	}

	b, err := json.Marshal(progress)
	if err != nil {
		return fmt.Errorf("jobs: marshal heartbeat progress %s: %w", id, err)
	}
	_, err = r.pool.Exec(ctx, `
		UPDATE jobs
		SET progress = $2::jsonb,
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
	`, id, b)
	if err != nil {
		return fmt.Errorf("jobs: heartbeat progress %s: %w", id, err)
	}
	return nil
}

// Unclaim returns a running job to pending during graceful shutdown and decrements
// attempts (floored at 0) so restarts do not consume retry budget.
func (r *PGRepo) Unclaim(ctx context.Context, id uuid.UUID) error {
	_, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending',
		    worker_id = NULL,
		    claimed_at = NULL,
		    attempts = GREATEST(attempts - 1, 0),
		    updated_at = NOW()
		WHERE id = $1
		  AND status = 'running'
	`, id)
	if err != nil {
		return fmt.Errorf("jobs: unclaim job %s: %w", id, err)
	}
	return nil
}

// ResetOrphanedJobs resets all running jobs back to pending on daemon startup,
// cleanly decrementing attempts so crashes do not burn retries.
func (r *PGRepo) ResetOrphanedJobs(ctx context.Context) (int, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = 'pending',
		    worker_id = NULL,
		    claimed_at = NULL,
		    attempts = GREATEST(attempts - 1, 0),
		    updated_at = NOW()
		WHERE status = 'running'
	`)
	if err != nil {
		return 0, fmt.Errorf("jobs: reset orphaned jobs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// ReapStale checks running jobs whose heartbeat (updated_at + timeout_seconds) has
// expired, returning them to pending when retries remain or failing them otherwise.
func (r *PGRepo) ReapStale(ctx context.Context) (int, error) {
	tag, err := r.pool.Exec(ctx, `
		UPDATE jobs
		SET status = CASE
				WHEN attempts < max_retries THEN 'pending'
				ELSE 'failed'
			END,
			worker_id = NULL,
			claimed_at = NULL,
			completed_at = CASE
				WHEN attempts < max_retries THEN NULL
				ELSE NOW()
			END,
			error_class = CASE
				WHEN attempts < max_retries THEN error_class
				ELSE 'transient'
			END,
			error = CASE
				WHEN attempts < max_retries THEN error
				ELSE 'job timed out (stale heartbeat)'
			END,
			updated_at = NOW()
		WHERE status = 'running'
		  AND updated_at + make_interval(secs => timeout_seconds) < NOW()
	`)
	if err != nil {
		return 0, fmt.Errorf("jobs: reap stale jobs: %w", err)
	}
	return int(tag.RowsAffected()), nil
}

// CountRunning returns the current number of running jobs.
func (r *PGRepo) CountRunning(ctx context.Context) (int, error) {
	var count int
	if err := r.pool.QueryRow(ctx, `SELECT COUNT(*) FROM jobs WHERE status = 'running'`).Scan(&count); err != nil {
		return 0, fmt.Errorf("jobs: count running jobs: %w", err)
	}
	return count, nil
}

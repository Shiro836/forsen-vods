package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const jobSelectColumns = `
	id, batch_id, archive_id, job_type, label, payload, status,
	error_class, priority, progress, worker_id, attempts, max_retries,
	timeout_seconds, scheduled_at, claimed_at, lease_expires_at, completed_at, error,
	created_at, updated_at
`

const jobsTableSelectColumns = `
	jobs.id, jobs.batch_id, jobs.archive_id, jobs.job_type, jobs.label, jobs.payload, jobs.status,
	jobs.error_class, jobs.priority, jobs.progress, jobs.worker_id, jobs.attempts, jobs.max_retries,
	jobs.timeout_seconds, jobs.scheduled_at, jobs.claimed_at, jobs.lease_expires_at, jobs.completed_at, jobs.error,
	jobs.created_at, jobs.updated_at
`

func scanJob(row pgx.Row) (*Job, error) {
	var (
		j           Job
		payloadRaw  []byte
		progressRaw []byte
	)
	err := row.Scan(
		&j.ID, &j.BatchID, &j.ArchiveID, &j.JobType, &j.Label, &payloadRaw, &j.Status,
		&j.ErrorClass, &j.Priority, &progressRaw, &j.WorkerID, &j.Attempts, &j.MaxRetries,
		&j.TimeoutSeconds, &j.ScheduledAt, &j.ClaimedAt, &j.LeaseExpiresAt, &j.CompletedAt, &j.Error,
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

func scanJobs(rows pgx.Rows, scanLabel, iterLabel string) ([]*Job, error) {
	defer rows.Close()
	var result []*Job
	for rows.Next() {
		j, err := scanJob(rows)
		if err != nil {
			return nil, fmt.Errorf("jobs: %s: %w", scanLabel, err)
		}
		result = append(result, j)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("jobs: %s: %w", iterLabel, err)
	}
	return result, nil
}

func scanBatch(row pgx.Row) (*JobBatch, error) {
	var b JobBatch
	if err := row.Scan(&b.ID, &b.Name, &b.ArchiveID, &b.CreatedBy, &b.CreatedAt); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &b, nil
}

func scanBatchSummary(row pgx.Row) (*BatchSummary, error) {
	var s BatchSummary
	if err := row.Scan(
		&s.ID, &s.Name, &s.ArchiveID, &s.CreatedBy, &s.CreatedAt,
		&s.Total, &s.Pending, &s.Blocked, &s.Running, &s.Completed, &s.Failed, &s.Cancelled,
	); err != nil {
		return nil, err
	}
	return &s, nil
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

	q := psql.Select("job_id", "depends_on").
		From("job_dependencies").
		Where(sq.Expr("job_id = ANY(?::uuid[])", ids)).
		OrderBy("job_id", "depends_on")
	rows, err := querySQL(ctx, r.pool, q)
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

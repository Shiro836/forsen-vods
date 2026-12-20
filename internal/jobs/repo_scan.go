package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/sqlutil"
)

var (
	jobColumns = []string{
		"id", "batch_id", "archive_id", "job_type", "label", "payload", "status",
		"error_class", "priority", "progress", "worker_id", "attempts", "max_retries",
		"timeout_seconds", "scheduled_at", "claimed_at", "lease_expires_at", "completed_at", "error",
		"created_at", "updated_at",
	}
	jobInsertColumns = []string{
		"batch_id", "archive_id", "job_type", "label", "payload", "status",
		"priority", "max_retries", "timeout_seconds", "scheduled_at",
	}
	batchColumns = []string{
		"id", "name", "archive_id", "created_by", "created_at",
	}
)

func scanJob(row sqlutil.Row) (*Job, error) {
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
		if errors.Is(err, sqlutil.ErrNotFound) {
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

func scanBatch(row sqlutil.Row) (*JobBatch, error) {
	var b JobBatch
	if err := row.Scan(&b.ID, &b.Name, &b.ArchiveID, &b.CreatedBy, &b.CreatedAt); err != nil {
		if errors.Is(err, sqlutil.ErrNotFound) {
			return nil, ErrNotFound
		}
		return nil, err
	}
	return &b, nil
}

func scanBatchSummary(row sqlutil.Row) (*BatchSummary, error) {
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

	type depEdge struct {
		jobID uuid.UUID
		depID uuid.UUID
	}
	q := sqlutil.Psql.Select("job_id", "depends_on").
		From("job_dependencies").
		Where(sq.Expr("job_id = ANY(?::uuid[])", ids)).
		OrderBy("job_id", "depends_on")
	edges, err := sqlutil.CollectRows(ctx, r.store, q, func(row sqlutil.Row) (depEdge, error) {
		var e depEdge
		err := row.Scan(&e.jobID, &e.depID)
		return e, err
	})
	if err != nil {
		return fmt.Errorf("jobs: fetch dependencies: %w", err)
	}
	for _, e := range edges {
		if j, ok := byID[e.jobID]; ok {
			j.DependsOn = append(j.DependsOn, e.depID)
		}
	}
	return nil
}

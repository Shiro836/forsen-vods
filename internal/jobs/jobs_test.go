package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/events"
)

// memRepo is a thread-safe in-memory Repository used to test Pool and Service
// deterministically without requiring a live PostgreSQL instance.
type memRepo struct {
	mu      sync.Mutex
	batches map[uuid.UUID]*JobBatch
	jobs    map[uuid.UUID]*Job
	order   []uuid.UUID
	deps    map[uuid.UUID][]uuid.UUID // job_id -> depends_on IDs

	heartbeatCalls int
	unclaimCalls   int
	reapCalls      int
	cancelBatchErr error
}

var _ Repository = (*memRepo)(nil)

func newMemRepo() *memRepo {
	return &memRepo{
		batches: make(map[uuid.UUID]*JobBatch),
		jobs:    make(map[uuid.UUID]*Job),
		deps:    make(map[uuid.UUID][]uuid.UUID),
	}
}

func cloneJob(j *Job, deps []uuid.UUID) *Job {
	if j == nil {
		return nil
	}
	cp := *j
	if j.BatchID != nil {
		v := *j.BatchID
		cp.BatchID = &v
	}
	if j.ArchiveID != nil {
		v := *j.ArchiveID
		cp.ArchiveID = &v
	}
	if j.ErrorClass != nil {
		v := *j.ErrorClass
		cp.ErrorClass = &v
	}
	if j.WorkerID != nil {
		v := *j.WorkerID
		cp.WorkerID = &v
	}
	if j.Error != nil {
		v := *j.Error
		cp.Error = &v
	}
	if j.Progress != nil {
		v := *j.Progress
		cp.Progress = &v
	}
	if j.ClaimedAt != nil {
		v := *j.ClaimedAt
		cp.ClaimedAt = &v
	}
	if j.LeaseExpiresAt != nil {
		v := *j.LeaseExpiresAt
		cp.LeaseExpiresAt = &v
	}
	if j.CompletedAt != nil {
		v := *j.CompletedAt
		cp.CompletedAt = &v
	}
	if len(j.Payload) > 0 {
		cp.Payload = append(json.RawMessage(nil), j.Payload...)
	}
	if len(deps) > 0 {
		cp.DependsOn = append([]uuid.UUID(nil), deps...)
	}
	return &cp
}

func (m *memRepo) EnqueueBatchTx(_ context.Context, params *CreateBatchParams) (*JobBatch, []*Job, error) {
	if params == nil {
		return nil, nil, errors.New("nil params")
	}
	if err := ValidateDAG(params.Jobs); err != nil {
		return nil, nil, err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	batch := &JobBatch{
		ID:        uuid.New(),
		Name:      params.Name,
		ArchiveID: params.ArchiveID,
		CreatedBy: params.CreatedBy,
		CreatedAt: now,
	}
	m.batches[batch.ID] = batch

	created := make([]*Job, len(params.Jobs))
	for i, jp := range params.Jobs {
		payloadBytes, err := marshalPayload(jp.Payload)
		if err != nil {
			return nil, nil, err
		}
		maxRetries, timeoutSeconds, scheduledAt := normalizeJobDefaults(&jp.CreateJobParams)
		status := StatusPending
		if len(jp.DependsOn) > 0 {
			status = StatusBlocked
		}
		archiveID := jp.ArchiveID
		if archiveID == nil {
			archiveID = params.ArchiveID
		}
		bid := batch.ID
		j := &Job{
			ID:             uuid.New(),
			BatchID:        &bid,
			ArchiveID:      archiveID,
			JobType:        jp.JobType,
			Label:          jp.Label,
			Payload:        json.RawMessage(payloadBytes),
			Status:         status,
			Priority:       jp.Priority,
			MaxRetries:     maxRetries,
			TimeoutSeconds: timeoutSeconds,
			ScheduledAt:    scheduledAt,
			CreatedAt:      now.Add(time.Duration(i) * time.Microsecond),
			UpdatedAt:      now,
		}
		m.jobs[j.ID] = j
		m.order = append(m.order, j.ID)
		created[i] = j
	}

	out := make([]*Job, len(created))
	for i, jp := range params.Jobs {
		var depIDs []uuid.UUID
		for _, depIdx := range jp.DependsOn {
			depIDs = append(depIDs, created[depIdx].ID)
		}
		if len(depIDs) > 0 {
			m.deps[created[i].ID] = depIDs
		}
		out[i] = cloneJob(created[i], depIDs)
	}
	batchCopy := *batch
	return &batchCopy, out, nil
}

func (m *memRepo) hasActiveArchiveJobsLocked(archiveID uuid.UUID, jobTypes []string) bool {
	var allowed map[string]struct{}
	if len(jobTypes) > 0 {
		allowed = make(map[string]struct{}, len(jobTypes))
		for _, jt := range jobTypes {
			allowed[jt] = struct{}{}
		}
	}
	for _, j := range m.jobs {
		if j.ArchiveID == nil || *j.ArchiveID != archiveID {
			continue
		}
		if j.Status != StatusPending && j.Status != StatusBlocked && j.Status != StatusRunning {
			continue
		}
		if allowed != nil {
			if _, ok := allowed[j.JobType]; !ok {
				continue
			}
		}
		return true
	}
	return false
}

func (m *memRepo) HasActiveArchiveJobs(_ context.Context, archiveID uuid.UUID, jobTypes ...string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.hasActiveArchiveJobsLocked(archiveID, jobTypes), nil
}

func (m *memRepo) EnqueueBatchDedupTx(ctx context.Context, params *CreateBatchParams, dedupJobTypes []string) (*JobBatch, []*Job, error) {
	if params == nil {
		return nil, nil, errors.New("nil params")
	}
	if err := ValidateDAG(params.Jobs); err != nil {
		return nil, nil, err
	}
	m.mu.Lock()
	if params.ArchiveID != nil && m.hasActiveArchiveJobsLocked(*params.ArchiveID, dedupJobTypes) {
		m.mu.Unlock()
		return nil, nil, ErrBatchAlreadyActive
	}
	m.mu.Unlock()
	return m.EnqueueBatchTx(ctx, params)
}

func (m *memRepo) CreateJob(_ context.Context, p *CreateJobParams, batchID *uuid.UUID) (*Job, error) {
	payloadBytes, err := marshalPayload(p.Payload)
	if err != nil {
		return nil, err
	}
	maxRetries, timeoutSeconds, scheduledAt := normalizeJobDefaults(p)

	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	j := &Job{
		ID:             uuid.New(),
		BatchID:        batchID,
		ArchiveID:      p.ArchiveID,
		JobType:        p.JobType,
		Label:          p.Label,
		Payload:        json.RawMessage(payloadBytes),
		Status:         StatusPending,
		Priority:       p.Priority,
		MaxRetries:     maxRetries,
		TimeoutSeconds: timeoutSeconds,
		ScheduledAt:    scheduledAt,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	m.jobs[j.ID] = j
	m.order = append(m.order, j.ID)
	return cloneJob(j, nil), nil
}

func (m *memRepo) GetJob(_ context.Context, id uuid.UUID) (*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return nil, ErrNotFound
	}
	return cloneJob(j, m.deps[id]), nil
}

func (m *memRepo) GetJobStatus(_ context.Context, id uuid.UUID) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return "", ErrNotFound
	}
	return j.Status, nil
}

func (m *memRepo) GetBatch(_ context.Context, id uuid.UUID) (*JobBatch, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.batches[id]
	if !ok {
		return nil, ErrNotFound
	}
	cp := *b
	return &cp, nil
}

func (m *memRepo) ListBatchSummaries(_ context.Context, limit int) ([]*BatchSummary, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit <= 0 {
		limit = 50
	}
	var out []*BatchSummary
	for _, b := range m.batches {
		s := &BatchSummary{
			ID:        b.ID,
			Name:      b.Name,
			ArchiveID: b.ArchiveID,
			CreatedBy: b.CreatedBy,
			CreatedAt: b.CreatedAt,
		}
		for _, j := range m.jobs {
			if j.BatchID != nil && *j.BatchID == b.ID {
				s.Total++
				switch j.Status {
				case StatusPending:
					s.Pending++
				case StatusBlocked:
					s.Blocked++
				case StatusRunning:
					s.Running++
				case StatusCompleted:
					s.Completed++
				case StatusFailed:
					s.Failed++
				case StatusCancelled:
					s.Cancelled++
				}
			}
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].CreatedAt.After(out[j].CreatedAt) })
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (m *memRepo) ListJobsByBatch(_ context.Context, batchID uuid.UUID) ([]*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []*Job
	for _, id := range m.order {
		j := m.jobs[id]
		if j.BatchID != nil && *j.BatchID == batchID {
			out = append(out, cloneJob(j, m.deps[id]))
		}
	}
	return out, nil
}

func (m *memRepo) ListRecentJobs(_ context.Context, limit int) ([]*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if limit <= 0 {
		limit = 100
	}
	var out []*Job
	for i := len(m.order) - 1; i >= 0 && len(out) < limit; i-- {
		id := m.order[i]
		out = append(out, cloneJob(m.jobs[id], m.deps[id]))
	}
	return out, nil
}

func (m *memRepo) depsCompletedLocked(jobID uuid.UUID) bool {
	for _, depID := range m.deps[jobID] {
		dep, ok := m.jobs[depID]
		if !ok || dep.Status != StatusCompleted {
			return false
		}
	}
	return true
}

func (m *memRepo) Claim(_ context.Context, workerID string, jobTypes []string) (*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := time.Now().UTC()
	var allowed map[string]struct{}
	if len(jobTypes) > 0 {
		allowed = make(map[string]struct{}, len(jobTypes))
		for _, jt := range jobTypes {
			allowed[jt] = struct{}{}
		}
	}

	var candidates []*Job
	for _, id := range m.order {
		j := m.jobs[id]
		if j.Status != StatusPending {
			continue
		}
		if j.ScheduledAt.After(now) {
			continue
		}
		if allowed != nil {
			if _, ok := allowed[j.JobType]; !ok {
				continue
			}
		}
		if !m.depsCompletedLocked(j.ID) {
			continue
		}
		candidates = append(candidates, j)
	}
	if len(candidates) == 0 {
		return nil, nil
	}

	sort.Slice(candidates, func(i, j int) bool {
		if candidates[i].Priority != candidates[j].Priority {
			return candidates[i].Priority > candidates[j].Priority
		}
		if !candidates[i].ScheduledAt.Equal(candidates[j].ScheduledAt) {
			return candidates[i].ScheduledAt.Before(candidates[j].ScheduledAt)
		}
		return candidates[i].CreatedAt.Before(candidates[j].CreatedAt)
	})

	chosen := candidates[0]
	wid := workerID
	leaseExp := now.Add(DefaultLeaseDuration)
	chosen.Status = StatusRunning
	chosen.WorkerID = &wid
	chosen.Attempts++
	chosen.ClaimedAt = &now
	chosen.LeaseExpiresAt = &leaseExp
	chosen.UpdatedAt = now
	return cloneJob(chosen, m.deps[chosen.ID]), nil
}

func (m *memRepo) holdsLeaseLocked(j *Job, workerID string, attempts int) bool {
	return j != nil &&
		j.Status == StatusRunning &&
		j.WorkerID != nil && *j.WorkerID == workerID &&
		j.Attempts == attempts
}

func (m *memRepo) blockedDescendantsLocked(rootID uuid.UUID) []*Job {
	visited := map[uuid.UUID]bool{rootID: true}
	queue := []uuid.UUID{rootID}
	var descendants []*Job

	for len(queue) > 0 {
		curr := queue[0]
		queue = queue[1:]
		for _, candID := range m.order {
			if visited[candID] {
				continue
			}
			for _, depID := range m.deps[candID] {
				if depID == curr {
					visited[candID] = true
					queue = append(queue, candID)
					if cand := m.jobs[candID]; cand != nil && cand.Status == StatusBlocked {
						descendants = append(descendants, cand)
					}
					break
				}
			}
		}
	}
	return descendants
}

func (m *memRepo) Complete(_ context.Context, id uuid.UUID, workerID string, attempts int) (bool, []*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok || !m.holdsLeaseLocked(j, workerID, attempts) {
		return false, nil, ErrLeaseLost
	}
	now := time.Now().UTC()
	j.Status = StatusCompleted
	j.LeaseExpiresAt = nil
	j.CompletedAt = &now
	j.UpdatedAt = now
	j.Error = nil
	j.ErrorClass = nil

	var promoted []*Job
	for _, cid := range m.order {
		cand := m.jobs[cid]
		if cand.Status != StatusBlocked {
			continue
		}
		dependsOnCompleted := false
		for _, depID := range m.deps[cid] {
			if depID == id {
				dependsOnCompleted = true
				break
			}
		}
		if !dependsOnCompleted {
			continue
		}
		if m.depsCompletedLocked(cid) {
			cand.Status = StatusPending
			cand.UpdatedAt = now
			promoted = append(promoted, cloneJob(cand, m.deps[cid]))
		}
	}
	return true, promoted, nil
}

func (m *memRepo) Fail(_ context.Context, id uuid.UUID, workerID string, attempts int, errClass, errMsg string) ([]*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok || !m.holdsLeaseLocked(j, workerID, attempts) {
		return nil, ErrLeaseLost
	}
	now := time.Now().UTC()
	j.Status = StatusFailed
	if errClass != "" {
		ec := errClass
		j.ErrorClass = &ec
	}
	em := errMsg
	j.Error = &em
	j.LeaseExpiresAt = nil
	j.CompletedAt = &now
	j.UpdatedAt = now

	var cascaded []*Job
	for _, desc := range m.blockedDescendantsLocked(id) {
		ec := ErrClassCascaded
		em := "upstream job failed"
		desc.Status = StatusFailed
		desc.ErrorClass = &ec
		desc.Error = &em
		desc.LeaseExpiresAt = nil
		desc.CompletedAt = &now
		desc.UpdatedAt = now
		cascaded = append(cascaded, cloneJob(desc, m.deps[desc.ID]))
	}
	return cascaded, nil
}

func (m *memRepo) RetryScheduled(_ context.Context, id uuid.UUID, workerID string, attempts int, errMsg string, scheduledAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok || !m.holdsLeaseLocked(j, workerID, attempts) {
		return ErrLeaseLost
	}
	j.Status = StatusPending
	j.WorkerID = nil
	j.ClaimedAt = nil
	j.LeaseExpiresAt = nil
	ec := ErrClassTransient
	j.ErrorClass = &ec
	if errMsg != "" {
		em := errMsg
		j.Error = &em
	} else {
		j.Error = nil
	}
	j.ScheduledAt = scheduledAt
	j.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *memRepo) Defer(_ context.Context, id uuid.UUID, workerID string, attempts int, scheduledAt time.Time, progress *JobProgress) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok || !m.holdsLeaseLocked(j, workerID, attempts) {
		return ErrLeaseLost
	}
	j.Status = StatusPending
	j.WorkerID = nil
	j.ClaimedAt = nil
	j.LeaseExpiresAt = nil
	j.Error = nil
	j.ErrorClass = nil
	if j.Attempts > 0 {
		j.Attempts--
	}
	if progress != nil {
		cp := *progress
		j.Progress = &cp
	}
	j.ScheduledAt = scheduledAt
	j.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *memRepo) RetryJob(_ context.Context, id uuid.UUID) (*Job, []*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok || (j.Status != StatusFailed && j.Status != StatusCancelled) {
		return nil, nil, ErrNotFound
	}
	now := time.Now().UTC()
	if m.depsCompletedLocked(id) {
		j.Status = StatusPending
	} else {
		j.Status = StatusBlocked
	}
	j.Attempts = 0
	j.ScheduledAt = now
	j.WorkerID = nil
	j.ClaimedAt = nil
	j.LeaseExpiresAt = nil
	j.CompletedAt = nil
	j.Error = nil
	j.ErrorClass = nil
	j.Progress = nil
	j.UpdatedAt = now

	// Revive transitive cascaded descendants back to blocked.
	var revived []*Job
	visited := map[uuid.UUID]bool{id: true}
	queue := []uuid.UUID{id}
	for len(queue) > 0 {
		cur := queue[0]
		queue = queue[1:]
		for _, cid := range m.order {
			if visited[cid] {
				continue
			}
			for _, dep := range m.deps[cid] {
				if dep == cur {
					visited[cid] = true
					queue = append(queue, cid)
					cand := m.jobs[cid]
					if cand.Status == StatusFailed && cand.ErrorClass != nil && *cand.ErrorClass == ErrClassCascaded {
						cand.Status = StatusBlocked
						cand.Attempts = 0
						cand.ScheduledAt = now
						cand.WorkerID = nil
						cand.ClaimedAt = nil
						cand.LeaseExpiresAt = nil
						cand.CompletedAt = nil
						cand.Error = nil
						cand.ErrorClass = nil
						cand.Progress = nil
						cand.UpdatedAt = now
						revived = append(revived, cloneJob(cand, m.deps[cid]))
					}
					break
				}
			}
		}
	}
	return cloneJob(j, m.deps[id]), revived, nil
}

func (m *memRepo) RetryBatch(_ context.Context, batchID uuid.UUID) ([]*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	var targets []*Job
	for _, id := range m.order {
		j := m.jobs[id]
		if j.BatchID != nil && *j.BatchID == batchID && j.Status == StatusFailed {
			targets = append(targets, j)
		}
	}
	// Evaluate next statuses before mutating so downstream failed jobs stay blocked.
	nextStatus := make([]string, len(targets))
	for i, j := range targets {
		if m.depsCompletedLocked(j.ID) {
			nextStatus[i] = StatusPending
		} else {
			nextStatus[i] = StatusBlocked
		}
	}
	var retried []*Job
	for i, j := range targets {
		j.Status = nextStatus[i]
		j.Attempts = 0
		j.ScheduledAt = now
		j.WorkerID = nil
		j.ClaimedAt = nil
		j.LeaseExpiresAt = nil
		j.CompletedAt = nil
		j.Error = nil
		j.ErrorClass = nil
		j.Progress = nil
		j.UpdatedAt = now
		retried = append(retried, cloneJob(j, m.deps[j.ID]))
	}
	return retried, nil
}

func (m *memRepo) CancelJob(_ context.Context, id uuid.UUID) (*Job, []*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return nil, nil, nil
	}
	if j.Status != StatusPending && j.Status != StatusBlocked && j.Status != StatusRunning {
		return nil, nil, nil
	}
	now := time.Now().UTC()
	j.Status = StatusCancelled
	j.LeaseExpiresAt = nil
	j.CompletedAt = &now
	j.UpdatedAt = now

	var cascaded []*Job
	for _, desc := range m.blockedDescendantsLocked(id) {
		desc.Status = StatusCancelled
		desc.LeaseExpiresAt = nil
		desc.CompletedAt = &now
		desc.UpdatedAt = now
		cascaded = append(cascaded, cloneJob(desc, m.deps[desc.ID]))
	}
	return cloneJob(j, m.deps[id]), cascaded, nil
}

func (m *memRepo) CancelBatch(_ context.Context, batchID uuid.UUID) ([]*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.cancelBatchErr != nil {
		return nil, m.cancelBatchErr
	}
	now := time.Now().UTC()
	var cancelled []*Job
	for _, id := range m.order {
		j := m.jobs[id]
		if j.BatchID != nil && *j.BatchID == batchID &&
			(j.Status == StatusPending || j.Status == StatusBlocked || j.Status == StatusRunning) {
			j.Status = StatusCancelled
			j.LeaseExpiresAt = nil
			j.CompletedAt = &now
			j.UpdatedAt = now
			cancelled = append(cancelled, cloneJob(j, m.deps[id]))
		}
	}
	return cancelled, nil
}

func (m *memRepo) Heartbeat(_ context.Context, id uuid.UUID, workerID string, attempts int, progress *JobProgress) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.heartbeatCalls++
	j, ok := m.jobs[id]
	if !ok || !m.holdsLeaseLocked(j, workerID, attempts) {
		return ErrLeaseLost
	}
	now := time.Now().UTC()
	leaseExp := now.Add(DefaultLeaseDuration)
	if progress != nil {
		cp := *progress
		j.Progress = &cp
	}
	j.LeaseExpiresAt = &leaseExp
	j.UpdatedAt = now
	return nil
}

func (m *memRepo) Unclaim(_ context.Context, id uuid.UUID, workerID string, attempts int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unclaimCalls++
	j, ok := m.jobs[id]
	if !ok || !m.holdsLeaseLocked(j, workerID, attempts) {
		return ErrLeaseLost
	}
	j.Status = StatusPending
	j.WorkerID = nil
	j.ClaimedAt = nil
	j.LeaseExpiresAt = nil
	if j.Attempts > 0 {
		j.Attempts--
	}
	j.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *memRepo) ResetOrphanedJobs(_ context.Context, workerPrefix string) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	prefix := strings.TrimSpace(workerPrefix)
	count := 0
	for _, j := range m.jobs {
		if j.Status != StatusRunning {
			continue
		}
		if prefix != "" {
			if j.WorkerID == nil || !strings.HasPrefix(*j.WorkerID, prefix+":") {
				continue
			}
		}
		j.Status = StatusPending
		j.WorkerID = nil
		j.ClaimedAt = nil
		j.LeaseExpiresAt = nil
		if j.Attempts > 0 {
			j.Attempts--
		}
		j.UpdatedAt = time.Now().UTC()
		count++
	}
	return count, nil
}

func (m *memRepo) ReapStale(_ context.Context) (*ReapResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapCalls++
	now := time.Now().UTC()
	res := &ReapResult{}
	for _, id := range m.order {
		j := m.jobs[id]
		if j.Status != StatusRunning {
			continue
		}
		var expired bool
		if j.LeaseExpiresAt != nil {
			expired = j.LeaseExpiresAt.Before(now)
		} else {
			expired = j.UpdatedAt.Add(time.Duration(j.TimeoutSeconds) * time.Second).Before(now)
		}
		if !expired {
			continue
		}
		j.WorkerID = nil
		j.ClaimedAt = nil
		j.LeaseExpiresAt = nil
		j.UpdatedAt = now
		if j.Attempts < j.MaxRetries {
			j.Status = StatusPending
			res.Retried = append(res.Retried, cloneJob(j, m.deps[j.ID]))
		} else {
			j.Status = StatusFailed
			ec := ErrClassTransient
			em := "job timed out (stale lease)"
			j.ErrorClass = &ec
			j.Error = &em
			j.CompletedAt = &now
			res.Failed = append(res.Failed, cloneJob(j, m.deps[j.ID]))
			for _, desc := range m.blockedDescendantsLocked(j.ID) {
				dec := ErrClassPermanent
				dem := "upstream job failed"
				desc.Status = StatusFailed
				desc.ErrorClass = &dec
				desc.Error = &dem
				desc.LeaseExpiresAt = nil
				desc.CompletedAt = &now
				desc.UpdatedAt = now
				res.Cascaded = append(res.Cascaded, cloneJob(desc, m.deps[desc.ID]))
			}
		}
	}
	return res, nil
}

func (m *memRepo) CountRunning(_ context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	count := 0
	for _, j := range m.jobs {
		if j.Status == StatusRunning {
			count++
		}
	}
	return count, nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func waitForCondition(t *testing.T, timeout time.Duration, desc string, fn func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for: %s", desc)
}

func TestBatchBuilderAndValidateDAG(t *testing.T) {
	archiveID := uuid.New()
	overrideID := uuid.New()

	b := NewBatch("post-stream").
		WithArchiveID(archiveID).
		WithCreatedBy("forsen")

	reconcile := b.Add(TypeReconcileVOD, "Reconcile VOD", map[string]string{"vod": "123"}).
		WithPriority(10).
		WithRetries(5).
		WithTimeout(300)
	stitch := b.Add(TypeStitchGaps, "Stitch Gaps", nil).
		After(reconcile)
	chat := b.Add(TypeImportChat, "Import Chat", nil).
		After(reconcile).
		WithArchiveID(overrideID)
	transcode := b.Add(TypeTranscodeAV1, "Transcode AV1", nil).
		After(stitch, chat, stitch) // duplicate dep should deduplicate

	params := b.Params()
	if params.Name != "post-stream" || params.CreatedBy != "forsen" {
		t.Fatalf("unexpected batch params: %+v", params)
	}
	if params.ArchiveID == nil || *params.ArchiveID != archiveID {
		t.Fatalf("expected batch archiveID %s, got %v", archiveID, params.ArchiveID)
	}
	if len(params.Jobs) != 4 {
		t.Fatalf("len(Jobs) = %d, want 4", len(params.Jobs))
	}
	if params.Jobs[0].Priority != 10 || params.Jobs[0].MaxRetries != 5 || params.Jobs[0].TimeoutSeconds != 300 {
		t.Fatalf("unexpected job 0 options: %+v", params.Jobs[0])
	}
	if params.Jobs[1].ArchiveID == nil || *params.Jobs[1].ArchiveID != archiveID {
		t.Fatalf("expected job 1 to inherit archiveID")
	}
	if params.Jobs[2].ArchiveID == nil || *params.Jobs[2].ArchiveID != overrideID {
		t.Fatalf("expected job 2 to use overridden archiveID")
	}
	if len(params.Jobs[transcode.Index()].DependsOn) != 2 {
		t.Fatalf("expected deduplicated 2 deps on transcode, got %v", params.Jobs[transcode.Index()].DependsOn)
	}

	if err := ValidateDAG(params.Jobs); err != nil {
		t.Fatalf("ValidateDAG failed on valid diamond DAG: %v", err)
	}

	// Self-dependency must fail with ErrCycleDetected.
	selfDep := []BatchJobParams{
		{CreateJobParams: CreateJobParams{JobType: TypeReconcileVOD}, DependsOn: []int{0}},
	}
	if err := ValidateDAG(selfDep); !errors.Is(err, ErrCycleDetected) {
		t.Fatalf("expected ErrCycleDetected for self-dep, got %v", err)
	}

	// 3-node cycle A -> B -> C -> A must fail with ErrCycleDetected.
	cycle := []BatchJobParams{
		{CreateJobParams: CreateJobParams{JobType: "a"}, DependsOn: []int{2}},
		{CreateJobParams: CreateJobParams{JobType: "b"}, DependsOn: []int{0}},
		{CreateJobParams: CreateJobParams{JobType: "c"}, DependsOn: []int{1}},
	}
	if err := ValidateDAG(cycle); !errors.Is(err, ErrCycleDetected) {
		t.Fatalf("expected ErrCycleDetected for 3-node cycle, got %v", err)
	}

	// Out-of-range dependency index must fail.
	outOfRange := []BatchJobParams{
		{CreateJobParams: CreateJobParams{JobType: "a"}, DependsOn: []int{5}},
	}
	if err := ValidateDAG(outOfRange); err == nil {
		t.Fatalf("expected error for out-of-range dep index")
	}

	negativeDep := []BatchJobParams{
		{CreateJobParams: CreateJobParams{JobType: "a"}, DependsOn: []int{-1}},
	}
	if err := ValidateDAG(negativeDep); err == nil {
		t.Fatalf("expected error for negative dep index")
	}
}

func TestHelpersAndBackoffDelay(t *testing.T) {
	if got := BackoffDelay(1); got != 5*time.Second {
		t.Fatalf("BackoffDelay(1) = %v, want 5s", got)
	}
	if got := BackoffDelay(2); got != 30*time.Second {
		t.Fatalf("BackoffDelay(2) = %v, want 30s", got)
	}
	if got := BackoffDelay(3); got != 2*time.Minute+30*time.Second {
		t.Fatalf("BackoffDelay(3) = %v, want 2m30s", got)
	}
	if got := BackoffDelay(4); got != 10*time.Minute {
		t.Fatalf("BackoffDelay(4) = %v, want 10m", got)
	}
	if got := BackoffDelay(10); got != 10*time.Minute {
		t.Fatalf("BackoffDelay(10) = %v, want 10m", got)
	}

	tErr := NewTransientError(errors.New("timeout"))
	pErr := NewPermanentError(errors.New("bad input"))
	if !IsTransient(tErr) || IsPermanent(tErr) {
		t.Fatalf("transient classification mismatch")
	}
	if !IsPermanent(pErr) || IsTransient(pErr) {
		t.Fatalf("permanent classification mismatch")
	}

	j := &Job{Status: StatusRunning, Progress: &JobProgress{Current: 3, Total: 4}}
	if got := j.ProgressPct(); got != 75 {
		t.Fatalf("ProgressPct = %d, want 75", got)
	}
	j.Status = StatusCompleted
	if got := j.ProgressPct(); got != 100 {
		t.Fatalf("completed ProgressPct = %d, want 100", got)
	}

	bs := BatchSummary{Total: 4, Completed: 2, Running: 1, Failed: 1}
	if !bs.IsActive() || !bs.HasFailed() || bs.OverallPct() != 50 {
		t.Fatalf("unexpected BatchSummary helper results: active=%v failed=%v pct=%d",
			bs.IsActive(), bs.HasFailed(), bs.OverallPct())
	}
}

func TestPoolDAGExecutionOrder(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval: 20 * time.Millisecond,
		ReapInterval: time.Hour,
	})
	pool.AddLane("all", 3)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	var (
		mu       sync.Mutex
		finished = make(map[string]time.Time)
		started  = make(map[string]time.Time)
		order    []string
	)

	recordHandler := func(name string, work time.Duration) HandlerFunc {
		return func(ctx context.Context, job *Job) error {
			mu.Lock()
			started[name] = time.Now()
			mu.Unlock()

			time.Sleep(work)

			mu.Lock()
			finished[name] = time.Now()
			order = append(order, name)
			mu.Unlock()
			return nil
		}
	}

	pool.Handle(TypeReconcileVOD, recordHandler("A", 15*time.Millisecond))
	pool.Handle(TypeStitchGaps, recordHandler("B", 15*time.Millisecond))
	pool.Handle(TypeTranscodeAV1, recordHandler("C", 10*time.Millisecond))

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	// B waits for A; C waits for A and B.
	b := NewBatch("dag-order")
	hA := b.Add(TypeReconcileVOD, "Step A", nil)
	hB := b.Add(TypeStitchGaps, "Step B", nil).After(hA)
	b.Add(TypeTranscodeAV1, "Step C", nil).After(hA, hB)

	batch, created, err := svc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		t.Fatalf("EnqueueBatch: %v", err)
	}
	if created[0].Status != StatusPending || created[1].Status != StatusBlocked || created[2].Status != StatusBlocked {
		t.Fatalf("unexpected initial statuses: %s, %s, %s", created[0].Status, created[1].Status, created[2].Status)
	}

	waitForCondition(t, 2*time.Second, "all DAG jobs completed", func() bool {
		jobsList, _ := svc.ListJobsByBatch(context.Background(), batch.ID)
		for _, j := range jobsList {
			if j.Status != StatusCompleted {
				return false
			}
		}
		return len(jobsList) == 3
	})

	cancel()
	<-done

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 3 || order[0] != "A" || order[1] != "B" || order[2] != "C" {
		t.Fatalf("execution order = %v, want [A B C]", order)
	}
	if started["B"].Before(finished["A"]) {
		t.Fatalf("B started before A finished")
	}
	if started["C"].Before(finished["B"]) || started["C"].Before(finished["A"]) {
		t.Fatalf("C started before A and B finished")
	}
}

func TestPoolLaneIsolation(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval: 20 * time.Millisecond,
		ReapInterval: time.Hour,
	})
	pool.AddLane("gpu", 1, TypeTranscodeAV1)
	pool.AddLane("io", 1, TypeImportChat)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	laneAStarted := make(chan struct{})
	releaseLaneA := make(chan struct{})
	laneBCompleted := make(chan struct{})

	pool.Handle(TypeTranscodeAV1, func(ctx context.Context, job *Job) error {
		close(laneAStarted)
		select {
		case <-releaseLaneA:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})
	pool.Handle(TypeImportChat, func(ctx context.Context, job *Job) error {
		close(laneBCompleted)
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	// Block lane A (gpu).
	if _, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeTranscodeAV1, Label: "slow av1"}); err != nil {
		t.Fatalf("enqueue A: %v", err)
	}
	<-laneAStarted

	// Enqueue lane B (io) while lane A is saturated.
	if _, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeImportChat, Label: "fast chat"}); err != nil {
		t.Fatalf("enqueue B: %v", err)
	}

	select {
	case <-laneBCompleted:
	case <-time.After(time.Second):
		t.Fatalf("lane B was blocked by lane A")
	}

	close(releaseLaneA)
	cancel()
	<-done
}

func TestPoolTransientRetryVsPermanentFail(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval: 15 * time.Millisecond,
		ReapInterval: time.Hour,
		BackoffFunc:  func(attempt int) time.Duration { return 10 * time.Millisecond },
	})
	pool.AddLane("all", 2)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	var transientAttempts atomic.Int32
	var permanentAttempts atomic.Int32

	pool.Handle(TypeDownloadVOD, func(ctx context.Context, job *Job) error {
		n := transientAttempts.Add(1)
		if n < 3 {
			return NewTransientError(errors.New("twitch 503"))
		}
		return nil
	})
	pool.Handle(TypeGenerateSprites, func(ctx context.Context, job *Job) error {
		permanentAttempts.Add(1)
		return NewPermanentError(errors.New("corrupt manifest"))
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	tJob, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeDownloadVOD, MaxRetries: 3})
	if err != nil {
		t.Fatalf("enqueue transient job: %v", err)
	}
	pJob, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeGenerateSprites, MaxRetries: 3})
	if err != nil {
		t.Fatalf("enqueue permanent job: %v", err)
	}

	waitForCondition(t, 2*time.Second, "transient job succeeds on attempt 3 and permanent job fails on attempt 1", func() bool {
		tj, _ := svc.GetJob(context.Background(), tJob.ID)
		pj, _ := svc.GetJob(context.Background(), pJob.ID)
		return tj.Status == StatusCompleted && pj.Status == StatusFailed
	})

	cancel()
	<-done

	tj, _ := svc.GetJob(context.Background(), tJob.ID)
	if tj.Attempts != 3 || transientAttempts.Load() != 3 {
		t.Fatalf("transient job attempts = %d (calls=%d), want 3", tj.Attempts, transientAttempts.Load())
	}

	pj, _ := svc.GetJob(context.Background(), pJob.ID)
	if pj.Attempts != 1 || permanentAttempts.Load() != 1 {
		t.Fatalf("permanent job attempts = %d (calls=%d), want 1", pj.Attempts, permanentAttempts.Load())
	}
	if pj.ErrorClass == nil || *pj.ErrorClass != ErrClassPermanent {
		t.Fatalf("permanent job error_class = %v, want %q", pj.ErrorClass, ErrClassPermanent)
	}

	// Verify manual RetryJob resets attempts=0 and returns to pending.
	retried, err := svc.RetryJob(context.Background(), pJob.ID)
	if err != nil {
		t.Fatalf("RetryJob: %v", err)
	}
	if retried.Status != StatusPending || retried.Attempts != 0 {
		t.Fatalf("after RetryJob: status=%s attempts=%d, want pending/0", retried.Status, retried.Attempts)
	}
}

func TestPoolInstantCancelRunningAndCancelBatch(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval: 15 * time.Millisecond,
		ReapInterval: time.Hour,
	})
	pool.AddLane("all", 2)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	startedCh := make(chan uuid.UUID, 4)
	cancelledCh := make(chan uuid.UUID, 4)

	pool.Handle(TypeTranscodeAV1, func(ctx context.Context, job *Job) error {
		startedCh <- job.ID
		<-ctx.Done()
		cancelledCh <- job.ID
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	// 1. Cancel single running job via Service.CancelJob.
	singleJob, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeTranscodeAV1, Label: "single"})
	if err != nil {
		t.Fatalf("enqueue single: %v", err)
	}
	<-startedCh

	ok, err := svc.CancelJob(ctx, singleJob.ID)
	if err != nil || !ok {
		t.Fatalf("CancelJob = (%v, %v), want (true, nil)", ok, err)
	}

	select {
	case cid := <-cancelledCh:
		if cid != singleJob.ID {
			t.Fatalf("cancelled wrong job: %s", cid)
		}
	case <-time.After(time.Second):
		t.Fatalf("running job was not cancelled immediately")
	}

	gotSingle, _ := svc.GetJob(context.Background(), singleJob.ID)
	if gotSingle.Status != StatusCancelled {
		t.Fatalf("single job status = %s, want cancelled", gotSingle.Status)
	}

	// 2. CancelBatch with 1 running job + 1 blocked dependent.
	b := NewBatch("cancel-batch")
	j1 := b.Add(TypeTranscodeAV1, "parent", nil)
	b.Add(TypeTranscodeAV1, "child", nil).After(j1)
	batch, batchJobs, err := svc.EnqueueBatch(ctx, b.Params())
	if err != nil {
		t.Fatalf("EnqueueBatch: %v", err)
	}
	<-startedCh

	nCancelled, err := svc.CancelBatch(ctx, batch.ID)
	if err != nil || nCancelled != 2 {
		t.Fatalf("CancelBatch = (%d, %v), want (2, nil)", nCancelled, err)
	}

	select {
	case cid := <-cancelledCh:
		if cid != batchJobs[0].ID {
			t.Fatalf("cancelled wrong batch job: %s", cid)
		}
	case <-time.After(time.Second):
		t.Fatalf("running batch job was not cancelled immediately")
	}

	for _, bj := range batchJobs {
		cur, _ := svc.GetJob(context.Background(), bj.ID)
		if cur.Status != StatusCancelled {
			t.Fatalf("batch job %s status = %s, want cancelled", bj.ID, cur.Status)
		}
	}

	cancel()
	<-done
}

func TestPoolGracefulShutdownUnclaim(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval: 15 * time.Millisecond,
		ReapInterval: time.Hour,
	})
	pool.AddLane("all", 1)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	started := make(chan struct{})
	pool.Handle(TypeTranscodeAV1, func(ctx context.Context, job *Job) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	job, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeTranscodeAV1, Label: "graceful"})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}
	<-started

	// Shut down pool while job is running.
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatalf("pool did not shut down cleanly")
	}

	after, err := svc.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if after.Status != StatusPending {
		t.Fatalf("status after graceful shutdown = %s, want pending", after.Status)
	}
	if after.Attempts != 0 {
		t.Fatalf("attempts after graceful unclaim = %d, want 0 (should not burn retry)", after.Attempts)
	}
}

func TestPoolHeartbeatProgressPublishing(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	subCtx, subCancel := context.WithCancel(context.Background())
	defer subCancel()
	evCh := bus.Subscribe(subCtx, events.TopicJobs)

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval: 15 * time.Millisecond,
		ReapInterval: time.Hour,
	})
	pool.AddLane("all", 1)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	pool.Handle(TypeImportChat, func(ctx context.Context, job *Job) error {
		hb, ok := HeartbeatFromContext(ctx)
		if !ok {
			return NewPermanentError(errors.New("missing heartbeat in context"))
		}
		// 1st call: published immediately.
		if err := hb(&JobProgress{Current: 10, Total: 100, Pct: 10, Message: "downloading"}); err != nil {
			return err
		}
		// Rapid 2nd & 3rd calls with same message within 400ms: DB persisted, SSE throttled.
		if err := hb(&JobProgress{Current: 20, Total: 100, Pct: 20, Message: "downloading"}); err != nil {
			return err
		}
		if err := hb(&JobProgress{Current: 30, Total: 100, Pct: 30, Message: "downloading"}); err != nil {
			return err
		}
		// Message changes: published immediately despite <400ms.
		if err := hb(&JobProgress{Current: 60, Total: 100, Pct: 60, Message: "uploading"}); err != nil {
			return err
		}
		// Pct reaches 100: published immediately despite <400ms.
		if err := hb(&JobProgress{Current: 100, Total: 100, Pct: 100, Message: "uploading"}); err != nil {
			return err
		}
		return nil
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	job, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeImportChat, Label: "chat"})
	if err != nil {
		t.Fatalf("enqueue: %v", err)
	}

	waitForCondition(t, 2*time.Second, "heartbeat job completes", func() bool {
		j, _ := svc.GetJob(context.Background(), job.ID)
		return j.Status == StatusCompleted
	})

	cancel()
	<-done

	repo.mu.Lock()
	hbCalls := repo.heartbeatCalls
	repo.mu.Unlock()
	if hbCalls != 5 {
		t.Fatalf("repo Heartbeat calls = %d, want 5 (DB heartbeat must not be throttled)", hbCalls)
	}

	var progressPcts []int
	for {
		select {
		case evt := <-evCh:
			if evt.Type == events.JobProgress {
				data := evt.Data.(map[string]any)
				prog := data["progress"].(*JobProgress)
				progressPcts = append(progressPcts, prog.Pct)
			}
		default:
			goto doneReading
		}
	}
doneReading:
	if len(progressPcts) != 3 || progressPcts[0] != 10 || progressPcts[1] != 60 || progressPcts[2] != 100 {
		t.Fatalf("published JobProgress pcts = %v, want [10 60 100]", progressPcts)
	}
}

func TestRepoFencingErrLeaseLost(t *testing.T) {
	ctx := context.Background()
	repo := newMemRepo()

	job, err := repo.CreateJob(ctx, &CreateJobParams{JobType: TypeDownloadVOD, MaxRetries: 3}, nil)
	if err != nil {
		t.Fatalf("CreateJob: %v", err)
	}
	claimed, err := repo.Claim(ctx, "w1:lane:1", nil)
	if err != nil || claimed == nil {
		t.Fatalf("Claim = (%v, %v)", claimed, err)
	}
	if claimed.LeaseExpiresAt == nil || claimed.LeaseExpiresAt.Before(time.Now().UTC()) {
		t.Fatalf("expected future LeaseExpiresAt on claim, got %v", claimed.LeaseExpiresAt)
	}

	// Wrong workerID or wrong attempts must fail with ErrLeaseLost.
	if err := repo.Heartbeat(ctx, job.ID, "w2:lane:1", claimed.Attempts, nil); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Heartbeat wrong worker = %v, want ErrLeaseLost", err)
	}
	if err := repo.Heartbeat(ctx, job.ID, "w1:lane:1", claimed.Attempts+1, nil); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Heartbeat wrong attempts = %v, want ErrLeaseLost", err)
	}
	if _, _, err := repo.Complete(ctx, job.ID, "w2:lane:1", claimed.Attempts); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Complete wrong worker = %v, want ErrLeaseLost", err)
	}
	if _, err := repo.Fail(ctx, job.ID, "w2:lane:1", claimed.Attempts, ErrClassPermanent, "boom"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Fail wrong worker = %v, want ErrLeaseLost", err)
	}
	if err := repo.RetryScheduled(ctx, job.ID, "w2:lane:1", claimed.Attempts, "tmp", time.Now()); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("RetryScheduled wrong worker = %v, want ErrLeaseLost", err)
	}
	if err := repo.Unclaim(ctx, job.ID, "w2:lane:1", claimed.Attempts); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("Unclaim wrong worker = %v, want ErrLeaseLost", err)
	}

	// Matching workerID + attempts succeeds.
	if err := repo.RetryScheduled(ctx, job.ID, "w1:lane:1", claimed.Attempts, "twitch 503", time.Now().UTC()); err != nil {
		t.Fatalf("RetryScheduled valid: %v", err)
	}
	stored, err := repo.GetJob(ctx, job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if stored.Error == nil || *stored.Error != "twitch 503" {
		t.Fatalf("RetryScheduled did not persist error message: %v", stored.Error)
	}
	if stored.ErrorClass == nil || *stored.ErrorClass != ErrClassTransient {
		t.Fatalf("RetryScheduled error_class = %v, want transient", stored.ErrorClass)
	}
}

func TestPoolAutoHeartbeatAndLeaseLostAbortsHandler(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval:      10 * time.Millisecond,
		ReapInterval:      time.Hour,
		HeartbeatInterval: 20 * time.Millisecond,
	})
	pool.AddLane("all", 1)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	started := make(chan uuid.UUID, 1)
	aborted := make(chan struct{}, 1)
	var sawAttempt AttemptInfo

	pool.Handle(TypeTranscodeAV1, func(ctx context.Context, job *Job) error {
		if info, ok := AttemptInfoFromContext(ctx); ok {
			sawAttempt = info
		}
		started <- job.ID
		<-ctx.Done()
		aborted <- struct{}{}
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	job, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeTranscodeAV1, MaxRetries: 3})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}
	<-started

	// Wait for at least one automatic background heartbeat.
	waitForCondition(t, time.Second, "auto heartbeat ticks", func() bool {
		repo.mu.Lock()
		defer repo.mu.Unlock()
		return repo.heartbeatCalls >= 1
	})

	// Simulate another worker / reaper taking over the lease (bump attempts & worker).
	repo.mu.Lock()
	other := "other:lane:1"
	repo.jobs[job.ID].WorkerID = &other
	repo.jobs[job.ID].Attempts++
	repo.mu.Unlock()

	select {
	case <-aborted:
	case <-time.After(time.Second):
		t.Fatal("handler was not aborted when background heartbeat hit ErrLeaseLost")
	}

	cancel()
	<-done

	if sawAttempt.Attempt != 1 || sawAttempt.MaxRetries != 3 || !sawAttempt.WillRetry() {
		t.Fatalf("AttemptInfoFromContext = %+v, want Attempt=1 MaxRetries=3 WillRetry=true", sawAttempt)
	}
	// Stale worker must NOT overwrite the new owner's running job!
	got, err := svc.GetJob(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	if got.Status != StatusRunning || got.WorkerID == nil || *got.WorkerID != other {
		t.Fatalf("stale worker overwrote job state: status=%s worker=%v", got.Status, got.WorkerID)
	}
}

func TestPoolTimeoutEnforcement(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval:      10 * time.Millisecond,
		ReapInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
		BackoffFunc:       func(int) time.Duration { return time.Millisecond },
	})
	pool.AddLane("all", 1)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	var sawDeadline atomic.Bool
	pool.Handle(TypeCutClipH264, func(ctx context.Context, job *Job) error {
		if _, ok := ctx.Deadline(); ok {
			sawDeadline.Store(true)
		}
		<-ctx.Done()
		return ctx.Err()
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	job, err := svc.Enqueue(ctx, &CreateJobParams{
		JobType:        TypeCutClipH264,
		MaxRetries:     1,
		TimeoutSeconds: 1,
	})
	if err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	waitForCondition(t, 3*time.Second, "job fails on timeout", func() bool {
		j, _ := svc.GetJob(context.Background(), job.ID)
		return j.Status == StatusFailed
	})

	cancel()
	<-done

	if !sawDeadline.Load() {
		t.Fatal("handler context did not carry deadline from TimeoutSeconds")
	}
}

func TestCascadingFailAndCancelBlockedDescendants(t *testing.T) {
	repo := newMemRepo()
	bus := events.NewBus()
	defer bus.Close()

	subCtx, subCancel := context.WithCancel(context.Background())
	defer subCancel()
	evCh := bus.Subscribe(subCtx, events.TopicJobs)

	pool := NewPool(repo, bus, discardLogger(), PoolConfig{
		PollInterval:      10 * time.Millisecond,
		ReapInterval:      time.Hour,
		HeartbeatInterval: time.Hour,
	})
	pool.AddLane("all", 2)

	svc := NewService(repo, bus)
	svc.AttachPool(pool)

	pool.Handle(TypeReconcileVOD, func(ctx context.Context, job *Job) error {
		return NewPermanentError(errors.New("vod deleted on twitch"))
	})

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	// 1. Cascading failure: A -> B -> C
	bFail := NewBatch("cascade-fail")
	hA := bFail.Add(TypeReconcileVOD, "A", nil)
	hB := bFail.Add(TypeStitchGaps, "B", nil).After(hA)
	bFail.Add(TypeTranscodeAV1, "C", nil).After(hB)

	_, failJobs, err := svc.EnqueueBatch(ctx, bFail.Params())
	if err != nil {
		t.Fatalf("EnqueueBatch fail: %v", err)
	}

	waitForCondition(t, 2*time.Second, "all descendants cascade-failed", func() bool {
		jA, _ := svc.GetJob(context.Background(), failJobs[0].ID)
		jB, _ := svc.GetJob(context.Background(), failJobs[1].ID)
		jC, _ := svc.GetJob(context.Background(), failJobs[2].ID)
		return jA.Status == StatusFailed && jB.Status == StatusFailed && jC.Status == StatusFailed
	})

	jC, _ := svc.GetJob(context.Background(), failJobs[2].ID)
	if jC.Error == nil || *jC.Error != "upstream job failed" {
		t.Fatalf("cascaded job C error = %v, want 'upstream job failed'", jC.Error)
	}

	cancel()
	<-done

	// Verify SSE events were emitted for all 3 failed jobs.
	failedSeen := make(map[uuid.UUID]bool)
	for {
		select {
		case evt := <-evCh:
			if evt.Type == events.JobStatusChanged {
				data := evt.Data.(map[string]any)
				if data["status"] == StatusFailed {
					failedSeen[data["job_id"].(uuid.UUID)] = true
				}
			}
		default:
			goto checkedFailEvents
		}
	}
checkedFailEvents:
	for i, j := range failJobs {
		if !failedSeen[j.ID] {
			t.Fatalf("missing JobStatusChanged(failed) SSE event for job[%d] %s", i, j.ID)
		}
	}

	// 2. Cascading CancelJob: X -> Y -> Z (pool stopped so X stays pending)
	bCancel := NewBatch("cascade-cancel")
	hX := bCancel.Add(TypeReconcileVOD, "X", nil)
	hY := bCancel.Add(TypeStitchGaps, "Y", nil).After(hX)
	bCancel.Add(TypeTranscodeAV1, "Z", nil).After(hY)

	_, cancelJobs, err := svc.EnqueueBatch(context.Background(), bCancel.Params())
	if err != nil {
		t.Fatalf("EnqueueBatch cancel: %v", err)
	}
	ok, err := svc.CancelJob(context.Background(), cancelJobs[0].ID)
	if err != nil || !ok {
		t.Fatalf("CancelJob = (%v, %v), want (true, nil)", ok, err)
	}
	for i, j := range cancelJobs {
		got, _ := svc.GetJob(context.Background(), j.ID)
		if got.Status != StatusCancelled {
			t.Fatalf("cancelJobs[%d] status = %s, want cancelled", i, got.Status)
		}
	}
}

func TestResetOrphanedJobsWorkerPrefixAndBatchDedupAndCancelBatchErr(t *testing.T) {
	ctx := context.Background()
	repo := newMemRepo()
	svc := NewService(repo, nil)

	// 1. Worker-prefix scoped orphan reset
	j1, _ := repo.CreateJob(ctx, &CreateJobParams{JobType: TypeDownloadVOD}, nil)
	j2, _ := repo.CreateJob(ctx, &CreateJobParams{JobType: TypeDownloadVOD}, nil)
	if _, err := repo.Claim(ctx, "hostA:io:1", nil); err != nil {
		t.Fatalf("claim j1: %v", err)
	}
	if _, err := repo.Claim(ctx, "hostB:io:1", nil); err != nil {
		t.Fatalf("claim j2: %v", err)
	}

	n, err := svc.ResetOrphanedJobs(ctx, "hostA")
	if err != nil || n != 1 {
		t.Fatalf("ResetOrphanedJobs(hostA) = (%d, %v), want (1, nil)", n, err)
	}
	got1, _ := repo.GetJob(ctx, j1.ID)
	got2, _ := repo.GetJob(ctx, j2.ID)
	if got1.Status != StatusPending || got1.Attempts != 0 {
		t.Fatalf("hostA job should be pending/attempts=0, got %s/%d", got1.Status, got1.Attempts)
	}
	if got2.Status != StatusRunning || got2.Attempts != 1 {
		t.Fatalf("hostB job must remain running/attempts=1, got %s/%d", got2.Status, got2.Attempts)
	}

	// 2. EnqueueBatchDedup rejects duplicate active batch for same archive & job type
	archID := uuid.New()
	b := NewBatch("transcode").WithArchiveID(archID)
	b.Add(TypeTranscodeAV1, "AV1", nil)
	if _, _, err := svc.EnqueueBatchDedup(ctx, b.Params(), TypeTranscodeAV1); err != nil {
		t.Fatalf("first EnqueueBatchDedup failed: %v", err)
	}
	if _, _, err := svc.EnqueueBatchDedup(ctx, b.Params(), TypeTranscodeAV1); !errors.Is(err, ErrBatchAlreadyActive) {
		t.Fatalf("second EnqueueBatchDedup err = %v, want ErrBatchAlreadyActive", err)
	}
	// Different job type for same archive is allowed.
	bLinks := NewBatch("links").WithArchiveID(archID)
	bLinks.Add(TypeExtractLinks, "Links", nil)
	if _, _, err := svc.EnqueueBatchDedup(ctx, bLinks.Params(), TypeExtractLinks); err != nil {
		t.Fatalf("EnqueueBatchDedup different job type failed: %v", err)
	}

	// 3. CancelBatch propagates repository errors instead of swallowing them
	repo.cancelBatchErr = errors.New("db connection dropped")
	if _, err := svc.CancelBatch(ctx, uuid.New()); err == nil {
		t.Fatal("CancelBatch must return repository error instead of swallowing it")
	}
}

func TestPoolDeferParksJobAndFreesWorkerForOtherJobs(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	repo := newMemRepo()
	pool := NewPool(repo, nil, nil, PoolConfig{
		PollInterval: 30 * time.Millisecond,
		ReapInterval: time.Hour,
		WorkerPrefix: "test",
	})
	pool.AddLane("vod_download", 1, TypeDownloadVOD)

	// High-priority job parks once, freeing the single worker to run the lower-priority job immediately.
	highJob, err := repo.CreateJob(ctx, &CreateJobParams{
		JobType:    TypeDownloadVOD,
		Label:      "high-ts",
		Payload:    map[string]string{"name": "high"},
		Priority:   10,
		MaxRetries: 2,
	}, nil)
	if err != nil {
		t.Fatalf("create highJob: %v", err)
	}
	lowJob, err := repo.CreateJob(ctx, &CreateJobParams{
		JobType:    TypeDownloadVOD,
		Label:      "low-hls",
		Payload:    map[string]string{"name": "low"},
		Priority:   0,
		MaxRetries: 2,
	}, nil)
	if err != nil {
		t.Fatalf("create lowJob: %v", err)
	}

	var (
		mu             sync.Mutex
		order          []string
		highDeferred   bool
		lowDoneCh      = make(chan struct{})
		highDoneCh     = make(chan struct{})
	)
	pool.Handle(TypeDownloadVOD, func(_ context.Context, j *Job) error {
		var p struct {
			Name string `json:"name"`
		}
		_ = j.DecodePayload(&p)
		mu.Lock()
		if p.Name == "high" && !highDeferred {
			highDeferred = true
			order = append(order, "high-defer")
			mu.Unlock()
			return NewDeferError(80*time.Millisecond, "Waiting for single-file scratch slot")
		}
		order = append(order, p.Name+"-ok")
		mu.Unlock()
		if p.Name == "low" {
			close(lowDoneCh)
		} else if p.Name == "high" {
			close(highDoneCh)
		}
		return nil
	})

	done := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(done)
	}()

	select {
	case <-lowDoneCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for lower-priority job to run while high-priority job was parked")
	}

	// Verify parked high-priority job preserved attempt budget and progress message with nil error.
	parked, err := repo.GetJob(ctx, highJob.ID)
	if err != nil {
		t.Fatalf("GetJob(highJob): %v", err)
	}
	if parked.Status == StatusPending {
		if parked.Attempts != 0 {
			t.Errorf("parked job burned attempt: got %d, want 0", parked.Attempts)
		}
		if parked.Error != nil || parked.ErrorClass != nil {
			t.Errorf("parked job should have nil error/error_class, got err=%v class=%v", parked.Error, parked.ErrorClass)
		}
		if parked.Progress == nil || parked.Progress.Message != "Waiting for single-file scratch slot" {
			t.Errorf("parked job progress = %+v, want waiting message", parked.Progress)
		}
	}

	select {
	case <-highDoneCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for parked high-priority job to resume and complete")
	}

	cancel()
	<-done

	mu.Lock()
	gotOrder := append([]string(nil), order...)
	mu.Unlock()
	if len(gotOrder) != 3 || gotOrder[0] != "high-defer" || gotOrder[1] != "low-ok" || gotOrder[2] != "high-ok" {
		t.Fatalf("unexpected execution order: %v, want [high-defer low-ok high-ok]", gotOrder)
	}

	finalHigh, _ := repo.GetJob(ctx, highJob.ID)
	finalLow, _ := repo.GetJob(ctx, lowJob.ID)
	if finalHigh.Status != StatusCompleted || finalHigh.Attempts != 1 {
		t.Fatalf("finalHigh = (%s, attempts=%d), want (completed, 1)", finalHigh.Status, finalHigh.Attempts)
	}
	if finalLow.Status != StatusCompleted || finalLow.Attempts != 1 {
		t.Fatalf("finalLow = (%s, attempts=%d), want (completed, 1)", finalLow.Status, finalLow.Attempts)
	}
}

type syncLogWriter struct {
	mu  sync.Mutex
	buf strings.Builder
}

func (w *syncLogWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}

func (w *syncLogWriter) String() string {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.String()
}

func TestPoolLogsTransientRetryAndTerminalFailure(t *testing.T) {
	repo := newMemRepo()
	logBuf := &syncLogWriter{}
	logger := slog.New(slog.NewJSONHandler(logBuf, &slog.HandlerOptions{Level: slog.LevelWarn}))

	pool := NewPool(repo, nil, logger, PoolConfig{
		PollInterval: 20 * time.Millisecond,
		BackoffFunc:  func(int) time.Duration { return 20 * time.Millisecond },
	})
	pool.AddLane("default", 1, TypeDownloadVOD)

	var attempts atomic.Int32
	doneCh := make(chan struct{})
	pool.Handle(TypeDownloadVOD, func(_ context.Context, _ *Job) error {
		if attempts.Add(1) == 1 {
			return errors.New("probe archive.org segment 0: context deadline exceeded")
		}
		close(doneCh)
		return NewPermanentError(errors.New("resolution 720p below 1080p"))
	})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if _, err := repo.CreateJob(ctx, &CreateJobParams{
		JobType:    TypeDownloadVOD,
		Label:      "2026-03-28 — Games and shit!",
		MaxRetries: 2,
	}, nil); err != nil {
		t.Fatalf("CreateJob: %v", err)
	}

	poolDone := make(chan struct{})
	go func() {
		pool.Run(ctx)
		close(poolDone)
	}()

	select {
	case <-doneCh:
	case <-ctx.Done():
		t.Fatal("timed out waiting for job attempts")
	}

	// Wait briefly for failJobAndPublish to finish logging before stopping pool.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if strings.Contains(logBuf.String(), "jobs: job failed") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-poolDone

	logs := logBuf.String()
	if !strings.Contains(logs, "jobs: scheduling transient retry") || !strings.Contains(logs, "context deadline exceeded") {
		t.Errorf("expected WARN log for transient retry, got:\n%s", logs)
	}
	if !strings.Contains(logs, "jobs: job failed") || !strings.Contains(logs, "resolution 720p below 1080p") {
		t.Errorf("expected ERROR log for terminal failure, got:\n%s", logs)
	}
}

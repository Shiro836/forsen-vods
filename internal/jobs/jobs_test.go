package jobs

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sort"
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
	chosen.Status = StatusRunning
	chosen.WorkerID = &wid
	chosen.Attempts++
	chosen.ClaimedAt = &now
	chosen.UpdatedAt = now
	return cloneJob(chosen, m.deps[chosen.ID]), nil
}

func (m *memRepo) Complete(_ context.Context, id uuid.UUID) (bool, []*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	j, ok := m.jobs[id]
	if !ok || j.Status != StatusRunning {
		return false, nil, nil
	}
	now := time.Now().UTC()
	j.Status = StatusCompleted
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

func (m *memRepo) Fail(_ context.Context, id uuid.UUID, errClass, errMsg string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok || j.Status != StatusRunning {
		return nil
	}
	now := time.Now().UTC()
	j.Status = StatusFailed
	if errClass != "" {
		ec := errClass
		j.ErrorClass = &ec
	}
	em := errMsg
	j.Error = &em
	j.CompletedAt = &now
	j.UpdatedAt = now
	return nil
}

func (m *memRepo) RetryScheduled(_ context.Context, id uuid.UUID, scheduledAt time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok || j.Status != StatusRunning {
		return nil
	}
	j.Status = StatusPending
	j.WorkerID = nil
	j.ClaimedAt = nil
	j.ScheduledAt = scheduledAt
	j.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *memRepo) RetryJob(_ context.Context, id uuid.UUID) (*Job, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok || (j.Status != StatusFailed && j.Status != StatusCancelled) {
		return nil, ErrNotFound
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
	j.CompletedAt = nil
	j.Error = nil
	j.ErrorClass = nil
	j.Progress = nil
	j.UpdatedAt = now
	return cloneJob(j, m.deps[id]), nil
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
		j.CompletedAt = nil
		j.Error = nil
		j.ErrorClass = nil
		j.Progress = nil
		j.UpdatedAt = now
		retried = append(retried, cloneJob(j, m.deps[j.ID]))
	}
	return retried, nil
}

func (m *memRepo) CancelJob(_ context.Context, id uuid.UUID) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	j, ok := m.jobs[id]
	if !ok {
		return false, nil
	}
	if j.Status != StatusPending && j.Status != StatusBlocked && j.Status != StatusRunning {
		return false, nil
	}
	now := time.Now().UTC()
	j.Status = StatusCancelled
	j.CompletedAt = &now
	j.UpdatedAt = now
	return true, nil
}

func (m *memRepo) CancelBatch(_ context.Context, batchID uuid.UUID) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now().UTC()
	count := 0
	for _, j := range m.jobs {
		if j.BatchID != nil && *j.BatchID == batchID &&
			(j.Status == StatusPending || j.Status == StatusBlocked || j.Status == StatusRunning) {
			j.Status = StatusCancelled
			j.CompletedAt = &now
			j.UpdatedAt = now
			count++
		}
	}
	return count, nil
}

func (m *memRepo) Heartbeat(_ context.Context, id uuid.UUID, progress *JobProgress) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.heartbeatCalls++
	j, ok := m.jobs[id]
	if !ok || j.Status != StatusRunning {
		return nil
	}
	if progress != nil {
		cp := *progress
		j.Progress = &cp
	}
	j.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *memRepo) Unclaim(_ context.Context, id uuid.UUID) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.unclaimCalls++
	j, ok := m.jobs[id]
	if !ok || j.Status != StatusRunning {
		return nil
	}
	j.Status = StatusPending
	j.WorkerID = nil
	j.ClaimedAt = nil
	if j.Attempts > 0 {
		j.Attempts--
	}
	j.UpdatedAt = time.Now().UTC()
	return nil
}

func (m *memRepo) ResetOrphanedJobs(_ context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	count := 0
	for _, j := range m.jobs {
		if j.Status == StatusRunning {
			j.Status = StatusPending
			j.WorkerID = nil
			j.ClaimedAt = nil
			if j.Attempts > 0 {
				j.Attempts--
			}
			j.UpdatedAt = time.Now().UTC()
			count++
		}
	}
	return count, nil
}

func (m *memRepo) ReapStale(_ context.Context) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reapCalls++
	now := time.Now().UTC()
	count := 0
	for _, j := range m.jobs {
		if j.Status == StatusRunning && j.UpdatedAt.Add(time.Duration(j.TimeoutSeconds)*time.Second).Before(now) {
			if j.Attempts < j.MaxRetries {
				j.Status = StatusPending
			} else {
				j.Status = StatusFailed
				ec := ErrClassTransient
				em := "job timed out (stale heartbeat)"
				j.ErrorClass = &ec
				j.Error = &em
				j.CompletedAt = &now
			}
			j.WorkerID = nil
			j.ClaimedAt = nil
			j.UpdatedAt = now
			count++
		}
	}
	return count, nil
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

	pool.Handle(TypeBackfillVOD, func(ctx context.Context, job *Job) error {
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

	tJob, err := svc.Enqueue(ctx, &CreateJobParams{JobType: TypeBackfillVOD, MaxRetries: 3})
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

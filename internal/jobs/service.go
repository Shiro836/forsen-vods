package jobs

import (
	"context"
	"sync"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/events"
)

// CancelNotifier allows Service to immediately cancel an in-flight job running
// inside a local worker Pool.
type CancelNotifier interface {
	CancelRunning(jobID uuid.UUID)
}

// WakeupNotifier wakes idle worker Pool lanes immediately after new work is queued.
type WakeupNotifier interface {
	Notify()
	NotifyJobType(jobType string)
}

type CancelHook func(ctx context.Context, cancelledJobs []*Job)

// Service coordinates DAG job persistence, event bus notifications, and
// immediate Pool wake/cancel hooks.
type Service struct {
	repo       Repository
	bus        *events.Bus
	mu         sync.RWMutex
	canceller  CancelNotifier
	wakeup     WakeupNotifier
	cancelHook CancelHook
}

// NewService constructs a Service backed by repo and optional event bus.
func NewService(repo Repository, bus *events.Bus) *Service {
	return &Service{
		repo: repo,
		bus:  bus,
	}
}

// SetCancelNotifier registers a hook invoked when a running job or batch is cancelled.
func (s *Service) SetCancelNotifier(c CancelNotifier) {
	s.mu.Lock()
	s.canceller = c
	s.mu.Unlock()
}

// SetWakeupNotifier registers a hook invoked when new pending jobs become available.
func (s *Service) SetWakeupNotifier(w WakeupNotifier) {
	s.mu.Lock()
	s.wakeup = w
	s.mu.Unlock()
}

// AttachPool wires a Pool as both the CancelNotifier and WakeupNotifier.
func (s *Service) AttachPool(p *Pool) {
	if p == nil {
		return
	}
	s.mu.Lock()
	s.canceller = p
	s.wakeup = p
	s.mu.Unlock()
}

func (s *Service) notifyWakeup() {
	s.mu.RLock()
	w := s.wakeup
	s.mu.RUnlock()
	if w != nil {
		w.Notify()
	}
}

func (s *Service) notifyWakeupForJobs(jobList []*Job) {
	s.mu.RLock()
	w := s.wakeup
	s.mu.RUnlock()
	if w == nil || len(jobList) == 0 {
		return
	}
	seen := make(map[string]struct{}, len(jobList))
	for _, j := range jobList {
		if j == nil || j.Status != StatusPending {
			continue
		}
		if _, dup := seen[j.JobType]; dup {
			continue
		}
		seen[j.JobType] = struct{}{}
		w.NotifyJobType(j.JobType)
	}
}

// SetCancelHook registers a callback invoked after jobs or batches are cancelled.
func (s *Service) SetCancelHook(fn CancelHook) {
	s.mu.Lock()
	s.cancelHook = fn
	s.mu.Unlock()
}

func (s *Service) runCancelHook(ctx context.Context, cancelledJobs []*Job) {
	if len(cancelledJobs) == 0 {
		return
	}
	s.mu.RLock()
	hook := s.cancelHook
	s.mu.RUnlock()
	if hook != nil {
		hook(ctx, cancelledJobs)
	}
}

func (s *Service) notifyCancel(jobID uuid.UUID) {
	s.mu.RLock()
	c := s.canceller
	s.mu.RUnlock()
	if c != nil {
		c.CancelRunning(jobID)
	}
}

// CreateJobTx inserts a standalone pending job inside the caller's active dbtx
// transaction without publishing SSE events or waking workers prematurely.
// Callers must invoke NotifyEnqueued(job) once the enclosing transaction commits.
func (s *Service) CreateJobTx(ctx context.Context, p *CreateJobParams) (*Job, error) {
	return s.repo.CreateJob(ctx, p, nil)
}

// NotifyEnqueued publishes the JobStatusChanged SSE event and wakes idle workers
// for a job created via CreateJobTx after its enclosing transaction has committed.
func (s *Service) NotifyEnqueued(job *Job) {
	if job == nil {
		return
	}
	publishJobStatus(s.bus, job)
	s.notifyWakeupForJobs([]*Job{job})
}

// Enqueue creates a standalone pending job, publishes a JobStatusChanged event,
// and wakes idle workers.
func (s *Service) Enqueue(ctx context.Context, p *CreateJobParams) (*Job, error) {
	job, err := s.CreateJobTx(ctx, p)
	if err != nil {
		return nil, err
	}
	s.NotifyEnqueued(job)
	return job, nil
}

// EnqueueBatch atomically validates and enqueues a DAG batch, publishes a
// BatchCreated event, and wakes idle workers.
func (s *Service) EnqueueBatch(ctx context.Context, params *CreateBatchParams) (*JobBatch, []*Job, error) {
	batch, created, err := s.repo.EnqueueBatchTx(ctx, params)
	if err != nil {
		return nil, nil, err
	}
	if s.bus != nil {
		scope := map[string]string{
			"batch_id": batch.ID.String(),
		}
		if batch.ArchiveID != nil {
			scope["archive_id"] = batch.ArchiveID.String()
		}
		s.bus.Publish(events.TopicJobs, events.Event{
			Type:  events.BatchCreated,
			Scope: scope,
			Data: map[string]any{
				"batch":     batch,
				"job_count": len(created),
			},
		})
	}
	s.notifyWakeupForJobs(created)
	return batch, created, nil
}

// EnqueueBatchDedup atomically validates and enqueues a DAG batch only if no active jobs
// (matching dedupJobTypes, or any type if empty) exist for params.ArchiveID.
func (s *Service) EnqueueBatchDedup(ctx context.Context, params *CreateBatchParams, dedupJobTypes ...string) (*JobBatch, []*Job, error) {
	batch, created, err := s.repo.EnqueueBatchDedupTx(ctx, params, dedupJobTypes)
	if err != nil {
		return nil, nil, err
	}
	if s.bus != nil {
		scope := map[string]string{
			"batch_id": batch.ID.String(),
		}
		if batch.ArchiveID != nil {
			scope["archive_id"] = batch.ArchiveID.String()
		}
		s.bus.Publish(events.TopicJobs, events.Event{
			Type:  events.BatchCreated,
			Scope: scope,
			Data: map[string]any{
				"batch":     batch,
				"job_count": len(created),
			},
		})
	}
	s.notifyWakeupForJobs(created)
	return batch, created, nil
}

// HasActiveArchiveJobs reports whether archiveID currently has any active jobs
// (optionally filtered to jobTypes).
func (s *Service) HasActiveArchiveJobs(ctx context.Context, archiveID uuid.UUID, jobTypes ...string) (bool, error) {
	return s.repo.HasActiveArchiveJobs(ctx, archiveID, jobTypes...)
}

// GetJob fetches a single job by ID.
func (s *Service) GetJob(ctx context.Context, id uuid.UUID) (*Job, error) {
	return s.repo.GetJob(ctx, id)
}

// GetBatch fetches a single batch by ID.
func (s *Service) GetBatch(ctx context.Context, id uuid.UUID) (*JobBatch, error) {
	return s.repo.GetBatch(ctx, id)
}

// ListBatches lists recent batches with aggregated status counts.
func (s *Service) ListBatches(ctx context.Context, limit int) ([]*BatchSummary, error) {
	return s.repo.ListBatchSummaries(ctx, limit)
}

// ListJobsByBatch returns all jobs in a batch with their DependsOn IDs populated.
func (s *Service) ListJobsByBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	return s.repo.ListJobsByBatch(ctx, batchID)
}

// ListRecentJobs returns recent jobs across all batches and standalone jobs.
func (s *Service) ListRecentJobs(ctx context.Context, limit int) ([]*Job, error) {
	return s.repo.ListRecentJobs(ctx, limit)
}

// CancelJob cancels a pending, blocked, or running job (cascading to transitive
// blocked descendants) and immediately triggers local cancellation in the Pool.
func (s *Service) CancelJob(ctx context.Context, id uuid.UUID) (bool, error) {
	job, cascaded, err := s.repo.CancelJob(ctx, id)
	if err != nil || job == nil {
		return false, err
	}

	s.notifyCancel(id)

	cancelledList := make([]*Job, 0, 1+len(cascaded))
	cancelledList = append(cancelledList, job)
	cancelledList = append(cancelledList, cascaded...)
	s.runCancelHook(ctx, cancelledList)

	if s.bus != nil {
		publishJobStatus(s.bus, job)
		for _, cj := range cascaded {
			publishJobStatus(s.bus, cj)
		}
		if job.BatchID != nil {
			publishBatchUpdated(s.bus, *job.BatchID, job.ArchiveID, "job_cancelled")
		}
	}
	return true, nil
}

// CancelBatch cancels all pending, blocked, and running jobs in batchID and
// immediately signals the Pool to cancel any locally running jobs in the batch.
func (s *Service) CancelBatch(ctx context.Context, batchID uuid.UUID) (int, error) {
	cancelledJobs, err := s.repo.CancelBatch(ctx, batchID)
	if err != nil {
		return 0, err
	}

	var archiveID *uuid.UUID
	for _, j := range cancelledJobs {
		if archiveID == nil && j.ArchiveID != nil {
			archiveID = j.ArchiveID
		}
		s.notifyCancel(j.ID)
	}

	if len(cancelledJobs) > 0 {
		s.runCancelHook(ctx, cancelledJobs)
		for _, j := range cancelledJobs {
			publishJobStatus(s.bus, j)
		}
		publishBatchUpdated(s.bus, batchID, archiveID, "batch_cancelled")
	}
	return len(cancelledJobs), nil
}

// RetryJob manually resets a failed or cancelled job to pending (or blocked)
// with attempts=0, revives cascaded descendants to blocked, publishes SSE updates,
// and wakes idle workers if the job is immediately claimable.
func (s *Service) RetryJob(ctx context.Context, id uuid.UUID) (*Job, error) {
	job, revived, err := s.repo.RetryJob(ctx, id)
	if err != nil {
		return nil, err
	}
	publishJobStatus(s.bus, job)
	for _, rj := range revived {
		publishJobStatus(s.bus, rj)
	}
	if job.BatchID != nil {
		publishBatchUpdated(s.bus, *job.BatchID, job.ArchiveID, "job_retried")
	}
	if job.Status == StatusPending {
		s.notifyWakeupForJobs([]*Job{job})
	}
	return job, nil
}

// RetryBatch resets all failed jobs in batchID to pending or blocked with
// attempts=0 and wakes idle workers.
func (s *Service) RetryBatch(ctx context.Context, batchID uuid.UUID) ([]*Job, error) {
	retried, err := s.repo.RetryBatch(ctx, batchID)
	if err != nil {
		return nil, err
	}
	if len(retried) > 0 {
		var archiveID *uuid.UUID
		for _, j := range retried {
			if archiveID == nil && j.ArchiveID != nil {
				archiveID = j.ArchiveID
			}
			publishJobStatus(s.bus, j)
		}
		publishBatchUpdated(s.bus, batchID, archiveID, "batch_retried")
		s.notifyWakeupForJobs(retried)
	}
	return retried, nil
}

// ResetOrphanedJobs resets any jobs left in 'running' state by workerPrefix after an unclean shutdown.
func (s *Service) ResetOrphanedJobs(ctx context.Context, workerPrefix string) (int, error) {
	n, err := s.repo.ResetOrphanedJobs(ctx, workerPrefix)
	if err == nil && n > 0 {
		s.notifyWakeup()
	}
	return n, err
}

// CountRunning returns the number of jobs currently in 'running' state.
func (s *Service) CountRunning(ctx context.Context) (int, error) {
	return s.repo.CountRunning(ctx)
}

func jobScope(job *Job) map[string]string {
	scope := map[string]string{
		"job_id": job.ID.String(),
	}
	if job.BatchID != nil {
		scope["batch_id"] = job.BatchID.String()
	}
	if job.ArchiveID != nil {
		scope["archive_id"] = job.ArchiveID.String()
	}
	return scope
}

func publishJobStatus(bus *events.Bus, job *Job) {
	if bus == nil || job == nil {
		return
	}
	data := map[string]any{
		"job_id":   job.ID,
		"job_type": job.JobType,
		"label":    job.Label,
		"status":   job.Status,
		"attempts": job.Attempts,
	}
	if job.BatchID != nil {
		data["batch_id"] = *job.BatchID
	}
	if job.ArchiveID != nil {
		data["archive_id"] = *job.ArchiveID
	}
	if job.Error != nil {
		data["error"] = *job.Error
	}
	if job.ErrorClass != nil {
		data["error_class"] = *job.ErrorClass
	}
	bus.Publish(events.TopicJobs, events.Event{
		Type:  events.JobStatusChanged,
		Scope: jobScope(job),
		Data:  data,
	})
}

func publishBatchUpdated(bus *events.Bus, batchID uuid.UUID, archiveID *uuid.UUID, reason string) {
	if bus == nil {
		return
	}
	scope := map[string]string{
		"batch_id": batchID.String(),
	}
	if archiveID != nil {
		scope["archive_id"] = archiveID.String()
	}
	bus.Publish(events.TopicJobs, events.Event{
		Type:  events.BatchUpdated,
		Scope: scope,
		Data: map[string]any{
			"batch_id": batchID,
			"reason":   reason,
		},
	})
}

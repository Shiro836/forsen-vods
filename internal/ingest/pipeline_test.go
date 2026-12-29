package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

// mockJobRepo is an in-memory jobs.Repository used to verify DAG batch construction
// and handler execution without requiring a live PostgreSQL instance.
type mockJobRepo struct {
	mu      sync.Mutex
	batches map[uuid.UUID]*jobs.JobBatch
	jobs    map[uuid.UUID]*jobs.Job
	order   []uuid.UUID
	deps    map[uuid.UUID][]uuid.UUID
}

var _ jobs.Repository = (*mockJobRepo)(nil)

func newMockJobRepo() *mockJobRepo {
	return &mockJobRepo{
		batches: make(map[uuid.UUID]*jobs.JobBatch),
		jobs:    make(map[uuid.UUID]*jobs.Job),
		deps:    make(map[uuid.UUID][]uuid.UUID),
	}
}

func (r *mockJobRepo) cloneJobLocked(j *jobs.Job) *jobs.Job {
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
	if j.Error != nil {
		v := *j.Error
		cp.Error = &v
	}
	if j.Progress != nil {
		v := *j.Progress
		cp.Progress = &v
	}
	if len(j.Payload) > 0 {
		cp.Payload = append(json.RawMessage(nil), j.Payload...)
	}
	if d := r.deps[j.ID]; len(d) > 0 {
		cp.DependsOn = append([]uuid.UUID(nil), d...)
	}
	return &cp
}

func (r *mockJobRepo) EnqueueBatchTx(_ context.Context, params *jobs.CreateBatchParams) (*jobs.JobBatch, []*jobs.Job, error) {
	if params == nil {
		return nil, nil, errors.New("nil params")
	}
	if err := jobs.ValidateDAG(params.Jobs); err != nil {
		return nil, nil, err
	}

	r.mu.Lock()
	defer r.mu.Unlock()

	now := time.Now().UTC()
	var batchArchiveID *uuid.UUID
	if params.ArchiveID != nil {
		v := *params.ArchiveID
		batchArchiveID = &v
	}
	batch := &jobs.JobBatch{
		ID:        uuid.New(),
		Name:      params.Name,
		ArchiveID: batchArchiveID,
		CreatedBy: params.CreatedBy,
		CreatedAt: now,
	}
	r.batches[batch.ID] = batch

	created := make([]*jobs.Job, len(params.Jobs))
	for i, jp := range params.Jobs {
		raw, err := json.Marshal(jp.Payload)
		if err != nil {
			return nil, nil, err
		}
		if jp.Payload == nil {
			raw = []byte("{}")
		}
		status := jobs.StatusPending
		if len(jp.DependsOn) > 0 {
			status = jobs.StatusBlocked
		}
		maxRetries := jp.MaxRetries
		if maxRetries <= 0 {
			maxRetries = jobs.DefaultMaxRetries
		}
		timeoutSec := jp.TimeoutSeconds
		if timeoutSec <= 0 {
			timeoutSec = jobs.DefaultTimeoutSeconds
		}
		var archID *uuid.UUID
		if jp.ArchiveID != nil {
			v := *jp.ArchiveID
			archID = &v
		} else if batchArchiveID != nil {
			v := *batchArchiveID
			archID = &v
		}
		bID := batch.ID
		j := &jobs.Job{
			ID:             uuid.New(),
			BatchID:        &bID,
			ArchiveID:      archID,
			JobType:        jp.JobType,
			Label:          jp.Label,
			Payload:        raw,
			Status:         status,
			Priority:       jp.Priority,
			MaxRetries:     maxRetries,
			TimeoutSeconds: timeoutSec,
			ScheduledAt:    now,
			CreatedAt:      now,
			UpdatedAt:      now,
		}
		r.jobs[j.ID] = j
		r.order = append(r.order, j.ID)
		created[i] = j
	}

	for i, jp := range params.Jobs {
		for _, depIdx := range jp.DependsOn {
			depID := created[depIdx].ID
			r.deps[created[i].ID] = append(r.deps[created[i].ID], depID)
		}
	}

	out := make([]*jobs.Job, len(created))
	for i, j := range created {
		out[i] = r.cloneJobLocked(j)
	}
	batchCopy := *batch
	return &batchCopy, out, nil
}

func (r *mockJobRepo) CreateJob(_ context.Context, p *jobs.CreateJobParams, batchID *uuid.UUID) (*jobs.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	raw, err := json.Marshal(p.Payload)
	if err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	j := &jobs.Job{
		ID:             uuid.New(),
		BatchID:        batchID,
		ArchiveID:      p.ArchiveID,
		JobType:        p.JobType,
		Label:          p.Label,
		Payload:        raw,
		Status:         jobs.StatusPending,
		Priority:       p.Priority,
		MaxRetries:     p.MaxRetries,
		TimeoutSeconds: p.TimeoutSeconds,
		ScheduledAt:    now,
		CreatedAt:      now,
		UpdatedAt:      now,
	}
	r.jobs[j.ID] = j
	r.order = append(r.order, j.ID)
	return r.cloneJobLocked(j), nil
}

func (r *mockJobRepo) GetJob(_ context.Context, id uuid.UUID) (*jobs.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j, ok := r.jobs[id]
	if !ok {
		return nil, jobs.ErrNotFound
	}
	return r.cloneJobLocked(j), nil
}

func (r *mockJobRepo) GetJobStatus(_ context.Context, id uuid.UUID) (string, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j, ok := r.jobs[id]
	if !ok {
		return "", jobs.ErrNotFound
	}
	return j.Status, nil
}

func (r *mockJobRepo) GetBatch(_ context.Context, id uuid.UUID) (*jobs.JobBatch, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.batches[id]
	if !ok {
		return nil, jobs.ErrNotFound
	}
	cp := *b
	return &cp, nil
}

func (r *mockJobRepo) ListBatchSummaries(_ context.Context, _ int) ([]*jobs.BatchSummary, error) {
	return nil, nil
}

func (r *mockJobRepo) ListJobsByBatch(_ context.Context, batchID uuid.UUID) ([]*jobs.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []*jobs.Job
	for _, id := range r.order {
		j := r.jobs[id]
		if j.BatchID != nil && *j.BatchID == batchID {
			out = append(out, r.cloneJobLocked(j))
		}
	}
	return out, nil
}

func (r *mockJobRepo) ListRecentJobs(_ context.Context, _ int) ([]*jobs.Job, error) {
	return nil, nil
}

func (r *mockJobRepo) Claim(_ context.Context, workerID string, jobTypes []string) (*jobs.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()

	allowed := func(jt string) bool {
		if len(jobTypes) == 0 {
			return true
		}
		for _, t := range jobTypes {
			if t == jt {
				return true
			}
		}
		return false
	}

	now := time.Now().UTC()
	for _, id := range r.order {
		j := r.jobs[id]
		if j.Status != jobs.StatusPending || !allowed(j.JobType) || j.ScheduledAt.After(now) {
			continue
		}
		allDone := true
		for _, depID := range r.deps[j.ID] {
			if dep, ok := r.jobs[depID]; ok && dep.Status != jobs.StatusCompleted {
				allDone = false
				break
			}
		}
		if !allDone {
			continue
		}
		j.Status = jobs.StatusRunning
		w := workerID
		j.WorkerID = &w
		j.Attempts++
		j.ClaimedAt = &now
		j.UpdatedAt = now
		return r.cloneJobLocked(j), nil
	}
	return nil, nil
}

func (r *mockJobRepo) Complete(_ context.Context, id uuid.UUID, _ string, _ int) (bool, []*jobs.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	j, ok := r.jobs[id]
	if !ok || j.Status != jobs.StatusRunning {
		return false, nil, jobs.ErrLeaseLost
	}
	now := time.Now().UTC()
	j.Status = jobs.StatusCompleted
	j.CompletedAt = &now
	j.UpdatedAt = now

	var promoted []*jobs.Job
	for _, candID := range r.order {
		cand := r.jobs[candID]
		if cand.Status != jobs.StatusBlocked {
			continue
		}
		ready := true
		for _, depID := range r.deps[cand.ID] {
			if dep, ok := r.jobs[depID]; ok && dep.Status != jobs.StatusCompleted {
				ready = false
				break
			}
		}
		if ready {
			cand.Status = jobs.StatusPending
			cand.UpdatedAt = now
			promoted = append(promoted, r.cloneJobLocked(cand))
		}
	}
	return true, promoted, nil
}

func (r *mockJobRepo) Fail(_ context.Context, id uuid.UUID, _ string, _ int, errClass, errMsg string) ([]*jobs.Job, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j, ok := r.jobs[id]; ok {
		j.Status = jobs.StatusFailed
		c := errClass
		m := errMsg
		j.ErrorClass = &c
		j.Error = &m
	}
	return nil, nil
}

func (r *mockJobRepo) RetryScheduled(_ context.Context, id uuid.UUID, _ string, _ int, errMsg string, scheduledAt time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j, ok := r.jobs[id]; ok {
		j.Status = jobs.StatusPending
		j.ScheduledAt = scheduledAt
		if errMsg != "" {
			m := errMsg
			j.Error = &m
		}
	}
	return nil
}

func (r *mockJobRepo) Defer(_ context.Context, id uuid.UUID, _ string, _ int, scheduledAt time.Time, progress *jobs.JobProgress) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j, ok := r.jobs[id]; ok {
		j.Status = jobs.StatusPending
		j.ScheduledAt = scheduledAt
		j.Error = nil
		j.ErrorClass = nil
		if j.Attempts > 0 {
			j.Attempts--
		}
		if progress != nil {
			cp := *progress
			j.Progress = &cp
		}
	}
	return nil
}

func (r *mockJobRepo) RetryJob(_ context.Context, _ uuid.UUID) (*jobs.Job, []*jobs.Job, error) {
	return nil, nil, jobs.ErrNotFound
}

func (r *mockJobRepo) RetryBatch(_ context.Context, _ uuid.UUID) ([]*jobs.Job, error) {
	return nil, nil
}

func (r *mockJobRepo) CancelJob(_ context.Context, _ uuid.UUID) (*jobs.Job, []*jobs.Job, error) {
	return nil, nil, nil
}

func (r *mockJobRepo) CancelBatch(_ context.Context, _ uuid.UUID) ([]*jobs.Job, error) {
	return nil, nil
}

func (r *mockJobRepo) Heartbeat(_ context.Context, id uuid.UUID, _ string, _ int, progress *jobs.JobProgress) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j, ok := r.jobs[id]; ok {
		if progress != nil {
			cp := *progress
			j.Progress = &cp
		}
		j.UpdatedAt = time.Now().UTC()
	}
	return nil
}

func (r *mockJobRepo) Unclaim(_ context.Context, id uuid.UUID, _ string, _ int) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if j, ok := r.jobs[id]; ok {
		j.Status = jobs.StatusPending
		if j.Attempts > 0 {
			j.Attempts--
		}
	}
	return nil
}

func (r *mockJobRepo) hasActiveArchiveJobsLocked(archiveID uuid.UUID, jobTypes []string) bool {
	typeSet := make(map[string]struct{}, len(jobTypes))
	for _, jt := range jobTypes {
		typeSet[jt] = struct{}{}
	}
	for _, j := range r.jobs {
		if j.ArchiveID == nil || *j.ArchiveID != archiveID {
			continue
		}
		if j.Status != jobs.StatusPending && j.Status != jobs.StatusBlocked && j.Status != jobs.StatusRunning {
			continue
		}
		if len(typeSet) > 0 {
			if _, ok := typeSet[j.JobType]; !ok {
				continue
			}
		}
		return true
	}
	return false
}

func (r *mockJobRepo) HasActiveArchiveJobs(_ context.Context, archiveID uuid.UUID, jobTypes ...string) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.hasActiveArchiveJobsLocked(archiveID, jobTypes), nil
}

func (r *mockJobRepo) EnqueueBatchDedupTx(ctx context.Context, params *jobs.CreateBatchParams, dedupJobTypes []string) (*jobs.JobBatch, []*jobs.Job, error) {
	if params != nil && params.ArchiveID != nil {
		r.mu.Lock()
		active := r.hasActiveArchiveJobsLocked(*params.ArchiveID, dedupJobTypes)
		r.mu.Unlock()
		if active {
			return nil, nil, jobs.ErrBatchAlreadyActive
		}
	}
	return r.EnqueueBatchTx(ctx, params)
}

func (r *mockJobRepo) ResetOrphanedJobs(_ context.Context, _ string) (int, error) { return 0, nil }
func (r *mockJobRepo) ReapStale(_ context.Context) (*jobs.ReapResult, error) {
	return &jobs.ReapResult{}, nil
}
func (r *mockJobRepo) CountRunning(_ context.Context) (int, error) { return 0, nil }

func newTestPipelineManager(transcodeEnabled bool) (*Manager, *mockJobRepo, *events.Bus) {
	return newTestPipelineManagerWithConfig(config.Config{TranscodeEnabled: transcodeEnabled})
}

func TestEnqueuePostStreamBatch_TranscodeEnabled(t *testing.T) {
	ctx := context.Background()
	mgr, repo, bus := newTestPipelineManager(true)
	defer bus.Close()

	evCh := bus.Subscribe(ctx, events.TopicJobs)
	archiveID := uuid.New()

	batch, err := mgr.EnqueuePostStreamBatch(ctx, archiveID, "stream-98765", "Variety Games")
	if err != nil {
		t.Fatalf("EnqueuePostStreamBatch failed: %v", err)
	}
	if batch == nil {
		t.Fatal("expected non-nil batch")
	}
	if batch.ArchiveID == nil || *batch.ArchiveID != archiveID {
		t.Fatalf("batch archive_id = %v, want %s", batch.ArchiveID, archiveID)
	}
	if batch.CreatedBy != "system" {
		t.Fatalf("batch created_by = %q, want system", batch.CreatedBy)
	}

	batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
	if err != nil {
		t.Fatalf("ListJobsByBatch failed: %v", err)
	}
	if len(batchJobs) != 4 {
		t.Fatalf("expected 4 jobs in post-stream batch, got %d", len(batchJobs))
	}

	// 1. reconcile_vod
	jReconcile := batchJobs[0]
	if jReconcile.JobType != jobs.TypeReconcileVOD || jReconcile.Status != jobs.StatusPending {
		t.Fatalf("job[0] = (%s, %s), want (%s, %s)", jReconcile.JobType, jReconcile.Status, jobs.TypeReconcileVOD, jobs.StatusPending)
	}
	if jReconcile.MaxRetries != 20 || jReconcile.TimeoutSeconds != 120 {
		t.Fatalf("reconcile_vod retries/timeout = (%d, %d), want (20, 120)", jReconcile.MaxRetries, jReconcile.TimeoutSeconds)
	}
	if len(jReconcile.DependsOn) != 0 {
		t.Fatalf("reconcile_vod should have no dependencies, got %v", jReconcile.DependsOn)
	}
	var recPayload ReconcileVODPayload
	if err := jReconcile.DecodePayload(&recPayload); err != nil {
		t.Fatalf("decode reconcile payload: %v", err)
	}
	if recPayload.ArchiveID != archiveID || recPayload.StreamID != "stream-98765" {
		t.Fatalf("reconcile payload = %+v, want archive=%s stream=stream-98765", recPayload, archiveID)
	}

	// 2. stitch_gaps -> depends on reconcile_vod
	jStitch := batchJobs[1]
	if jStitch.JobType != jobs.TypeStitchGaps || jStitch.Status != jobs.StatusBlocked {
		t.Fatalf("job[1] = (%s, %s), want (%s, %s)", jStitch.JobType, jStitch.Status, jobs.TypeStitchGaps, jobs.StatusBlocked)
	}
	if jStitch.MaxRetries != 3 || jStitch.TimeoutSeconds != 1800 {
		t.Fatalf("stitch_gaps retries/timeout = (%d, %d), want (3, 1800)", jStitch.MaxRetries, jStitch.TimeoutSeconds)
	}
	if len(jStitch.DependsOn) != 1 || jStitch.DependsOn[0] != jReconcile.ID {
		t.Fatalf("stitch_gaps depends_on = %v, want [%s]", jStitch.DependsOn, jReconcile.ID)
	}
	var stitchPayload StitchGapsPayload
	if err := jStitch.DecodePayload(&stitchPayload); err != nil {
		t.Fatalf("decode stitch payload: %v", err)
	}
	if stitchPayload.ArchiveID != archiveID {
		t.Fatalf("stitch payload archive_id = %s, want %s", stitchPayload.ArchiveID, archiveID)
	}

	// 3. generate_sprites -> depends on stitch_gaps
	jSprites := batchJobs[2]
	if jSprites.JobType != jobs.TypeGenerateSprites || jSprites.Status != jobs.StatusBlocked {
		t.Fatalf("job[2] = (%s, %s), want (%s, %s)", jSprites.JobType, jSprites.Status, jobs.TypeGenerateSprites, jobs.StatusBlocked)
	}
	if jSprites.MaxRetries != 2 || jSprites.TimeoutSeconds != 1800 {
		t.Fatalf("generate_sprites retries/timeout = (%d, %d), want (2, 1800)", jSprites.MaxRetries, jSprites.TimeoutSeconds)
	}
	if len(jSprites.DependsOn) != 1 || jSprites.DependsOn[0] != jStitch.ID {
		t.Fatalf("generate_sprites depends_on = %v, want [%s]", jSprites.DependsOn, jStitch.ID)
	}

	// 4. transcode_av1 -> depends on generate_sprites
	jAV1 := batchJobs[3]
	if jAV1.JobType != jobs.TypeTranscodeAV1 || jAV1.Status != jobs.StatusBlocked {
		t.Fatalf("job[3] = (%s, %s), want (%s, %s)", jAV1.JobType, jAV1.Status, jobs.TypeTranscodeAV1, jobs.StatusBlocked)
	}
	if jAV1.MaxRetries != 2 || jAV1.TimeoutSeconds != 14400 {
		t.Fatalf("transcode_av1 retries/timeout = (%d, %d), want (2, 14400)", jAV1.MaxRetries, jAV1.TimeoutSeconds)
	}
	if len(jAV1.DependsOn) != 1 || jAV1.DependsOn[0] != jSprites.ID {
		t.Fatalf("transcode_av1 depends_on = %v, want [%s]", jAV1.DependsOn, jSprites.ID)
	}
	var av1Payload ArchiveJobPayload
	if err := jAV1.DecodePayload(&av1Payload); err != nil {
		t.Fatalf("decode av1 payload: %v", err)
	}
	if av1Payload.ArchiveID != archiveID {
		t.Fatalf("av1 payload archive_id = %s, want %s", av1Payload.ArchiveID, archiveID)
	}

	select {
	case evt := <-evCh:
		if evt.Type != events.BatchCreated {
			t.Fatalf("event type = %q, want %q", evt.Type, events.BatchCreated)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for BatchCreated event")
	}
}

func TestEnqueuePostStreamBatch_TranscodeDisabled(t *testing.T) {
	ctx := context.Background()
	mgr, repo, bus := newTestPipelineManager(false)
	defer bus.Close()

	archiveID := uuid.New()
	batch, err := mgr.EnqueuePostStreamBatch(ctx, archiveID, "stream-111", "No Transcode")
	if err != nil {
		t.Fatalf("EnqueuePostStreamBatch failed: %v", err)
	}

	batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
	if err != nil {
		t.Fatalf("ListJobsByBatch failed: %v", err)
	}
	if len(batchJobs) != 2 {
		t.Fatalf("expected 2 jobs when TranscodeEnabled=false, got %d", len(batchJobs))
	}
	if batchJobs[0].JobType != jobs.TypeReconcileVOD || batchJobs[1].JobType != jobs.TypeStitchGaps {
		t.Fatalf("unexpected job types: %s, %s", batchJobs[0].JobType, batchJobs[1].JobType)
	}
	if len(batchJobs[1].DependsOn) != 1 || batchJobs[1].DependsOn[0] != batchJobs[0].ID {
		t.Fatalf("stitch_gaps depends_on = %v, want [%s]", batchJobs[1].DependsOn, batchJobs[0].ID)
	}
}

func TestEnqueueStitchBatch(t *testing.T) {
	ctx := context.Background()

	t.Run("with transcode enabled", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManager(true)
		defer bus.Close()

		archiveID := uuid.New()
		batch, err := mgr.EnqueueStitchBatch(ctx, archiveID, "admin_user")
		if err != nil {
			t.Fatalf("EnqueueStitchBatch failed: %v", err)
		}
		if batch.CreatedBy != "admin_user" {
			t.Fatalf("created_by = %q, want admin_user", batch.CreatedBy)
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 3 {
			t.Fatalf("expected 3 jobs, got %d", len(batchJobs))
		}
		if batchJobs[0].JobType != jobs.TypeStitchGaps || batchJobs[0].Status != jobs.StatusPending {
			t.Fatalf("job[0] = (%s, %s)", batchJobs[0].JobType, batchJobs[0].Status)
		}
		var sp StitchGapsPayload
		if err := batchJobs[0].DecodePayload(&sp); err != nil {
			t.Fatalf("decode stitch payload: %v", err)
		}
		if sp.ArchiveID != archiveID || !sp.Force {
			t.Fatalf("stitch payload = %+v, want archive=%s force=true", sp, archiveID)
		}

		if batchJobs[1].JobType != jobs.TypeGenerateSprites || len(batchJobs[1].DependsOn) != 1 || batchJobs[1].DependsOn[0] != batchJobs[0].ID {
			t.Fatalf("job[1] invalid: %+v", batchJobs[1])
		}
		if batchJobs[2].JobType != jobs.TypeTranscodeAV1 || len(batchJobs[2].DependsOn) != 1 || batchJobs[2].DependsOn[0] != batchJobs[1].ID {
			t.Fatalf("job[2] invalid: %+v", batchJobs[2])
		}
	})

	t.Run("with transcode disabled", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManager(false)
		defer bus.Close()

		archiveID := uuid.New()
		batch, err := mgr.EnqueueStitchBatch(ctx, archiveID, "")
		if err != nil {
			t.Fatalf("EnqueueStitchBatch failed: %v", err)
		}
		if batch.CreatedBy != "system" {
			t.Fatalf("created_by = %q, want system", batch.CreatedBy)
		}
		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 1 || batchJobs[0].JobType != jobs.TypeStitchGaps {
			t.Fatalf("expected 1 stitch_gaps job, got %d", len(batchJobs))
		}
	})
}

func TestEnqueueTranscodeBatch(t *testing.T) {
	ctx := context.Background()
	mgr, repo, bus := newTestPipelineManager(true)
	defer bus.Close()

	archiveID := uuid.New()
	batch, err := mgr.EnqueueTranscodeBatch(ctx, archiveID, "mod_user")
	if err != nil {
		t.Fatalf("EnqueueTranscodeBatch failed: %v", err)
	}
	if batch.ArchiveID == nil || *batch.ArchiveID != archiveID {
		t.Fatalf("batch archive_id = %v, want %s", batch.ArchiveID, archiveID)
	}
	if batch.CreatedBy != "mod_user" {
		t.Fatalf("batch created_by = %q, want mod_user", batch.CreatedBy)
	}

	batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
	if err != nil {
		t.Fatalf("ListJobsByBatch failed: %v", err)
	}
	if len(batchJobs) != 3 {
		t.Fatalf("expected 3 jobs in transcode batch, got %d", len(batchJobs))
	}
	if batchJobs[0].JobType != jobs.TypeGenerateSprites || batchJobs[0].Status != jobs.StatusPending {
		t.Fatalf("job[0] = (%s, %s), want (generate_sprites, pending)", batchJobs[0].JobType, batchJobs[0].Status)
	}
	if batchJobs[1].JobType != jobs.TypeTranscodeAV1 || batchJobs[1].Status != jobs.StatusBlocked {
		t.Fatalf("job[1] = (%s, %s), want (transcode_av1, blocked)", batchJobs[1].JobType, batchJobs[1].Status)
	}
	if len(batchJobs[1].DependsOn) != 1 || batchJobs[1].DependsOn[0] != batchJobs[0].ID {
		t.Fatalf("transcode_av1 depends_on = %v, want [%s]", batchJobs[1].DependsOn, batchJobs[0].ID)
	}
	if batchJobs[2].JobType != jobs.TypeUnmuteAudio || batchJobs[2].Status != jobs.StatusBlocked {
		t.Fatalf("job[2] = (%s, %s), want (unmute_audio, blocked)", batchJobs[2].JobType, batchJobs[2].Status)
	}
	if len(batchJobs[2].DependsOn) != 1 || batchJobs[2].DependsOn[0] != batchJobs[1].ID {
		t.Fatalf("unmute_audio depends_on = %v, want [%s]", batchJobs[2].DependsOn, batchJobs[1].ID)
	}
	var unmutePayload UnmuteAudioPayload
	if err := batchJobs[2].DecodePayload(&unmutePayload); err != nil || !unmutePayload.OnlyIfMuted {
		t.Fatalf("unmute_audio payload = %+v (err=%v), want OnlyIfMuted=true", unmutePayload, err)
	}
}

func TestEnqueueBackfillBatch(t *testing.T) {
	ctx := context.Background()

	t.Run("single explicit VOD builds cohesive per-VOD DAG", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{
			TranscodeEnabled:    true,
			LinksExtractEnabled: true,
		})
		defer bus.Close()

		batch, err := mgr.EnqueueBackfillBatch(ctx, "2345678901", 1, "streamer")
		if err != nil {
			t.Fatalf("EnqueueBackfillBatch failed: %v", err)
		}
		if batch.Name != "Backfill: 2345678901" {
			t.Fatalf("batch name = %q, want %q", batch.Name, "Backfill: 2345678901")
		}
		if batch.CreatedBy != "streamer" {
			t.Fatalf("created_by = %q, want streamer", batch.CreatedBy)
		}
		if batch.ArchiveID == nil || *batch.ArchiveID == uuid.Nil {
			t.Fatalf("single-VOD batch should set batch.ArchiveID")
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 7 {
			t.Fatalf("expected 7 jobs (download, chat, sprites, av1, unmute, links, signals), got %d", len(batchJobs))
		}

		jDL := batchJobs[0]
		jChat := batchJobs[1]
		jSprites := batchJobs[2]
		jAV1 := batchJobs[3]
		jUnmute := batchJobs[4]
		jLinks := batchJobs[5]
		jSignals := batchJobs[6]

		if jDL.JobType != jobs.TypeDownloadVOD || jDL.Status != jobs.StatusPending {
			t.Fatalf("job[0] = (%s, %s), want (download_vod, pending)", jDL.JobType, jDL.Status)
		}
		var dlPayload DownloadVODPayload
		if err := jDL.DecodePayload(&dlPayload); err != nil {
			t.Fatalf("decode download_vod payload: %v", err)
		}
		if dlPayload.TwitchVODID != "2345678901" || dlPayload.Source != TwitchSourceName || dlPayload.ArchiveID != *batch.ArchiveID {
			t.Fatalf("unexpected download_vod payload: %+v", dlPayload)
		}

		if jChat.JobType != jobs.TypeImportChat || jChat.Status != jobs.StatusBlocked || len(jChat.DependsOn) != 1 || jChat.DependsOn[0] != jDL.ID {
			t.Fatalf("job[1] = (%s, %s, deps=%v), want import_chat after download_vod", jChat.JobType, jChat.Status, jChat.DependsOn)
		}
		if jSprites.JobType != jobs.TypeGenerateSprites || jSprites.Status != jobs.StatusBlocked || len(jSprites.DependsOn) != 1 || jSprites.DependsOn[0] != jDL.ID {
			t.Fatalf("job[2] = (%s, %s, deps=%v), want generate_sprites after download_vod", jSprites.JobType, jSprites.Status, jSprites.DependsOn)
		}
		if jAV1.JobType != jobs.TypeTranscodeAV1 || jAV1.Status != jobs.StatusBlocked || len(jAV1.DependsOn) != 1 || jAV1.DependsOn[0] != jSprites.ID {
			t.Fatalf("job[3] = (%s, %s, deps=%v), want transcode_av1 after generate_sprites", jAV1.JobType, jAV1.Status, jAV1.DependsOn)
		}
		if jUnmute.JobType != jobs.TypeUnmuteAudio || jUnmute.Status != jobs.StatusBlocked || len(jUnmute.DependsOn) != 1 || jUnmute.DependsOn[0] != jAV1.ID {
			t.Fatalf("job[4] = (%s, %s, deps=%v), want unmute_audio after transcode_av1", jUnmute.JobType, jUnmute.Status, jUnmute.DependsOn)
		}
		var uPayload UnmuteAudioPayload
		if err := jUnmute.DecodePayload(&uPayload); err != nil || !uPayload.OnlyIfMuted {
			t.Fatalf("unmute_audio payload = %+v (err=%v), want OnlyIfMuted=true", uPayload, err)
		}
		if jLinks.JobType != jobs.TypeExtractLinks || jLinks.Status != jobs.StatusBlocked || len(jLinks.DependsOn) != 1 || jLinks.DependsOn[0] != jDL.ID {
			t.Fatalf("job[5] = (%s, %s, deps=%v), want extract_links after download_vod", jLinks.JobType, jLinks.Status, jLinks.DependsOn)
		}
		if jSignals.JobType != jobs.TypeComputeLinkSignals || jSignals.Status != jobs.StatusBlocked || len(jSignals.DependsOn) != 2 {
			t.Fatalf("job[6] = (%s, %s, deps=%v), want compute_link_signals after import_chat+extract_links", jSignals.JobType, jSignals.Status, jSignals.DependsOn)
		}
		depSet := map[uuid.UUID]bool{}
		for _, d := range jSignals.DependsOn {
			depSet[d] = true
		}
		if !depSet[jChat.ID] || !depSet[jLinks.ID] {
			t.Fatalf("compute_link_signals deps = %v, want [%s, %s]", jSignals.DependsOn, jChat.ID, jLinks.ID)
		}
	})

	t.Run("multi-VOD backfill plans independent download_vod roots in one batch", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{TranscodeEnabled: true})
		defer bus.Close()

		t1 := time.Date(2026, 2, 10, 18, 0, 0, 0, time.UTC)
		t2 := time.Date(2026, 2, 11, 18, 0, 0, 0, time.UTC)
		reg := NewSourceRegistry()
		reg.Register(&fakeVODSource{
			name: TwitchSourceName,
			candidates: []VODCandidate{
				{SourceName: TwitchSourceName, ExternalID: "vod-1", TwitchVODID: "vod-1", Title: "Games & Shit", StartedAt: t1},
				{SourceName: TwitchSourceName, ExternalID: "vod-2", TwitchVODID: "vod-2", Title: "Minecraft Speedrun", StartedAt: t2},
			},
		})
		mgr.sources = reg

		batch, err := mgr.EnqueueBackfillSourceBatch(ctx, BackfillVODPayload{
			Source:         TwitchSourceName,
			Limit:          5,
			SortAsc:        true,
			MaxPendingH264: 3,
		})
		if err != nil {
			t.Fatalf("EnqueueBackfillSourceBatch failed: %v", err)
		}
		if batch.Name != "Backfill 2 Twitch VODs" || batch.CreatedBy != "system" {
			t.Fatalf("batch = (name=%q created_by=%q), want (Backfill 2 Twitch VODs, system)", batch.Name, batch.CreatedBy)
		}
		if batch.ArchiveID != nil {
			t.Fatalf("multi-VOD batch should have nil batch.ArchiveID, got %v", batch.ArchiveID)
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		// 2 VODs * (download_vod + import_chat + generate_sprites + transcode_av1 + unmute_audio) = 10 jobs
		if len(batchJobs) != 10 {
			t.Fatalf("expected 10 jobs for 2 VODs, got %d", len(batchJobs))
		}
		dl0 := batchJobs[0]
		dl1 := batchJobs[5]
		if dl0.JobType != jobs.TypeDownloadVOD || dl0.Status != jobs.StatusPending || len(dl0.DependsOn) != 0 {
			t.Fatalf("dl0 = (%s, %s, deps=%v), want independent pending download_vod", dl0.JobType, dl0.Status, dl0.DependsOn)
		}
		if dl1.JobType != jobs.TypeDownloadVOD || dl1.Status != jobs.StatusPending || len(dl1.DependsOn) != 0 {
			t.Fatalf("dl1 = (%s, %s, deps=%v), want independent pending download_vod (no cross-VOD failure cascade)", dl1.JobType, dl1.Status, dl1.DependsOn)
		}
		if dl0.Label != "2026-02-10 — Games & Shit" || dl1.Label != "2026-02-11 — Minecraft Speedrun" {
			t.Fatalf("unexpected labels: %q / %q", dl0.Label, dl1.Label)
		}
		var p1 DownloadVODPayload
		if err := dl1.DecodePayload(&p1); err != nil {
			t.Fatalf("decode dl1 payload: %v", err)
		}
		if p1.MaxPendingH264 != 3 {
			t.Fatalf("dl1 MaxPendingH264 = %d, want 3", p1.MaxPendingH264)
		}
		if dl0.TimeoutSeconds != 7200 {
			t.Fatalf("twitch download_vod TimeoutSeconds = %d, want 7200", dl0.TimeoutSeconds)
		}
	})

	t.Run("archive_org_ts backfill uses 6h download_vod timeout for monolithic TS captures", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{TranscodeEnabled: true})
		defer bus.Close()

		t2025 := time.Date(2025, 12, 2, 15, 0, 33, 0, time.UTC)
		reg := NewSourceRegistry()
		reg.Register(&fakeVODSource{
			name: ArchiveOrgTSSourceName,
			candidates: []VODCandidate{
				{SourceName: ArchiveOrgTSSourceName, ExternalID: "Dec2_2025_15_00_33", Title: "Games and shit!", StartedAt: t2025, SizeBytes: 17_115_559_856},
			},
		})
		mgr.sources = reg

		batch, err := mgr.EnqueueBackfillSourceBatch(ctx, BackfillVODPayload{
			Source: ArchiveOrgTSSourceName,
			Limit:  1,
		})
		if err != nil {
			t.Fatalf("EnqueueBackfillSourceBatch failed: %v", err)
		}
		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) == 0 || batchJobs[0].JobType != jobs.TypeDownloadVOD {
			t.Fatalf("unexpected jobs: %+v", batchJobs)
		}
		if batchJobs[0].TimeoutSeconds != 21600 {
			t.Fatalf("archive_org_ts download_vod TimeoutSeconds = %d, want 21600", batchJobs[0].TimeoutSeconds)
		}
	})

	t.Run("no missing candidates returns ErrNoBackfillCandidates", func(t *testing.T) {
		mgr, _, bus := newTestPipelineManager(true)
		defer bus.Close()

		reg := NewSourceRegistry()
		reg.Register(&fakeVODSource{name: TwitchSourceName})
		mgr.sources = reg

		_, err := mgr.EnqueueBackfillBatch(ctx, "", 5, "admin")
		if !errors.Is(err, ErrNoBackfillCandidates) {
			t.Fatalf("expected ErrNoBackfillCandidates, got %v", err)
		}
	})
}

func TestPlannedFromCatalogRows(t *testing.T) {
	tBase := time.Date(2026, 2, 12, 15, 0, 0, 0, time.UTC)
	failedArchID := uuid.New()
	rows := []db.VODCatalogRow{
		{
			VODCatalogEntry: db.VODCatalogEntry{
				SourceName:  ArchiveOrgHLSSourceName,
				ExternalID:  "hls-1",
				TwitchVODID: "100",
				Title:       "Stream 1",
				StartedAt:   tBase,
				Disposition: db.VODCatalogDispositionActive,
			},
		},
		{
			VODCatalogEntry: db.VODCatalogEntry{
				SourceName:  ArchiveOrgHLSSourceName,
				ExternalID:  "hls-2",
				TwitchVODID: "101",
				Title:       "Stream 2",
				StartedAt:   tBase.Add(3 * time.Hour),
				ArchiveID:   &failedArchID,
				Disposition: db.VODCatalogDispositionActive,
			},
			ArchiveStatus: db.StatusFailed,
		},
	}

	planned := plannedFromCatalogRows(rows, 5)
	if len(planned) != 2 {
		t.Fatalf("expected 2 planned candidates, got %d", len(planned))
	}
	if planned[0].Candidate.ExternalID != "hls-1" || planned[0].RetryArchiveID != uuid.Nil {
		t.Fatalf("planned[0] = %+v", planned[0])
	}
	if planned[1].Candidate.ExternalID != "hls-2" || planned[1].RetryArchiveID != failedArchID {
		t.Fatalf("planned[1] = %+v, want retry archive %s", planned[1], failedArchID)
	}
}

func TestEnqueueBatches_RequiresJobService(t *testing.T) {
	ctx := context.Background()
	mgr := NewManager(ManagerDeps{
		Config: config.Config{TranscodeEnabled: true},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	id := uuid.New()

	if _, err := mgr.EnqueuePostStreamBatch(ctx, id, "s1", "t"); err == nil {
		t.Error("expected error from EnqueuePostStreamBatch when jobSvc is nil")
	}
	if _, err := mgr.EnqueueBackfillBatch(ctx, "v1", 1, "u"); err == nil {
		t.Error("expected error from EnqueueBackfillBatch when jobSvc is nil")
	}
	if _, err := mgr.EnqueueStitchBatch(ctx, id, "u"); err == nil {
		t.Error("expected error from EnqueueStitchBatch when jobSvc is nil")
	}
	if _, err := mgr.EnqueueTranscodeBatch(ctx, id, "u"); err == nil {
		t.Error("expected error from EnqueueTranscodeBatch when jobSvc is nil")
	}
	if _, err := mgr.EnqueueExtractLinksBatch(ctx, id, false, "u"); err == nil {
		t.Error("expected error from EnqueueExtractLinksBatch when jobSvc is nil")
	}
	if _, err := mgr.EnqueueImportChatBatch(ctx, id, "u"); err == nil {
		t.Error("expected error from EnqueueImportChatBatch when jobSvc is nil")
	}
}

type stubTranscodeWorker struct {
	mu    sync.Mutex
	order []string
}

func (s *stubTranscodeWorker) RunSpritesJob(ctx context.Context, archiveID uuid.UUID) error {
	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		_ = hb(&jobs.JobProgress{Current: 1, Total: 1, Pct: 100, Message: "Hover sprites ready"})
	}
	s.mu.Lock()
	s.order = append(s.order, "sprites:"+archiveID.String())
	s.mu.Unlock()
	return nil
}

func (s *stubTranscodeWorker) RunTranscodeAV1Job(ctx context.Context, archiveID uuid.UUID) error {
	if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
		_ = hb(&jobs.JobProgress{Current: 1, Total: 1, Pct: 100, Message: "Promoted to AV1"})
	}
	s.mu.Lock()
	s.order = append(s.order, "av1:"+archiveID.String())
	s.mu.Unlock()
	return nil
}

func TestRegisterJobHandlers_TranscodeBatchExecutionOrder(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	mgr, repo, bus := newTestPipelineManager(true)
	defer bus.Close()

	pool := jobs.NewPool(repo, bus, slog.New(slog.NewTextHandler(io.Discard, nil)), jobs.PoolConfig{
		PollInterval: 10 * time.Millisecond,
		ReapInterval: time.Minute,
	})
	pool.AddLane("transcode", 1, jobs.TypeGenerateSprites, jobs.TypeTranscodeAV1)
	mgr.jobSvc.AttachPool(pool)

	stubW := &stubTranscodeWorker{}
	mgr.RegisterJobHandlers(pool)
	transcode.RegisterJobHandlers(pool, stubW)

	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.Run(ctx)
	}()

	archiveID := uuid.New()
	batch, err := mgr.EnqueueTranscodeBatch(ctx, archiveID, "tester")
	if err != nil {
		t.Fatalf("EnqueueTranscodeBatch failed: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		bJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(bJobs) == 2 && bJobs[0].Status == jobs.StatusCompleted && bJobs[1].Status == jobs.StatusCompleted {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	cancel()
	<-done

	stubW.mu.Lock()
	defer stubW.mu.Unlock()
	want := []string{"sprites:" + archiveID.String(), "av1:" + archiveID.String()}
	if len(stubW.order) != 2 || stubW.order[0] != want[0] || stubW.order[1] != want[1] {
		t.Fatalf("execution order = %v, want %v", stubW.order, want)
	}
}

func TestClassifyStitchError(t *testing.T) {
	if !jobs.IsTransient(classifyStitchError(fmt.Errorf("wrapped: %w", ErrVODNotPublishedYet))) {
		t.Error("expected ErrVODNotPublishedYet to be classified as transient")
	}
	permanentCases := []struct {
		name string
		err  error
	}{
		{"db.ErrNotFound", fmt.Errorf("load: %w", db.ErrNotFound)},
		{"ErrArchiveNotFound", fmt.Errorf("stitch: %w", ErrArchiveNotFound)},
		{"ErrH264Deleted", fmt.Errorf("%w: archive X", ErrH264Deleted)},
		{"ErrMissingPDT", fmt.Errorf("%w: seq=0", ErrMissingPDT)},
		{"ErrInvalidPDT", fmt.Errorf("%w: seq=0", ErrInvalidPDT)},
		{"ErrNoTwitchIdentity", fmt.Errorf("%w: archive X", ErrNoTwitchIdentity)},
		{"ErrEmptyH264Index", fmt.Errorf("%w: archive X", ErrEmptyH264Index)},
		{"storage.ErrNotFound", fmt.Errorf("index: %w", storage.ErrNotFound)},
	}
	for _, tc := range permanentCases {
		if !jobs.IsPermanent(classifyStitchError(tc.err)) {
			t.Errorf("expected %s to be classified as permanent", tc.name)
		}
	}
	if jobs.IsPermanent(classifyStitchError(errors.New("temporary network timeout"))) {
		t.Error("expected transient network error NOT to be classified as permanent")
	}
}

func TestLiveEventPublishing(t *testing.T) {
	ctx := context.Background()
	mgr, _, bus := newTestPipelineManager(true)
	defer bus.Close()

	liveCh := bus.Subscribe(ctx, events.TopicLive)
	archiveID := uuid.New()
	snap := LiveSnapshot{
		State:       StateRecording,
		ArchiveID:   archiveID,
		Title:       "Live Test Stream",
		GameName:    "Just Chatting",
		ViewerCount: 12345,
		DurationMS:  60000,
	}

	mgr.publishLiveEvent(events.LiveStateChanged, snap)

	select {
	case evt := <-liveCh:
		if evt.Type != events.LiveStateChanged {
			t.Fatalf("event type = %q, want %q", evt.Type, events.LiveStateChanged)
		}
		if evt.Scope["archive_id"] != archiveID.String() {
			t.Fatalf("scope archive_id = %q, want %q", evt.Scope["archive_id"], archiveID.String())
		}
		got, ok := evt.Data.(LiveSnapshot)
		if !ok {
			t.Fatalf("event data type = %T, want LiveSnapshot", evt.Data)
		}
		if got != snap {
			t.Fatalf("event snapshot = %+v, want %+v", got, snap)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for LiveStateChanged event")
	}
}

func newTestPipelineManagerWithConfig(cfg config.Config) (*Manager, *mockJobRepo, *events.Bus) {
	repo := newMockJobRepo()
	bus := events.NewBus()
	svc := jobs.NewService(repo, bus)
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	mgr := NewManager(ManagerDeps{
		Config:     cfg,
		EventBus:   bus,
		JobService: svc,
		Logger:     logger,
	})
	return mgr, repo, bus
}

func TestEnqueuePostStreamBatch_LinksExtractEnabled(t *testing.T) {
	ctx := context.Background()

	t.Run("with transcode and links enabled", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{
			TranscodeEnabled:    true,
			LinksExtractEnabled: true,
		})
		defer bus.Close()

		archiveID := uuid.New()
		batch, err := mgr.EnqueuePostStreamBatch(ctx, archiveID, "stream-555", "Intro Links")
		if err != nil {
			t.Fatalf("EnqueuePostStreamBatch failed: %v", err)
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 5 {
			t.Fatalf("expected 5 jobs when TranscodeEnabled=true and LinksExtractEnabled=true, got %d", len(batchJobs))
		}

		jStitch := batchJobs[1]
		if jStitch.JobType != jobs.TypeStitchGaps {
			t.Fatalf("job[1] = %s, want %s", jStitch.JobType, jobs.TypeStitchGaps)
		}

		jSprites := batchJobs[2]
		if jSprites.JobType != jobs.TypeGenerateSprites || len(jSprites.DependsOn) != 1 || jSprites.DependsOn[0] != jStitch.ID {
			t.Fatalf("generate_sprites job invalid: %+v", jSprites)
		}

		jLinks := batchJobs[4]
		if jLinks.JobType != jobs.TypeExtractLinks || jLinks.Status != jobs.StatusBlocked {
			t.Fatalf("job[4] = (%s, %s), want (%s, %s)", jLinks.JobType, jLinks.Status, jobs.TypeExtractLinks, jobs.StatusBlocked)
		}
		if jLinks.MaxRetries != 2 || jLinks.TimeoutSeconds != 1800 {
			t.Fatalf("extract_links retries/timeout = (%d, %d), want (2, 1800)", jLinks.MaxRetries, jLinks.TimeoutSeconds)
		}
		if len(jLinks.DependsOn) != 1 || jLinks.DependsOn[0] != jStitch.ID {
			t.Fatalf("extract_links depends_on = %v, want [%s]", jLinks.DependsOn, jStitch.ID)
		}
		var payload ExtractLinksPayload
		if err := jLinks.DecodePayload(&payload); err != nil {
			t.Fatalf("decode extract_links payload: %v", err)
		}
		if payload.ArchiveID != archiveID || payload.FullVOD {
			t.Fatalf("extract_links payload = %+v, want archive=%s full_vod=false", payload, archiveID)
		}
	})

	t.Run("with transcode disabled and links enabled", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{
			TranscodeEnabled:    false,
			LinksExtractEnabled: true,
		})
		defer bus.Close()

		archiveID := uuid.New()
		batch, err := mgr.EnqueuePostStreamBatch(ctx, archiveID, "stream-666", "Links Only")
		if err != nil {
			t.Fatalf("EnqueuePostStreamBatch failed: %v", err)
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 3 {
			t.Fatalf("expected 3 jobs when TranscodeEnabled=false and LinksExtractEnabled=true, got %d", len(batchJobs))
		}
		if batchJobs[2].JobType != jobs.TypeExtractLinks {
			t.Fatalf("job[2] = %s, want %s", batchJobs[2].JobType, jobs.TypeExtractLinks)
		}
		if len(batchJobs[2].DependsOn) != 1 || batchJobs[2].DependsOn[0] != batchJobs[1].ID {
			t.Fatalf("extract_links depends_on = %v, want [%s]", batchJobs[2].DependsOn, batchJobs[1].ID)
		}
	})

	t.Run("with justlog enabled enqueues import_chat after stitch_gaps", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{
			TranscodeEnabled: true,
			JustLogBaseURL:   "https://logs.ivr.fi",
		})
		defer bus.Close()

		archiveID := uuid.New()
		batch, err := mgr.EnqueuePostStreamBatch(ctx, archiveID, "stream-777", "Live Sync")
		if err != nil {
			t.Fatalf("EnqueuePostStreamBatch failed: %v", err)
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 5 {
			t.Fatalf("expected 5 jobs when TranscodeEnabled=true and JustLogBaseURL is set, got %d", len(batchJobs))
		}
		jStitch := batchJobs[1]
		jChat := batchJobs[2]
		if jChat.JobType != jobs.TypeImportChat || jChat.Status != jobs.StatusBlocked {
			t.Fatalf("job[2] = (%s, %s), want (%s, %s)", jChat.JobType, jChat.Status, jobs.TypeImportChat, jobs.StatusBlocked)
		}
		if len(jChat.DependsOn) != 1 || jChat.DependsOn[0] != jStitch.ID {
			t.Fatalf("import_chat depends_on = %v, want [%s]", jChat.DependsOn, jStitch.ID)
		}
	})

	t.Run("with justlog and links enabled chains compute_link_signals after both", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{
			TranscodeEnabled:    true,
			JustLogBaseURL:      "https://logs.ivr.fi",
			LinksExtractEnabled: true,
		})
		defer bus.Close()

		archiveID := uuid.New()
		batch, err := mgr.EnqueuePostStreamBatch(ctx, archiveID, "stream-888", "Full Live")
		if err != nil {
			t.Fatalf("EnqueuePostStreamBatch failed: %v", err)
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 7 {
			t.Fatalf("expected 7 jobs, got %d", len(batchJobs))
		}
		jChat := batchJobs[2]
		jLinks := batchJobs[5]
		jSignals := batchJobs[6]
		if jSignals.JobType != jobs.TypeComputeLinkSignals || jSignals.Status != jobs.StatusBlocked || len(jSignals.DependsOn) != 2 {
			t.Fatalf("job[6] = (%s, %s, deps=%v), want compute_link_signals after import_chat+extract_links", jSignals.JobType, jSignals.Status, jSignals.DependsOn)
		}
		depSet := map[uuid.UUID]bool{}
		for _, d := range jSignals.DependsOn {
			depSet[d] = true
		}
		if !depSet[jChat.ID] || !depSet[jLinks.ID] {
			t.Fatalf("compute_link_signals deps = %v, want [%s, %s]", jSignals.DependsOn, jChat.ID, jLinks.ID)
		}
	})
}

type fakeSignalsLister struct {
	ids []uuid.UUID
	err error
}

func (f fakeSignalsLister) ListArchiveIDsForLinkSignals(_ context.Context, _ bool) ([]uuid.UUID, error) {
	return f.ids, f.err
}

func TestEnqueueComputeSignalsBatch(t *testing.T) {
	ctx := context.Background()
	mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{})
	defer bus.Close()

	mgr.signalsLister = fakeSignalsLister{}
	if _, err := mgr.EnqueueComputeSignalsBatch(ctx, false, "admin"); !errors.Is(err, ErrNoSignalsCandidates) {
		t.Fatalf("empty candidates err = %v, want ErrNoSignalsCandidates", err)
	}

	id1, id2 := uuid.New(), uuid.New()
	mgr.signalsLister = fakeSignalsLister{ids: []uuid.UUID{id1, id2}}
	batch, err := mgr.EnqueueComputeSignalsBatch(ctx, true, "admin")
	if err != nil {
		t.Fatalf("EnqueueComputeSignalsBatch failed: %v", err)
	}
	batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
	if err != nil {
		t.Fatalf("ListJobsByBatch failed: %v", err)
	}
	if len(batchJobs) != 2 {
		t.Fatalf("expected 2 jobs, got %d", len(batchJobs))
	}
	for i, j := range batchJobs {
		if j.JobType != jobs.TypeComputeLinkSignals || j.Status != jobs.StatusPending {
			t.Fatalf("job[%d] = (%s, %s), want (compute_link_signals, pending)", i, j.JobType, j.Status)
		}
	}
}

func TestEnqueueBackfillFollowUpBatch(t *testing.T) {
	ctx := context.Background()

	t.Run("transcode and links enabled run in parallel", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{
			TranscodeEnabled:    true,
			LinksExtractEnabled: true,
		})
		defer bus.Close()

		archiveID := uuid.New()
		batch, err := mgr.EnqueueBackfillPostProcessBatch(ctx, archiveID, "admin")
		if err != nil {
			t.Fatalf("EnqueueBackfillPostProcessBatch failed: %v", err)
		}
		if batch == nil {
			t.Fatal("expected non-nil batch")
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 4 {
			t.Fatalf("expected 4 jobs, got %d", len(batchJobs))
		}
		if batchJobs[0].JobType != jobs.TypeGenerateSprites || batchJobs[0].Status != jobs.StatusPending {
			t.Fatalf("job[0] = (%s, %s), want (generate_sprites, pending)", batchJobs[0].JobType, batchJobs[0].Status)
		}
		if batchJobs[1].JobType != jobs.TypeTranscodeAV1 || batchJobs[1].Status != jobs.StatusBlocked || len(batchJobs[1].DependsOn) != 1 || batchJobs[1].DependsOn[0] != batchJobs[0].ID {
			t.Fatalf("job[1] invalid: %+v", batchJobs[1])
		}
		if batchJobs[2].JobType != jobs.TypeUnmuteAudio || batchJobs[2].Status != jobs.StatusBlocked || len(batchJobs[2].DependsOn) != 1 || batchJobs[2].DependsOn[0] != batchJobs[1].ID {
			t.Fatalf("job[2] invalid: %+v", batchJobs[2])
		}
		if batchJobs[3].JobType != jobs.TypeExtractLinks || batchJobs[3].Status != jobs.StatusPending || len(batchJobs[3].DependsOn) != 0 {
			t.Fatalf("job[3] invalid: %+v", batchJobs[3])
		}
		if batchJobs[3].MaxRetries != 2 || batchJobs[3].TimeoutSeconds != 1800 {
			t.Fatalf("extract_links retries/timeout = (%d, %d), want (2, 1800)", batchJobs[3].MaxRetries, batchJobs[3].TimeoutSeconds)
		}
	})

	t.Run("links only enabled", func(t *testing.T) {
		mgr, repo, bus := newTestPipelineManagerWithConfig(config.Config{
			TranscodeEnabled:    false,
			LinksExtractEnabled: true,
		})
		defer bus.Close()

		archiveID := uuid.New()
		batch, err := mgr.EnqueueBackfillPostProcessBatch(ctx, archiveID, "")
		if err != nil {
			t.Fatalf("EnqueueBackfillPostProcessBatch failed: %v", err)
		}
		if batch == nil || batch.CreatedBy != "system" {
			t.Fatalf("unexpected batch: %+v", batch)
		}
		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 1 || batchJobs[0].JobType != jobs.TypeExtractLinks {
			t.Fatalf("expected 1 extract_links job, got %+v", batchJobs)
		}
	})
}

func TestEnqueueExtractLinksBatch(t *testing.T) {
	ctx := context.Background()
	mgr, repo, bus := newTestPipelineManager(true)
	defer bus.Close()

	t.Run("just chatting default scan", func(t *testing.T) {
		archiveID := uuid.New()
		shortID := archiveID.String()[:8]
		batch, err := mgr.EnqueueExtractLinksBatch(ctx, archiveID, false, "admin_user")
		if err != nil {
			t.Fatalf("EnqueueExtractLinksBatch failed: %v", err)
		}
		wantName := fmt.Sprintf("Extract links: %s", shortID)
		if batch.Name != wantName {
			t.Fatalf("batch name = %q, want %q", batch.Name, wantName)
		}
		if batch.ArchiveID == nil || *batch.ArchiveID != archiveID {
			t.Fatalf("batch archive_id = %v, want %s", batch.ArchiveID, archiveID)
		}
		if batch.CreatedBy != "admin_user" {
			t.Fatalf("batch created_by = %q, want admin_user", batch.CreatedBy)
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 1 {
			t.Fatalf("expected 1 job, got %d", len(batchJobs))
		}
		j := batchJobs[0]
		if j.JobType != jobs.TypeExtractLinks || j.Status != jobs.StatusPending {
			t.Fatalf("job = (%s, %s), want (%s, %s)", j.JobType, j.Status, jobs.TypeExtractLinks, jobs.StatusPending)
		}
		if j.MaxRetries != 2 || j.TimeoutSeconds != 1800 {
			t.Fatalf("retries/timeout = (%d, %d), want (2, 1800)", j.MaxRetries, j.TimeoutSeconds)
		}
		var payload ExtractLinksPayload
		if err := j.DecodePayload(&payload); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		if payload.ArchiveID != archiveID || payload.FullVOD {
			t.Fatalf("payload = %+v, want archive=%s full_vod=false", payload, archiveID)
		}
	})

	t.Run("full VOD scan", func(t *testing.T) {
		archiveID := uuid.New()
		shortID := archiveID.String()[:8]
		batch, err := mgr.EnqueueExtractLinksBatch(ctx, archiveID, true, "")
		if err != nil {
			t.Fatalf("EnqueueExtractLinksBatch(fullVOD=true) failed: %v", err)
		}
		wantName := fmt.Sprintf("Extract links (full VOD): %s", shortID)
		if batch.Name != wantName {
			t.Fatalf("batch name = %q, want %q", batch.Name, wantName)
		}
		if batch.CreatedBy != "system" {
			t.Fatalf("batch created_by = %q, want system", batch.CreatedBy)
		}

		batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch failed: %v", err)
		}
		if len(batchJobs) != 1 {
			t.Fatalf("expected 1 job, got %d", len(batchJobs))
		}
		var payload ExtractLinksPayload
		if err := batchJobs[0].DecodePayload(&payload); err != nil {
			t.Fatalf("decode payload: %v", err)
		}
		if payload.ArchiveID != archiveID || !payload.FullVOD {
			t.Fatalf("payload = %+v, want archive=%s full_vod=true", payload, archiveID)
		}
	})
}

type stubLinkExtractor struct {
	mu           sync.Mutex
	called       bool
	gotArchiveID uuid.UUID
	gotFullVOD   bool
	result       *links.ExtractResult
	err          error
}

func (s *stubLinkExtractor) ExtractArchiveLinks(
	_ context.Context,
	archiveID uuid.UUID,
	fullVOD bool,
	progressFn func(current, total int, msg string),
) (*links.ExtractResult, error) {
	s.mu.Lock()
	s.called = true
	s.gotArchiveID = archiveID
	s.gotFullVOD = fullVOD
	res := s.result
	err := s.err
	s.mu.Unlock()

	if progressFn != nil {
		progressFn(1, 2, "Scanning chunk 1/2")
	}
	return res, err
}

func TestRegisterLinkExtractorHandler(t *testing.T) {
	t.Run("success emits ArchiveUpdated and reports 100% heartbeat", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		mgr, repo, bus := newTestPipelineManager(true)
		defer bus.Close()

		archiveEvCh := bus.Subscribe(ctx, events.TopicArchives)

		pool := jobs.NewPool(repo, bus, slog.New(slog.NewTextHandler(io.Discard, nil)), jobs.PoolConfig{
			PollInterval: 10 * time.Millisecond,
			ReapInterval: time.Minute,
		})
		pool.AddLane("links", 1, jobs.TypeExtractLinks)
		mgr.jobSvc.AttachPool(pool)

		archiveID := uuid.New()
		stubExt := &stubLinkExtractor{
			result: &links.ExtractResult{
				ArchiveID:        archiveID,
				LinksFound:       4,
				ChaptersScanned:  1,
				KeyframesScanned: 900,
				ChangedFrames:    42,
				ScanStatus:       db.LinksScanOK,
			},
		}
		links.RegisterJobHandlers(pool, stubExt, bus)

		done := make(chan struct{})
		go func() {
			defer close(done)
			pool.Run(ctx)
		}()

		batch, err := mgr.EnqueueExtractLinksBatch(ctx, archiveID, true, "admin")
		if err != nil {
			t.Fatalf("EnqueueExtractLinksBatch failed: %v", err)
		}

		var finalJob *jobs.Job
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			bJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
			if err != nil {
				t.Fatalf("ListJobsByBatch failed: %v", err)
			}
			if len(bJobs) == 1 && bJobs[0].Status == jobs.StatusCompleted {
				finalJob = bJobs[0]
				break
			}
			time.Sleep(15 * time.Millisecond)
		}

		if finalJob == nil {
			t.Fatal("timed out waiting for extract_links job completion")
		}
		if finalJob.Progress == nil || finalJob.Progress.Pct != 100 {
			t.Fatalf("final progress = %+v, want pct=100", finalJob.Progress)
		}

		stubExt.mu.Lock()
		if !stubExt.called || stubExt.gotArchiveID != archiveID || !stubExt.gotFullVOD {
			t.Fatalf("stub call = (called=%v, archive=%s, fullVOD=%v), want (true, %s, true)",
				stubExt.called, stubExt.gotArchiveID, stubExt.gotFullVOD, archiveID)
		}
		stubExt.mu.Unlock()

		select {
		case evt := <-archiveEvCh:
			if evt.Type != events.ArchiveUpdated {
				t.Fatalf("event type = %q, want %q", evt.Type, events.ArchiveUpdated)
			}
			if evt.Scope["archive_id"] != archiveID.String() {
				t.Fatalf("event scope archive_id = %q, want %q", evt.Scope["archive_id"], archiveID.String())
			}
			data, ok := evt.Data.(map[string]any)
			if !ok {
				t.Fatalf("event data type = %T, want map[string]any", evt.Data)
			}
			if data["reason"] != "links_extracted" || data["links_found"] != 4 || data["links_scan_status"] != db.LinksScanOK {
				t.Fatalf("unexpected ArchiveUpdated data: %+v", data)
			}
		case <-time.After(time.Second):
			t.Fatal("timed out waiting for ArchiveUpdated event")
		}

		cancel()
		<-done
	})

	t.Run("warning status surfaces ScanWarning in 100% heartbeat", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		mgr, repo, bus := newTestPipelineManager(true)
		defer bus.Close()

		pool := jobs.NewPool(repo, bus, slog.New(slog.NewTextHandler(io.Discard, nil)), jobs.PoolConfig{
			PollInterval: 10 * time.Millisecond,
			ReapInterval: time.Minute,
		})
		pool.AddLane("links", 1, jobs.TypeExtractLinks)
		mgr.jobSvc.AttachPool(pool)

		archiveID := uuid.New()
		warningMsg := "0 YouTube links detected in 45m Just Chatting segment"
		stubExt := &stubLinkExtractor{
			result: &links.ExtractResult{
				ArchiveID:       archiveID,
				LinksFound:      0,
				ChaptersScanned: 1,
				ScanStatus:      db.LinksScanWarning,
				ScanWarning:     warningMsg,
			},
		}
		links.RegisterJobHandlers(pool, stubExt, bus)

		done := make(chan struct{})
		go func() {
			defer close(done)
			pool.Run(ctx)
		}()

		batch, err := mgr.EnqueueExtractLinksBatch(ctx, archiveID, false, "system")
		if err != nil {
			t.Fatalf("EnqueueExtractLinksBatch failed: %v", err)
		}

		var finalJob *jobs.Job
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			bJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
			if err != nil {
				t.Fatalf("ListJobsByBatch failed: %v", err)
			}
			if len(bJobs) == 1 && bJobs[0].Status == jobs.StatusCompleted {
				finalJob = bJobs[0]
				break
			}
			time.Sleep(15 * time.Millisecond)
		}

		cancel()
		<-done

		if finalJob == nil {
			t.Fatal("timed out waiting for extract_links warning job completion")
		}
		if finalJob.Progress == nil || finalJob.Progress.Pct != 100 || !strings.Contains(finalJob.Progress.Message, warningMsg) {
			t.Fatalf("final progress = %+v, want pct=100 containing %q", finalJob.Progress, warningMsg)
		}
	})

	t.Run("missing archive fails permanently without retrying", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		mgr, repo, bus := newTestPipelineManager(true)
		defer bus.Close()

		pool := jobs.NewPool(repo, bus, slog.New(slog.NewTextHandler(io.Discard, nil)), jobs.PoolConfig{
			PollInterval: 10 * time.Millisecond,
			ReapInterval: time.Minute,
		})
		pool.AddLane("links", 1, jobs.TypeExtractLinks)
		mgr.jobSvc.AttachPool(pool)

		archiveID := uuid.New()
		stubExt := &stubLinkExtractor{
			err: fmt.Errorf("links: load archive %s: %w", archiveID, db.ErrNotFound),
		}
		links.RegisterJobHandlers(pool, stubExt, bus)

		done := make(chan struct{})
		go func() {
			defer close(done)
			pool.Run(ctx)
		}()

		batch, err := mgr.EnqueueExtractLinksBatch(ctx, archiveID, false, "admin")
		if err != nil {
			t.Fatalf("EnqueueExtractLinksBatch failed: %v", err)
		}

		var finalJob *jobs.Job
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			bJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
			if err != nil {
				t.Fatalf("ListJobsByBatch failed: %v", err)
			}
			if len(bJobs) == 1 && bJobs[0].Status == jobs.StatusFailed {
				finalJob = bJobs[0]
				break
			}
			time.Sleep(15 * time.Millisecond)
		}

		cancel()
		<-done

		if finalJob == nil {
			t.Fatal("timed out waiting for extract_links permanent failure")
		}
		if finalJob.ErrorClass == nil || *finalJob.ErrorClass != jobs.ErrClassPermanent {
			t.Fatalf("error_class = %v, want %q", finalJob.ErrorClass, jobs.ErrClassPermanent)
		}
		if finalJob.Attempts != 1 {
			t.Fatalf("attempts = %d, want 1 (no retries on permanent error)", finalJob.Attempts)
		}
	})
}

func TestClassifyExtractLinksError(t *testing.T) {
	permanentCases := []struct {
		name string
		err  error
	}{
		{"db.ErrNotFound", fmt.Errorf("links: load archive X: %w", db.ErrNotFound)},
		{"storage.ErrNotFound", fmt.Errorf("links: load segment index: %w", storage.ErrNotFound)},
		{"links.ErrMissingDependency", fmt.Errorf("wrap: %w", links.ErrMissingDependency)},
		{"links.ErrEmptySegmentIndex", fmt.Errorf("wrap: %w", links.ErrEmptySegmentIndex)},
		{"links.ErrNoH264Segments", fmt.Errorf("wrap: %w", links.ErrNoH264Segments)},
		{"links.ErrArchiveNotFound", fmt.Errorf("wrap: %w", links.ErrArchiveNotFound)},
		{"links.ErrVisionNotConfigured", fmt.Errorf("wrap: %w", links.ErrVisionNotConfigured)},
	}
	for _, tc := range permanentCases {
		if !jobs.IsPermanent(links.ClassifyExtractError(tc.err)) {
			t.Errorf("expected %s to be classified as permanent", tc.name)
		}
	}
	if jobs.IsPermanent(links.ClassifyExtractError(errors.New("links: load segment index for archive X: dial tcp 127.0.0.1:9000: i/o timeout"))) {
		t.Error("expected transient storage timeout NOT to be classified as permanent")
	}
}

func TestEnqueueBatches_DedupActiveArchive(t *testing.T) {
	ctx := context.Background()
	mgr, _, bus := newTestPipelineManagerWithConfig(config.Config{
		TranscodeEnabled:    true,
		LinksExtractEnabled: true,
	})
	defer bus.Close()

	t.Run("EnqueuePostStreamBatch deduplicates active batch", func(t *testing.T) {
		id := uuid.New()
		if _, err := mgr.EnqueuePostStreamBatch(ctx, id, "s1", "Stream 1"); err != nil {
			t.Fatalf("first EnqueuePostStreamBatch: %v", err)
		}
		if _, err := mgr.EnqueuePostStreamBatch(ctx, id, "s1", "Stream 1"); !errors.Is(err, jobs.ErrBatchAlreadyActive) {
			t.Fatalf("second EnqueuePostStreamBatch err = %v, want ErrBatchAlreadyActive", err)
		}
	})

	t.Run("EnqueueBackfillPostProcessBatch deduplicates active batch", func(t *testing.T) {
		id := uuid.New()
		if _, err := mgr.EnqueueBackfillPostProcessBatch(ctx, id, "admin"); err != nil {
			t.Fatalf("first EnqueueBackfillPostProcessBatch: %v", err)
		}
		if _, err := mgr.EnqueueBackfillPostProcessBatch(ctx, id, "admin"); !errors.Is(err, jobs.ErrBatchAlreadyActive) {
			t.Fatalf("second EnqueueBackfillPostProcessBatch err = %v, want ErrBatchAlreadyActive", err)
		}
	})

	t.Run("EnqueueStitchBatch deduplicates active batch", func(t *testing.T) {
		id := uuid.New()
		if _, err := mgr.EnqueueStitchBatch(ctx, id, "admin"); err != nil {
			t.Fatalf("first EnqueueStitchBatch: %v", err)
		}
		if _, err := mgr.EnqueueStitchBatch(ctx, id, "admin"); !errors.Is(err, jobs.ErrBatchAlreadyActive) {
			t.Fatalf("second EnqueueStitchBatch err = %v, want ErrBatchAlreadyActive", err)
		}
	})

	t.Run("EnqueueTranscodeBatch deduplicates active batch", func(t *testing.T) {
		id := uuid.New()
		if _, err := mgr.EnqueueTranscodeBatch(ctx, id, "admin"); err != nil {
			t.Fatalf("first EnqueueTranscodeBatch: %v", err)
		}
		if _, err := mgr.EnqueueTranscodeBatch(ctx, id, "admin"); !errors.Is(err, jobs.ErrBatchAlreadyActive) {
			t.Fatalf("second EnqueueTranscodeBatch err = %v, want ErrBatchAlreadyActive", err)
		}
	})

	t.Run("EnqueueExtractLinksBatch deduplicates active batch", func(t *testing.T) {
		id := uuid.New()
		if _, err := mgr.EnqueueExtractLinksBatch(ctx, id, false, "admin"); err != nil {
			t.Fatalf("first EnqueueExtractLinksBatch: %v", err)
		}
		if _, err := mgr.EnqueueExtractLinksBatch(ctx, id, true, "admin"); !errors.Is(err, jobs.ErrBatchAlreadyActive) {
			t.Fatalf("second EnqueueExtractLinksBatch err = %v, want ErrBatchAlreadyActive", err)
		}
	})

	t.Run("EnqueueImportChatBatch deduplicates active batch", func(t *testing.T) {
		id := uuid.New()
		if _, err := mgr.EnqueueImportChatBatch(ctx, id, "admin"); err != nil {
			t.Fatalf("first EnqueueImportChatBatch: %v", err)
		}
		if _, err := mgr.EnqueueImportChatBatch(ctx, id, "admin"); !errors.Is(err, jobs.ErrBatchAlreadyActive) {
			t.Fatalf("second EnqueueImportChatBatch err = %v, want ErrBatchAlreadyActive", err)
		}
	})
}

type stubArchiveReader struct {
	archives map[uuid.UUID]*db.Archive
}

func (s *stubArchiveReader) GetArchiveByID(_ context.Context, id uuid.UUID) (*db.Archive, error) {
	if a, ok := s.archives[id]; ok {
		cp := *a
		return &cp, nil
	}
	return nil, db.ErrNotFound
}

type stubChatImporter struct {
	mu          sync.Mutex
	called      bool
	archiveID   uuid.UUID
	channel     string
	broadcaster string
	startedAt   time.Time
	endedAt     time.Time
	baseURL     string
	manifestKey string
	chunks      int
	err         error
}

func (s *stubChatImporter) ImportFromJustLog(
	_ context.Context,
	archiveID uuid.UUID,
	channel, broadcasterID string,
	startedAt, endedAt time.Time,
	baseURL string,
) (string, int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.called = true
	s.archiveID = archiveID
	s.channel = channel
	s.broadcaster = broadcasterID
	s.startedAt = startedAt
	s.endedAt = endedAt
	s.baseURL = baseURL
	return s.manifestKey, s.chunks, s.err
}

func (s *stubChatImporter) ImportFromJustLogTimeline(
	ctx context.Context,
	archiveID uuid.UUID,
	channel, broadcasterID string,
	timeline *chat.Timeline,
	baseURL string,
) (string, int, error) {
	var startAt, endAt time.Time
	if timeline != nil {
		startAt = timeline.StartUTC()
		endAt = timeline.EndUTC()
	}
	return s.ImportFromJustLog(ctx, archiveID, channel, broadcasterID, startAt, endAt, baseURL)
}

func TestEnqueueImportChatBatch_AndHandler(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repo := newMockJobRepo()
	bus := events.NewBus()
	defer bus.Close()
	svc := jobs.NewService(repo, bus)

	archiveID := uuid.New()
	startedAt := time.Date(2026, 12, 16, 17, 0, 0, 0, time.UTC)
	endedAt := startedAt.Add(3 * time.Hour)

	importer := &stubChatImporter{
		manifestKey: fmt.Sprintf("archives/%s/chat/manifest.json", archiveID),
		chunks:      36,
	}
	mgr := NewManager(ManagerDeps{
		Config: config.Config{
			TwitchChannelLogin:  "forsen",
			TwitchBroadcasterID: "22484632",
			JustLogBaseURL:      "https://logs.ivr.fi",
		},
		EventBus:     bus,
		JobService:   svc,
		ChatImporter: importer,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	mgr.archiveReader = &stubArchiveReader{
		archives: map[uuid.UUID]*db.Archive{
			archiveID: {
				ID:         archiveID,
				StartedAt:  startedAt,
				EndedAt:    &endedAt,
				DurationMS: int64((3 * time.Hour).Milliseconds()),
			},
		},
	}

	archiveEvCh := bus.Subscribe(ctx, events.TopicArchives)

	pool := jobs.NewPool(repo, bus, slog.New(slog.NewTextHandler(io.Discard, nil)), jobs.PoolConfig{
		PollInterval: 10 * time.Millisecond,
		ReapInterval: time.Minute,
	})
	pool.AddLane("io_ingest", 1, jobs.TypeImportChat)
	svc.AttachPool(pool)
	mgr.RegisterJobHandlers(pool)

	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.Run(ctx)
	}()

	batch, err := mgr.EnqueueImportChatBatch(ctx, archiveID, "admin_user")
	if err != nil {
		t.Fatalf("EnqueueImportChatBatch failed: %v", err)
	}
	if batch.CreatedBy != "admin_user" {
		t.Fatalf("created_by = %q, want admin_user", batch.CreatedBy)
	}

	var finalJob *jobs.Job
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		bJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
		if err != nil {
			t.Fatalf("ListJobsByBatch: %v", err)
		}
		if len(bJobs) == 1 && bJobs[0].Status == jobs.StatusCompleted {
			finalJob = bJobs[0]
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	if finalJob == nil {
		t.Fatal("timed out waiting for import_chat job completion")
	}
	if finalJob.Progress == nil || finalJob.Progress.Pct != 100 {
		t.Fatalf("final progress = %+v, want pct=100", finalJob.Progress)
	}

	importer.mu.Lock()
	if !importer.called || importer.archiveID != archiveID || importer.channel != "forsen" || importer.broadcaster != "22484632" {
		t.Fatalf("importer call mismatch: %+v", importer)
	}
	importer.mu.Unlock()

	select {
	case evt := <-archiveEvCh:
		data, ok := evt.Data.(map[string]any)
		if !ok || data["reason"] != "chat_imported" || data["chat_chunk_count"] != 36 {
			t.Fatalf("unexpected ArchiveUpdated event: %+v", evt)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ArchiveUpdated chat_imported event")
	}

	// Missing archive should fail permanently without retrying.
	missingID := uuid.New()
	missingBatch, err := mgr.EnqueueImportChatBatch(ctx, missingID, "admin_user")
	if err != nil {
		t.Fatalf("EnqueueImportChatBatch(missing): %v", err)
	}
	var failedJob *jobs.Job
	deadline = time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		bJobs, _ := repo.ListJobsByBatch(ctx, missingBatch.ID)
		if len(bJobs) == 1 && bJobs[0].Status == jobs.StatusFailed {
			failedJob = bJobs[0]
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	if failedJob == nil {
		t.Fatal("timed out waiting for missing archive import_chat failure")
	}
	if failedJob.ErrorClass == nil || *failedJob.ErrorClass != jobs.ErrClassPermanent {
		t.Fatalf("error_class = %v, want permanent", failedJob.ErrorClass)
	}
	if failedJob.Attempts != 1 {
		t.Fatalf("attempts = %d, want 1", failedJob.Attempts)
	}
}

type stubAudioUnmuter struct {
	mu      sync.Mutex
	calls   []uuid.UUID
	results map[uuid.UUID]UnmuteArchiveResult
	errs    map[uuid.UUID]error
}

func (s *stubAudioUnmuter) UnmuteArchive(_ context.Context, archiveID uuid.UUID) (UnmuteArchiveResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, archiveID)
	if err, ok := s.errs[archiveID]; ok && err != nil {
		return UnmuteArchiveResult{ArchiveID: archiveID, Status: "failed", Error: err.Error()}, err
	}
	if res, ok := s.results[archiveID]; ok {
		return res, nil
	}
	return UnmuteArchiveResult{ArchiveID: archiveID, Status: "skipped"}, nil
}

type stubUnmuteCandidateLister struct {
	archives []db.Archive
	err      error
}

func (s *stubUnmuteCandidateLister) ListReadyAV1MutedArchives(_ context.Context) ([]db.Archive, error) {
	if s.err != nil {
		return nil, s.err
	}
	return s.archives, nil
}

func TestUnmuteAudioDAGJob(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	repo := newMockJobRepo()
	bus := events.NewBus()
	defer bus.Close()
	svc := jobs.NewService(repo, bus)

	readyID := uuid.New()
	h264ID := uuid.New()
	bulkID1 := uuid.New()
	bulkID2 := uuid.New()

	unmuter := &stubAudioUnmuter{
		results: map[uuid.UUID]UnmuteArchiveResult{
			readyID: {
				ArchiveID:        readyID,
				Status:           "patched",
				SegmentsPatched:  45,
				RecoveredSeconds: 180,
			},
		},
		errs: map[uuid.UUID]error{
			bulkID2: fmt.Errorf("%w: not ready", ErrArchiveNotReadyAV1),
		},
	}

	mgr := NewManager(ManagerDeps{
		EventBus:     bus,
		JobService:   svc,
		AudioUnmuter: unmuter,
		Logger:       slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	mgr.archiveReader = &stubArchiveReader{
		archives: map[uuid.UUID]*db.Archive{
			readyID: {
				ID:          readyID,
				Status:      db.StatusReady,
				ActiveCodec: db.CodecAV1,
				Title:       "Games and shit!",
				StartedAt:   time.Date(2026, 3, 22, 15, 0, 0, 0, time.UTC),
			},
			h264ID: {
				ID:          h264ID,
				Status:      db.StatusRecorded,
				ActiveCodec: db.CodecH264,
				Title:       "H264 Only",
			},
		},
	}

	// Single-archive enqueue rejects non-ready AV1 archive.
	if _, err := mgr.EnqueueUnmuteBatch(ctx, h264ID, "admin_user"); !errors.Is(err, ErrArchiveNotReadyAV1) {
		t.Fatalf("EnqueueUnmuteBatch(h264) err = %v, want ErrArchiveNotReadyAV1", err)
	}

	// Bulk enqueue returns ErrNoUnmuteCandidates when no muted ready AV1 archives exist.
	mgr.unmuteLister = &stubUnmuteCandidateLister{}
	if _, err := mgr.EnqueueUnmuteBatch(ctx, uuid.Nil, "admin_user"); !errors.Is(err, ErrNoUnmuteCandidates) {
		t.Fatalf("EnqueueUnmuteBatch(empty) err = %v, want ErrNoUnmuteCandidates", err)
	}

	archiveEvCh := bus.Subscribe(ctx, events.TopicArchives)

	pool := jobs.NewPool(repo, bus, slog.New(slog.NewTextHandler(io.Discard, nil)), jobs.PoolConfig{
		PollInterval: 10 * time.Millisecond,
		ReapInterval: time.Minute,
	})
	pool.AddLane("io_ingest", 1, jobs.TypeUnmuteAudio)
	svc.AttachPool(pool)
	mgr.RegisterJobHandlers(pool)

	done := make(chan struct{})
	go func() {
		defer close(done)
		pool.Run(ctx)
	}()

	batch, err := mgr.EnqueueUnmuteBatch(ctx, readyID, "admin_user")
	if err != nil {
		t.Fatalf("EnqueueUnmuteBatch(ready) failed: %v", err)
	}
	if batch.CreatedBy != "admin_user" {
		t.Fatalf("created_by = %q, want admin_user", batch.CreatedBy)
	}

	var completedJob *jobs.Job
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		bJobs, _ := repo.ListJobsByBatch(ctx, batch.ID)
		if len(bJobs) == 1 && bJobs[0].Status == jobs.StatusCompleted {
			completedJob = bJobs[0]
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if completedJob == nil {
		t.Fatal("timed out waiting for unmute_audio completion")
	}
	if completedJob.Progress == nil || completedJob.Progress.Pct != 100 || !strings.Contains(completedJob.Progress.Message, "45 segment(s)") {
		t.Fatalf("unexpected final progress: %+v", completedJob.Progress)
	}

	select {
	case evt := <-archiveEvCh:
		data, ok := evt.Data.(map[string]any)
		if !ok || data["reason"] != "audio_unmuted" || data["segments_patched"] != 45 {
			t.Fatalf("unexpected ArchiveUpdated event: %+v", evt)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for ArchiveUpdated audio_unmuted event")
	}

	// Bulk enqueue creates one job per muted archive, and permanent errors do not retry.
	mgr.unmuteLister = &stubUnmuteCandidateLister{
		archives: []db.Archive{
			{ID: bulkID1, Status: db.StatusReady, ActiveCodec: db.CodecAV1, Title: "Stream 1", StartedAt: time.Date(2026, 3, 20, 15, 0, 0, 0, time.UTC)},
			{ID: bulkID2, Status: db.StatusReady, ActiveCodec: db.CodecAV1, Title: "Stream 2", StartedAt: time.Date(2026, 3, 21, 15, 0, 0, 0, time.UTC)},
		},
	}
	bulkBatch, err := mgr.EnqueueUnmuteBatch(ctx, uuid.Nil, "admin_user")
	if err != nil {
		t.Fatalf("EnqueueUnmuteBatch(bulk) failed: %v", err)
	}

	deadline = time.Now().Add(3 * time.Second)
	var bulkJobs []*jobs.Job
	for time.Now().Before(deadline) {
		bulkJobs, _ = repo.ListJobsByBatch(ctx, bulkBatch.ID)
		if len(bulkJobs) == 2 && bulkJobs[0].IsTerminal() && bulkJobs[1].IsTerminal() {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	cancel()
	<-done

	if len(bulkJobs) != 2 {
		t.Fatalf("bulk jobs count = %d, want 2", len(bulkJobs))
	}
	if bulkJobs[0].Status != jobs.StatusCompleted {
		t.Fatalf("bulkJobs[0].Status = %s, want completed", bulkJobs[0].Status)
	}
	if bulkJobs[1].Status != jobs.StatusFailed || bulkJobs[1].ErrorClass == nil || *bulkJobs[1].ErrorClass != jobs.ErrClassPermanent || bulkJobs[1].Attempts != 1 {
		t.Fatalf("bulkJobs[1] = (status=%s errClass=%v attempts=%d), want permanent failure after 1 attempt",
			bulkJobs[1].Status, bulkJobs[1].ErrorClass, bulkJobs[1].Attempts)
	}

	// OnlyIfMuted=true skips immediately without invoking AudioUnmuter when muted_segments is empty.
	unmutedID := uuid.New()
	mgr.archiveReader.(*stubArchiveReader).archives[unmutedID] = &db.Archive{
		ID:          unmutedID,
		Status:      db.StatusReady,
		ActiveCodec: db.CodecAV1,
		Title:       "Unmuted Stream",
	}
	unmuter.mu.Lock()
	callsBefore := len(unmuter.calls)
	unmuter.mu.Unlock()

	skipPayload, err := json.Marshal(UnmuteAudioPayload{ArchiveID: unmutedID, OnlyIfMuted: true})
	if err != nil {
		t.Fatalf("marshal skipPayload: %v", err)
	}
	skipJob := &jobs.Job{
		ID:      uuid.New(),
		JobType: jobs.TypeUnmuteAudio,
		Payload: skipPayload,
	}
	if err := mgr.handleUnmuteAudioJob(context.Background(), skipJob); err != nil {
		t.Fatalf("handleUnmuteAudioJob(OnlyIfMuted on unmuted archive) failed: %v", err)
	}
	unmuter.mu.Lock()
	callsAfter := len(unmuter.calls)
	unmuter.mu.Unlock()
	if callsAfter != callsBefore {
		t.Fatalf("expected AudioUnmuter not to be called for unmuted archive with OnlyIfMuted=true, got %d new calls", callsAfter-callsBefore)
	}
}

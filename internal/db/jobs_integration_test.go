package db_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	sq "github.com/Masterminds/squirrel"
	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
)

func TestPostgres_JobsPGRepoDAGLifecycleAndWakeup(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repo := jobs.NewPGRepo(store)

	arch := createTestArchive(t, store, "DAG Integration Stream", time.Date(2026, 8, 1, 17, 0, 0, 0, time.UTC))

	// 1. Diamond DAG: A -> (B, C) -> D with dedup lock.
	b := jobs.NewBatch("diamond-dag").WithArchiveID(arch.ID).WithCreatedBy("tester")
	hA := b.Add(jobs.TypeReconcileVOD, "A", map[string]string{"step": "a"}).WithPriority(10).WithRetries(2).WithTimeout(60)
	hB := b.Add(jobs.TypeStitchGaps, "B", nil).After(hA)
	hC := b.Add(jobs.TypeImportChat, "C", nil).After(hA)
	b.Add(jobs.TypeTranscodeAV1, "D", nil).After(hB, hC)

	batch, created, err := repo.EnqueueBatchDedupTx(ctx, b.Params(), []string{jobs.TypeReconcileVOD})
	if err != nil || len(created) != 4 {
		t.Fatalf("EnqueueBatchDedupTx = (%v, len=%d, err=%v)", batch, len(created), err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("job_batches").Where(sq.Eq{"id": batch.ID}))
	})

	if _, _, err := repo.EnqueueBatchDedupTx(ctx, b.Params(), []string{jobs.TypeReconcileVOD}); !errors.Is(err, jobs.ErrBatchAlreadyActive) {
		t.Fatalf("duplicate EnqueueBatchDedupTx err = %v, want ErrBatchAlreadyActive", err)
	}
	if active, err := repo.HasActiveArchiveJobs(ctx, arch.ID, jobs.TypeReconcileVOD); err != nil || !active {
		t.Fatalf("HasActiveArchiveJobs = (%v, %v)", active, err)
	}
	if gotBatch, err := repo.GetBatch(ctx, batch.ID); err != nil || gotBatch.Name != "diamond-dag" {
		t.Fatalf("GetBatch = (%+v, %v)", gotBatch, err)
	}
	if summaries, err := repo.ListBatchSummaries(ctx, 10); err != nil || len(summaries) == 0 {
		t.Fatalf("ListBatchSummaries = (%d, %v)", len(summaries), err)
	}
	batchJobs, err := repo.ListJobsByBatch(ctx, batch.ID)
	if err != nil || len(batchJobs) != 4 {
		t.Fatalf("ListJobsByBatch = (len=%d, err=%v)", len(batchJobs), err)
	}
	var foundDDeps int
	for _, bj := range batchJobs {
		if bj.ID == created[3].ID {
			foundDDeps = len(bj.DependsOn)
		}
	}
	if foundDDeps != 2 {
		t.Fatalf("job D DependsOn len = %d, want 2", foundDDeps)
	}
	if recent, err := repo.ListRecentJobs(ctx, 10); err != nil || len(recent) < 4 {
		t.Fatalf("ListRecentJobs = (%d, %v)", len(recent), err)
	}

	// Claim A (B, C, D are blocked so only A is claimable).
	jobA, err := repo.Claim(ctx, "host1:io:1", []string{jobs.TypeReconcileVOD, jobs.TypeStitchGaps})
	if err != nil || jobA == nil || jobA.ID != created[0].ID {
		t.Fatalf("Claim A = (%v, %v)", jobA, err)
	}
	if running, err := repo.CountRunning(ctx); err != nil || running < 1 {
		t.Fatalf("CountRunning = (%d, %v)", running, err)
	}

	// Fencing: wrong worker fails heartbeat, valid worker persists progress JSONB.
	if err := repo.Heartbeat(ctx, jobA.ID, "wrong:io:1", jobA.Attempts, nil); !errors.Is(err, jobs.ErrLeaseLost) {
		t.Fatalf("Heartbeat wrong worker = %v, want ErrLeaseLost", err)
	}
	if err := repo.Heartbeat(ctx, jobA.ID, "host1:io:1", jobA.Attempts, &jobs.JobProgress{Pct: 50, Message: "halfway"}); err != nil {
		t.Fatalf("Heartbeat valid worker: %v", err)
	}
	if gotA, err := repo.GetJob(ctx, jobA.ID); err != nil || gotA.Progress == nil || gotA.Progress.Pct != 50 {
		t.Fatalf("GetJob after Heartbeat = (%+v, %v)", gotA, err)
	}

	// Unclaim returns A to pending with attempts=0, then re-claim works.
	if err := repo.Unclaim(ctx, jobA.ID, "host1:io:1", jobA.Attempts); err != nil {
		t.Fatalf("Unclaim: %v", err)
	}
	jobA, err = repo.Claim(ctx, "host1:io:1", []string{jobs.TypeReconcileVOD})
	if err != nil || jobA == nil || jobA.Attempts != 1 {
		t.Fatalf("Re-Claim A = (%+v, %v)", jobA, err)
	}

	// Complete A -> promotes B and C, keeps D blocked.
	ok, promoted, err := repo.Complete(ctx, jobA.ID, "host1:io:1", jobA.Attempts)
	if err != nil || !ok || len(promoted) != 2 {
		t.Fatalf("Complete A = (ok=%v, promoted=%d, err=%v)", ok, len(promoted), err)
	}
	if st, err := repo.GetJobStatus(ctx, created[3].ID); err != nil || st != jobs.StatusBlocked {
		t.Fatalf("D status after A complete = (%q, %v), want blocked", st, err)
	}

	// Complete B -> D still blocked (C not completed yet).
	jobB, err := repo.Claim(ctx, "host1:io:1", []string{jobs.TypeStitchGaps})
	if err != nil || jobB == nil || jobB.ID != created[1].ID {
		t.Fatalf("Claim B = (%v, %v)", jobB, err)
	}
	if _, promB, err := repo.Complete(ctx, jobB.ID, "host1:io:1", jobB.Attempts); err != nil || len(promB) != 0 {
		t.Fatalf("Complete B promoted = (%d, %v), want 0", len(promB), err)
	}

	// Complete C -> promotes D!
	jobC, err := repo.Claim(ctx, "host1:io:1", []string{jobs.TypeImportChat})
	if err != nil || jobC == nil || jobC.ID != created[2].ID {
		t.Fatalf("Claim C = (%v, %v)", jobC, err)
	}
	if _, promC, err := repo.Complete(ctx, jobC.ID, "host1:io:1", jobC.Attempts); err != nil || len(promC) != 1 || promC[0].ID != created[3].ID {
		t.Fatalf("Complete C promoted = (%+v, %v), want [D]", promC, err)
	}

	// Claim D, Defer -> pending with attempts=0 & nil error & future scheduled_at, then RetryScheduled -> Fail.
	jobD, err := repo.Claim(ctx, "host1:gpu:1", []string{jobs.TypeTranscodeAV1})
	if err != nil || jobD == nil || jobD.ID != created[3].ID {
		t.Fatalf("Claim D = (%v, %v)", jobD, err)
	}
	if err := repo.Defer(ctx, jobD.ID, "host1:gpu:1", jobD.Attempts, time.Now().UTC().Add(-time.Second), &jobs.JobProgress{
		Total:   100,
		Message: "Waiting for single-file scratch slot",
	}); err != nil {
		t.Fatalf("Defer: %v", err)
	}
	deferredD, err := repo.GetJob(ctx, jobD.ID)
	if err != nil {
		t.Fatalf("GetJob deferred D: %v", err)
	}
	if deferredD.Status != jobs.StatusPending || deferredD.Attempts != 0 || deferredD.Error != nil || deferredD.ErrorClass != nil {
		t.Fatalf("deferred D = (%s, attempts=%d, err=%v, class=%v), want (pending, 0, nil, nil)",
			deferredD.Status, deferredD.Attempts, deferredD.Error, deferredD.ErrorClass)
	}
	if deferredD.Progress == nil || deferredD.Progress.Message != "Waiting for single-file scratch slot" {
		t.Fatalf("deferred D progress = %+v, want waiting message", deferredD.Progress)
	}
	jobD, err = repo.Claim(ctx, "host1:gpu:1", []string{jobs.TypeTranscodeAV1})
	if err != nil || jobD == nil || jobD.Attempts != 1 {
		t.Fatalf("Re-Claim after Defer D = (%+v, %v), want attempts=1", jobD, err)
	}
	if err := repo.RetryScheduled(ctx, jobD.ID, "host1:gpu:1", jobD.Attempts, "temp gpu busy", time.Now().UTC().Add(-time.Second)); err != nil {
		t.Fatalf("RetryScheduled: %v", err)
	}
	jobD, err = repo.Claim(ctx, "host1:gpu:1", []string{jobs.TypeTranscodeAV1})
	if err != nil || jobD == nil || jobD.Attempts != 2 {
		t.Fatalf("Re-Claim D = (%+v, %v)", jobD, err)
	}
	if _, err := repo.Fail(ctx, jobD.ID, "host1:gpu:1", jobD.Attempts, jobs.ErrClassPermanent, "fatal"); err != nil {
		t.Fatalf("Fail D: %v", err)
	}
	// RetryJob resets failed D back to pending (all deps A,B,C completed).
	retriedD, revivedD, err := repo.RetryJob(ctx, jobD.ID)
	if err != nil || retriedD.Status != jobs.StatusPending || retriedD.Attempts != 0 || len(revivedD) != 0 {
		t.Fatalf("RetryJob D = (%+v, %d revived, %v)", retriedD, len(revivedD), err)
	}
	// CancelBatch cancels remaining pending D.
	if cancelledJobs, err := repo.CancelBatch(ctx, batch.ID); err != nil || len(cancelledJobs) != 1 {
		t.Fatalf("CancelBatch = (%d, %v), want 1", len(cancelledJobs), err)
	}

	// 2. Cascading Fail & RetryBatch & Cascading CancelJob on chain X -> Y -> Z.
	b2 := jobs.NewBatch("cascade-chain").WithArchiveID(arch.ID)
	hX := b2.Add(jobs.TypeReconcileVOD, "X", nil).WithRetries(1)
	hY := b2.Add(jobs.TypeStitchGaps, "Y", nil).After(hX)
	b2.Add(jobs.TypeTranscodeAV1, "Z", nil).After(hY)

	batch2, chain, err := repo.EnqueueBatchTx(ctx, b2.Params())
	if err != nil {
		t.Fatalf("EnqueueBatchTx chain: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("job_batches").Where(sq.Eq{"id": batch2.ID}))
	})
	jobX, err := repo.Claim(ctx, "host2:io:1", []string{jobs.TypeReconcileVOD})
	if err != nil || jobX == nil || jobX.ID != chain[0].ID {
		t.Fatalf("Claim X = (%v, %v)", jobX, err)
	}
	cascFail, err := repo.Fail(ctx, jobX.ID, "host2:io:1", jobX.Attempts, jobs.ErrClassPermanent, "x failed")
	if err != nil || len(cascFail) != 2 {
		t.Fatalf("Fail X cascaded = (%d, %v), want 2", len(cascFail), err)
	}
	// RetryBatch resets X -> pending and Y, Z -> blocked!
	retriedBatch, err := repo.RetryBatch(ctx, batch2.ID)
	if err != nil || len(retriedBatch) != 3 {
		t.Fatalf("RetryBatch = (%d, %v), want 3", len(retriedBatch), err)
	}
	if stX, _ := repo.GetJobStatus(ctx, chain[0].ID); stX != jobs.StatusPending {
		t.Fatalf("X after RetryBatch = %q, want pending", stX)
	}
	if stY, _ := repo.GetJobStatus(ctx, chain[1].ID); stY != jobs.StatusBlocked {
		t.Fatalf("Y after RetryBatch = %q, want blocked", stY)
	}
	// CancelJob on X cascades cancellation to Y and Z.
	cancelled, cascCancel, err := repo.CancelJob(ctx, chain[0].ID)
	if err != nil || cancelled == nil || len(cascCancel) != 2 {
		t.Fatalf("CancelJob X = (cancelled=%v, casc=%d, err=%v)", cancelled != nil, len(cascCancel), err)
	}

	// 3. ResetOrphanedJobs scoped by worker prefix & ReapStale (retry vs exhausted cascade).
	orphan, err := repo.CreateJob(ctx, &jobs.CreateJobParams{JobType: jobs.TypeGenerateSprites, MaxRetries: 2}, nil)
	if err != nil {
		t.Fatalf("CreateJob orphan: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("jobs").Where(sq.Eq{"id": orphan.ID}))
	})
	if _, err := repo.Claim(ctx, "orphanHost:cpu:1", []string{jobs.TypeGenerateSprites}); err != nil {
		t.Fatalf("Claim orphan: %v", err)
	}
	if n, err := repo.ResetOrphanedJobs(ctx, "orphanHost"); err != nil || n != 1 {
		t.Fatalf("ResetOrphanedJobs = (%d, %v), want 1", n, err)
	}
	if _, err := repo.Claim(ctx, "staleHost:cpu:1", []string{jobs.TypeGenerateSprites}); err != nil {
		t.Fatalf("Claim stale: %v", err)
	}
	if _, err := store.Exec(ctx, db.Psql.Update("jobs").Set("lease_expires_at", sq.Expr("NOW() - interval '10 seconds'")).Where(sq.Eq{"id": orphan.ID})); err != nil {
		t.Fatalf("expire lease: %v", err)
	}
	if reaped, err := repo.ReapStale(ctx); err != nil || reaped.TotalReaped() < 1 {
		t.Fatalf("ReapStale = (%+v, %v), want >= 1", reaped, err)
	}
	if afterReap, err := repo.GetJob(ctx, orphan.ID); err != nil || afterReap.Status != jobs.StatusPending {
		t.Fatalf("after ReapStale = (%+v, %v), want pending", afterReap, err)
	}
	_, _, _ = repo.CancelJob(ctx, orphan.ID)

	// 4. End-to-end Pool + PostgreSQL LISTEN jobs_wakeup trigger.
	pool := jobs.NewPool(repo, nil, nil, jobs.PoolConfig{
		PollInterval:   10 * time.Second,
		ReapInterval:   10 * time.Second,
		WorkerPrefix:   "pgpool",
		WakeupListener: store,
	})
	pool.AddLane("wake_lane", 1, jobs.TypeExtractLinks)
	var executed atomic.Bool
	execDone := make(chan struct{})
	pool.Handle(jobs.TypeExtractLinks, func(ctx context.Context, j *jobs.Job) error {
		executed.Store(true)
		close(execDone)
		return nil
	})

	poolCtx, poolCancel := context.WithCancel(ctx)
	poolExit := make(chan struct{})
	go func() {
		defer close(poolExit)
		pool.Run(poolCtx)
	}()

	// Brief pause so LISTEN jobs_wakeup is active before INSERT trigger fires.
	time.Sleep(150 * time.Millisecond)
	wakeJob, err := repo.CreateJob(ctx, &jobs.CreateJobParams{JobType: jobs.TypeExtractLinks, Label: "trigger wakeup"}, nil)
	if err != nil {
		poolCancel()
		<-poolExit
		t.Fatalf("CreateJob wakeup: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("jobs").Where(sq.Eq{"id": wakeJob.ID}))
	})

	select {
	case <-execDone:
	case <-time.After(3 * time.Second):
		poolCancel()
		<-poolExit
		t.Fatal("PostgreSQL LISTEN jobs_wakeup trigger did not wake Pool worker")
	}
	poolCancel()
	<-poolExit
	if !executed.Load() {
		t.Fatal("expected wakeup job handler to run")
	}
}

func TestPostgres_JobsOrderingRetryReviveAndCancelHook(t *testing.T) {
	store := openTestStore(t)
	ctx := context.Background()
	repo := jobs.NewPGRepo(store)
	svc := jobs.NewService(repo, nil)

	// 1. Insertion order is preserved across a multi-job batch in a single transaction,
	//    and RetryJob revives transitive cascaded "upstream job failed" descendants back to blocked.
	b := jobs.NewBatch("Per-VOD Backfill Order").WithCreatedBy("admin")
	j0 := b.Add(jobs.TypeDownloadVOD, "2026-02-10 — Stream A", nil).WithRetries(1)
	j1 := b.Add(jobs.TypeImportChat, "2026-02-10 — Stream A", nil).After(j0)
	j2 := b.Add(jobs.TypeGenerateSprites, "2026-02-10 — Stream A", nil).After(j0)
	j3 := b.Add(jobs.TypeTranscodeAV1, "2026-02-10 — Stream A", nil).After(j2)
	j4 := b.Add(jobs.TypeExtractLinks, "2026-02-10 — Stream A", nil).After(j0)

	batch, created, err := repo.EnqueueBatchTx(ctx, b.Params())
	if err != nil {
		t.Fatalf("EnqueueBatchTx: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("job_batches").Where(sq.Eq{"id": batch.ID}))
	})
	_ = j1
	_ = j3
	_ = j4

	listed, err := repo.ListJobsByBatch(ctx, batch.ID)
	if err != nil {
		t.Fatalf("ListJobsByBatch: %v", err)
	}
	if len(listed) != len(created) {
		t.Fatalf("listed = %d, want %d", len(listed), len(created))
	}
	for i := range created {
		if listed[i].ID != created[i].ID {
			t.Fatalf("ListJobsByBatch order mismatch at %d: got %s (%s), want %s (%s)",
				i, listed[i].ID, listed[i].JobType, created[i].ID, created[i].JobType)
		}
	}

	// Claim and permanently fail download_vod -> cascades failure to all 4 descendants.
	claimed, err := repo.Claim(ctx, "test:vod_download:1", []string{jobs.TypeDownloadVOD})
	if err != nil || claimed == nil || claimed.ID != created[0].ID {
		t.Fatalf("Claim download_vod = (%+v, %v), want %s", claimed, err, created[0].ID)
	}
	cascaded, err := repo.Fail(ctx, claimed.ID, "test:vod_download:1", claimed.Attempts, jobs.ErrClassPermanent, "404 not found")
	if err != nil || len(cascaded) != 4 {
		t.Fatalf("Fail = (%d cascaded, %v), want 4", len(cascaded), err)
	}

	// Retrying ONLY download_vod must revive all 4 cascaded descendants back to blocked.
	if _, revived, err := repo.RetryJob(ctx, created[0].ID); err != nil || len(revived) != 4 {
		t.Fatalf("RetryJob download_vod = (%d revived, %v), want 4", len(revived), err)
	}
	afterRetry, err := repo.ListJobsByBatch(ctx, batch.ID)
	if err != nil {
		t.Fatalf("ListJobsByBatch after RetryJob: %v", err)
	}
	if afterRetry[0].Status != jobs.StatusPending {
		t.Fatalf("download_vod after RetryJob = %q, want pending", afterRetry[0].Status)
	}
	for i := 1; i < len(afterRetry); i++ {
		if afterRetry[i].Status != jobs.StatusBlocked || afterRetry[i].Error != nil {
			t.Fatalf("descendant[%d] (%s) after RetryJob = (status=%q, err=%v), want (blocked, nil)",
				i, afterRetry[i].JobType, afterRetry[i].Status, afterRetry[i].Error)
		}
	}

	// 2. Service.SetCancelHook fires on CancelJob and CancelBatch, cleaning up empty importing stubs.
	stub1, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		Source:      db.SourceExternalImport,
		Status:      db.StatusImporting,
		ActiveCodec: db.CodecH264,
		Title:       "Cancel Hook Stub 1",
		Width:       1920,
		Height:      1080,
		FPS:         60,
		StartedAt:   time.Date(2024, 5, 1, 17, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreateArchive stub1: %v", err)
	}
	stub2, err := store.CreateArchive(ctx, db.CreateArchiveParams{
		Source:      db.SourceExternalImport,
		Status:      db.StatusImporting,
		ActiveCodec: db.CodecH264,
		Title:       "Cancel Hook Stub 2",
		Width:       1920,
		Height:      1080,
		FPS:         60,
		StartedAt:   time.Date(2024, 5, 2, 17, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("CreateArchive stub2: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("archives").Where("id = ANY(?)", []uuid.UUID{stub1.ID, stub2.ID}))
	})

	svc.SetCancelHook(func(hCtx context.Context, cancelled []*jobs.Job) {
		for _, j := range cancelled {
			if j.JobType == jobs.TypeDownloadVOD && j.ArchiveID != nil {
				_, _ = store.DeleteEmptyImportingArchive(hCtx, *j.ArchiveID)
			}
		}
	})

	b2 := jobs.NewBatch("Cancel Hook Batch").WithCreatedBy("admin")
	d1 := b2.Add(jobs.TypeDownloadVOD, "VOD 1", nil).WithArchiveID(stub1.ID)
	b2.Add(jobs.TypeImportChat, "VOD 1", nil).WithArchiveID(stub1.ID).After(d1)
	d2 := b2.Add(jobs.TypeDownloadVOD, "VOD 2", nil).WithArchiveID(stub2.ID)
	b2.Add(jobs.TypeImportChat, "VOD 2", nil).WithArchiveID(stub2.ID).After(d2)

	batch2, created2, err := svc.EnqueueBatch(ctx, b2.Params())
	if err != nil {
		t.Fatalf("EnqueueBatch cancel hook: %v", err)
	}
	t.Cleanup(func() {
		_, _ = store.Exec(context.Background(), db.Psql.Delete("job_batches").Where(sq.Eq{"id": batch2.ID}))
	})

	// CancelJob on VOD 1 removes stub1 while leaving stub2 intact.
	if cancelled, err := svc.CancelJob(ctx, created2[0].ID); err != nil || !cancelled {
		t.Fatalf("CancelJob VOD 1 = (%v, %v)", cancelled, err)
	}
	if _, err := store.GetArchiveByID(ctx, stub1.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("stub1 should have been deleted by cancel hook, got err=%v", err)
	}
	if _, err := store.GetArchiveByID(ctx, stub2.ID); err != nil {
		t.Fatalf("stub2 should still exist before CancelBatch, got err=%v", err)
	}

	// CancelBatch removes stub2 as well.
	if n, err := svc.CancelBatch(ctx, batch2.ID); err != nil || n != 2 {
		t.Fatalf("CancelBatch = (%d, %v), want 2", n, err)
	}
	if _, err := store.GetArchiveByID(ctx, stub2.ID); !errors.Is(err, db.ErrNotFound) {
		t.Fatalf("stub2 should have been deleted by CancelBatch hook, got err=%v", err)
	}
}

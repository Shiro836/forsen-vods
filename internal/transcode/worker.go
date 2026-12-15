package transcode

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	workerPollInterval = 5 * time.Second
	shutdownDBTimeout  = 5 * time.Second
	maxErrorMessageLen = 2000
)

// Worker executes post-stream sprite generation and chapter-adaptive SVT-AV1 transcoding.
type Worker struct {
	cfg      config.Config
	store    *db.Store
	storage  *storage.Client
	quota    *storage.QuotaGuard
	logger   *slog.Logger
	notifyCh chan struct{}
	running  atomic.Int32
	eventBus atomic.Pointer[events.Bus]
}

// NewWorker constructs a transcode Worker with all required dependencies.
func NewWorker(
	cfg config.Config,
	store *db.Store,
	storageClient *storage.Client,
	quota *storage.QuotaGuard,
	logger *slog.Logger,
) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{
		cfg:      cfg,
		store:    store,
		storage:  storageClient,
		quota:    quota,
		logger:   logger.With("component", "transcode"),
		notifyCh: make(chan struct{}, 1),
	}
}

// SetEventBus configures the optional in-process event bus for archive update notifications.
func (w *Worker) SetEventBus(bus *events.Bus) {
	w.eventBus.Store(bus)
}

func (w *Worker) publishArchiveUpdated(archiveID uuid.UUID, data map[string]any) {
	bus := w.eventBus.Load()
	if bus == nil {
		return
	}
	payload := make(map[string]any, len(data)+1)
	for k, v := range data {
		payload[k] = v
	}
	payload["archive_id"] = archiveID
	bus.Publish(events.TopicArchives, events.Event{
		Type:  events.ArchiveUpdated,
		Scope: map[string]string{"archive_id": archiveID.String()},
		Data:  payload,
	})
}

// Notify wakes the background polling loop immediately when a new transcode job is enqueued.
func (w *Worker) Notify() {
	select {
	case w.notifyCh <- struct{}{}:
	default:
	}
}

// RunningCount returns the number of currently executing transcode jobs in this worker.
func (w *Worker) RunningCount() int {
	return int(w.running.Load())
}

// Run starts the background transcode queue loop. It claims one queued job at a time,
// polls every 5 seconds (or immediately on Notify), and exits cleanly on ctx cancellation
// after returning any interrupted job back to 'queued'.
func (w *Worker) Run(ctx context.Context) error {
	if !w.cfg.TranscodeEnabled {
		w.logger.Info("transcode worker disabled via configuration")
		return nil
	}

	w.logger.Info("transcode worker started",
		"poll_interval", workerPollInterval,
		"workers", w.cfg.TranscodeWorkers,
		"preset", w.cfg.SVTAV1Preset,
	)

	ticker := time.NewTicker(workerPollInterval)
	defer ticker.Stop()

	for {
		// Drain all immediately available queued jobs before sleeping.
		for {
			if ctx.Err() != nil {
				w.logger.Info("transcode worker shutting down")
				return nil
			}

			job, err := w.store.ClaimNextTranscodeJob(ctx)
			if err != nil {
				if errors.Is(err, db.ErrNotFound) {
					break
				}
				if ctx.Err() != nil {
					w.logger.Info("transcode worker shutting down")
					return nil
				}
				w.logger.Error("failed to claim next transcode job", "err", err)
				break
			}

			w.handleClaimedJob(ctx, job)
		}

		select {
		case <-ctx.Done():
			w.logger.Info("transcode worker shutting down")
			return nil
		case <-w.notifyCh:
		case <-ticker.C:
		}
	}
}

// RunSpritesJob is the DAG job entrypoint for generating hover-scrubbing WebP sprite
// sheets and thumbs.vtt for an archive. It is idempotent when sprites already exist,
// reports live sheet progress through jobs.HeartbeatFromContext, and emits
// events.ArchiveUpdated on completion.
func (w *Worker) RunSpritesJob(ctx context.Context, archiveID uuid.UUID) error {
	hb, hasHB := jobs.HeartbeatFromContext(ctx)
	reportHB := func(current, total, pct int, msg string) {
		if !hasHB {
			return
		}
		if pct < 0 {
			pct = 0
		}
		if pct > 100 {
			pct = 100
		}
		if err := hb(&jobs.JobProgress{
			Current: current,
			Total:   total,
			Pct:     pct,
			Message: msg,
		}); err != nil && ctx.Err() == nil {
			w.logger.Warn("failed to report sprite DAG job heartbeat", "archive_id", archiveID, "err", err)
		}
	}

	archive, err := w.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s not found: %w", archiveID, err))
		}
		return fmt.Errorf("transcode: load archive %s: %w", archiveID, err)
	}

	if archive.ThumbsVTTKey != "" {
		reportHB(1, 1, 100, "Hover sprites already exist")
		return nil
	}

	segIdxKey := sourceSegmentIndexKey(archive)
	if segIdxKey == "" {
		return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s has no source segment_index_key", archive.ID))
	}

	segIdx, err := w.storage.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return fmt.Errorf("transcode: load segment index %q: %w", segIdxKey, err)
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s has empty segment index", archive.ID))
	}

	w.running.Add(1)
	defer w.running.Add(-1)

	var lastTotal atomic.Int64
	vttKey, err := w.GenerateSpritesWithProgress(ctx, archive, segIdx, func(done, total int, msg string) {
		if total > 0 {
			lastTotal.Store(int64(total))
		}
		pct := 0
		if total > 0 {
			pct = (done * 100) / total
		}
		if pct > 99 {
			pct = 99
		}
		reportHB(done, total, pct, msg)
	})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return classifyTranscodeError(err)
	}

	totalSheets := int(lastTotal.Load())
	if totalSheets <= 0 {
		totalSheets = 1
	}
	reportHB(totalSheets, totalSheets, 100, "Hover sprites ready")
	w.publishArchiveUpdated(archiveID, map[string]any{
		"thumbs_vtt_key": vttKey,
		"reason":         "sprites_generated",
	})
	return nil
}

// RunTranscodeAV1Job is the DAG job entrypoint for chapter-adaptive 1080p60 AV1 CMAF
// transcoding and atomic promotion. It creates/links a transcode_jobs row so legacy
// stats (avg_vmaf, output_bytes) and PromoteAV1 stay intact, reports live chunk/stage
// progress via jobs.HeartbeatFromContext, classifies permanent failures, and emits
// events.ArchiveUpdated upon promotion.
func (w *Worker) RunTranscodeAV1Job(ctx context.Context, archiveID uuid.UUID) error {
	hb, hasHB := jobs.HeartbeatFromContext(ctx)
	reportHB := func(current, total, pct int, msg string) {
		if !hasHB {
			return
		}
		if pct < 0 {
			pct = 0
		}
		if pct > 100 {
			pct = 100
		}
		if err := hb(&jobs.JobProgress{
			Current: current,
			Total:   total,
			Pct:     pct,
			Message: msg,
		}); err != nil && ctx.Err() == nil {
			w.logger.Warn("failed to report AV1 DAG job heartbeat", "archive_id", archiveID, "err", err)
		}
	}

	archive, err := w.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s not found: %w", archiveID, err))
		}
		return fmt.Errorf("transcode: load archive %s: %w", archiveID, err)
	}

	if archive.ActiveCodec == db.CodecAV1 && archive.Status == db.StatusReady {
		reportHB(1, 1, 100, "Already promoted to AV1")
		return nil
	}
	if archive.Status == db.StatusRecording {
		return jobs.NewTransientError(fmt.Errorf("transcode: archive %s is currently recording; wait until finalized", archiveID))
	}
	if archive.H264DeletedAt != nil {
		return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s H.264 source segments were deleted", archiveID))
	}
	if archive.Height < MinArchivalHeight {
		return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s violates 1080p source invariant (height=%d)", archiveID, archive.Height))
	}

	segIdxKey := sourceSegmentIndexKey(archive)
	if segIdxKey == "" {
		return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s has no source segment_index_key", archive.ID))
	}

	segIdx, err := w.storage.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return fmt.Errorf("transcode: load segment index %q: %w", segIdxKey, err)
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s has empty segment index", archive.ID))
	}

	chapters, err := w.store.ListChapters(ctx, archive.ID)
	if err != nil {
		return fmt.Errorf("transcode: load chapters for archive %s: %w", archive.ID, err)
	}

	job, err := w.createAndClaimDirectJob(ctx, archive)
	if err != nil {
		return fmt.Errorf("transcode: claim direct job for archive %s: %w", archiveID, err)
	}

	w.running.Add(1)
	defer w.running.Add(-1)

	if err := w.TranscodeArchiveAV1(ctx, job, archive, segIdx, chapters); err != nil {
		if ctx.Err() != nil {
			w.abortDirectJobForRetry(job, "interrupted by shutdown or cancellation")
			return ctx.Err()
		}
		w.markJobFailed(job, err)
		return classifyTranscodeError(err)
	}
	return nil
}

// ProcessArchive runs Stage 1 (WebP sprites if missing) and Stage 2/3 (SVT-AV1 + CMAF + promotion)
// synchronously for a single archive, backing the `forsen-vods transcode --archive-id <id>` CLI command.
func (w *Worker) ProcessArchive(ctx context.Context, archiveID uuid.UUID) error {
	archive, err := w.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return fmt.Errorf("transcode: load archive %s: %w", archiveID, err)
	}
	if archive.Status == db.StatusRecording {
		return fmt.Errorf("transcode: archive %s is currently recording; wait until finalized", archiveID)
	}

	job, err := w.createAndClaimDirectJob(ctx, archive)
	if err != nil {
		return fmt.Errorf("transcode: claim direct job for archive %s: %w", archiveID, err)
	}

	w.running.Add(1)
	defer w.running.Add(-1)

	err = w.executeJob(ctx, job)
	if err != nil {
		if ctx.Err() != nil {
			w.requeueInterruptedJob(job)
			return ctx.Err()
		}
		w.markJobFailed(job, err)
		return err
	}
	return nil
}

func (w *Worker) handleClaimedJob(ctx context.Context, job *db.TranscodeJob) {
	w.running.Add(1)
	defer w.running.Add(-1)

	if err := w.executeJob(ctx, job); err != nil {
		if ctx.Err() != nil {
			w.logger.Warn("transcode job interrupted by shutdown; requeueing for clean resume",
				"job_id", job.ID,
				"archive_id", job.ArchiveID,
			)
			w.requeueInterruptedJob(job)
			return
		}
		w.logger.Error("transcode job failed",
			"job_id", job.ID,
			"archive_id", job.ArchiveID,
			"err", err,
		)
		w.markJobFailed(job, err)
	}
}

func (w *Worker) executeJob(ctx context.Context, job *db.TranscodeJob) error {
	archive, err := w.store.GetArchiveByID(ctx, job.ArchiveID)
	if err != nil {
		return fmt.Errorf("load archive %s: %w", job.ArchiveID, err)
	}

	segIdxKey := sourceSegmentIndexKey(archive)
	if segIdxKey == "" {
		return fmt.Errorf("archive %s has no source segment_index_key", archive.ID)
	}

	segIdx, err := w.storage.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return fmt.Errorf("load segment index %q: %w", segIdxKey, err)
	}

	chapters, err := w.store.ListChapters(ctx, archive.ID)
	if err != nil {
		return fmt.Errorf("load chapters for archive %s: %w", archive.ID, err)
	}

	// Stage 1: Generate hover-scrubbing WebP sprites & thumbs.vtt if not yet generated.
	if archive.ThumbsVTTKey == "" {
		vttKey, err := w.GenerateSprites(ctx, archive, segIdx, func(done, total int) {
			pct := int16(1)
			if total > 0 {
				pct = int16(1 + (done*9)/total)
			}
			_ = w.store.UpdateTranscodeProgress(ctx, job.ID, total, done, pct)
		})
		if err != nil {
			return fmt.Errorf("stage 1 sprites: %w", err)
		}
		archive.ThumbsVTTKey = vttKey
	}

	// Stage 2 & 3: Chapter-adaptive SVT-AV1 transcode, CMAF fMP4 packaging, verification, and atomic promotion.
	if err := w.TranscodeArchiveAV1(ctx, job, archive, segIdx, chapters); err != nil {
		return fmt.Errorf("stage 2/3 svt-av1: %w", err)
	}

	return nil
}

func sourceSegmentIndexKey(archive *db.Archive) string {
	if archive == nil {
		return ""
	}
	// Prefer raw source H.264 segments.json when still retained so retries never re-encode AV1.
	if archive.HLSH264Key != "" && archive.H264DeletedAt == nil {
		return fmt.Sprintf("archives/%s/h264/segments.json", archive.ID)
	}
	return archive.SegmentIndexKey
}

func (w *Worker) createAndClaimDirectJob(ctx context.Context, archive *db.Archive) (*db.TranscodeJob, error) {
	tx, err := w.store.Pool().Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	preset := w.cfg.SVTAV1Preset
	if preset <= 0 {
		preset = 5
	}

	var j db.TranscodeJob
	err = tx.QueryRow(ctx, `
		INSERT INTO transcode_jobs (archive_id, status, codec, preset, input_bytes, started_at)
		VALUES ($1, 'running', 'av1', $2, $3, NOW())
		RETURNING id, archive_id, status, codec, preset, progress_pct,
		          chunks_total, chunks_done, avg_vmaf, input_bytes, output_bytes,
		          started_at, finished_at, error_message, created_at
	`, archive.ID, preset, archive.SourceSizeBytes).Scan(
		&j.ID, &j.ArchiveID, &j.Status, &j.Codec, &j.Preset, &j.ProgressPct,
		&j.ChunksTotal, &j.ChunksDone, &j.AvgVMAF, &j.InputBytes, &j.OutputBytes,
		&j.StartedAt, &j.FinishedAt, &j.ErrorMessage, &j.CreatedAt,
	)
	if err != nil {
		return nil, fmt.Errorf("insert running transcode job: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		UPDATE archives
		SET status = 'transcoding',
		    error_message = '',
		    updated_at = NOW()
		WHERE id = $1
	`, archive.ID); err != nil {
		return nil, fmt.Errorf("mark archive transcoding: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("commit tx: %w", err)
	}
	return &j, nil
}

func (w *Worker) requeueInterruptedJob(job *db.TranscodeJob) {
	if job == nil {
		return
	}
	requeueCtx, cancel := context.WithTimeout(context.Background(), shutdownDBTimeout)
	defer cancel()

	tx, err := w.store.Pool().Begin(requeueCtx)
	if err != nil {
		w.logger.Error("failed to begin tx to requeue interrupted transcode job", "job_id", job.ID, "err", err)
		return
	}
	defer func() { _ = tx.Rollback(requeueCtx) }()

	if _, err := tx.Exec(requeueCtx, `
		UPDATE transcode_jobs
		SET status = 'queued',
		    started_at = NULL,
		    progress_pct = 0,
		    chunks_done = 0,
		    error_message = ''
		WHERE id = $1 AND status = 'running'
	`, job.ID); err != nil {
		w.logger.Error("failed to reset interrupted transcode job to queued", "job_id", job.ID, "err", err)
		return
	}

	if _, err := tx.Exec(requeueCtx, `
		UPDATE archives
		SET status = 'recorded',
		    updated_at = NOW()
		WHERE id = $1 AND status = 'transcoding'
	`, job.ArchiveID); err != nil {
		w.logger.Error("failed to reset interrupted archive to recorded", "archive_id", job.ArchiveID, "err", err)
		return
	}

	if err := tx.Commit(requeueCtx); err != nil {
		w.logger.Error("failed to commit requeue tx for interrupted transcode job", "job_id", job.ID, "err", err)
	}
}

func (w *Worker) abortDirectJobForRetry(job *db.TranscodeJob, reason string) {
	if job == nil {
		return
	}
	abortCtx, cancel := context.WithTimeout(context.Background(), shutdownDBTimeout)
	defer cancel()

	tx, err := w.store.Pool().Begin(abortCtx)
	if err != nil {
		w.logger.Error("failed to begin tx to abort interrupted DAG transcode job", "job_id", job.ID, "err", err)
		return
	}
	defer func() { _ = tx.Rollback(abortCtx) }()

	if _, err := tx.Exec(abortCtx, `
		UPDATE transcode_jobs
		SET status = 'failed',
		    finished_at = NOW(),
		    error_message = $2
		WHERE id = $1 AND status = 'running'
	`, job.ID, truncateError(reason, maxErrorMessageLen)); err != nil {
		w.logger.Error("failed to mark interrupted DAG transcode_jobs row", "job_id", job.ID, "err", err)
		return
	}

	if _, err := tx.Exec(abortCtx, `
		UPDATE archives
		SET status = 'recorded',
		    updated_at = NOW()
		WHERE id = $1 AND status = 'transcoding'
	`, job.ArchiveID); err != nil {
		w.logger.Error("failed to reset interrupted archive to recorded", "archive_id", job.ArchiveID, "err", err)
		return
	}

	if err := tx.Commit(abortCtx); err != nil {
		w.logger.Error("failed to commit abort tx for interrupted DAG transcode job", "job_id", job.ID, "err", err)
	}
}

func classifyTranscodeError(err error) error {
	if err == nil || jobs.IsPermanent(err) || jobs.IsTransient(err) {
		return err
	}
	if errors.Is(err, db.ErrNotFound) {
		return jobs.NewPermanentError(err)
	}
	msg := err.Error()
	if strings.Contains(msg, "violates 1080p source invariant") ||
		strings.Contains(msg, "empty segment index") ||
		strings.Contains(msg, "segment index is empty") ||
		strings.Contains(msg, "missing init_key") ||
		strings.Contains(msg, "invalid total duration") ||
		strings.Contains(msg, "produced zero chunks") ||
		strings.Contains(msg, "no source segment_index_key") {
		return jobs.NewPermanentError(err)
	}
	return err
}

func (w *Worker) markJobFailed(job *db.TranscodeJob, jobErr error) {
	if job == nil {
		return
	}
	failCtx, cancel := context.WithTimeout(context.Background(), shutdownDBTimeout)
	defer cancel()

	msg := truncateError(jobErr.Error(), maxErrorMessageLen)
	if err := w.store.FailTranscodeJob(failCtx, job.ID, msg); err != nil {
		w.logger.Error("failed to persist transcode failure state",
			"job_id", job.ID,
			"archive_id", job.ArchiveID,
			"err", err,
		)
	}
}

func truncateError(msg string, maxLen int) string {
	if maxLen <= 0 || len(msg) <= maxLen {
		return msg
	}
	return msg[:maxLen]
}

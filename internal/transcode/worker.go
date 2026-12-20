package transcode

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	shutdownDBTimeout  = 5 * time.Second
	maxErrorMessageLen = 2000
)

// WorkerStore defines the narrow DB persistence methods required by Worker,
// satisfied by *db.Store and cleanly mockable in unit tests.
type WorkerStore interface {
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	ListChapters(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error)
	UpdateArchiveThumbs(ctx context.Context, id uuid.UUID, thumbsVTTKey string) error
	MarkArchiveTranscoding(ctx context.Context, id uuid.UUID) error
	MarkArchiveRecordedForRetry(ctx context.Context, id uuid.UUID) error
	MarkArchiveFailed(ctx context.Context, id uuid.UUID, errMsg string) error
	PromoteAV1(ctx context.Context, params db.PromoteAV1Params) error
}

type workerStore = WorkerStore

// Worker executes post-stream WebP sprite generation and chapter-adaptive AV1 transcoding
// invoked by the unified DAG job pool and the `forsen-vods transcode` CLI command.
type Worker struct {
	cfg           config.Config
	store         WorkerStore
	storage       *storage.Client
	quota         *storage.QuotaGuard
	logger        *slog.Logger
	running       atomic.Int32
	eventBus      atomic.Pointer[events.Bus]
	attemptInfoFn func(context.Context) (jobs.AttemptInfo, bool)
}

// NewWorker constructs a transcode Worker with all required dependencies.
func NewWorker(
	cfg config.Config,
	store WorkerStore,
	storageClient *storage.Client,
	quota *storage.QuotaGuard,
	logger *slog.Logger,
) *Worker {
	if logger == nil {
		logger = slog.Default()
	}
	return &Worker{
		cfg:           cfg,
		store:         store,
		storage:       storageClient,
		quota:         quota,
		logger:        logger.With("component", "transcode"),
		attemptInfoFn: jobs.AttemptInfoFromContext,
	}
}

// SetEventBus configures the optional in-process event bus for archive update notifications.
func (w *Worker) SetEventBus(bus *events.Bus) {
	w.eventBus.Store(bus)
}

// JobRunner is the narrow interface satisfied by *Worker for DAG job registration.
type JobRunner interface {
	RunSpritesJob(ctx context.Context, archiveID uuid.UUID) error
	RunTranscodeAV1Job(ctx context.Context, archiveID uuid.UUID) error
}

// RegisterJobHandlers registers generate_sprites and transcode_av1 handlers on pool.
func (w *Worker) RegisterJobHandlers(pool *jobs.Pool) {
	RegisterJobHandlers(pool, w)
}

// RegisterJobHandlers registers generate_sprites and transcode_av1 handlers on pool.
func RegisterJobHandlers(pool *jobs.Pool, runner JobRunner) {
	if pool == nil {
		return
	}
	type archivePayload struct {
		ArchiveID uuid.UUID `json:"archive_id"`
	}
	pool.Handle(jobs.TypeGenerateSprites, func(ctx context.Context, job *jobs.Job) error {
		var payload archivePayload
		if err := job.DecodePayload(&payload); err != nil {
			return jobs.NewPermanentError(err)
		}
		if payload.ArchiveID == uuid.Nil {
			return jobs.NewPermanentError(errors.New("transcode: generate_sprites payload missing archive_id"))
		}
		if runner == nil {
			return jobs.NewPermanentError(errors.New("transcode: transcode worker is not configured"))
		}
		return runner.RunSpritesJob(ctx, payload.ArchiveID)
	})
	pool.Handle(jobs.TypeTranscodeAV1, func(ctx context.Context, job *jobs.Job) error {
		var payload archivePayload
		if err := job.DecodePayload(&payload); err != nil {
			return jobs.NewPermanentError(err)
		}
		if payload.ArchiveID == uuid.Nil {
			return jobs.NewPermanentError(errors.New("transcode: transcode_av1 payload missing archive_id"))
		}
		if runner == nil {
			return jobs.NewPermanentError(errors.New("transcode: transcode worker is not configured"))
		}
		return runner.RunTranscodeAV1Job(ctx, payload.ArchiveID)
	})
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

// RunningCount returns the number of currently executing sprite/transcode tasks in this worker.
func (w *Worker) RunningCount() int {
	return int(w.running.Load())
}

// RunSpritesJob is the DAG job entrypoint for generating hover-scrubbing WebP sprite
// sheets, poster.webp, and thumbs.vtt for an archive. It is idempotent when sprites already
// exist, reports live sheet progress through jobs.HeartbeatFromContext, and emits
// events.ArchiveUpdated on completion.
func (w *Worker) RunSpritesJob(ctx context.Context, archiveID uuid.UUID) error {
	hb, hasHB := jobs.HeartbeatFromContext(ctx)
	reportHB := func(current, total, pct int, msg string) {
		if !hasHB {
			return
		}
		pct = max(0, min(100, pct))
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
		return jobs.NewPermanentError(fmt.Errorf("%w: archive %s", ErrMissingSegmentIndexKey, archive.ID))
	}

	segIdx, err := w.storage.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return classifyTranscodeError(fmt.Errorf("transcode: load segment index %q: %w", segIdxKey, err))
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return jobs.NewPermanentError(fmt.Errorf("%w: archive %s", ErrEmptySegmentIndex, archive.ID))
	}

	w.running.Add(1)
	defer w.running.Add(-1)

	spritesStart := time.Now()
	var lastTotal atomic.Int64
	vttKey, err := w.GenerateSpritesWithProgress(ctx, archive, segIdx, func(done, total int, msg string) {
		if total > 0 {
			lastTotal.Store(int64(total))
		}
		pct := 0
		if total > 0 {
			pct = min(99, (done*100)/total)
		}
		reportHB(done, total, pct, msg)
	})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return classifyTranscodeError(err)
	}
	metrics.TranscodeDurationSeconds.WithLabelValues("sprites").Observe(time.Since(spritesStart).Seconds())

	totalSheets := max(1, int(lastTotal.Load()))
	reportHB(totalSheets, totalSheets, 100, "Hover sprites ready")
	w.publishArchiveUpdated(archiveID, map[string]any{
		"thumbs_vtt_key": vttKey,
		"reason":         "sprites_generated",
	})
	return nil
}

// RunTranscodeAV1Job is the DAG job entrypoint for chapter-adaptive 1080p60 AV1 CMAF
// transcoding and atomic promotion. It reports live chunk/stage progress via
// jobs.HeartbeatFromContext, classifies permanent failures, and emits
// events.ArchiveUpdated upon promotion.
func (w *Worker) RunTranscodeAV1Job(ctx context.Context, archiveID uuid.UUID) error {
	hb, hasHB := jobs.HeartbeatFromContext(ctx)
	reportHB := func(current, total, pct int, msg string) {
		if !hasHB {
			return
		}
		pct = max(0, min(100, pct))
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
	if archive.Status == db.StatusRecording || archive.Status == db.StatusImporting {
		return jobs.NewTransientError(fmt.Errorf("transcode: archive %s is currently %s; wait until finalized", archiveID, archive.Status))
	}
	if archive.H264DeletedAt != nil {
		return jobs.NewPermanentError(fmt.Errorf("transcode: archive %s H.264 source segments were deleted", archiveID))
	}
	if archive.Height < MinArchivalHeight {
		return jobs.NewPermanentError(fmt.Errorf("%w: archive %s (height=%d)", ErrResolutionInvariant, archiveID, archive.Height))
	}

	segIdxKey := sourceSegmentIndexKey(archive)
	if segIdxKey == "" {
		return jobs.NewPermanentError(fmt.Errorf("%w: archive %s", ErrMissingSegmentIndexKey, archive.ID))
	}

	segIdx, err := w.storage.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return classifyTranscodeError(fmt.Errorf("transcode: load segment index %q: %w", segIdxKey, err))
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return jobs.NewPermanentError(fmt.Errorf("%w: archive %s", ErrEmptySegmentIndex, archive.ID))
	}

	chapters, err := w.store.ListChapters(ctx, archive.ID)
	if err != nil {
		return fmt.Errorf("transcode: load chapters for archive %s: %w", archive.ID, err)
	}

	if err := w.store.MarkArchiveTranscoding(ctx, archive.ID); err != nil {
		return fmt.Errorf("transcode: mark archive %s transcoding: %w", archiveID, err)
	}
	w.publishArchiveUpdated(archive.ID, map[string]any{
		"status": db.StatusTranscoding,
		"reason": "transcoding_started",
	})

	w.running.Add(1)
	defer w.running.Add(-1)

	if err := w.TranscodeArchiveAV1(ctx, archive, segIdx, chapters); err != nil {
		return w.handleTranscodeFailure(ctx, archive.ID, err)
	}
	return nil
}

func (w *Worker) handleTranscodeFailure(ctx context.Context, archiveID uuid.UUID, err error) error {
	if ctx.Err() != nil {
		w.resetArchiveForRetry(archiveID, "transcode_interrupted")
		return ctx.Err()
	}

	classifiedErr := classifyTranscodeError(err)
	attemptFn := w.attemptInfoFn
	if attemptFn == nil {
		attemptFn = jobs.AttemptInfoFromContext
	}
	attempt, hasAttempt := attemptFn(ctx)
	willRetry := !jobs.IsPermanent(classifiedErr) && hasAttempt && attempt.WillRetry()
	if willRetry {
		w.logger.Warn("AV1 transcode failed with retryable error; restoring archive status to recorded for retry",
			"archive_id", archiveID,
			"attempt", attempt.Attempt,
			"max_retries", attempt.MaxRetries,
			"err", classifiedErr,
		)
		w.resetArchiveForRetry(archiveID, "transcode_retry_scheduled")
		return classifiedErr
	}

	w.markArchiveFailed(archiveID, classifiedErr)
	return classifiedErr
}

// ProcessArchive runs Stage 1 (WebP sprites if missing) and Stage 2/3 (AV1 + CMAF + promotion)
// synchronously for a single archive, backing the `forsen-vods transcode --archive-id <id>` CLI command.
func (w *Worker) ProcessArchive(ctx context.Context, archiveID uuid.UUID) error {
	if err := w.RunSpritesJob(ctx, archiveID); err != nil {
		return fmt.Errorf("stage 1 sprites: %w", err)
	}
	if err := w.RunTranscodeAV1Job(ctx, archiveID); err != nil {
		return fmt.Errorf("stage 2/3 av1: %w", err)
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

func (w *Worker) resetArchiveForRetry(archiveID uuid.UUID, reason string) {
	resetCtx, cancel := context.WithTimeout(context.Background(), shutdownDBTimeout)
	defer cancel()
	if err := w.store.MarkArchiveRecordedForRetry(resetCtx, archiveID); err != nil {
		w.logger.Error("failed to reset archive status to recorded", "archive_id", archiveID, "reason", reason, "err", err)
		return
	}
	w.publishArchiveUpdated(archiveID, map[string]any{
		"status": db.StatusRecorded,
		"reason": reason,
	})
}

func (w *Worker) markArchiveFailed(archiveID uuid.UUID, jobErr error) {
	failCtx, cancel := context.WithTimeout(context.Background(), shutdownDBTimeout)
	defer cancel()
	msg := mediautil.TruncateError(jobErr.Error(), maxErrorMessageLen)
	if err := w.store.MarkArchiveFailed(failCtx, archiveID, msg); err != nil {
		w.logger.Error("failed to mark archive failed after transcode error", "archive_id", archiveID, "err", err)
		return
	}
	w.publishArchiveUpdated(archiveID, map[string]any{
		"status": db.StatusFailed,
		"reason": "transcode_failed",
	})
}

func classifyTranscodeError(err error) error {
	if err == nil || jobs.IsPermanent(err) || jobs.IsTransient(err) {
		return err
	}
	if errors.Is(err, db.ErrNotFound) ||
		storage.IsNotFound(err) ||
		errors.Is(err, ErrResolutionInvariant) ||
		errors.Is(err, ErrEmptySegmentIndex) ||
		errors.Is(err, ErrMissingInitKey) ||
		errors.Is(err, ErrInvalidDuration) ||
		errors.Is(err, ErrZeroChunks) ||
		errors.Is(err, ErrMissingSegmentIndexKey) {
		return jobs.NewPermanentError(err)
	}
	return err
}

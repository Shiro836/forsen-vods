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
	shutdownDBTimeout  = 5 * time.Second
	maxErrorMessageLen = 2000
)

// Worker executes post-stream WebP sprite generation and chapter-adaptive AV1 transcoding
// invoked by the unified DAG job pool and the `forsen-vods transcode` CLI command.
type Worker struct {
	cfg      config.Config
	store    *db.Store
	storage  *storage.Client
	quota    *storage.QuotaGuard
	logger   *slog.Logger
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
		cfg:     cfg,
		store:   store,
		storage: storageClient,
		quota:   quota,
		logger:  logger.With("component", "transcode"),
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

// RunningCount returns the number of currently executing sprite/transcode tasks in this worker.
func (w *Worker) RunningCount() int {
	return int(w.running.Load())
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
// transcoding and atomic promotion. It reports live chunk/stage progress via
// jobs.HeartbeatFromContext, classifies permanent failures, and emits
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
		if ctx.Err() != nil {
			w.resetInterruptedArchive(archive.ID)
			return ctx.Err()
		}
		w.markArchiveFailed(archive.ID, err)
		return classifyTranscodeError(err)
	}
	return nil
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

func (w *Worker) resetInterruptedArchive(archiveID uuid.UUID) {
	resetCtx, cancel := context.WithTimeout(context.Background(), shutdownDBTimeout)
	defer cancel()
	if err := w.store.MarkArchiveRecordedForRetry(resetCtx, archiveID); err != nil {
		w.logger.Error("failed to reset interrupted archive to recorded", "archive_id", archiveID, "err", err)
		return
	}
	w.publishArchiveUpdated(archiveID, map[string]any{
		"status": db.StatusRecorded,
		"reason": "transcode_interrupted",
	})
}

func (w *Worker) markArchiveFailed(archiveID uuid.UUID, jobErr error) {
	failCtx, cancel := context.WithTimeout(context.Background(), shutdownDBTimeout)
	defer cancel()
	msg := truncateError(jobErr.Error(), maxErrorMessageLen)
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

func truncateError(msg string, maxLen int) string {
	if maxLen <= 0 || len(msg) <= maxLen {
		return msg
	}
	return msg[:maxLen]
}

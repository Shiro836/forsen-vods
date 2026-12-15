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

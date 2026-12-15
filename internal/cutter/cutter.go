package cutter

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	containerFMP4   = "fmp4"
	containerMPEGTS = "mpegts"

	defaultDownloadConcurrency = 6
	defaultPollInterval        = time.Second
	endClampToleranceMS        = 5000
	minOutputHeight            = 1080
	maxErrorMessageLen         = 1024
	concatCopyBufSize          = 256 * 1024
)

// ErrInvalidCutRequest is returned when a clip submission fails input validation.
var ErrInvalidCutRequest = errors.New("cutter: invalid cut request")

// Service manages user-requested VOD clip exports in Mode A (keyframe-snapped
// stream copy) and Mode B (frame-accurate full-1080p Ada h264_nvenc export).
type Service struct {
	cfg    config.Config
	db     *db.Store
	store  *storage.Client
	quota  *storage.QuotaGuard
	logger *slog.Logger

	copySem   chan struct{}
	nvencSem  chan struct{}
	nvencGPUs []int
	gpuRR     atomic.Uint64
	running   atomic.Int32
	notifyCh  chan struct{}
	eventBus  atomic.Pointer[events.Bus]
}

// NewService constructs a configured VOD cutter Service.
func NewService(
	cfg config.Config,
	database *db.Store,
	store *storage.Client,
	quota *storage.QuotaGuard,
	logger *slog.Logger,
) *Service {
	if logger == nil {
		logger = slog.Default()
	}

	maxCopy := cfg.CutMaxConcurrentCopy
	if maxCopy < 1 {
		maxCopy = 1
	}
	maxNVENC := cfg.CutMaxConcurrentNVENC
	if maxNVENC < 1 {
		maxNVENC = 1
	}

	gpus := make([]int, len(cfg.CutNVENCGPUs))
	copy(gpus, cfg.CutNVENCGPUs)
	if len(gpus) == 0 {
		gpus = []int{0}
	}

	return &Service{
		cfg:       cfg,
		db:        database,
		store:     store,
		quota:     quota,
		logger:    logger,
		copySem:   make(chan struct{}, maxCopy),
		nvencSem:  make(chan struct{}, maxNVENC),
		nvencGPUs: gpus,
		notifyCh:  make(chan struct{}, 1),
	}
}

// SetEventBus configures the optional in-process event bus for clip status notifications.
func (s *Service) SetEventBus(bus *events.Bus) {
	s.eventBus.Store(bus)
}

func (s *Service) publishClipStatus(job *db.ClipJob, status, errMsg string) {
	bus := s.eventBus.Load()
	if bus == nil || job == nil {
		return
	}
	bus.Publish(events.TopicClips, events.Event{
		Type: events.ClipStatusChanged,
		Scope: map[string]string{
			"clip_id":    job.ID.String(),
			"archive_id": job.ArchiveID.String(),
		},
		Data: map[string]any{
			"clip_id":    job.ID,
			"archive_id": job.ArchiveID,
			"status":     status,
			"error":      errMsg,
		},
	})
}

// RunningCount returns the number of clip export jobs currently executing.
func (s *Service) RunningCount() int {
	return int(s.running.Load())
}

// SubmitClip validates a clip cut request, persists a queued ClipJob in PostgreSQL,
// and immediately signals the background dispatcher to begin processing.
func (s *Service) SubmitClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, mode string) (*db.ClipJob, error) {
	if mode != db.ClipModeCopy && mode != db.ClipModeH264 {
		return nil, fmt.Errorf("%w: unsupported mode %q (must be %q or %q)",
			ErrInvalidCutRequest, mode, db.ClipModeCopy, db.ClipModeH264)
	}
	if startMS < 0 {
		return nil, fmt.Errorf("%w: start_ms (%d) must be >= 0", ErrInvalidCutRequest, startMS)
	}
	if endMS <= startMS {
		return nil, fmt.Errorf("%w: end_ms (%d) must be greater than start_ms (%d)", ErrInvalidCutRequest, endMS, startMS)
	}

	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return nil, err
	}

	clampedEndMS, err := validateAndClampCutRequest(
		archive,
		startMS,
		endMS,
		mode,
		s.cfg.CutMaxDurationCopySec,
		s.cfg.CutMaxDurationH264Sec,
	)
	if err != nil {
		return nil, err
	}

	job, err := s.db.CreateClipJob(ctx, db.CreateClipJobParams{
		ArchiveID: archiveID,
		StartMS:   startMS,
		EndMS:     clampedEndMS,
		Mode:      mode,
		ExpiresAt: time.Now().UTC().Add(s.clipRetention()),
	})
	if err != nil {
		return nil, fmt.Errorf("cutter: create clip job: %w", err)
	}

	s.publishClipStatus(job, db.ClipQueued, "")
	s.signalWakeup()
	return job, nil
}

func validateAndClampCutRequest(
	archive *db.Archive,
	startMS, endMS int64,
	mode string,
	maxCopySec, maxH264Sec int,
) (int64, error) {
	if mode != db.ClipModeCopy && mode != db.ClipModeH264 {
		return 0, fmt.Errorf("%w: unsupported mode %q (must be %q or %q)",
			ErrInvalidCutRequest, mode, db.ClipModeCopy, db.ClipModeH264)
	}
	if startMS < 0 {
		return 0, fmt.Errorf("%w: start_ms (%d) must be >= 0", ErrInvalidCutRequest, startMS)
	}
	if endMS <= startMS {
		return 0, fmt.Errorf("%w: end_ms (%d) must be greater than start_ms (%d)", ErrInvalidCutRequest, endMS, startMS)
	}
	if archive == nil {
		return 0, fmt.Errorf("%w: archive is required", ErrInvalidCutRequest)
	}
	if archive.SegmentIndexKey == "" || archive.DurationMS <= 0 {
		return 0, fmt.Errorf("%w: archive %s has no indexed media segments yet", ErrInvalidCutRequest, archive.ID)
	}
	if startMS >= archive.DurationMS {
		return 0, fmt.Errorf("%w: start_ms (%d) is beyond archive duration (%d ms)",
			ErrInvalidCutRequest, startMS, archive.DurationMS)
	}
	if endMS > archive.DurationMS+endClampToleranceMS {
		return 0, fmt.Errorf("%w: end_ms (%d) exceeds archive duration (%d ms)",
			ErrInvalidCutRequest, endMS, archive.DurationMS)
	}

	clampedEnd := endMS
	if clampedEnd > archive.DurationMS {
		clampedEnd = archive.DurationMS
	}
	if clampedEnd <= startMS {
		return 0, fmt.Errorf("%w: clamped end_ms (%d) must be greater than start_ms (%d)",
			ErrInvalidCutRequest, clampedEnd, startMS)
	}

	durMS := clampedEnd - startMS
	switch mode {
	case db.ClipModeCopy:
		if maxCopySec > 0 && durMS > int64(maxCopySec)*1000 {
			return 0, fmt.Errorf("%w: clip duration (%.1fs) exceeds max for copy mode (%ds)",
				ErrInvalidCutRequest, float64(durMS)/1000.0, maxCopySec)
		}
	case db.ClipModeH264:
		if maxH264Sec > 0 && durMS > int64(maxH264Sec)*1000 {
			return 0, fmt.Errorf("%w: clip duration (%.1fs) exceeds max for h264 mode (%ds)",
				ErrInvalidCutRequest, float64(durMS)/1000.0, maxH264Sec)
		}
	}

	return clampedEnd, nil
}

// Run runs the background clip worker dispatch loop until ctx is cancelled,
// respecting independent copySem and nvencSem concurrency limits.
func (s *Service) Run(ctx context.Context) error {
	s.logger.Info("cutter worker started",
		"max_concurrent_copy", cap(s.copySem),
		"max_concurrent_nvenc", cap(s.nvencSem),
		"nvenc_gpus", s.nvencGPUs,
	)

	var wg sync.WaitGroup
	defer func() {
		wg.Wait()
		s.logger.Info("cutter worker stopped")
	}()

	ticker := time.NewTicker(defaultPollInterval)
	defer ticker.Stop()

	// Drain any queued jobs immediately on startup (e.g., recovered after restart).
	s.dispatchAll(ctx, &wg)

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-s.notifyCh:
			s.dispatchAll(ctx, &wg)
		case <-ticker.C:
			s.dispatchAll(ctx, &wg)
		}
	}
}

func (s *Service) dispatchAll(ctx context.Context, wg *sync.WaitGroup) {
	s.dispatchMode(ctx, db.ClipModeCopy, s.copySem, wg)
	s.dispatchMode(ctx, db.ClipModeH264, s.nvencSem, wg)
}

func (s *Service) dispatchMode(ctx context.Context, mode string, sem chan struct{}, wg *sync.WaitGroup) {
	for ctx.Err() == nil {
		if !tryAcquire(sem) {
			return
		}

		job, err := s.db.ClaimNextClipJob(ctx, mode)
		if err != nil {
			<-sem
			if !errors.Is(err, db.ErrNotFound) && ctx.Err() == nil {
				s.logger.Error("cutter failed to claim clip job", "mode", mode, "error", err)
			}
			return
		}

		s.publishClipStatus(job, db.ClipRunning, "")
		wg.Add(1)
		go s.runJob(ctx, job, sem, wg)
	}
}

func (s *Service) runJob(ctx context.Context, job *db.ClipJob, sem chan struct{}, wg *sync.WaitGroup) {
	defer wg.Done()
	defer s.signalWakeup()
	defer func() { <-sem }()

	s.running.Add(1)
	defer s.running.Add(-1)

	jobCtx, cancel := context.WithTimeout(ctx, s.cutTimeout())
	defer cancel()

	start := time.Now()
	s.logger.Info("processing clip job",
		"clip_id", job.ID,
		"archive_id", job.ArchiveID,
		"mode", job.Mode,
		"start_ms", job.StartMS,
		"end_ms", job.EndMS,
	)

	if err := s.processClip(jobCtx, job); err != nil {
		if ctx.Err() != nil {
			// Parent daemon is shutting down; leave job 'running' so ResetOrphanedJobs
			// re-queues it cleanly on next startup instead of permanently failing it.
			s.logger.Warn("clip job interrupted by shutdown",
				"clip_id", job.ID,
				"archive_id", job.ArchiveID,
				"mode", job.Mode,
				"error", err,
			)
			return
		}

		s.logger.Error("clip job failed",
			"clip_id", job.ID,
			"archive_id", job.ArchiveID,
			"mode", job.Mode,
			"elapsed", time.Since(start).Round(time.Millisecond),
			"error", err,
		)

		errMsg := truncateError(err.Error(), maxErrorMessageLen)
		failCtx, failCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer failCancel()
		if failErr := s.db.FailClipJob(failCtx, job.ID, errMsg); failErr != nil {
			s.logger.Error("failed to mark clip job failed", "clip_id", job.ID, "error", failErr)
		}
		s.publishClipStatus(job, db.ClipFailed, errMsg)
		return
	}

	s.publishClipStatus(job, db.ClipReady, "")
	s.logger.Info("clip job completed",
		"clip_id", job.ID,
		"archive_id", job.ArchiveID,
		"mode", job.Mode,
		"elapsed", time.Since(start).Round(time.Millisecond),
	)
}

func (s *Service) processClip(ctx context.Context, job *db.ClipJob) error {
	// Strictly enforce tmpfs headroom BEFORE creating scratch directories or downloading media.
	if err := s.quota.RequireFree(s.minFreeGiB()); err != nil {
		return fmt.Errorf("cutter: scratch quota check failed: %w", err)
	}

	workDir, err := s.quota.EnsureDir(filepath.Join("cuts", job.ID.String()))
	if err != nil {
		return fmt.Errorf("cutter: create workdir: %w", err)
	}
	defer func() {
		if rmErr := os.RemoveAll(workDir); rmErr != nil {
			s.logger.Warn("cutter failed to remove workdir", "clip_id", job.ID, "workdir", workDir, "error", rmErr)
		}
	}()

	archive, err := s.db.GetArchiveByID(ctx, job.ArchiveID)
	if err != nil {
		return fmt.Errorf("cutter: load archive %s: %w", job.ArchiveID, err)
	}
	if archive.SegmentIndexKey == "" {
		return fmt.Errorf("cutter: archive %s has empty segment_index_key", archive.ID)
	}

	segIdx, err := s.store.GetSegmentIndex(ctx, archive.SegmentIndexKey)
	if err != nil {
		return fmt.Errorf("cutter: load segment index %q: %w", archive.SegmentIndexKey, err)
	}

	firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(job.StartMS, job.EndMS)
	if !ok {
		return fmt.Errorf("cutter: no segments cover [%d, %d) in %q", job.StartMS, job.EndMS, archive.SegmentIndexKey)
	}

	if segIdx.Container != containerFMP4 && segIdx.Container != containerMPEGTS {
		return fmt.Errorf("cutter: unsupported segment container %q", segIdx.Container)
	}
	if segIdx.Container == containerFMP4 && strings.TrimSpace(segIdx.InitKey) == "" {
		return fmt.Errorf("cutter: fmp4 segment index %q missing init_key", archive.SegmentIndexKey)
	}

	outPath := filepath.Join(workDir, "out.mp4")

	var (
		snappedStartPtr *int64
		snappedEndPtr   *int64
	)

	switch job.Mode {
	case db.ClipModeCopy:
		relStartMS := job.StartMS - segIdx.Segments[firstIdx].StartMS
		if relStartMS < 0 {
			relStartMS = 0
		}
		relStartSec := float64(relStartMS) / 1000.0
		durSec := float64(job.EndMS-job.StartMS) / 1000.0
		if durSec <= 0 {
			return fmt.Errorf("cutter: non-positive clip duration %.3fs", durSec)
		}

		// Record exact requested bounds (MP4 elst edit list instructs players to skip pre-roll).
		exactStart := job.StartMS
		exactEnd := job.EndMS
		snappedStartPtr = &exactStart
		snappedEndPtr = &exactEnd

		inputPath, err := s.prepareInput(ctx, workDir, segIdx, firstIdx, lastIdx)
		if err != nil {
			return err
		}

		args, err := buildCopyFFmpegArgs(segIdx.Container, inputPath, outPath, relStartSec, durSec)
		if err != nil {
			return err
		}
		if err := runFFmpeg(ctx, s.ffmpegBin(), args, nil); err != nil {
			return fmt.Errorf("cutter: mode copy ffmpeg failed: %w", err)
		}

	case db.ClipModeH264:
		// Include 1 leading segment so the hardware decoder primes cleanly before job.StartMS.
		leadIdx := firstIdx - 1
		if leadIdx < 0 {
			leadIdx = 0
		}

		relStartMS := job.StartMS - segIdx.Segments[leadIdx].StartMS
		if relStartMS < 0 {
			relStartMS = 0
		}
		relStartSec := float64(relStartMS) / 1000.0
		durSec := float64(job.EndMS-job.StartMS) / 1000.0
		if durSec <= 0 {
			return fmt.Errorf("cutter: non-positive clip duration %.3fs", durSec)
		}

		inputPath, err := s.prepareInput(ctx, workDir, segIdx, leadIdx, lastIdx)
		if err != nil {
			return err
		}

		args, err := buildH264FFmpegArgs(segIdx.Container, inputPath, outPath, relStartSec, durSec)
		if err != nil {
			return err
		}

		gpuIdx := s.nextNVENCGPU()
		env := setEnvVar(os.Environ(), "CUDA_VISIBLE_DEVICES", strconv.Itoa(gpuIdx))

		s.logger.Debug("running mode h264 nvenc cut",
			"clip_id", job.ID,
			"gpu", gpuIdx,
			"container", segIdx.Container,
			"rel_start_sec", relStartSec,
			"dur_sec", durSec,
		)

		if err := runFFmpeg(ctx, s.ffmpegBin(), args, env); err != nil {
			return fmt.Errorf("cutter: mode h264 ffmpeg (gpu %d) failed: %w", gpuIdx, err)
		}

		if err := verifyOutputVideo(ctx, s.ffprobeBin(), outPath, archive.Height); err != nil {
			return err
		}

	default:
		return fmt.Errorf("cutter: unsupported clip mode %q", job.Mode)
	}

	fi, err := os.Stat(outPath)
	if err != nil {
		return fmt.Errorf("cutter: stat output clip: %w", err)
	}
	if fi.Size() <= 0 {
		return fmt.Errorf("cutter: output clip %q is empty", outPath)
	}

	clipKey := fmt.Sprintf("archives/%s/clips/%s.mp4", job.ArchiveID.String(), job.ID.String())
	uploadedSize, err := s.store.PutFile(ctx, clipKey, outPath, "video/mp4")
	if err != nil {
		return fmt.Errorf("cutter: upload clip %q: %w", clipKey, err)
	}

	if err := s.db.CompleteClipJob(ctx, job.ID, snappedStartPtr, snappedEndPtr, clipKey, uploadedSize); err != nil {
		return fmt.Errorf("cutter: mark clip job %s complete: %w", job.ID, err)
	}

	return nil
}

type downloadTask struct {
	key     string
	dstPath string
}

// prepareInput downloads segments [startIdx..endIdx] (plus init.mp4 for fMP4)
// concurrently into workDir and returns the input path for FFmpeg:
//   - fmp4: concatenated workDir/raw.mp4
//   - mpegts: concat demuxer workDir/list.txt
func (s *Service) prepareInput(
	ctx context.Context,
	workDir string,
	segIdx *storage.SegmentIndex,
	startIdx, endIdx int,
) (string, error) {
	segCount := endIdx - startIdx + 1
	tasks := make([]downloadTask, 0, segCount+1)
	orderedPaths := make([]string, 0, segCount+1)

	ext := ".ts"
	if segIdx.Container == containerFMP4 {
		ext = ".m4s"
		initPath := filepath.Join(workDir, "init.mp4")
		tasks = append(tasks, downloadTask{
			key:     segIdx.InitKey,
			dstPath: initPath,
		})
		orderedPaths = append(orderedPaths, initPath)
	}

	for i := startIdx; i <= endIdx; i++ {
		seg := segIdx.Segments[i]
		localPath := filepath.Join(workDir, fmt.Sprintf("seg_%06d%s", i-startIdx, ext))
		tasks = append(tasks, downloadTask{
			key:     seg.Key,
			dstPath: localPath,
		})
		orderedPaths = append(orderedPaths, localPath)
	}

	if err := s.downloadConcurrently(ctx, tasks, defaultDownloadConcurrency); err != nil {
		return "", fmt.Errorf("cutter: download segments: %w", err)
	}

	if segIdx.Container == containerFMP4 {
		rawPath := filepath.Join(workDir, "raw.mp4")
		if err := concatBinaryFiles(rawPath, orderedPaths); err != nil {
			return "", err
		}
		// Remove individual init/m4s files right after concatenation to minimize peak tmpfs footprint.
		for _, p := range orderedPaths {
			_ = os.Remove(p)
		}
		return rawPath, nil
	}

	listPath := filepath.Join(workDir, "list.txt")
	if err := writeConcatList(listPath, orderedPaths); err != nil {
		return "", err
	}
	return listPath, nil
}

func (s *Service) downloadConcurrently(ctx context.Context, tasks []downloadTask, maxWorkers int) error {
	if len(tasks) == 0 {
		return nil
	}
	if maxWorkers < 1 {
		maxWorkers = 1
	}
	if maxWorkers > len(tasks) {
		maxWorkers = len(tasks)
	}

	dlCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	taskCh := make(chan downloadTask, len(tasks))
	for _, t := range tasks {
		taskCh <- t
	}
	close(taskCh)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

	for range maxWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for task := range taskCh {
				if dlCtx.Err() != nil {
					return
				}
				if _, err := s.store.DownloadToFile(dlCtx, task.key, task.dstPath); err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("download %q: %w", task.key, err)
						cancel()
					})
					return
				}
			}
		}()
	}

	wg.Wait()
	return firstErr
}

// buildCopyFFmpegArgs constructs lossless stream-copy FFmpeg arguments with MP4 edit-list
// (-use_editlist 1) trimming so players skip pre-roll cleanly from the preceding keyframe
// right to the exact requested timestamp without re-encoding.
func buildCopyFFmpegArgs(container, inputPath, outPath string, relStartSec, durSec float64) ([]string, error) {
	if relStartSec < 0 {
		relStartSec = 0
	}
	if durSec <= 0 {
		return nil, fmt.Errorf("cutter: duration must be positive, got %.3f", durSec)
	}
	ss := fmt.Sprintf("%.3f", relStartSec)
	dur := fmt.Sprintf("%.3f", durSec)

	switch container {
	case containerFMP4:
		return []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-ss", ss,
			"-i", inputPath,
			"-t", dur,
			"-c", "copy",
			"-use_editlist", "1",
			"-movflags", "+faststart",
			outPath,
		}, nil
	case containerMPEGTS:
		return []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-ss", ss,
			"-f", "concat",
			"-safe", "0",
			"-i", inputPath,
			"-t", dur,
			"-c", "copy",
			"-bsf:a", "aac_adtstoasc",
			"-use_editlist", "1",
			"-movflags", "+faststart",
			outPath,
		}, nil
	default:
		return nil, fmt.Errorf("cutter: unsupported container %q for copy mode", container)
	}
}

// buildH264FFmpegArgs constructs Mode B (frame-accurate full-1080p Ada h264_nvenc) FFmpeg arguments.
// It deliberately omits any scaling filter to uphold the strict full-1080p resolution invariant.
func buildH264FFmpegArgs(container, inputPath, outPath string, relStartSec, durSec float64) ([]string, error) {
	if relStartSec < 0 {
		relStartSec = 0
	}
	if durSec <= 0 {
		return nil, fmt.Errorf("cutter: duration must be positive, got %.3f", durSec)
	}

	ss := fmt.Sprintf("%.3f", relStartSec)
	dur := fmt.Sprintf("%.3f", durSec)

	encodeArgs := []string{
		"-t", dur,
		"-c:v", "h264_nvenc",
		"-preset", "p6",
		"-tune", "hq",
		"-rc", "vbr",
		"-cq", "20",
		"-b:v", "0",
		"-maxrate", "12M",
		"-bufsize", "24M",
		"-pix_fmt", "yuv420p",
		"-c:a", "aac",
		"-b:a", "192k",
		"-movflags", "+faststart",
		outPath,
	}

	switch container {
	case containerFMP4:
		// For a single concatenated fMP4 file (raw.mp4), placing -ss before -i
		// performs an instant demuxer seek and remains frame-accurate because FFmpeg
		// decodes from the preceding keyframe up to the exact target timestamp.
		args := []string{
			"-hide_banner", "-loglevel", "error", "-y",
			"-hwaccel", "cuda",
			"-ss", ss,
			"-i", inputPath,
		}
		return append(args, encodeArgs...), nil

	case containerMPEGTS:
		// For the FFmpeg concat demuxer (list.txt), placing -ss before -i relies on
		// estimated concat durations and can suffer seek inaccuracies. Placing -ss
		// AFTER -i decodes at most one leading segment (<4s) via CUDA NVDEC in ~15ms,
		// guaranteeing 100% frame-accurate cuts without concat seek quirks.
		args := []string{
			"-hide_banner", "-loglevel", "error", "-y",
			"-hwaccel", "cuda",
			"-f", "concat",
			"-safe", "0",
			"-i", inputPath,
			"-ss", ss,
		}
		return append(args, encodeArgs...), nil

	default:
		return nil, fmt.Errorf("cutter: unsupported container %q for h264 mode", container)
	}
}

func runFFmpeg(ctx context.Context, bin string, args []string, env []string) error {
	cmd := exec.CommandContext(ctx, bin, args...)
	if len(env) > 0 {
		cmd.Env = env
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("%w: %s", err, msg)
		}
		return err
	}
	return nil
}

type ffprobeOutput struct {
	Streams []videoStreamProbe `json:"streams"`
}

type videoStreamProbe struct {
	CodecName string `json:"codec_name"`
	Width     int    `json:"width"`
	Height    int    `json:"height"`
}

func verifyOutputVideo(ctx context.Context, ffprobeBin, filePath string, expectedHeight int) error {
	probe, err := probeVideoStream(ctx, ffprobeBin, filePath)
	if err != nil {
		return err
	}
	if probe.Height < minOutputHeight {
		return fmt.Errorf("cutter: output video resolution %dx%d violates >=%dp invariant",
			probe.Width, probe.Height, minOutputHeight)
	}
	if expectedHeight > 0 && probe.Height != expectedHeight {
		return fmt.Errorf("cutter: output video height %d does not match archive height %d",
			probe.Height, expectedHeight)
	}
	return nil
}

func probeVideoStream(ctx context.Context, ffprobeBin, filePath string) (videoStreamProbe, error) {
	cmd := exec.CommandContext(ctx, ffprobeBin,
		"-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "stream=codec_name,width,height",
		"-of", "json",
		filePath,
	)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return videoStreamProbe{}, fmt.Errorf("cutter: ffprobe %q failed: %w: %s", filePath, err, msg)
		}
		return videoStreamProbe{}, fmt.Errorf("cutter: ffprobe %q failed: %w", filePath, err)
	}

	var parsed ffprobeOutput
	if err := json.Unmarshal(stdout.Bytes(), &parsed); err != nil {
		return videoStreamProbe{}, fmt.Errorf("cutter: parse ffprobe output: %w", err)
	}
	if len(parsed.Streams) == 0 {
		return videoStreamProbe{}, fmt.Errorf("cutter: ffprobe found no video stream in %q", filePath)
	}
	return parsed.Streams[0], nil
}

// concatBinaryFiles concatenates srcPaths in exact order into dstPath.
func concatBinaryFiles(dstPath string, srcPaths []string) error {
	if len(srcPaths) == 0 {
		return fmt.Errorf("cutter: concatBinaryFiles requires at least one source file")
	}

	dst, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return fmt.Errorf("cutter: create %q: %w", dstPath, err)
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = dst.Close()
			_ = os.Remove(dstPath)
		}
	}()

	bw := bufio.NewWriterSize(dst, concatCopyBufSize)
	buf := make([]byte, concatCopyBufSize)

	for _, srcPath := range srcPaths {
		if err := appendFileBytes(bw, srcPath, buf); err != nil {
			return fmt.Errorf("cutter: append %q to %q: %w", srcPath, dstPath, err)
		}
	}

	if err := bw.Flush(); err != nil {
		return fmt.Errorf("cutter: flush %q: %w", dstPath, err)
	}
	if err := dst.Close(); err != nil {
		return fmt.Errorf("cutter: close %q: %w", dstPath, err)
	}
	cleanup = false
	return nil
}

func appendFileBytes(w io.Writer, srcPath string, buf []byte) error {
	f, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer f.Close()

	_, err = io.CopyBuffer(w, f, buf)
	return err
}

// writeConcatList writes an FFmpeg concat demuxer playlist with absolute paths.
func writeConcatList(listPath string, filePaths []string) error {
	if len(filePaths) == 0 {
		return fmt.Errorf("cutter: writeConcatList requires at least one file")
	}

	var b strings.Builder
	for _, p := range filePaths {
		abs, err := filepath.Abs(p)
		if err != nil {
			return fmt.Errorf("cutter: resolve abs path %q: %w", p, err)
		}
		escaped := strings.ReplaceAll(abs, "'", `'\''`)
		fmt.Fprintf(&b, "file '%s'\n", escaped)
	}

	if err := os.WriteFile(listPath, []byte(b.String()), 0o640); err != nil {
		return fmt.Errorf("cutter: write concat list %q: %w", listPath, err)
	}
	return nil
}

// DownloadFilename generates a clean, safe download filename for a clip job,
// such as "forsen_2026-12-15_01h23m10s-01h24m05s_h264.mp4".
func DownloadFilename(archive *db.Archive, job *db.ClipJob) string {
	return formatDownloadFilename("forsen", archive, job)
}

// DownloadFilename generates a clean, safe download filename using the
// configured channel login prefix.
func (s *Service) DownloadFilename(archive *db.Archive, job *db.ClipJob) string {
	channel := "forsen"
	if s != nil && strings.TrimSpace(s.cfg.TwitchChannelLogin) != "" {
		channel = s.cfg.TwitchChannelLogin
	}
	return formatDownloadFilename(channel, archive, job)
}

func formatDownloadFilename(channel string, archive *db.Archive, job *db.ClipJob) string {
	cleanChannel := sanitizeToken(strings.ToLower(channel), "forsen")

	dateStr := "unknown"
	if archive != nil && !archive.StartedAt.IsZero() {
		dateStr = archive.StartedAt.UTC().Format("2006-01-02")
	}

	var startMS, endMS int64
	modeStr := "clip"
	if job != nil {
		startMS = job.StartMS
		endMS = job.EndMS
		if job.Mode == db.ClipModeCopy && job.SnappedStartMS != nil && job.SnappedEndMS != nil {
			startMS = *job.SnappedStartMS
			endMS = *job.SnappedEndMS
		}
		modeStr = sanitizeToken(strings.ToLower(job.Mode), "clip")
	}

	return fmt.Sprintf("%s_%s_%s-%s_%s.mp4",
		cleanChannel,
		dateStr,
		formatTimestampHMS(startMS),
		formatTimestampHMS(endMS),
		modeStr,
	)
}

func formatTimestampHMS(ms int64) string {
	if ms < 0 {
		ms = 0
	}
	totalSec := ms / 1000
	h := totalSec / 3600
	m := (totalSec % 3600) / 60
	sec := totalSec % 60
	return fmt.Sprintf("%02dh%02dm%02ds", h, m, sec)
}

func sanitizeToken(raw, fallback string) string {
	var b strings.Builder
	b.Grow(len(raw))
	for _, r := range raw {
		switch {
		case r >= 'a' && r <= 'z',
			r >= 'A' && r <= 'Z',
			r >= '0' && r <= '9',
			r == '-', r == '_':
			b.WriteRune(r)
		}
	}
	out := strings.Trim(b.String(), "-_")
	if out == "" {
		return fallback
	}
	return out
}

func (s *Service) nextNVENCGPU() int {
	idx := (s.gpuRR.Add(1) - 1) % uint64(len(s.nvencGPUs))
	return s.nvencGPUs[idx]
}

func (s *Service) signalWakeup() {
	select {
	case s.notifyCh <- struct{}{}:
	default:
	}
}

func (s *Service) cutTimeout() time.Duration {
	if d := s.cfg.CutTimeout(); d > 0 {
		return d
	}
	return 300 * time.Second
}

func (s *Service) clipRetention() time.Duration {
	if d := s.cfg.ClipRetention(); d > 0 {
		return d
	}
	return 24 * time.Hour
}

func (s *Service) minFreeGiB() int {
	if s.cfg.TmpMinFreeGiB > 0 {
		return s.cfg.TmpMinFreeGiB
	}
	return 15
}

func (s *Service) ffmpegBin() string {
	if strings.TrimSpace(s.cfg.FFmpegBin) != "" {
		return s.cfg.FFmpegBin
	}
	return "ffmpeg"
}

func (s *Service) ffprobeBin() string {
	if strings.TrimSpace(s.cfg.FFprobeBin) != "" {
		return s.cfg.FFprobeBin
	}
	return "ffprobe"
}

func tryAcquire(sem chan struct{}) bool {
	select {
	case sem <- struct{}{}:
		return true
	default:
		return false
	}
}

func setEnvVar(environ []string, key, value string) []string {
	prefix := key + "="
	out := make([]string, 0, len(environ)+1)
	replaced := false
	for _, kv := range environ {
		if strings.HasPrefix(kv, prefix) {
			if !replaced {
				out = append(out, prefix+value)
				replaced = true
			}
			continue
		}
		out = append(out, kv)
	}
	if !replaced {
		out = append(out, prefix+value)
	}
	return out
}

func truncateError(msg string, maxLen int) string {
	if maxLen <= 0 || len(msg) <= maxLen {
		return msg
	}
	return msg[:maxLen]
}

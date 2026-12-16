package cutter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	streamCopyThresholdMS = 10 * 60 * 1000 // 10 min
	streamH264ThresholdMS = 20 * 60 * 1000 // 20 min
)

func (s *Service) processClipJob(ctx context.Context, job *jobs.Job) error {
	var payload ClipJobPayload
	if err := job.DecodePayload(&payload); err != nil {
		return jobs.NewPermanentError(fmt.Errorf("cutter: invalid job payload: %w", err))
	}
	if payload.ClipID == uuid.Nil {
		return jobs.NewPermanentError(errors.New("cutter: missing clip_id in job payload"))
	}

	clip, err := s.db.GetClip(ctx, payload.ClipID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return jobs.NewPermanentError(fmt.Errorf("cutter: clip %s not found", payload.ClipID))
		}
		return fmt.Errorf("cutter: load clip %s: %w", payload.ClipID, err)
	}

	if err := s.db.MarkClipRunning(ctx, clip.ID); err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return jobs.NewPermanentError(fmt.Errorf("cutter: clip %s disappeared", clip.ID))
		}
		return fmt.Errorf("cutter: mark clip %s running: %w", clip.ID, err)
	}
	s.publishClipStatus(clip, db.ClipRunning, "")

	s.running.Add(1)
	defer s.running.Add(-1)

	start := time.Now()
	s.logger.Info("processing clip job",
		"job_id", job.ID,
		"clip_id", clip.ID,
		"archive_id", clip.ArchiveID,
		"format", clip.Format,
		"start_ms", clip.StartMS,
		"end_ms", clip.EndMS,
	)

	if err := s.processClip(ctx, clip); err != nil {
		// On clean context cancellation (daemon shutdown / unclaim), avoid permanently failing
		// the clip row so it can resume cleanly after restart.
		if errors.Is(ctx.Err(), context.Canceled) {
			s.logger.Warn("clip job interrupted by cancellation",
				"job_id", job.ID,
				"clip_id", clip.ID,
				"archive_id", clip.ArchiveID,
				"format", clip.Format,
				"error", err,
			)
			return err
		}

		// If this is a retryable transient failure and the DAG pool will retry, leave clip
		// in queued/running state rather than surfacing a premature terminal failure.
		attemptInfo, hasAttemptInfo := jobs.AttemptInfoFromContext(ctx)
		willRetry := !jobs.IsPermanent(err) && hasAttemptInfo && attemptInfo.WillRetry()

		s.logger.Error("clip job failed",
			"job_id", job.ID,
			"clip_id", clip.ID,
			"archive_id", clip.ArchiveID,
			"format", clip.Format,
			"will_retry", willRetry,
			"elapsed", time.Since(start).Round(time.Millisecond),
			"error", err,
		)

		if !willRetry {
			errMsg := mediautil.TruncateError(err.Error(), maxErrorMessageLen)
			failCtx, failCancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer failCancel()
			if failErr := s.db.FailClip(failCtx, clip.ID, errMsg); failErr != nil {
				s.logger.Error("failed to mark clip failed", "clip_id", clip.ID, "error", failErr)
			}
			s.publishClipStatus(clip, db.ClipFailed, errMsg)
		}
		return err
	}

	s.publishClipStatus(clip, db.ClipReady, "")
	s.logger.Info("clip job completed",
		"job_id", job.ID,
		"clip_id", clip.ID,
		"archive_id", clip.ArchiveID,
		"format", clip.Format,
		"elapsed", time.Since(start).Round(time.Millisecond),
	)
	return nil
}

func (s *Service) processClip(ctx context.Context, clip *db.Clip) error {
	// Strictly enforce tmpfs headroom BEFORE creating scratch directories.
	if err := s.quota.RequireFree(s.minFreeGiB()); err != nil {
		return fmt.Errorf("cutter: scratch quota check failed: %w", err)
	}

	workDir, err := s.quota.EnsureDir(filepath.Join("cuts", clip.ID.String()))
	if err != nil {
		return fmt.Errorf("cutter: create workdir: %w", err)
	}
	defer func() {
		if rmErr := os.RemoveAll(workDir); rmErr != nil {
			s.logger.Warn("cutter failed to remove workdir", "clip_id", clip.ID, "workdir", workDir, "error", rmErr)
		}
	}()

	archive, err := s.db.GetArchiveByID(ctx, clip.ArchiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return jobs.NewPermanentError(fmt.Errorf("cutter: archive %s not found", clip.ArchiveID))
		}
		return fmt.Errorf("cutter: load archive %s: %w", clip.ArchiveID, err)
	}
	if archive.SegmentIndexKey == "" {
		return jobs.NewPermanentError(fmt.Errorf("cutter: archive %s has empty segment_index_key", archive.ID))
	}

	segIdx, err := s.store.GetSegmentIndex(ctx, archive.SegmentIndexKey)
	if err != nil {
		if storage.IsNotFound(err) {
			return jobs.NewPermanentError(fmt.Errorf("cutter: segment index %q missing: %w", archive.SegmentIndexKey, err))
		}
		return fmt.Errorf("cutter: load segment index %q: %w", archive.SegmentIndexKey, err)
	}

	firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(clip.StartMS, clip.EndMS)
	if !ok {
		return jobs.NewPermanentError(fmt.Errorf("cutter: no segments cover [%d, %d) in %q", clip.StartMS, clip.EndMS, archive.SegmentIndexKey))
	}

	if segIdx.Container != containerFMP4 && segIdx.Container != containerMPEGTS {
		return jobs.NewPermanentError(fmt.Errorf("cutter: unsupported segment container %q", segIdx.Container))
	}
	if segIdx.Container == containerFMP4 && strings.TrimSpace(segIdx.InitKey) == "" {
		return jobs.NewPermanentError(fmt.Errorf("cutter: fmp4 segment index %q missing init_key", archive.SegmentIndexKey))
	}

	durMS := clip.EndMS - clip.StartMS
	durSec := float64(durMS) / 1000.0
	if durSec <= 0 {
		return jobs.NewPermanentError(fmt.Errorf("cutter: non-positive clip duration %.3fs", durSec))
	}

	var (
		startSegIdx     int
		streamOut       bool
		snappedStartPtr *int64
		snappedEndPtr   *int64
	)

	switch clip.Format {
	case db.ClipModeCopy:
		startSegIdx = firstIdx
		streamOut = durMS >= streamCopyThresholdMS
		// Record exact requested bounds (MP4 edit list instructs players to skip pre-roll).
		exactStart := clip.StartMS
		exactEnd := clip.EndMS
		snappedStartPtr = &exactStart
		snappedEndPtr = &exactEnd

	case db.ClipModeH264:
		// Include 1 leading segment so the decoder primes cleanly before clip.StartMS.
		startSegIdx = max(0, firstIdx-1)
		streamOut = durMS >= streamH264ThresholdMS

	default:
		return jobs.NewPermanentError(fmt.Errorf("cutter: unsupported clip format %q", clip.Format))
	}

	relStartMS := max(int64(0), clip.StartMS-segIdx.Segments[startSegIdx].StartMS)
	relStartSec := float64(relStartMS) / 1000.0

	loopback, err := newLoopbackServer(s.store, segIdx, startSegIdx, lastIdx)
	if err != nil {
		return fmt.Errorf("cutter: start loopback server: %w", err)
	}
	defer func() { _ = loopback.Close() }()

	playlistPath := filepath.Join(workDir, "cut.m3u8")
	if err := loopback.WritePlaylist(playlistPath); err != nil {
		return fmt.Errorf("cutter: write cut playlist: %w", err)
	}

	outPath := filepath.Join(workDir, "out.mp4")
	var (
		args     []string
		extraEnv []string
	)

	switch clip.Format {
	case db.ClipModeCopy:
		args, err = buildCopyFFmpegArgs(segIdx.Container, playlistPath, outPath, relStartSec, durSec, streamOut)
		if err != nil {
			return jobs.NewPermanentError(err)
		}

	case db.ClipModeH264:
		encoder := strings.ToLower(strings.TrimSpace(s.cfg.CutEncoder))
		if encoder == "" {
			encoder = "nvenc"
		}
		args, err = buildH264FFmpegArgs(encoder, segIdx.Container, playlistPath, outPath, relStartSec, durSec, streamOut)
		if err != nil {
			return jobs.NewPermanentError(err)
		}
		if encoder == "libx264" {
			s.logger.Debug("running mode h264 libx264 cut",
				"clip_id", clip.ID,
				"container", segIdx.Container,
				"rel_start_sec", relStartSec,
				"dur_sec", durSec,
				"stream_out", streamOut,
			)
		} else {
			gpuIdx := s.nextNVENCGPU()
			extraEnv = []string{"CUDA_VISIBLE_DEVICES=" + strconv.Itoa(gpuIdx)}
			s.logger.Debug("running mode h264 nvenc cut",
				"clip_id", clip.ID,
				"gpu", gpuIdx,
				"container", segIdx.Container,
				"rel_start_sec", relStartSec,
				"dur_sec", durSec,
				"stream_out", streamOut,
			)
		}
	}

	clipKey := fmt.Sprintf("archives/%s/clips/%s.mp4", clip.ArchiveID.String(), clip.ID.String())
	var uploadedSize int64

	if streamOut {
		uploadedSize, err = s.runFFmpegToStorage(ctx, clip.ID, clipKey, args, extraEnv...)
		if err != nil {
			return err
		}
		if clip.Format == db.ClipModeH264 {
			loopback.SetVerifyKey(clipKey)
			if err := verifyOutputVideo(ctx, s.ffprobeBin(), loopback.VerifyURL(), archive.Height); err != nil {
				s.compensatingDeleteClip(clip.ID, clipKey, "verifyOutputVideo")
				return err
			}
		}
	} else {
		if err := mediautil.RunFFmpeg(ctx, s.ffmpegBin(), args, extraEnv...); err != nil {
			return fmt.Errorf("cutter: mode %s ffmpeg failed: %w", clip.Format, err)
		}
		if clip.Format == db.ClipModeH264 {
			if err := verifyOutputVideo(ctx, s.ffprobeBin(), outPath, archive.Height); err != nil {
				return err
			}
		}

		fi, err := os.Stat(outPath)
		if err != nil {
			return fmt.Errorf("cutter: stat output clip: %w", err)
		}
		if fi.Size() <= 0 {
			return fmt.Errorf("cutter: output clip %q is empty", outPath)
		}

		uploadedSize, err = s.store.PutFile(ctx, clipKey, outPath, "video/mp4")
		if err != nil {
			return fmt.Errorf("cutter: upload clip %q: %w", clipKey, err)
		}
	}

	if err := s.db.CompleteClip(ctx, clip.ID, snappedStartPtr, snappedEndPtr, clipKey, uploadedSize); err != nil {
		s.compensatingDeleteClip(clip.ID, clipKey, "CompleteClip")
		return fmt.Errorf("cutter: mark clip %s complete: %w", clip.ID, err)
	}

	return nil
}

// runFFmpegToStorage streams FFmpeg's fragmented MP4 stdout directly to object
// storage via PutStreamWithSize without staging output media on tmpfs.
func (s *Service) runFFmpegToStorage(
	ctx context.Context,
	clipID uuid.UUID,
	clipKey string,
	args []string,
	extraEnv ...string,
) (int64, error) {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	bin := s.ffmpegBin()
	cmd := exec.CommandContext(runCtx, bin, args...)
	if len(extraEnv) > 0 {
		env := os.Environ()
		for _, kv := range extraEnv {
			if k, v, ok := strings.Cut(kv, "="); ok {
				env = mediautil.SetEnvVar(env, k, v)
			} else if strings.TrimSpace(kv) != "" {
				env = append(env, kv)
			}
		}
		cmd.Env = env
	}

	stderr := &stderrTailBuffer{limit: mediautil.DefaultStderrLimit}
	pr, pw := io.Pipe()
	cmd.Stdout = pw
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		_ = pr.Close()
		_ = pw.Close()
		return 0, fmt.Errorf("cutter: start %s: %w", bin, err)
	}

	var (
		waitErr  error
		waitDone = make(chan struct{})
	)
	go func() {
		defer close(waitDone)
		err := cmd.Wait()
		if err != nil {
			msg := strings.TrimSpace(stderr.String())
			if msg != "" {
				waitErr = fmt.Errorf("%s failed: %w: %s", bin, err, msg)
			} else {
				waitErr = fmt.Errorf("%s failed: %w", bin, err)
			}
			_ = pw.CloseWithError(waitErr)
			cancel()
			return
		}
		_ = pw.Close()
	}()

	uploadedSize, uploadErr := s.store.PutStreamWithSize(runCtx, clipKey, pr, -1, "video/mp4", "")
	if uploadErr != nil {
		cancel()
		_ = pr.CloseWithError(uploadErr)
	} else {
		_ = pr.Close()
	}
	<-waitDone

	if waitErr != nil {
		s.compensatingDeleteClip(clipID, clipKey, "streamed ffmpeg failure")
		if errors.Is(ctx.Err(), context.Canceled) {
			return 0, fmt.Errorf("cutter: streamed ffmpeg cancelled: %w", ctx.Err())
		}
		return 0, fmt.Errorf("cutter: streamed ffmpeg failed: %w", waitErr)
	}
	if uploadErr != nil {
		s.compensatingDeleteClip(clipID, clipKey, "streamed upload failure")
		if errors.Is(ctx.Err(), context.Canceled) {
			return 0, fmt.Errorf("cutter: streamed upload cancelled: %w", ctx.Err())
		}
		return 0, fmt.Errorf("cutter: upload streamed clip %q: %w", clipKey, uploadErr)
	}
	if uploadedSize <= 0 {
		s.compensatingDeleteClip(clipID, clipKey, "empty streamed clip")
		return 0, fmt.Errorf("cutter: streamed clip %q is empty", clipKey)
	}

	return uploadedSize, nil
}

func (s *Service) compensatingDeleteClip(clipID uuid.UUID, clipKey, reason string) {
	delCtx, delCancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer delCancel()
	if delErr := s.store.DeleteObject(delCtx, clipKey); delErr != nil && !storage.IsNotFound(delErr) {
		s.logger.Warn("cutter compensating delete failed",
			"clip_id", clipID,
			"key", clipKey,
			"reason", reason,
			"error", delErr,
		)
	}
}

func verifyOutputVideo(ctx context.Context, ffprobeBin, filePath string, expectedHeight int) error {
	info, err := mediautil.ProbeVideoStream(ctx, ffprobeBin, filePath)
	if err != nil {
		return fmt.Errorf("cutter: probe output video: %w", err)
	}
	if info.Height < minOutputHeight {
		return fmt.Errorf("cutter: output video resolution %dx%d violates >=%dp invariant",
			info.Width, info.Height, minOutputHeight)
	}
	if expectedHeight > 0 && info.Height != expectedHeight {
		return fmt.Errorf("cutter: output video height %d does not match archive height %d",
			info.Height, expectedHeight)
	}
	return nil
}

func (s *Service) nextNVENCGPU() int {
	idx := (s.gpuRR.Add(1) - 1) % uint64(len(s.nvencGPUs))
	return s.nvencGPUs[idx]
}

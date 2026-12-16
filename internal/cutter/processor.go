package cutter

import (
	"context"
	"errors"
	"fmt"
	"os"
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

type storageFileDownloader struct {
	c *storage.Client
}

func (d storageFileDownloader) GetFile(ctx context.Context, key, dstPath string) error {
	if _, err := d.c.DownloadToFile(ctx, key, dstPath); err != nil {
		return fmt.Errorf("download %q: %w", key, err)
	}
	return nil
}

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
	// Strictly enforce tmpfs headroom BEFORE creating scratch directories or downloading media.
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

	outPath := filepath.Join(workDir, "out.mp4")

	var (
		snappedStartPtr *int64
		snappedEndPtr   *int64
	)

	switch clip.Format {
	case db.ClipModeCopy:
		relStartMS := max(int64(0), clip.StartMS-segIdx.Segments[firstIdx].StartMS)
		relStartSec := float64(relStartMS) / 1000.0
		durSec := float64(clip.EndMS-clip.StartMS) / 1000.0
		if durSec <= 0 {
			return jobs.NewPermanentError(fmt.Errorf("cutter: non-positive clip duration %.3fs", durSec))
		}

		// Record exact requested bounds (MP4 elst edit list instructs players to skip pre-roll).
		exactStart := clip.StartMS
		exactEnd := clip.EndMS
		snappedStartPtr = &exactStart
		snappedEndPtr = &exactEnd

		inputPath, err := s.prepareInput(ctx, workDir, segIdx, firstIdx, lastIdx)
		if err != nil {
			return err
		}

		args, err := buildCopyFFmpegArgs(segIdx.Container, inputPath, outPath, relStartSec, durSec)
		if err != nil {
			return jobs.NewPermanentError(err)
		}
		if err := mediautil.RunFFmpeg(ctx, s.ffmpegBin(), args); err != nil {
			return fmt.Errorf("cutter: mode copy ffmpeg failed: %w", err)
		}

	case db.ClipModeH264:
		// Include 1 leading segment so the decoder primes cleanly before clip.StartMS.
		leadIdx := max(0, firstIdx-1)

		relStartMS := max(int64(0), clip.StartMS-segIdx.Segments[leadIdx].StartMS)
		relStartSec := float64(relStartMS) / 1000.0
		durSec := float64(clip.EndMS-clip.StartMS) / 1000.0
		if durSec <= 0 {
			return jobs.NewPermanentError(fmt.Errorf("cutter: non-positive clip duration %.3fs", durSec))
		}

		inputPath, err := s.prepareInput(ctx, workDir, segIdx, leadIdx, lastIdx)
		if err != nil {
			return err
		}

		encoder := strings.ToLower(strings.TrimSpace(s.cfg.CutEncoder))
		if encoder == "" {
			encoder = "nvenc"
		}
		args, err := buildH264FFmpegArgs(encoder, segIdx.Container, inputPath, outPath, relStartSec, durSec)
		if err != nil {
			return jobs.NewPermanentError(err)
		}

		if encoder == "libx264" {
			s.logger.Debug("running mode h264 libx264 cut",
				"clip_id", clip.ID,
				"container", segIdx.Container,
				"rel_start_sec", relStartSec,
				"dur_sec", durSec,
			)
			if err := mediautil.RunFFmpeg(ctx, s.ffmpegBin(), args); err != nil {
				return fmt.Errorf("cutter: mode h264 libx264 ffmpeg failed: %w", err)
			}
		} else {
			gpuIdx := s.nextNVENCGPU()
			s.logger.Debug("running mode h264 nvenc cut",
				"clip_id", clip.ID,
				"gpu", gpuIdx,
				"container", segIdx.Container,
				"rel_start_sec", relStartSec,
				"dur_sec", durSec,
			)
			if err := mediautil.RunFFmpeg(ctx, s.ffmpegBin(), args, "CUDA_VISIBLE_DEVICES="+strconv.Itoa(gpuIdx)); err != nil {
				return fmt.Errorf("cutter: mode h264 ffmpeg (gpu %d) failed: %w", gpuIdx, err)
			}
		}

		if err := verifyOutputVideo(ctx, s.ffprobeBin(), outPath, archive.Height); err != nil {
			return err
		}

	default:
		return jobs.NewPermanentError(fmt.Errorf("cutter: unsupported clip format %q", clip.Format))
	}

	fi, err := os.Stat(outPath)
	if err != nil {
		return fmt.Errorf("cutter: stat output clip: %w", err)
	}
	if fi.Size() <= 0 {
		return fmt.Errorf("cutter: output clip %q is empty", outPath)
	}

	clipKey := fmt.Sprintf("archives/%s/clips/%s.mp4", clip.ArchiveID.String(), clip.ID.String())
	uploadedSize, err := s.store.PutFile(ctx, clipKey, outPath, "video/mp4")
	if err != nil {
		return fmt.Errorf("cutter: upload clip %q: %w", clipKey, err)
	}

	if err := s.db.CompleteClip(ctx, clip.ID, snappedStartPtr, snappedEndPtr, clipKey, uploadedSize); err != nil {
		// Compensating delete so an uploaded clip object is never orphaned if DB completion fails.
		delCtx, delCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer delCancel()
		if delErr := s.store.DeleteObject(delCtx, clipKey); delErr != nil && !storage.IsNotFound(delErr) {
			s.logger.Warn("cutter compensating delete failed after CompleteClip error",
				"clip_id", clip.ID,
				"key", clipKey,
				"error", delErr,
			)
		}
		return fmt.Errorf("cutter: mark clip %s complete: %w", clip.ID, err)
	}

	return nil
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
	tasks := make([]mediautil.DownloadTask, 0, segCount+1)
	orderedPaths := make([]string, 0, segCount+1)

	ext := ".ts"
	if segIdx.Container == containerFMP4 {
		ext = ".m4s"
		initPath := filepath.Join(workDir, "init.mp4")
		tasks = append(tasks, mediautil.DownloadTask{
			Key:     segIdx.InitKey,
			DstPath: initPath,
		})
		orderedPaths = append(orderedPaths, initPath)
	}

	for i := startIdx; i <= endIdx; i++ {
		seg := segIdx.Segments[i]
		localPath := filepath.Join(workDir, fmt.Sprintf("seg_%06d%s", i-startIdx, ext))
		tasks = append(tasks, mediautil.DownloadTask{
			Key:     seg.Key,
			DstPath: localPath,
		})
		orderedPaths = append(orderedPaths, localPath)
	}

	if err := mediautil.DownloadFiles(ctx, storageFileDownloader{c: s.store}, tasks, defaultDownloadConcurrency); err != nil {
		return "", fmt.Errorf("cutter: download segments: %w", err)
	}

	if segIdx.Container == containerFMP4 {
		rawPath := filepath.Join(workDir, "raw.mp4")
		if err := mediautil.ConcatFilesBinary(rawPath, orderedPaths...); err != nil {
			return "", err
		}
		// Remove individual init/m4s files right after concatenation to minimize peak tmpfs footprint.
		for _, p := range orderedPaths {
			_ = os.Remove(p)
		}
		return rawPath, nil
	}

	listPath := filepath.Join(workDir, "list.txt")
	if err := mediautil.WriteConcatList(listPath, orderedPaths); err != nil {
		return "", err
	}
	return listPath, nil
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

// buildH264FFmpegArgs constructs Mode B (frame-accurate full-1080p H.264) FFmpeg arguments
// for either "nvenc" (default, Ada h264_nvenc + CUDA decode) or explicit software "libx264".
// It deliberately omits any scaling filter to uphold the strict full-1080p resolution invariant.
func buildH264FFmpegArgs(encoder, container, inputPath, outPath string, relStartSec, durSec float64) ([]string, error) {
	if relStartSec < 0 {
		relStartSec = 0
	}
	if durSec <= 0 {
		return nil, fmt.Errorf("cutter: duration must be positive, got %.3f", durSec)
	}

	enc := strings.ToLower(strings.TrimSpace(encoder))
	if enc == "" {
		enc = "nvenc"
	}

	ss := fmt.Sprintf("%.3f", relStartSec)
	dur := fmt.Sprintf("%.3f", durSec)

	var (
		useCUDA    bool
		encodeArgs []string
	)
	switch enc {
	case "nvenc":
		useCUDA = true
		encodeArgs = []string{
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
	case "libx264":
		encodeArgs = []string{
			"-t", dur,
			"-c:v", "libx264",
			"-preset", "medium",
			"-crf", "20",
			"-pix_fmt", "yuv420p",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "+faststart",
			outPath,
		}
	default:
		return nil, fmt.Errorf("cutter: unsupported cut encoder %q", encoder)
	}

	args := []string{"-hide_banner", "-loglevel", "error", "-y"}
	if useCUDA {
		args = append(args, "-hwaccel", "cuda")
	}

	switch container {
	case containerFMP4:
		args = append(args, "-ss", ss, "-i", inputPath)
		return append(args, encodeArgs...), nil

	case containerMPEGTS:
		args = append(args, "-f", "concat", "-safe", "0", "-i", inputPath, "-ss", ss)
		return append(args, encodeArgs...), nil

	default:
		return nil, fmt.Errorf("cutter: unsupported container %q for h264 mode", container)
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

package ingest

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	singleFileDownloadMaxAttempts = 6
	singleFileSegmentTimeSec      = 10
	singleFileCopyBufSize         = 256 * 1024
)

type singleFileIngestResult struct {
	Entries         []storage.SegmentEntry
	TotalDurationMS int64
	TotalBytes      int64
	Width           int
	Height          int
	FPS             float64
}

// ingestSingleFileToMinIO downloads a monolithic HTTP video file into QuotaGuard-protected
// scratch storage, probes and verifies the >=1920x1080 archival invariant, losslessly segments
// it into 10-second MPEG-TS HLS segments preserving original PID/stream order (-map 0 -dn -c copy),
// and uploads all segments concurrently to MinIO.
func (m *Manager) ingestSingleFileToMinIO(
	ctx context.Context,
	archiveID uuid.UUID,
	resolved *ResolvedVOD,
	startedAt time.Time,
	onProgress func(current, total int, msg string),
) (*singleFileIngestResult, error) {
	if resolved == nil || strings.TrimSpace(resolved.FileURL) == "" {
		return nil, fmt.Errorf("ingest: single_file resolved VOD has empty FileURL")
	}
	report := func(cur, total int, msg string) {
		if onProgress != nil {
			onProgress(cur, total, msg)
		}
	}

	workDir, err := m.ensureIngestScratchDir(archiveID)
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(workDir)

	ext := strings.ToLower(strings.TrimSpace(resolved.FileExt))
	if ext == "" || !strings.HasPrefix(ext, ".") {
		ext = ".ts"
	}
	srcPath := filepath.Join(workDir, "source"+ext)

	client := resolved.HTTPClient
	if client == nil {
		client = m.directHTTP
	}

	report(0, 100, fmt.Sprintf("Downloading source media (%s)", ext))
	if err := downloadFileWithResume(ctx, client, resolved.FileURL, srcPath, func(got, total int64) {
		if total > 0 {
			pct := int((got * 45) / total)
			report(pct, 100, fmt.Sprintf("Downloading source media (%.1f / %.1f GiB)", float64(got)/(1024*1024*1024), float64(total)/(1024*1024*1024)))
		} else {
			report(20, 100, fmt.Sprintf("Downloading source media (%.1f GiB)", float64(got)/(1024*1024*1024)))
		}
	}); err != nil {
		return nil, fmt.Errorf("ingest: download single-file source %s: %w", resolved.FileURL, err)
	}

	report(48, 100, "Probing downloaded source video")
	ffprobeBin := strings.TrimSpace(m.cfg.FFprobeBin)
	if ffprobeBin == "" {
		ffprobeBin = "ffprobe"
	}
	info, err := mediautil.ProbeVideoStream(ctx, ffprobeBin, srcPath)
	if err != nil {
		return nil, fmt.Errorf("ingest: probe single-file source: %w", err)
	}
	if err := validateArchivalResolution(archiveID.String(), info.Width, info.Height, m.cfg.TwitchMinSourceHeight); err != nil {
		return nil, err
	}

	// Ensure tmpfs has enough room for the segmented copy alongside source before running FFmpeg.
	if m.quota != nil {
		if err := m.quota.RequireFree(0); err != nil {
			return nil, fmt.Errorf("ingest: scratch quota check before segmentation: %w", err)
		}
	}

	segDir := filepath.Join(workDir, "segs")
	if err := os.MkdirAll(segDir, 0o750); err != nil {
		return nil, fmt.Errorf("ingest: create segment scratch dir: %w", err)
	}

	report(50, 100, "Segmenting source losslessly into MPEG-TS HLS")
	playlistPath := filepath.Join(segDir, "index.m3u8")
	segPattern := filepath.Join(segDir, "seg_%06d.ts")
	ffmpegBin := strings.TrimSpace(m.cfg.FFmpegBin)
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}
	// Preserve exact audio-first PID/stream order (-map 0 -dn -c copy) per media_pipeline.md.
	ffArgs := []string{
		"-hide_banner", "-loglevel", "warning", "-y",
		"-i", srcPath,
		"-map", "0", "-dn",
		"-c", "copy",
		"-f", "hls",
		"-hls_time", fmt.Sprintf("%d", singleFileSegmentTimeSec),
		"-hls_list_size", "0",
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "mpegts",
		"-hls_segment_filename", segPattern,
		playlistPath,
	}
	if err := mediautil.RunFFmpeg(ctx, ffmpegBin, ffArgs); err != nil {
		return nil, fmt.Errorf("ingest: lossless HLS segmentation failed: %w", err)
	}

	// Free the monolithic source file immediately to reclaim tmpfs space before uploading segments.
	_ = os.Remove(srcPath)

	rawM3U8, err := os.ReadFile(playlistPath)
	if err != nil {
		return nil, fmt.Errorf("ingest: read segmented playlist: %w", err)
	}
	parsed, err := twitch.ParseMediaPlaylist(string(rawM3U8), "")
	if err != nil {
		return nil, fmt.Errorf("ingest: parse segmented playlist: %w", err)
	}
	if len(parsed.Segments) == 0 {
		return nil, fmt.Errorf("ingest: lossless segmentation produced 0 segments")
	}

	localPaths := make([]string, len(parsed.Segments))
	for i, seg := range parsed.Segments {
		localPaths[i] = filepath.Join(segDir, filepath.Base(seg.URL))
	}

	segBytes, err := m.uploadLocalSegmentsToMinIO(ctx, archiveID, localPaths, func(done, total int) {
		pct := 60
		if total > 0 {
			pct = 60 + (done*38)/total
		}
		report(pct, 100, fmt.Sprintf("Uploading segments to MinIO (%d/%d)", done, total))
	})
	if err != nil {
		return nil, err
	}

	entries := make([]storage.SegmentEntry, len(parsed.Segments))
	var cursorMS int64
	var totalBytes int64
	for i, seg := range parsed.Segments {
		durMS := max(int64(0), seg.DurationMS)
		pdtStr := ""
		if !startedAt.IsZero() {
			pdtStr = startedAt.UTC().Add(time.Duration(cursorMS) * time.Millisecond).Format(time.RFC3339Nano)
		}
		muted := overlapsMutedRange(cursorMS, cursorMS+durMS, resolved.MutedSegments)
		entries[i] = storage.SegmentEntry{
			Seq:           i,
			Key:           h264SegmentKey(archiveID, i),
			StartMS:       cursorMS,
			DurationMS:    durMS,
			Bytes:         segBytes[i],
			Discontinuity: seg.Discontinuity,
			Muted:         muted,
			PDT:           pdtStr,
		}
		cursorMS += durMS
		totalBytes += segBytes[i]
	}

	return &singleFileIngestResult{
		Entries:         entries,
		TotalDurationMS: cursorMS,
		TotalBytes:      totalBytes,
		Width:           info.Width,
		Height:          info.Height,
		FPS:             sanitizeFPS(info.FPS),
	}, nil
}

func (m *Manager) ensureIngestScratchDir(archiveID uuid.UUID) (string, error) {
	rel := filepath.Join("ingest", archiveID.String())
	if m.quota != nil {
		if err := m.quota.RequireFree(0); err != nil {
			return "", fmt.Errorf("ingest: scratch quota check: %w", err)
		}
		return m.quota.EnsureDir(rel)
	}
	base := strings.TrimSpace(m.cfg.TmpDir)
	if base == "" {
		base = os.TempDir()
	}
	dir := filepath.Join(base, rel)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", fmt.Errorf("ingest: mkdir scratch %q: %w", dir, err)
	}
	return dir, nil
}

func (m *Manager) uploadLocalSegmentsToMinIO(
	ctx context.Context,
	archiveID uuid.UUID,
	localPaths []string,
	onProgress func(done, total int),
) ([]int64, error) {
	concurrency := m.cfg.BackfillConcurrency
	if concurrency <= 0 {
		concurrency = defaultBackfillConcurrency
	}
	if concurrency > len(localPaths) {
		concurrency = len(localPaths)
	}

	type upJob struct {
		index int
		path  string
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobsCh := make(chan upJob, concurrency*2)
	segBytes := make([]int64, len(localPaths))

	var (
		errOnce  sync.Once
		firstErr error
		wg       sync.WaitGroup
		doneCnt  atomic.Int64
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobsCh {
				if workCtx.Err() != nil {
					return
				}
				data, err := os.ReadFile(job.path)
				if err != nil {
					recordErr(fmt.Errorf("ingest: read local segment %d (%s): %w", job.index, job.path, err))
					return
				}
				key := h264SegmentKey(archiveID, job.index)
				segCtx, cancelSeg := context.WithTimeout(workCtx, backfillSegmentTimeout)
				err = putBytesWithRetry(segCtx, m.store, key, data, "video/mp2t")
				cancelSeg()
				if err != nil {
					metrics.IngestSegmentsTotal.WithLabelValues("backfill", "upload_error").Inc()
					recordErr(fmt.Errorf("ingest: upload local segment %d (%s): %w", job.index, key, err))
					return
				}
				metrics.IngestSegmentsTotal.WithLabelValues("backfill", "ok").Inc()
				metrics.IngestBytesTotal.WithLabelValues("backfill").Add(float64(len(data)))
				segBytes[job.index] = int64(len(data))
				done := int(doneCnt.Add(1))
				if onProgress != nil {
					onProgress(done, len(localPaths))
				}
			}
		}()
	}

enqueueLoop:
	for i, p := range localPaths {
		select {
		case <-workCtx.Done():
			break enqueueLoop
		case jobsCh <- upJob{index: i, path: p}:
		}
	}
	close(jobsCh)
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return segBytes, nil
}

// downloadFileWithResume streams url into dstPath, resuming via HTTP Range headers on transient failures.
func downloadFileWithResume(
	ctx context.Context,
	client *http.Client,
	targetURL, dstPath string,
	onProgress func(got, total int64),
) error {
	if client == nil {
		client = newDirectExternalHTTPClient()
	}

	var offset int64
	if st, err := os.Stat(dstPath); err == nil && st.Size() > 0 {
		offset = st.Size()
	}

	buf := make([]byte, singleFileCopyBufSize)
	var lastErr error
	for attempt := 0; attempt < singleFileDownloadMaxAttempts; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
		if err != nil {
			return err
		}
		req.Header.Set("User-Agent", archiveOrgUserAgent)
		if offset > 0 {
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
		}

		resp, err := client.Do(req)
		if err != nil {
			lastErr = err
			if !sleepContext(ctx, time.Second<<min(attempt, 4)) {
				return ctx.Err()
			}
			continue
		}

		if resp.StatusCode == http.StatusRequestedRangeNotSatisfiable && offset > 0 {
			resp.Body.Close()
			return nil
		}

		openFlags := os.O_CREATE | os.O_WRONLY
		var expectedTotal int64 = -1
		switch resp.StatusCode {
		case http.StatusOK:
			// Server ignored Range or offset == 0: write from start.
			offset = 0
			openFlags |= os.O_TRUNC
			if resp.ContentLength > 0 {
				expectedTotal = resp.ContentLength
			}
		case http.StatusPartialContent:
			openFlags |= os.O_APPEND
			if resp.ContentLength > 0 {
				expectedTotal = offset + resp.ContentLength
			}
		default:
			resp.Body.Close()
			statusErr := &httpStatusError{URL: targetURL, StatusCode: resp.StatusCode, Status: resp.Status}
			if !isArchiveOrgRetryableStatus(statusErr) {
				return statusErr
			}
			lastErr = statusErr
			if !sleepContext(ctx, time.Second<<min(attempt, 4)) {
				return ctx.Err()
			}
			continue
		}

		f, err := os.OpenFile(dstPath, openFlags, 0o600)
		if err != nil {
			resp.Body.Close()
			return err
		}

		lastReport := time.Now()
		var copyErr error
		for {
			n, rErr := resp.Body.Read(buf)
			if n > 0 {
				if _, wErr := f.Write(buf[:n]); wErr != nil {
					copyErr = wErr
					break
				}
				offset += int64(n)
				if onProgress != nil && time.Since(lastReport) >= 2*time.Second {
					onProgress(offset, expectedTotal)
					lastReport = time.Now()
				}
			}
			if rErr != nil {
				if rErr != io.EOF {
					copyErr = rErr
				}
				break
			}
		}
		closeErr := f.Close()
		resp.Body.Close()
		if copyErr == nil && closeErr == nil {
			if expectedTotal > 0 && offset < expectedTotal {
				lastErr = fmt.Errorf("short download: got %d of %d bytes", offset, expectedTotal)
				if !sleepContext(ctx, time.Second<<min(attempt, 4)) {
					return ctx.Err()
				}
				continue
			}
			if onProgress != nil {
				onProgress(offset, expectedTotal)
			}
			return nil
		}
		if copyErr != nil {
			lastErr = copyErr
		} else {
			lastErr = closeErr
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !sleepContext(ctx, time.Second<<min(attempt, 4)) {
			return ctx.Err()
		}
	}
	return fmt.Errorf("download failed after %d attempts: %w", singleFileDownloadMaxAttempts, lastErr)
}

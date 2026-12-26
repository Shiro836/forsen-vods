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
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	singleFileDownloadMaxAttempts = 10
	singleFileSegmentTimeSec      = 10
	singleFileCopyBufSize         = 256 * 1024
	singleFileParallelMinBytes    = 32 * 1024 * 1024 // Enable parallel Range chunks for files >= 32 MiB
	singleFileParallelChunkBytes  = 4 * 1024 * 1024  // 4 MiB Range chunks for fine multi-proxy striping & fast straggler recovery
	singleFileChunkAttemptTimeout = 180 * time.Second
	singleFileSlotWaitInterval    = 45 * time.Second
)

var singleFileChunkIdleTimeout = 30 * time.Second

type singleFileIngestResult struct {
	Entries                []mediautil.SegmentEntry
	TotalDurationMS        int64
	TotalBytes             int64
	Width                  int
	Height                 int
	FPS                    float64
	AuthoritativeStartedAt time.Time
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

	urls := append([]string{resolved.FileURL}, resolved.FileFallbackURLs...)
	report(0, 100, fmt.Sprintf("Downloading source media (%s)", ext))
	if err := downloadFileParallelWithMirrors(ctx, client, urls, srcPath, resolved.DownloadConcurrency, singleFileParallelMinBytes, singleFileParallelChunkBytes, func(got, total int64) {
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

	// Extract authoritative Twitch in-band ID3v2.4 TDEN timestamps BEFORE FFmpeg -dn strips timed_id3.
	var (
		id3TL       *mediautil.MPEGTSID3Timeline
		authStart   time.Time
		preRollMS   int64
		hasAuthTime bool
	)
	if ext == ".ts" {
		if scanned, scanErr := mediautil.ScanFileTwitchID3Timeline(srcPath); scanErr != nil {
			m.logger.Warn("ingest: scan single-file MPEG-TS ID3 timeline failed; falling back to metadata start time",
				"archive_id", archiveID,
				"err", scanErr,
			)
		} else if scanned != nil {
			id3TL = scanned
			if sUTC, prMS, ok := scanned.AuthoritativeStartTime(); ok {
				authStart = sUTC
				preRollMS = prMS
				hasAuthTime = true
				m.logger.Info("ingest: extracted authoritative in-band ID3 start time from monolithic .ts",
					"archive_id", archiveID,
					"hint_started_at", startedAt.UTC().Format(time.RFC3339),
					"id3_started_at", authStart.Format(time.RFC3339Nano),
					"preroll_ad_ms", preRollMS,
					"id3_tags", len(scanned.Tags),
				)
			}
		}
	}
	effectiveStart := startedAt.UTC()
	if hasAuthTime {
		effectiveStart = authStart
	}

	// Serialize peak-tmpfs segmentation (source.ts + segs/ coexist briefly) so two concurrent
	// single-file downloads never double-spike tmpfs simultaneously.
	releaseSegSlot, err := m.acquireSingleFileSegSlot(ctx)
	if err != nil {
		return nil, err
	}
	defer releaseSegSlot()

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
	releaseSegSlot()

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

	entries := make([]mediautil.SegmentEntry, len(parsed.Segments))
	var cursorMS int64
	var totalBytes int64
	for i, seg := range parsed.Segments {
		durMS := max(int64(0), seg.DurationMS)
		pdtStr := ""
		if id3TL != nil {
			if cursorMS >= preRollMS {
				if wt, ok := id3TL.WallTimeAtMediaOffsetMS(cursorMS); ok {
					pdtStr = wt.Format(time.RFC3339Nano)
				}
			}
		} else if !effectiveStart.IsZero() {
			pdtStr = effectiveStart.Add(time.Duration(cursorMS) * time.Millisecond).Format(time.RFC3339Nano)
		}
		muted := overlapsMutedRange(cursorMS, cursorMS+durMS, resolved.MutedSegments)
		entries[i] = mediautil.SegmentEntry{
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

	// If the leading bytes were a 30fps pre-roll Twitch ad slate, re-probe segment past preRollMS
	// so the archive records the real 60fps stream framerate.
	fps := sanitizeFPS(info.FPS)
	if preRollMS > 0 && fps < 50 && len(localPaths) > 1 {
		for i, e := range entries {
			if e.StartMS >= preRollMS && i < len(localPaths) {
				if postInfo, pErr := mediautil.ProbeVideoStream(ctx, ffprobeBin, localPaths[i]); pErr == nil && postInfo.FPS > fps {
					fps = sanitizeFPS(postInfo.FPS)
				}
				break
			}
		}
	}

	return &singleFileIngestResult{
		Entries:                entries,
		TotalDurationMS:        cursorMS,
		TotalBytes:             totalBytes,
		Width:                  info.Width,
		Height:                 info.Height,
		FPS:                    fps,
		AuthoritativeStartedAt: authStart,
	}, nil
}

func (m *Manager) ensureIngestScratchDir(archiveID uuid.UUID) (string, error) {
	if m.quota == nil {
		return "", fmt.Errorf("ingest: QuotaGuard is required for scratch staging")
	}
	if err := m.quota.RequireFree(0); err != nil {
		return "", fmt.Errorf("ingest: scratch quota check: %w", err)
	}
	return m.quota.EnsureDir(filepath.Join("ingest", archiveID.String()))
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

// probeParallelRangeSupport inspects mirrors via HEAD to see whether the remote file
// supports HTTP byte ranges and has a known Content-Length.
func probeParallelRangeSupport(ctx context.Context, client *http.Client, urls []string) (int64, bool) {
	for _, u := range urls {
		reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodHead, u, nil)
		if err != nil {
			cancel()
			continue
		}
		req.Header.Set("User-Agent", archiveOrgUserAgent)
		resp, err := client.Do(req)
		cancel()
		if err != nil {
			continue
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK && resp.ContentLength > 0 &&
			strings.Contains(strings.ToLower(resp.Header.Get("Accept-Ranges")), "bytes") {
			return resp.ContentLength, true
		}
	}
	return 0, false
}

// downloadFileParallelWithMirrors downloads a file using concurrent HTTP Range chunks
// adaptively routed across mirror URLs when the server supports byte ranges and the file
// exceeds minParallelBytes; otherwise it falls back cleanly to single-stream downloadFileWithResume.
func downloadFileParallelWithMirrors(
	ctx context.Context,
	client *http.Client,
	rawURLs []string,
	dstPath string,
	concurrency int,
	minParallelBytes int64,
	chunkBytes int64,
	onProgress func(got, total int64),
) error {
	return downloadFileParallelWithSelector(ctx, client, newMirrorSelector(), rawURLs, dstPath, concurrency, minParallelBytes, chunkBytes, onProgress)
}

func downloadFileParallelWithSelector(
	ctx context.Context,
	client *http.Client,
	selector *mirrorSelector,
	rawURLs []string,
	dstPath string,
	concurrency int,
	minParallelBytes int64,
	chunkBytes int64,
	onProgress func(got, total int64),
) error {
	var mirrors []string
	seen := make(map[string]struct{}, len(rawURLs))
	for _, u := range rawURLs {
		trimmed := strings.TrimSpace(u)
		if trimmed == "" {
			continue
		}
		if _, dup := seen[trimmed]; dup {
			continue
		}
		seen[trimmed] = struct{}{}
		mirrors = append(mirrors, trimmed)
	}
	if len(mirrors) == 0 {
		return fmt.Errorf("ingest: empty download URL list")
	}
	if client == nil {
		client = newDirectExternalHTTPClient()
	}
	if selector == nil {
		selector = newMirrorSelector()
	}
	if concurrency <= 1 {
		return downloadFileWithResume(ctx, client, mirrors[0], dstPath, onProgress)
	}

	totalSize, ok := probeParallelRangeSupport(ctx, client, mirrors)
	if !ok || totalSize < minParallelBytes {
		return downloadFileWithResume(ctx, client, mirrors[0], dstPath, onProgress)
	}
	if chunkBytes <= 0 {
		chunkBytes = singleFileParallelChunkBytes
	}

	f, err := os.OpenFile(dstPath, os.O_CREATE|os.O_RDWR|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if err := f.Truncate(totalSize); err != nil {
		_ = f.Close()
		return err
	}

	type rangeChunk struct {
		index int
		start int64
		end   int64 // inclusive
	}
	var chunks []rangeChunk
	for off, idx := int64(0), 0; off < totalSize; off, idx = off+chunkBytes, idx+1 {
		end := off + chunkBytes - 1
		if end >= totalSize {
			end = totalSize - 1
		}
		chunks = append(chunks, rangeChunk{index: idx, start: off, end: end})
	}
	workers := min(concurrency, len(chunks))

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobsCh := make(chan rangeChunk, workers*2)
	var (
		errOnce    sync.Once
		firstErr   error
		wg         sync.WaitGroup
		gotBytes   atomic.Int64
		reportMu   sync.Mutex
		lastReport = time.Now()
	)
	recordErr := func(e error) {
		errOnce.Do(func() {
			firstErr = e
			cancel()
		})
	}

	watchTick := 500 * time.Millisecond
	if selector.slowAbortMin > 0 && selector.slowAbortMin < watchTick {
		watchTick = max(25*time.Millisecond, selector.slowAbortMin/3)
	}
	idleTimeout := singleFileChunkIdleTimeout
	if idleTimeout > 0 && idleTimeout/3 < watchTick {
		watchTick = max(25*time.Millisecond, idleTimeout/3)
	}

	downloadRangeChunk := func(ch rangeChunk) error {
		expected := ch.end - ch.start + 1
		var lastErr error
		buf := make([]byte, singleFileCopyBufSize)
		tried := make(map[string]struct{}, len(mirrors))
		for attempt := 0; attempt < singleFileDownloadMaxAttempts; attempt++ {
			if workCtx.Err() != nil {
				return workCtx.Err()
			}
			targetURL, wait, release := selector.Select(mirrors, tried)
			if wait > 0 {
				if !sleepContext(workCtx, wait) {
					release()
					return workCtx.Err()
				}
			}

			attemptStart := time.Now()
			reqCtx, cancelReq := context.WithTimeout(workCtx, singleFileChunkAttemptTimeout)
			req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
			if err != nil {
				cancelReq()
				release()
				return err
			}
			req.Header.Set("User-Agent", archiveOrgUserAgent)
			req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", ch.start, ch.end))

			// Watchdog always enforces idle-read stalls (zero bytes for idleTimeout) and,
			// before the final 2 attempts, aborts crawling or header-stalled transfers when a
			// healthy faster mirror exists.
			var (
				writtenAtomic   atomic.Int64
				lastProgressNS  atomic.Int64
				headersReceived atomic.Bool
				abortedSlow     atomic.Bool
				abortedIdle     atomic.Bool
				watchDone       = make(chan struct{})
			)
			lastProgressNS.Store(attemptStart.UnixNano())
			allowSlowAbort := len(mirrors) > 1 && attempt < 3
			if allowSlowAbort || idleTimeout > 0 {
				go func() {
					ticker := time.NewTicker(watchTick)
					defer ticker.Stop()
					for {
						select {
						case <-watchDone:
							return
						case <-reqCtx.Done():
							return
						case <-ticker.C:
							elapsed := time.Since(attemptStart)
							if !headersReceived.Load() {
								if allowSlowAbort {
									if hLimit := selector.HeaderStallTimeout(targetURL, mirrors); hLimit > 0 && elapsed >= hLimit {
										abortedSlow.Store(true)
										cancelReq()
										return
									}
								}
								continue
							}
							if idleTimeout > 0 && time.Since(time.Unix(0, lastProgressNS.Load())) >= idleTimeout {
								abortedIdle.Store(true)
								cancelReq()
								return
							}
							if allowSlowAbort && selector.ShouldAbortSlowTransfer(targetURL, mirrors, writtenAtomic.Load(), elapsed) {
								abortedSlow.Store(true)
								cancelReq()
								return
							}
						}
					}
				}()
			}

			resp, err := client.Do(req)
			if err != nil {
				close(watchDone)
				cancelReq()
				release()
				elapsed := time.Since(attemptStart)
				if abortedSlow.Load() {
					selector.RecordSlowSample(targetURL, 1, elapsed)
					tried[targetURL] = struct{}{}
					cycledAll := len(tried) >= len(mirrors)
					if cycledAll {
						clear(tried)
					}
					lastErr = fmt.Errorf("aborted slow header response from %s after %s", mirrorHostKey(targetURL), elapsed.Round(time.Millisecond))
					if !cycledAll && selector.HasHealthyAlternate(mirrors, targetURL) {
						continue
					}
					if !sleepContext(workCtx, time.Second<<min(attempt, 4)) {
						return workCtx.Err()
					}
					continue
				}
				selector.RecordFailure(targetURL, 0, false)
				tried[targetURL] = struct{}{}
				if len(tried) >= len(mirrors) {
					clear(tried)
				}
				lastErr = err
				if len(mirrors) > 1 && selector.HasHealthyAlternate(mirrors, targetURL) {
					continue
				}
				if !sleepContext(workCtx, time.Second<<min(attempt, 4)) {
					return workCtx.Err()
				}
				continue
			}

			lastProgressNS.Store(time.Now().UnixNano())
			headersReceived.Store(true)
			if resp.StatusCode != http.StatusPartialContent {
				retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
				_ = resp.Body.Close()
				close(watchDone)
				cancelReq()
				release()
				statusErr := &httpStatusError{
					URL:        targetURL,
					StatusCode: resp.StatusCode,
					Status:     resp.Status,
					RetryAfter: retryAfter,
				}
				if !isArchiveOrgRetryableStatus(statusErr) {
					return statusErr
				}
				isRateLimit := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable
				selector.RecordFailure(targetURL, retryAfter, isRateLimit)
				tried[targetURL] = struct{}{}
				if len(tried) >= len(mirrors) {
					clear(tried)
				}
				lastErr = statusErr
				if len(mirrors) > 1 && selector.HasHealthyAlternate(mirrors, targetURL) {
					continue
				}
				backoff := time.Second << min(attempt, 4)
				if retryAfter > backoff {
					backoff = retryAfter
				}
				if !sleepContext(workCtx, backoff) {
					return workCtx.Err()
				}
				continue
			}

			var written int64
			var readErr error
			for {
				n, rErr := resp.Body.Read(buf)
				if n > 0 {
					if written+int64(n) > expected {
						n = int(expected - written)
					}
					if n > 0 {
						if _, wErr := f.WriteAt(buf[:n], ch.start+written); wErr != nil {
							readErr = wErr
							break
						}
						written += int64(n)
						writtenAtomic.Store(written)
						lastProgressNS.Store(time.Now().UnixNano())
						cur := gotBytes.Add(int64(n))
						if onProgress != nil {
							reportMu.Lock()
							if time.Since(lastReport) >= 2*time.Second {
								lastReport = time.Now()
								reportMu.Unlock()
								onProgress(cur, totalSize)
							} else {
								reportMu.Unlock()
							}
						}
					}
				}
				if rErr != nil {
					if rErr != io.EOF {
						readErr = rErr
					}
					break
				}
				if written >= expected {
					break
				}
			}
			_ = resp.Body.Close()
			close(watchDone)
			cancelReq()
			release()

			elapsed := time.Since(attemptStart)
			if readErr == nil && written == expected {
				selector.RecordSuccess(targetURL, written, elapsed)
				return nil
			}
			// Subtract any partial progress before retrying this chunk.
			if written > 0 {
				gotBytes.Add(-written)
			}
			if abortedIdle.Load() {
				selector.RecordFailure(targetURL, 0, false)
				tried[targetURL] = struct{}{}
				if len(tried) >= len(mirrors) {
					clear(tried)
				}
				lastErr = fmt.Errorf("stalled range chunk %d from %s (0 bytes for %s after %d bytes)", ch.index, mirrorHostKey(targetURL), idleTimeout.Round(time.Millisecond), written)
				if len(mirrors) > 1 && selector.HasHealthyAlternate(mirrors, targetURL) {
					continue
				}
				if !sleepContext(workCtx, time.Second<<min(attempt, 4)) {
					return workCtx.Err()
				}
				continue
			}
			if abortedSlow.Load() {
				selector.RecordSlowSample(targetURL, max(int64(1), written), elapsed)
				tried[targetURL] = struct{}{}
				cycledAll := len(tried) >= len(mirrors)
				if cycledAll {
					clear(tried)
				}
				lastErr = fmt.Errorf("aborted crawling range chunk %d from %s (%d bytes in %s)", ch.index, mirrorHostKey(targetURL), written, elapsed.Round(time.Millisecond))
				if !cycledAll && selector.HasHealthyAlternate(mirrors, targetURL) {
					continue
				}
				if !sleepContext(workCtx, time.Second<<min(attempt, 4)) {
					return workCtx.Err()
				}
				continue
			}
			selector.RecordFailure(targetURL, 0, false)
			tried[targetURL] = struct{}{}
			if len(tried) >= len(mirrors) {
				clear(tried)
			}
			if readErr != nil {
				lastErr = readErr
			} else {
				lastErr = fmt.Errorf("short range chunk %d (%d-%d): got %d of %d bytes", ch.index, ch.start, ch.end, written, expected)
			}
			if len(mirrors) > 1 && selector.HasHealthyAlternate(mirrors, targetURL) {
				continue
			}
			if !sleepContext(workCtx, time.Second<<min(attempt, 4)) {
				return workCtx.Err()
			}
		}
		return fmt.Errorf("chunk %d (%d-%d) failed after %d attempts: %w", ch.index, ch.start, ch.end, singleFileDownloadMaxAttempts, lastErr)
	}

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ch := range jobsCh {
				if workCtx.Err() != nil {
					return
				}
				if err := downloadRangeChunk(ch); err != nil {
					recordErr(err)
					return
				}
			}
		}()
	}

enqueueChunks:
	for _, ch := range chunks {
		select {
		case <-workCtx.Done():
			break enqueueChunks
		case jobsCh <- ch:
		}
	}
	close(jobsCh)
	wg.Wait()

	closeErr := f.Close()
	if firstErr != nil {
		return firstErr
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if onProgress != nil {
		onProgress(totalSize, totalSize)
	}
	return nil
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
			retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
			resp.Body.Close()
			statusErr := &httpStatusError{URL: targetURL, StatusCode: resp.StatusCode, Status: resp.Status, RetryAfter: retryAfter}
			if !isArchiveOrgRetryableStatus(statusErr) {
				return statusErr
			}
			lastErr = statusErr
			backoff := time.Second << min(attempt, 4)
			if retryAfter > backoff {
				backoff = retryAfter
			}
			if !sleepContext(ctx, backoff) {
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

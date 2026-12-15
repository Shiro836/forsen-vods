package transcode

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	spriteCols           = 10
	spriteRows           = 10
	spriteFramesPerSheet = spriteCols * spriteRows
	spriteTileWidth      = 160
	spriteTileHeight     = 90
	spriteWebPQuality    = 74
	spriteDownloadConc   = 4
	spriteBatchWorkers   = 6
)

// GenerateSprites generates 10x10 160x90 hover-scrubbing WebP sprite sheets in
// 25-minute batches (without staging the full VOD), uploads each sheet and
// thumbs.vtt to MinIO, and records the VTT key in PostgreSQL.
func (w *Worker) GenerateSprites(ctx context.Context, archive *db.Archive, segIdx *storage.SegmentIndex, onProgress ...func(done, total int)) (string, error) {
	var progressCb func(done, total int, msg string)
	if len(onProgress) > 0 && onProgress[0] != nil {
		legacy := onProgress[0]
		progressCb = func(done, total int, _ string) {
			legacy(done, total)
		}
	}
	return w.GenerateSpritesWithProgress(ctx, archive, segIdx, progressCb)
}

// GenerateSpritesWithProgress generates 10x10 160x90 hover-scrubbing WebP sprite sheets
// in 25-minute batches and reports live sheet progress through onProgress without
// requiring a legacy transcode_jobs row.
func (w *Worker) GenerateSpritesWithProgress(
	ctx context.Context,
	archive *db.Archive,
	segIdx *storage.SegmentIndex,
	onProgress func(done, total int, msg string),
) (string, error) {
	if archive == nil {
		return "", fmt.Errorf("transcode: generate sprites: archive is nil")
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return "", fmt.Errorf("transcode: generate sprites for archive %s: segment index is empty", archive.ID)
	}

	intervalSec := w.cfg.SpriteIntervalSec
	if intervalSec <= 0 {
		intervalSec = 15
	}

	totalDurationMS := segIdx.TotalDurationMS
	if totalDurationMS <= 0 {
		totalDurationMS = segIdx.Segments[len(segIdx.Segments)-1].EndMS()
	}
	if totalDurationMS <= 0 {
		return "", fmt.Errorf("transcode: generate sprites for archive %s: invalid total duration %d", archive.ID, totalDurationMS)
	}

	batchDurationMS := int64(spriteFramesPerSheet) * int64(intervalSec) * 1000
	numBatches := int((totalDurationMS + batchDurationMS - 1) / batchDurationMS)
	if numBatches < 1 {
		numBatches = 1
	}

	thumbsBaseDir, err := w.quota.EnsureDir(filepath.Join("thumbs", archive.ID.String()))
	if err != nil {
		return "", fmt.Errorf("transcode: ensure thumbs scratch dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(thumbsBaseDir)
	}()

	var initPath string
	isFMP4 := strings.EqualFold(segIdx.Container, "fmp4")
	if isFMP4 {
		if strings.TrimSpace(segIdx.InitKey) == "" {
			return "", fmt.Errorf("transcode: generate sprites for fmp4 archive %s: missing init_key", archive.ID)
		}
		if err := w.quota.RequireFree(w.cfg.TmpMinFreeGiB); err != nil {
			return "", fmt.Errorf("transcode: scratch quota check before init download: %w", err)
		}
		initPath = filepath.Join(thumbsBaseDir, "init.mp4")
		if _, err := w.storage.DownloadToFile(ctx, segIdx.InitKey, initPath); err != nil {
			return "", fmt.Errorf("transcode: download fmp4 init %q: %w", segIdx.InitKey, err)
		}
	}

	if onProgress != nil {
		onProgress(0, numBatches, fmt.Sprintf("Generating hover sprites (0/%d sheets)", numBatches))
	}

	w.logger.Info("starting sprite generation",
		"archive_id", archive.ID,
		"batches", numBatches,
		"workers", min(spriteBatchWorkers, numBatches),
		"interval_sec", intervalSec,
		"nvdec_gpu", w.cfg.SpriteNVDECGPU,
	)

	poolCtx, poolCancel := context.WithCancel(ctx)
	defer poolCancel()

	batchCh := make(chan int, numBatches)
	for batchIdx := 0; batchIdx < numBatches; batchIdx++ {
		batchCh <- batchIdx
	}
	close(batchCh)

	workers := spriteBatchWorkers
	if w.cfg.SpriteNVDECGPU >= 0 && workers > 2 {
		workers = 2 // Avoid saturating a single GPU NVDEC engine when CUDA decode is enabled
	}
	if workers > numBatches {
		workers = numBatches
	}

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
		doneCnt  atomic.Int64
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for batchIdx := range batchCh {
				if poolCtx.Err() != nil {
					return
				}
				if err := w.quota.RequireFree(w.cfg.TmpMinFreeGiB); err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("transcode: scratch quota check before sprite batch %d: %w", batchIdx, err)
						poolCancel()
					})
					return
				}

				batchStartMS := int64(batchIdx) * batchDurationMS
				batchEndMS := batchStartMS + batchDurationMS
				if batchEndMS > totalDurationMS {
					batchEndMS = totalDurationMS
				}

				firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(batchStartMS, batchEndMS)
				if !ok {
					w.logger.Warn("sprite batch has no overlapping segments, skipping",
						"archive_id", archive.ID,
						"batch", batchIdx,
						"start_ms", batchStartMS,
						"end_ms", batchEndMS,
					)
				} else if err := w.generateSpriteBatch(
					poolCtx,
					archive.ID.String(),
					thumbsBaseDir,
					batchIdx,
					batchStartMS,
					batchEndMS,
					intervalSec,
					isFMP4,
					initPath,
					segIdx.Segments[firstIdx:lastIdx+1],
				); err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("transcode: sprite batch %d for archive %s: %w", batchIdx, archive.ID, err)
						poolCancel()
					})
					return
				}

				done := int(doneCnt.Add(1))
				if onProgress != nil {
					onProgress(done, numBatches, fmt.Sprintf("Generating hover sprites (%d/%d sheets)", done, numBatches))
				}
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		return "", firstErr
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	if onProgress != nil {
		onProgress(numBatches, numBatches, "Uploading hover sprite manifest")
	}

	vttContent := buildVTT(archive.ID.String(), totalDurationMS, intervalSec)
	vttKey := fmt.Sprintf("archives/%s/thumbs/thumbs.vtt", archive.ID)
	if err := w.storage.PutBytes(ctx, vttKey, []byte(vttContent), "text/vtt; charset=utf-8", ""); err != nil {
		return "", fmt.Errorf("transcode: upload thumbs.vtt %q: %w", vttKey, err)
	}

	if err := w.store.UpdateArchiveThumbs(ctx, archive.ID, vttKey); err != nil {
		return "", fmt.Errorf("transcode: persist thumbs_vtt_key %q: %w", vttKey, err)
	}

	w.logger.Info("completed sprite generation",
		"archive_id", archive.ID,
		"batches", numBatches,
		"vtt_key", vttKey,
	)
	return vttKey, nil
}

func (w *Worker) generateSpriteBatch(
	ctx context.Context,
	archiveID string,
	thumbsBaseDir string,
	batchIdx int,
	batchStartMS int64,
	batchEndMS int64,
	intervalSec int,
	isFMP4 bool,
	initPath string,
	segs []storage.SegmentEntry,
) error {
	batchDir := filepath.Join(thumbsBaseDir, fmt.Sprintf("batch_%03d", batchIdx))
	if err := os.MkdirAll(batchDir, 0o750); err != nil {
		return fmt.Errorf("mkdir batch dir %q: %w", batchDir, err)
	}
	defer func() {
		_ = os.RemoveAll(batchDir)
	}()

	localSegs, err := downloadSegmentsConcurrent(ctx, w.storage, segs, batchDir, spriteDownloadConc)
	if err != nil {
		return fmt.Errorf("download batch segments: %w", err)
	}

	var inputPath string
	if isFMP4 {
		inputPath = filepath.Join(batchDir, "batch.mp4")
		sources := make([]string, 0, len(localSegs)+1)
		sources = append(sources, initPath)
		sources = append(sources, localSegs...)
		if err := concatFilesBinary(inputPath, sources...); err != nil {
			return fmt.Errorf("assemble fmp4 batch input: %w", err)
		}
	} else {
		inputPath = filepath.Join(batchDir, "list.txt")
		if err := writeConcatList(inputPath, localSegs); err != nil {
			return fmt.Errorf("write concat list: %w", err)
		}
	}

	leadMS := batchStartMS - segs[0].StartMS
	if leadMS < 0 {
		leadMS = 0
	}
	durMS := batchEndMS - batchStartMS
	if durMS <= 0 {
		durMS = 1000
	}

	spriteName := fmt.Sprintf("sprite_%03d.webp", batchIdx)
	outWebP := filepath.Join(batchDir, spriteName)

	args := buildSpriteFFmpegArgs(inputPath, outWebP, isFMP4, w.cfg.SpriteNVDECGPU, intervalSec, leadMS, durMS)
	if err := runFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
		return fmt.Errorf("ffmpeg sprite render: %w", err)
	}

	spriteKey := fmt.Sprintf("archives/%s/thumbs/%s", archiveID, spriteName)
	if _, err := w.storage.PutFile(ctx, spriteKey, outWebP, "image/webp"); err != nil {
		return fmt.Errorf("upload sprite %q: %w", spriteKey, err)
	}
	return nil
}

func buildSpriteFFmpegArgs(
	inputPath string,
	outWebP string,
	isFMP4 bool,
	nvdecGPU int,
	intervalSec int,
	leadMS int64,
	durMS int64,
) []string {
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}

	// Explicit decode hardware selection from config (-1 = fast CPU keyframe-only decode).
	if nvdecGPU >= 0 {
		args = append(args, "-hwaccel", "cuda", "-hwaccel_device", strconv.Itoa(nvdecGPU))
	}
	// Twitch streams have 2s IDR keyframes; skipping non-keyframes decodes ~120x fewer frames.
	args = append(args, "-skip_frame", "nokey")

	if isFMP4 {
		args = append(args, "-i", inputPath)
	} else {
		args = append(args, "-f", "concat", "-safe", "0", "-i", inputPath)
	}

	if leadMS > 0 {
		args = append(args, "-ss", formatSecondsArg(leadMS))
	}
	if durMS > 0 {
		args = append(args, "-t", formatSecondsArg(durMS))
	}

	vf := fmt.Sprintf(
		"fps=1/%d,scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2,tile=%dx%d",
		intervalSec,
		spriteTileWidth, spriteTileHeight,
		spriteTileWidth, spriteTileHeight,
		spriteCols, spriteRows,
	)

	args = append(args,
		"-an", "-sn", "-dn",
		"-vf", vf,
		"-c:v", "libwebp",
		"-q:v", strconv.Itoa(spriteWebPQuality),
		"-frames:v", "1",
		outWebP,
	)
	return args
}

// buildVTT generates deterministic WebVTT cues mapping every intervalSec slice of
// [0, totalDurationMS) to its exact 160x90 tile coordinate inside 10x10 WebP sprite sheets.
func buildVTT(archiveID string, totalDurationMS int64, intervalSec int) string {
	if intervalSec <= 0 {
		intervalSec = 15
	}
	var b strings.Builder
	b.WriteString("WEBVTT\n\n")
	if totalDurationMS <= 0 {
		return b.String()
	}

	stepMS := int64(intervalSec) * 1000
	for cueIdx := int64(0); ; cueIdx++ {
		startMS := cueIdx * stepMS
		if startMS >= totalDurationMS {
			break
		}
		endMS := startMS + stepMS
		if endMS > totalDurationMS {
			endMS = totalDurationMS
		}

		sheetIdx := cueIdx / int64(spriteFramesPerSheet)
		posInSheet := int(cueIdx % int64(spriteFramesPerSheet))
		col := posInSheet % spriteCols
		row := posInSheet / spriteCols
		x := col * spriteTileWidth
		y := row * spriteTileHeight

		fmt.Fprintf(&b, "%s --> %s\n/media/archives/%s/thumbs/sprite_%03d.webp#xywh=%d,%d,%d,%d\n\n",
			formatVTTTimestamp(startMS),
			formatVTTTimestamp(endMS),
			archiveID,
			sheetIdx,
			x, y, spriteTileWidth, spriteTileHeight,
		)
	}
	return b.String()
}

func formatVTTTimestamp(ms int64) string {
	if ms < 0 {
		ms = 0
	}
	hours := ms / 3_600_000
	ms %= 3_600_000
	minutes := ms / 60_000
	ms %= 60_000
	seconds := ms / 1_000
	millis := ms % 1_000
	return fmt.Sprintf("%02d:%02d:%02d.%03d", hours, minutes, seconds, millis)
}

func formatSecondsArg(ms int64) string {
	return strconv.FormatFloat(float64(ms)/1000.0, 'f', 3, 64)
}

func writeConcatList(listPath string, filePaths []string) error {
	var b strings.Builder
	for _, p := range filePaths {
		escaped := strings.ReplaceAll(p, "'", "'\\''")
		fmt.Fprintf(&b, "file '%s'\n", escaped)
	}
	if err := os.WriteFile(listPath, []byte(b.String()), 0o640); err != nil {
		return fmt.Errorf("write concat file %q: %w", listPath, err)
	}
	return nil
}

func concatFilesBinary(dstPath string, srcPaths ...string) error {
	out, err := os.OpenFile(dstPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o640)
	if err != nil {
		return fmt.Errorf("create concat output %q: %w", dstPath, err)
	}

	cleanup := true
	defer func() {
		if cleanup {
			_ = out.Close()
			_ = os.Remove(dstPath)
		}
	}()

	buf := make([]byte, 256*1024)
	for _, src := range srcPaths {
		in, err := os.Open(src)
		if err != nil {
			return fmt.Errorf("open concat input %q: %w", src, err)
		}
		_, copyErr := io.CopyBuffer(out, in, buf)
		closeErr := in.Close()
		if copyErr != nil {
			return fmt.Errorf("copy concat input %q: %w", src, copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close concat input %q: %w", src, closeErr)
		}
	}

	if err := out.Close(); err != nil {
		return fmt.Errorf("close concat output %q: %w", dstPath, err)
	}
	cleanup = false
	return nil
}

func downloadSegmentsConcurrent(
	ctx context.Context,
	client *storage.Client,
	segs []storage.SegmentEntry,
	dstDir string,
	concurrency int,
) ([]string, error) {
	if len(segs) == 0 {
		return nil, nil
	}
	if concurrency < 1 {
		concurrency = 1
	}
	if concurrency > len(segs) {
		concurrency = len(segs)
	}

	paths := make([]string, len(segs))
	for i, seg := range segs {
		ext := filepath.Ext(seg.Key)
		if ext == "" {
			ext = ".ts"
		}
		paths[i] = filepath.Join(dstDir, fmt.Sprintf("seg_%06d%s", i, ext))
	}

	dlCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobs := make(chan int, len(segs))
	for i := range segs {
		jobs <- i
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if dlCtx.Err() != nil {
					return
				}
				if _, err := client.DownloadToFile(dlCtx, segs[idx].Key, paths[idx]); err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("download segment seq=%d key=%q: %w", segs[idx].Seq, segs[idx].Key, err)
						cancel()
					})
					return
				}
			}
		}()
	}

	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return paths, nil
}

func runFFmpeg(ctx context.Context, ffmpegBin string, args []string, extraEnv ...string) error {
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	cmd := exec.CommandContext(ctx, ffmpegBin, args...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}

	var stderr tailBuffer
	stderr.limit = 8192
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return fmt.Errorf("%s failed: %w: %s", ffmpegBin, err, msg)
		}
		return fmt.Errorf("%s failed: %w", ffmpegBin, err)
	}
	return nil
}

// tailBuffer keeps only the final limit bytes written to it so long ffmpeg logs never grow unbounded.
type tailBuffer struct {
	limit int
	buf   bytes.Buffer
}

func (t *tailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if t.limit <= 0 {
		return n, nil
	}
	if len(p) >= t.limit {
		t.buf.Reset()
		_, _ = t.buf.Write(p[len(p)-t.limit:])
		return n, nil
	}
	excess := t.buf.Len() + len(p) - t.limit
	if excess > 0 {
		t.buf.Next(excess)
	}
	_, _ = t.buf.Write(p)
	return n, nil
}

func (t *tailBuffer) String() string {
	return t.buf.String()
}

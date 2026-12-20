package transcode

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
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

	posterWidth           = 640
	posterHeight          = 360
	posterWebPQuality     = 82
	posterShortCutoffMS   = 10 * 1000       // < 10s streams fall back to t=0
	posterLongThresholdMS = 30 * 60 * 1000  // >= 30m VODs clamp >= 5m to skip "Starting Soon"
	posterMinLongOffsetMS = 5 * 60 * 1000   // 5m floor for long VODs
	posterMaxOffsetMS     = 15 * 60 * 1000  // 15m ceiling
)

type storageFileDownloader struct {
	c *storage.Client
}

func (d storageFileDownloader) GetFile(ctx context.Context, key, dstPath string) error {
	_, err := d.c.DownloadToFile(ctx, key, dstPath)
	if err != nil {
		return fmt.Errorf("download %q: %w", key, err)
	}
	return nil
}

// GenerateSpritesWithProgress generates 10x10 160x90 hover-scrubbing WebP sprite sheets
// in 25-minute batches, extracts a dedicated 640x360 poster.webp frame, uploads thumbs.vtt,
// and reports live sheet progress through onProgress.
func (w *Worker) GenerateSpritesWithProgress(
	ctx context.Context,
	archive *db.Archive,
	segIdx *mediautil.SegmentIndex,
	onProgress func(done, total int, msg string),
) (string, error) {
	if archive == nil {
		return "", fmt.Errorf("transcode: generate sprites: archive is nil")
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return "", fmt.Errorf("%w: generate sprites for archive %s", ErrEmptySegmentIndex, archive.ID)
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
		return "", fmt.Errorf("%w: generate sprites for archive %s (%dms)", ErrInvalidDuration, archive.ID, totalDurationMS)
	}

	batchDurationMS := int64(spriteFramesPerSheet) * int64(intervalSec) * 1000
	numBatches := max(1, int((totalDurationMS+batchDurationMS-1)/batchDurationMS))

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
			return "", fmt.Errorf("%w: generate sprites for fmp4 archive %s", ErrMissingInitKey, archive.ID)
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
		wg             sync.WaitGroup
		errOnce        sync.Once
		firstErr       error
		doneCnt        atomic.Int64
		skippedMu      sync.Mutex
		skippedBatches = make(map[int]bool)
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
				batchEndMS := min(batchStartMS+batchDurationMS, totalDurationMS)

				firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(batchStartMS, batchEndMS)
				if !ok {
					skippedMu.Lock()
					skippedBatches[batchIdx] = true
					skippedMu.Unlock()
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
		onProgress(numBatches, numBatches, "Generating poster thumbnail")
	}
	if err := w.generatePosterWebP(ctx, archive.ID.String(), thumbsBaseDir, totalDurationMS, isFMP4, initPath, segIdx); err != nil {
		return "", fmt.Errorf("transcode: generate poster.webp for archive %s: %w", archive.ID, err)
	}

	if onProgress != nil {
		onProgress(numBatches, numBatches, "Uploading hover sprite manifest")
	}

	vttContent := buildVTTFiltered(archive.ID.String(), totalDurationMS, intervalSec, skippedBatches)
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
	segs []mediautil.SegmentEntry,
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

	spriteName := fmt.Sprintf("sprite_%03d.webp", batchIdx)
	outWebP := filepath.Join(batchDir, spriteName)

	if err := w.renderSpriteBatchLocal(
		ctx,
		batchDir,
		outWebP,
		batchIdx,
		batchStartMS,
		batchEndMS,
		intervalSec,
		isFMP4,
		initPath,
		localSegs,
		segs,
	); err != nil {
		return err
	}

	spriteKey := fmt.Sprintf("archives/%s/thumbs/%s", archiveID, spriteName)
	if _, err := w.storage.PutFile(ctx, spriteKey, outWebP, "image/webp"); err != nil {
		return fmt.Errorf("upload sprite %q: %w", spriteKey, err)
	}
	return nil
}

// selectPosterTimestampMS picks the representative poster timestamp (~10% of VOD
// duration, clamped to [5m, 15m] on long VODs to skip "Starting Soon" slates, and
// falling back to 0ms for very short streams under 10s).
func selectPosterTimestampMS(totalDurationMS int64) int64 {
	if totalDurationMS < posterShortCutoffMS {
		return 0
	}
	target := totalDurationMS / 10
	if totalDurationMS >= posterLongThresholdMS && target < posterMinLongOffsetMS {
		target = posterMinLongOffsetMS
	}
	if target > posterMaxOffsetMS {
		target = posterMaxOffsetMS
	}
	if target >= totalDurationMS {
		return 0
	}
	return target
}

func buildPosterFFmpegArgs(inputPath, outWebP string, nvdecGPU int, leadMS int64) []string {
	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}
	if nvdecGPU >= 0 {
		args = append(args, "-hwaccel", "cuda", "-hwaccel_device", strconv.Itoa(nvdecGPU))
	}
	args = append(args, "-skip_frame", "nokey", "-i", inputPath)
	if leadMS > 0 {
		args = append(args, "-ss", mediautil.FormatSecondsArg(leadMS))
	}
	vf := fmt.Sprintf(
		"scale=%d:%d:force_original_aspect_ratio=decrease,pad=%d:%d:(ow-iw)/2:(oh-ih)/2",
		posterWidth, posterHeight,
		posterWidth, posterHeight,
	)
	args = append(args,
		"-map", "0:v:0",
		"-an", "-sn", "-dn",
		"-vf", vf,
		"-c:v", "libwebp",
		"-q:v", strconv.Itoa(posterWebPQuality),
		"-frames:v", "1",
		"-update", "1",
		outWebP,
	)
	return args
}

// generatePosterWebP extracts a single crisp 640x360 WebP frame at ~10% of VOD duration
// and uploads it to MinIO at archives/{archiveID}/thumbs/poster.webp.
func (w *Worker) generatePosterWebP(
	ctx context.Context,
	archiveID string,
	thumbsBaseDir string,
	totalDurationMS int64,
	isFMP4 bool,
	initPath string,
	segIdx *mediautil.SegmentIndex,
) error {
	if err := w.quota.RequireFree(w.cfg.TmpMinFreeGiB); err != nil {
		return fmt.Errorf("scratch quota check before poster: %w", err)
	}

	targetMS := selectPosterTimestampMS(totalDurationMS)
	firstIdx, _, ok := segIdx.FindOverlappingRange(targetMS, targetMS+1000)
	if !ok {
		firstIdx = 0
	}
	seg := segIdx.Segments[firstIdx]

	posterDir := filepath.Join(thumbsBaseDir, "poster")
	if err := os.MkdirAll(posterDir, 0o750); err != nil {
		return fmt.Errorf("mkdir poster dir %q: %w", posterDir, err)
	}
	defer func() {
		_ = os.RemoveAll(posterDir)
	}()

	localSegs, err := downloadSegmentsConcurrent(ctx, w.storage, []mediautil.SegmentEntry{seg}, posterDir, 1)
	if err != nil {
		return fmt.Errorf("download poster segment: %w", err)
	}

	inputPath := localSegs[0]
	if isFMP4 {
		inputPath = filepath.Join(posterDir, "poster_input.mp4")
		if err := mediautil.ConcatFilesBinary(inputPath, initPath, localSegs[0]); err != nil {
			return fmt.Errorf("assemble fmp4 poster input: %w", err)
		}
	}

	leadMS := max(int64(0), targetMS-seg.StartMS)
	if seg.DurationMS > 500 && leadMS >= seg.DurationMS {
		leadMS = seg.DurationMS - 500
	}

	outWebP := filepath.Join(posterDir, "poster.webp")
	args := buildPosterFFmpegArgs(inputPath, outWebP, w.cfg.SpriteNVDECGPU, leadMS)
	if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, args); err != nil {
		return fmt.Errorf("ffmpeg poster render: %w", err)
	}
	if !nonEmptyFileExists(outWebP) && leadMS > 0 {
		retryArgs := buildPosterFFmpegArgs(inputPath, outWebP, w.cfg.SpriteNVDECGPU, 0)
		if err := mediautil.RunFFmpeg(ctx, w.cfg.FFmpegBin, retryArgs); err != nil {
			return fmt.Errorf("ffmpeg poster render fallback: %w", err)
		}
	}
	if !nonEmptyFileExists(outWebP) {
		return fmt.Errorf("poster output %q was not produced", outWebP)
	}

	posterKey := fmt.Sprintf("archives/%s/thumbs/poster.webp", archiveID)
	if _, err := w.storage.PutFile(ctx, posterKey, outWebP, "image/webp"); err != nil {
		return fmt.Errorf("upload poster %q: %w", posterKey, err)
	}
	return nil
}

// GeneratePosterOnly generates and uploads only archives/{id}/thumbs/poster.webp
// for an existing archive without regenerating sprite sheets. Returns (false, nil)
// if poster.webp already exists and force is false.
func (w *Worker) GeneratePosterOnly(ctx context.Context, archive *db.Archive, force bool) (bool, error) {
	if archive == nil {
		return false, fmt.Errorf("transcode: generate poster: archive is nil")
	}
	if strings.TrimSpace(archive.SegmentIndexKey) == "" {
		return false, fmt.Errorf("%w: archive %s", ErrMissingSegmentIndexKey, archive.ID)
	}

	posterKey := fmt.Sprintf("archives/%s/thumbs/poster.webp", archive.ID)
	if !force {
		if _, err := w.storage.Head(ctx, posterKey); err == nil {
			return false, nil
		} else if !storage.IsNotFound(err) {
			return false, fmt.Errorf("transcode: check existing poster %q: %w", posterKey, err)
		}
	}

	segIdx, err := w.storage.GetSegmentIndex(ctx, archive.SegmentIndexKey)
	if err != nil {
		return false, fmt.Errorf("transcode: load segment index %q: %w", archive.SegmentIndexKey, err)
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return false, fmt.Errorf("%w: archive %s", ErrEmptySegmentIndex, archive.ID)
	}

	totalDurationMS := segIdx.TotalDurationMS
	if totalDurationMS <= 0 {
		totalDurationMS = segIdx.Segments[len(segIdx.Segments)-1].EndMS()
	}
	if totalDurationMS <= 0 {
		return false, fmt.Errorf("%w: archive %s (%dms)", ErrInvalidDuration, archive.ID, totalDurationMS)
	}

	thumbsBaseDir, err := w.quota.EnsureDir(filepath.Join("thumbs", "poster_"+archive.ID.String()))
	if err != nil {
		return false, fmt.Errorf("transcode: ensure poster scratch dir: %w", err)
	}
	defer func() {
		_ = os.RemoveAll(thumbsBaseDir)
	}()

	var initPath string
	isFMP4 := strings.EqualFold(segIdx.Container, "fmp4")
	if isFMP4 {
		if strings.TrimSpace(segIdx.InitKey) == "" {
			return false, fmt.Errorf("%w: fmp4 archive %s", ErrMissingInitKey, archive.ID)
		}
		if err := w.quota.RequireFree(w.cfg.TmpMinFreeGiB); err != nil {
			return false, fmt.Errorf("transcode: scratch quota check before poster init: %w", err)
		}
		initPath = filepath.Join(thumbsBaseDir, "init.mp4")
		if _, err := w.storage.DownloadToFile(ctx, segIdx.InitKey, initPath); err != nil {
			return false, fmt.Errorf("transcode: download init.mp4 %q: %w", segIdx.InitKey, err)
		}
	}

	if err := w.generatePosterWebP(ctx, archive.ID.String(), thumbsBaseDir, totalDurationMS, isFMP4, initPath, segIdx); err != nil {
		return false, fmt.Errorf("transcode: generate poster for archive %s: %w", archive.ID, err)
	}
	return true, nil
}

// buildVTT generates deterministic WebVTT cues mapping every intervalSec slice of
// [0, totalDurationMS) to its exact 160x90 tile coordinate inside 10x10 WebP sprite sheets.
func buildVTT(archiveID string, totalDurationMS int64, intervalSec int) string {
	return buildVTTFiltered(archiveID, totalDurationMS, intervalSec, nil)
}

func buildVTTFiltered(archiveID string, totalDurationMS int64, intervalSec int, skippedBatches map[int]bool) string {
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
		endMS := min(startMS+stepMS, totalDurationMS)

		sheetIdx := int(cueIdx / int64(spriteFramesPerSheet))
		if skippedBatches[sheetIdx] {
			continue
		}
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

func downloadSegmentsConcurrent(
	ctx context.Context,
	client *storage.Client,
	segs []mediautil.SegmentEntry,
	dstDir string,
	concurrency int,
) ([]string, error) {
	if len(segs) == 0 {
		return nil, nil
	}
	paths := make([]string, len(segs))
	tasks := make([]mediautil.DownloadTask, len(segs))
	for i, seg := range segs {
		ext := filepath.Ext(seg.Key)
		if ext == "" {
			ext = ".ts"
		}
		p := filepath.Join(dstDir, fmt.Sprintf("seg_%06d%s", i, ext))
		paths[i] = p
		tasks[i] = mediautil.DownloadTask{
			Key:     seg.Key,
			DstPath: p,
		}
	}
	if err := mediautil.DownloadFiles(ctx, storageFileDownloader{c: client}, tasks, concurrency); err != nil {
		return nil, err
	}
	return paths, nil
}

package links

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

const (
	baseFrameWidth  = 1920
	baseFrameHeight = 1080

	// 1080p Forsen Chrome layout crop coordinates (calibrated against live stream captures).
	// Default StripRect covers (0, 0, 740, 76): the full Chrome tab bar + address bar at raw 1x RGB24.
	urlCropX = 154
	urlCropY = 44
	urlCropW = 586
	urlCropH = 32

	tabCropX = 68
	tabCropY = 8
	tabCropW = 184
	tabCropH = 24

	frameDiffThreshold           = 2.5
	periodicVisionIntervalFrames = 15 // 15 * 2s = 30s static sanity check
	visionStripBatchSize         = contactSheetMaxRows
	visionBatchConcurrency       = 2
	maxVisionWarnsPerChunk       = 5
	maxScanChunkDurationMS       = 30 * 60 * 1000
	defaultNoChapterLimitMS      = 90 * 60 * 1000
	minWarningJustChattingMS     = 10 * 60 * 1000
	downloadConcurrency          = 6
)

// CropConfig holds 1080p-calibrated browser URL-bar and tab-title crop coordinates.
type CropConfig struct {
	URLX, URLY, URLW, URLH int
	TabX, TabY, TabW, TabH int
}

// DefaultCropConfig returns the calibrated 1080p Chrome URL-bar and tab-title crop coordinates.
func DefaultCropConfig() CropConfig {
	return CropConfig{
		URLX: urlCropX,
		URLY: urlCropY,
		URLW: urlCropW,
		URLH: urlCropH,
		TabX: tabCropX,
		TabY: tabCropY,
		TabW: tabCropW,
		TabH: tabCropH,
	}
}

// CropConfigFromConfig populates CropConfig from cfg, falling back to calibrated 1080p defaults
// for any crop rectangle whose width or height is zero.
func CropConfigFromConfig(cfg config.LinksConfig) CropConfig {
	c := DefaultCropConfig()
	if cfg.LinksURLCropW > 0 && cfg.LinksURLCropH > 0 {
		c.URLX = cfg.LinksURLCropX
		c.URLY = cfg.LinksURLCropY
		c.URLW = cfg.LinksURLCropW
		c.URLH = cfg.LinksURLCropH
	}
	if cfg.LinksTabCropW > 0 && cfg.LinksTabCropH > 0 {
		c.TabX = cfg.LinksTabCropX
		c.TabY = cfg.LinksTabCropY
		c.TabW = cfg.LinksTabCropW
		c.TabH = cfg.LinksTabCropH
	}
	return c
}

type cropRect struct {
	X, Y, W, H int
}

// StripLayout holds the raw 1x RGB24 top-chrome bounding strip and relative URL/tab
// crop rectangles scaled to a stream's video resolution.
type StripLayout struct {
	FrameW     int
	FrameH     int
	StripRect  cropRect
	RelURLRect cropRect
	RelTabRect cropRect
}

// NewStripLayout computes the top-chrome strip and relative URL/tab crop rectangles
// for a video of resolution frameW x frameH using calibrated default crop coordinates.
func NewStripLayout(frameW, frameH int) StripLayout {
	return NewStripLayoutWithCrop(frameW, frameH, DefaultCropConfig())
}

// NewStripLayoutWithCrop computes the top-chrome strip and relative URL/tab crop rectangles
// for a video of resolution frameW x frameH (defaulting to 1920x1080 when zero) using crop
// (falling back to calibrated defaults when either crop rectangle has zero width/height).
func NewStripLayoutWithCrop(frameW, frameH int, crop CropConfig) StripLayout {
	if frameW <= 0 || frameH <= 0 {
		frameW = baseFrameWidth
		frameH = baseFrameHeight
	}
	defaults := DefaultCropConfig()
	if crop.URLW <= 0 || crop.URLH <= 0 {
		crop.URLX, crop.URLY, crop.URLW, crop.URLH = defaults.URLX, defaults.URLY, defaults.URLW, defaults.URLH
	}
	if crop.TabW <= 0 || crop.TabH <= 0 {
		crop.TabX, crop.TabY, crop.TabW, crop.TabH = defaults.TabX, defaults.TabY, defaults.TabW, defaults.TabH
	}
	urlRect := scaledCropRect(frameW, frameH, crop.URLX, crop.URLY, crop.URLW, crop.URLH)
	tabRect := scaledCropRect(frameW, frameH, crop.TabX, crop.TabY, crop.TabW, crop.TabH)
	stripRect := computeStripRect(frameW, frameH, urlRect, tabRect)
	return StripLayout{
		FrameW:    frameW,
		FrameH:    frameH,
		StripRect: stripRect,
		RelURLRect: cropRect{
			X: urlRect.X - stripRect.X,
			Y: urlRect.Y - stripRect.Y,
			W: urlRect.W,
			H: urlRect.H,
		},
		RelTabRect: cropRect{
			X: tabRect.X - stripRect.X,
			Y: tabRect.Y - stripRect.Y,
			W: tabRect.W,
			H: tabRect.H,
		},
	}
}

// FrameBytes returns the expected raw RGB24 byte length of one top-chrome strip frame.
func (l StripLayout) FrameBytes() int {
	return l.StripRect.W * l.StripRect.H * stripBytesPerPixel
}

type scanWindow struct {
	StartMS int64
	EndMS   int64
	Label   string
}

type visionSamplePoint struct {
	frameIdx int
	offsetMS int64
	stripBuf []byte
}

type chunkSampleResult struct {
	points        []visionSamplePoint
	totalFrames   int
	changedFrames int
}

// chunkSampler decodes keyframe top-chrome strips for a scan window and selects the
// transition/periodic frames to inspect. Tests can wrap or replace it to cache FFmpeg decoding.
type chunkSampler interface {
	SampleChunk(ctx context.Context, workDir string, chunkIdx int, segIdx *mediautil.SegmentIndex, chunk scanWindow, layout StripLayout) (chunkSampleResult, error)
}

type stripFrameResult struct {
	youtubeID    string
	ytStartSec   int
	tabTitleHint string
	obstructed   bool
}

func scaledCropRect(frameW, frameH, x, y, w, h int) cropRect {
	if frameW <= 0 || frameH <= 0 || (frameW == baseFrameWidth && frameH == baseFrameHeight) {
		return cropRect{X: x, Y: y, W: w, H: h}
	}
	sx := float64(frameW) / float64(baseFrameWidth)
	sy := float64(frameH) / float64(baseFrameHeight)
	rx := int(math.Round(float64(x) * sx))
	ry := int(math.Round(float64(y) * sy))
	rw := int(math.Round(float64(w) * sx))
	rh := int(math.Round(float64(h) * sy))
	if rw < 1 {
		rw = 1
	}
	if rh < 1 {
		rh = 1
	}
	if rx+rw > frameW {
		rw = max(1, frameW-rx)
	}
	if ry+rh > frameH {
		rh = max(1, frameH-ry)
	}
	return cropRect{X: rx, Y: ry, W: rw, H: rh}
}

func computeStripRect(frameW, frameH int, urlRect, tabRect cropRect) cropRect {
	stripW := max(urlRect.X+urlRect.W, tabRect.X+tabRect.W)
	stripH := max(urlRect.Y+urlRect.H, tabRect.Y+tabRect.H)
	if frameW > 0 && stripW > frameW {
		stripW = frameW
	}
	if frameH > 0 && stripH > frameH {
		stripH = frameH
	}
	if stripW < 1 {
		stripW = 1
	}
	if stripH < 1 {
		stripH = 1
	}
	return cropRect{X: 0, Y: 0, W: stripW, H: stripH}
}

func computeScanWindows(durationMS int64, chapters []db.ArchiveChapter, fullVOD bool) ([]scanWindow, int64) {
	if durationMS <= 0 {
		return nil, 0
	}

	sortedChapters := make([]db.ArchiveChapter, len(chapters))
	copy(sortedChapters, chapters)
	sort.SliceStable(sortedChapters, func(i, j int) bool {
		return sortedChapters[i].OffsetMS < sortedChapters[j].OffsetMS
	})

	var (
		jcWindows []scanWindow
		jcTotalMS int64
	)
	for i, ch := range sortedChapters {
		chStart := ch.OffsetMS
		if chStart < 0 {
			chStart = 0
		}
		if chStart >= durationMS {
			continue
		}
		chEnd := durationMS
		if i+1 < len(sortedChapters) && sortedChapters[i+1].OffsetMS > chStart && sortedChapters[i+1].OffsetMS < chEnd {
			chEnd = sortedChapters[i+1].OffsetMS
		} else if ch.DurationMS > 0 && chStart+ch.DurationMS < chEnd {
			chEnd = chStart + ch.DurationMS
		}
		if chEnd <= chStart {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(ch.GameName), "Just Chatting") {
			jcWindows = append(jcWindows, scanWindow{
				StartMS: chStart,
				EndMS:   chEnd,
				Label:   "Just Chatting",
			})
			jcTotalMS += chEnd - chStart
		}
	}

	hasChapterGames := db.HasChapterGameData(sortedChapters)

	if fullVOD {
		if !hasChapterGames {
			jcTotalMS = durationMS
		}
		return []scanWindow{{
			StartMS: 0,
			EndMS:   durationMS,
			Label:   "Full VOD",
		}}, jcTotalMS
	}

	if !hasChapterGames {
		endMS := durationMS
		if endMS > defaultNoChapterLimitMS {
			endMS = defaultNoChapterLimitMS
		}
		return []scanWindow{{
			StartMS: 0,
			EndMS:   endMS,
			Label:   "Intro (no chapters)",
		}}, endMS
	}

	return jcWindows, jcTotalMS
}

func splitWindowsIntoChunks(windows []scanWindow, maxChunkMS int64) []scanWindow {
	if maxChunkMS <= 0 {
		return windows
	}
	out := make([]scanWindow, 0, len(windows))
	for _, w := range windows {
		for start := w.StartMS; start < w.EndMS; start += maxChunkMS {
			end := start + maxChunkMS
			if end > w.EndMS {
				end = w.EndMS
			}
			out = append(out, scanWindow{
				StartMS: start,
				EndMS:   end,
				Label:   w.Label,
			})
		}
	}
	return out
}

func (e *Extractor) scanChunk(
	ctx context.Context,
	workDir string,
	chunkIdx int,
	segIdx *mediautil.SegmentIndex,
	chunk scanWindow,
	layout StripLayout,
) ([]Observation, int, int, error) {
	if e.sampler != nil {
		sampled, err := e.sampler.SampleChunk(ctx, workDir, chunkIdx, segIdx, chunk, layout)
		if err != nil {
			return nil, 0, 0, err
		}
		if sampled.totalFrames == 0 {
			return nil, 0, 0, nil
		}
		obs, err := e.evaluateStripPoints(ctx, chunkIdx, chunk.StartMS, sampled.totalFrames, sampled.points, layout)
		if err != nil {
			return nil, 0, 0, err
		}
		return obs, sampled.totalFrames, sampled.changedFrames, nil
	}
	return e.streamScanChunk(ctx, workDir, chunkIdx, segIdx, chunk, layout)
}

func (e *Extractor) streamScanChunk(
	ctx context.Context,
	workDir string,
	chunkIdx int,
	segIdx *mediautil.SegmentIndex,
	chunk scanWindow,
	layout StripLayout,
) ([]Observation, int, int, error) {
	if e.Vision == nil {
		return nil, 0, 0, ErrVisionNotConfigured
	}
	firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(chunk.StartMS, chunk.EndMS)
	if !ok {
		return nil, 0, 0, nil
	}

	chunkDir := filepath.Join(workDir, fmt.Sprintf("chunk_%03d", chunkIdx))
	if err := os.MkdirAll(chunkDir, 0o750); err != nil {
		return nil, 0, 0, fmt.Errorf("links: mkdir chunk dir %q: %w", chunkDir, err)
	}
	defer func() { _ = os.RemoveAll(chunkDir) }()

	segs := segIdx.Segments[firstIdx : lastIdx+1]
	playlistPath, err := e.prepareLocalPlaylist(ctx, chunkDir, segIdx, segs)
	if err != nil {
		return nil, 0, 0, fmt.Errorf("links: prepare chunk %d playlist: %w", chunkIdx, err)
	}

	leadMS := chunk.StartMS - segs[0].StartMS
	if leadMS < 0 {
		leadMS = 0
	}
	durMS := chunk.EndMS - chunk.StartMS
	if durMS <= 0 {
		return nil, 0, 0, nil
	}

	leadSec := float64(leadMS) / 1000.0
	durSec := float64(durMS) / 1000.0
	stripRect := layout.StripRect
	relURLRect := layout.RelURLRect

	vf := fmt.Sprintf("fps=0.5:eof_action=pass,crop=%d:%d:%d:%d,format=rgb24", stripRect.W, stripRect.H, stripRect.X, stripRect.Y)
	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error",
		"-skip_frame", "nokey",
		"-allowed_extensions", "ALL",
		"-i", playlistPath,
		"-ss", fmt.Sprintf("%.3f", leadSec),
		"-t", fmt.Sprintf("%.3f", durSec),
		"-an", "-sn", "-dn",
		"-vf", vf,
		"-f", "rawvideo",
		"-pix_fmt", "rgb24",
		"pipe:1",
	}

	cmdCtx, cancelCmd := context.WithCancel(ctx)
	defer cancelCmd()

	cmd := exec.CommandContext(cmdCtx, e.ffmpegBin(), args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, 0, 0, fmt.Errorf("links: ffmpeg stdout pipe: %w", err)
	}
	stderr := &limitedBuffer{maxBytes: 64 << 10}
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		return nil, 0, 0, fmt.Errorf("links: start ffmpeg scan: %w", err)
	}

	eval := e.newStripBatchEvaluator(ctx, chunkIdx, layout)
	frameSize := layout.FrameBytes()
	curBuf := make([]byte, frameSize)
	prevBuf := make([]byte, frameSize)

	var (
		totalFrames     int
		changedFrames   int
		lastVisionFrame = -periodicVisionIntervalFrames
		frameIndices    []int
		pending         = make([]visionSamplePoint, 0, visionStripBatchSize)
		batchStart      int
	)

	flushPending := func() {
		if len(pending) == 0 {
			return
		}
		eval.submit(batchStart, pending)
		batchStart += len(pending)
		pending = make([]visionSamplePoint, 0, visionStripBatchSize)
	}

	for {
		_, readErr := io.ReadFull(stdout, curBuf)
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			_ = stdout.Close()
			cancelCmd()
			_ = cmd.Wait()
			eval.abort()
			return nil, 0, 0, fmt.Errorf("links: read raw rgb24 frame %d: %w", totalFrames, readErr)
		}

		isChanged := totalFrames == 0 || meanAbsDiffRect(prevBuf, curBuf, stripRect.W, stripRect.H, relURLRect) > frameDiffThreshold
		isPeriodic := totalFrames-lastVisionFrame >= periodicVisionIntervalFrames
		if isChanged || isPeriodic {
			if isChanged {
				changedFrames++
			}
			stripCopy := make([]byte, len(curBuf))
			copy(stripCopy, curBuf)
			frameIndices = append(frameIndices, totalFrames)
			pending = append(pending, visionSamplePoint{
				frameIdx: totalFrames,
				offsetMS: chunk.StartMS + int64(totalFrames)*defaultSampleStepMS,
				stripBuf: stripCopy,
			})
			lastVisionFrame = totalFrames
			if len(pending) >= visionStripBatchSize {
				flushPending()
			}
		}

		copy(prevBuf, curBuf)
		totalFrames++
	}

	if err := cmd.Wait(); err != nil {
		eval.abort()
		return nil, 0, 0, fmt.Errorf("links: ffmpeg keyframe scan failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}

	flushPending()
	pointResults, err := eval.finish(len(frameIndices))
	if err != nil {
		return nil, 0, 0, err
	}
	if totalFrames == 0 {
		return nil, 0, 0, nil
	}
	obs := expandStripResults(chunk.StartMS, totalFrames, frameIndices, pointResults)
	return obs, totalFrames, changedFrames, nil
}

type stripBatchJob struct {
	batchIdx   int
	startIndex int
	points     []visionSamplePoint
}

type stripBatchEvaluator struct {
	ext           *Extractor
	ctx           context.Context
	chunkIdx      int
	layout        StripLayout
	batchCh       chan stripBatchJob
	wg            sync.WaitGroup
	mu            sync.Mutex
	results       map[int]stripFrameResult
	batchCount    int
	visionWarns   int
	failedBatches int
	firstBatchErr error
	closed        bool
}

func (e *Extractor) newStripBatchEvaluator(ctx context.Context, chunkIdx int, layout StripLayout) *stripBatchEvaluator {
	ev := &stripBatchEvaluator{
		ext:      e,
		ctx:      ctx,
		chunkIdx: chunkIdx,
		layout:   layout,
		batchCh:  make(chan stripBatchJob, visionBatchConcurrency),
		results:  make(map[int]stripFrameResult),
	}
	for range visionBatchConcurrency {
		ev.wg.Add(1)
		go ev.worker()
	}
	return ev
}

func (ev *stripBatchEvaluator) submit(startIndex int, pts []visionSamplePoint) {
	job := stripBatchJob{
		batchIdx:   ev.batchCount,
		startIndex: startIndex,
		points:     pts,
	}
	ev.batchCount++
	select {
	case ev.batchCh <- job:
	case <-ev.ctx.Done():
	}
}

func (ev *stripBatchEvaluator) abort() {
	if !ev.closed {
		ev.closed = true
		close(ev.batchCh)
	}
	ev.wg.Wait()
}

func (ev *stripBatchEvaluator) finish(totalPoints int) ([]stripFrameResult, error) {
	if !ev.closed {
		ev.closed = true
		close(ev.batchCh)
	}
	ev.wg.Wait()

	if err := ev.ctx.Err(); err != nil {
		return nil, err
	}
	if ev.visionWarns > maxVisionWarnsPerChunk {
		ev.ext.logger.Warn("links vision batch errors suppressed in chunk",
			"chunk", ev.chunkIdx,
			"total_errors", ev.visionWarns,
			"suppressed", ev.visionWarns-maxVisionWarnsPerChunk,
		)
	}
	if ev.batchCount > 0 && ev.failedBatches == ev.batchCount {
		return nil, fmt.Errorf("links: all %d vision strip batches failed in chunk %d: %w", ev.batchCount, ev.chunkIdx, ev.firstBatchErr)
	}
	out := make([]stripFrameResult, totalPoints)
	for i := 0; i < totalPoints; i++ {
		if r, ok := ev.results[i]; ok {
			out[i] = r
		}
	}
	return out, nil
}

func (ev *stripBatchEvaluator) logWarn(msg string, job stripBatchJob, err error) {
	ev.mu.Lock()
	ev.visionWarns++
	count := ev.visionWarns
	if ev.firstBatchErr == nil {
		ev.firstBatchErr = err
	}
	ev.mu.Unlock()
	if count <= maxVisionWarnsPerChunk {
		ev.ext.logger.Warn(msg,
			"chunk", ev.chunkIdx,
			"batch", job.batchIdx,
			"offset_ms", job.points[0].offsetMS,
			"rows", len(job.points),
			"error", err,
		)
	}
}

func (ev *stripBatchEvaluator) worker() {
	defer ev.wg.Done()
	for job := range ev.batchCh {
		if ev.ctx.Err() != nil {
			return
		}
		rowCount := len(job.points)
		strips := make([][]byte, rowCount)
		for k := 0; k < rowCount; k++ {
			strips[k] = job.points[k].stripBuf
		}
		releaseStrips := func() {
			for k := 0; k < rowCount; k++ {
				job.points[k].stripBuf = nil
				strips[k] = nil
			}
		}

		sheetPNG, composeErr := composeContactSheetPNG(strips, ev.layout.StripRect.W, ev.layout.StripRect.H)
		if composeErr != nil {
			releaseStrips()
			ev.mu.Lock()
			ev.failedBatches++
			ev.mu.Unlock()
			ev.logWarn("links compose strip contact sheet failed", job, composeErr)
			continue
		}

		rows, visionErr := ev.ext.Vision.ExtractYouTubeStrips(ev.ctx, sheetPNG, rowCount)
		if visionErr != nil && ev.ctx.Err() == nil {
			rows, visionErr = ev.ext.Vision.ExtractYouTubeStrips(ev.ctx, sheetPNG, rowCount)
		}
		if visionErr != nil {
			releaseStrips()
			if ev.ctx.Err() != nil {
				return
			}
			ev.mu.Lock()
			ev.failedBatches++
			ev.mu.Unlock()
			ev.logWarn("links vision batch strip extraction failed", job, visionErr)
			continue
		}

		localRes := make([]stripFrameResult, rowCount)
		retryRow := make([]bool, rowCount)
		for _, row := range rows {
			if row.Idx < 0 || row.Idx >= rowCount {
				continue
			}
			norm := normalizeVisionStripRow(row)
			if norm.invalidID {
				retryRow[row.Idx] = true
			}
			localRes[row.Idx] = stripResultFromRow(norm)
		}

		if rowCount > 1 {
			for k := 0; k < rowCount; k++ {
				if !retryRow[k] {
					continue
				}
				if ev.ctx.Err() != nil {
					releaseStrips()
					return
				}
				singlePNG, err := composeContactSheetPNG([][]byte{strips[k]}, ev.layout.StripRect.W, ev.layout.StripRect.H)
				if err != nil {
					continue
				}
				singleRows, err := ev.ext.Vision.ExtractYouTubeStrips(ev.ctx, singlePNG, 1)
				if err != nil {
					if ev.ctx.Err() != nil {
						releaseStrips()
						return
					}
					continue
				}
				localRes[k] = stripResultForIndex(singleRows, 0)
			}
		}
		releaseStrips()

		ev.mu.Lock()
		for k := 0; k < rowCount; k++ {
			ev.results[job.startIndex+k] = localRes[k]
		}
		ev.mu.Unlock()
	}
}

func expandStripResults(chunkStartMS int64, totalFrames int, frameIndices []int, pointResults []stripFrameResult) []Observation {
	obs := make([]Observation, totalFrames)
	ptCursor := 0
	var active stripFrameResult
	for f := 0; f < totalFrames; f++ {
		if ptCursor < len(frameIndices) && frameIndices[ptCursor] == f {
			res := pointResults[ptCursor]
			if !res.obstructed {
				active = res
			}
			ptCursor++
		}
		obs[f] = Observation{
			OffsetMS:     chunkStartMS + int64(f)*defaultSampleStepMS,
			YouTubeID:    active.youtubeID,
			YTStartSec:   active.ytStartSec,
			TabTitleHint: active.tabTitleHint,
		}
	}
	return obs
}

func (e *Extractor) sampleChunk(
	ctx context.Context,
	workDir string,
	chunkIdx int,
	segIdx *mediautil.SegmentIndex,
	chunk scanWindow,
	layout StripLayout,
) (chunkSampleResult, error) {
	firstIdx, lastIdx, ok := segIdx.FindOverlappingRange(chunk.StartMS, chunk.EndMS)
	if !ok {
		return chunkSampleResult{}, nil
	}

	chunkDir := filepath.Join(workDir, fmt.Sprintf("chunk_%03d", chunkIdx))
	if err := os.MkdirAll(chunkDir, 0o750); err != nil {
		return chunkSampleResult{}, fmt.Errorf("links: mkdir chunk dir %q: %w", chunkDir, err)
	}
	defer func() { _ = os.RemoveAll(chunkDir) }()

	segs := segIdx.Segments[firstIdx : lastIdx+1]
	playlistPath, err := e.prepareLocalPlaylist(ctx, chunkDir, segIdx, segs)
	if err != nil {
		return chunkSampleResult{}, fmt.Errorf("links: prepare chunk %d playlist: %w", chunkIdx, err)
	}

	leadMS := chunk.StartMS - segs[0].StartMS
	if leadMS < 0 {
		leadMS = 0
	}
	durMS := chunk.EndMS - chunk.StartMS
	if durMS <= 0 {
		return chunkSampleResult{}, nil
	}

	leadSec := float64(leadMS) / 1000.0
	durSec := float64(durMS) / 1000.0

	stripRect := layout.StripRect
	relURLRect := layout.RelURLRect

	// Single FFmpeg pass: stream 0.5 fps keyframe-only raw 1x RGB24 top-chrome strip
	// covering both URL bar and tab title (zero scaling/upscaling).
	vf := fmt.Sprintf("fps=0.5:eof_action=pass,crop=%d:%d:%d:%d,format=rgb24", stripRect.W, stripRect.H, stripRect.X, stripRect.Y)
	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error",
		"-skip_frame", "nokey",
		"-allowed_extensions", "ALL",
		"-i", playlistPath,
		"-ss", fmt.Sprintf("%.3f", leadSec),
		"-t", fmt.Sprintf("%.3f", durSec),
		"-an", "-sn", "-dn",
		"-vf", vf,
		"-f", "rawvideo",
		"-pix_fmt", "rgb24",
		"pipe:1",
	}

	cmdCtx, cancelCmd := context.WithCancel(ctx)
	defer cancelCmd()

	cmd := exec.CommandContext(cmdCtx, e.ffmpegBin(), args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return chunkSampleResult{}, fmt.Errorf("links: ffmpeg stdout pipe: %w", err)
	}
	stderr := &limitedBuffer{maxBytes: 64 << 10}
	cmd.Stderr = stderr

	if err := cmd.Start(); err != nil {
		return chunkSampleResult{}, fmt.Errorf("links: start ffmpeg scan: %w", err)
	}

	frameSize := layout.FrameBytes()
	curBuf := make([]byte, frameSize)
	prevBuf := make([]byte, frameSize)

	var (
		totalFrames     int
		changedFrames   int
		lastVisionFrame = -periodicVisionIntervalFrames
		points          []visionSamplePoint
	)

	for {
		_, readErr := io.ReadFull(stdout, curBuf)
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			_ = stdout.Close()
			cancelCmd()
			_ = cmd.Wait()
			return chunkSampleResult{}, fmt.Errorf("links: read raw rgb24 frame %d: %w", totalFrames, readErr)
		}

		isChanged := totalFrames == 0 || meanAbsDiffRect(prevBuf, curBuf, stripRect.W, stripRect.H, relURLRect) > frameDiffThreshold
		isPeriodic := totalFrames-lastVisionFrame >= periodicVisionIntervalFrames
		if isChanged || isPeriodic {
			if isChanged {
				changedFrames++
			}
			stripCopy := make([]byte, len(curBuf))
			copy(stripCopy, curBuf)
			points = append(points, visionSamplePoint{
				frameIdx: totalFrames,
				offsetMS: chunk.StartMS + int64(totalFrames)*defaultSampleStepMS,
				stripBuf: stripCopy,
			})
			lastVisionFrame = totalFrames
		}

		copy(prevBuf, curBuf)
		totalFrames++
	}

	if err := cmd.Wait(); err != nil {
		return chunkSampleResult{}, fmt.Errorf("links: ffmpeg keyframe scan failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}

	return chunkSampleResult{
		points:        points,
		totalFrames:   totalFrames,
		changedFrames: changedFrames,
	}, nil
}

type limitedBuffer struct {
	buf      bytes.Buffer
	maxBytes int
}

func (b *limitedBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if b.maxBytes > 0 && b.buf.Len() < b.maxBytes {
		rem := b.maxBytes - b.buf.Len()
		if len(p) > rem {
			p = p[:rem]
		}
		_, _ = b.buf.Write(p)
	}
	return n, nil
}

func (b *limitedBuffer) String() string {
	return b.buf.String()
}

// evaluateStripPoints batches sampled raw-1x RGB24 strips into vertical contact sheets of
// up to visionStripBatchSize (8), runs up to visionBatchConcurrency (2) concurrent Vision
// LLM calls, and expands results chronologically across all intervening static frames.
func (e *Extractor) evaluateStripPoints(
	ctx context.Context,
	chunkIdx int,
	chunkStartMS int64,
	totalFrames int,
	points []visionSamplePoint,
	layout StripLayout,
) ([]Observation, error) {
	if e.Vision == nil {
		return nil, ErrVisionNotConfigured
	}
	if totalFrames <= 0 {
		return nil, nil
	}

	frameIndices := make([]int, len(points))
	for i, pt := range points {
		frameIndices[i] = pt.frameIdx
	}

	var pointResults []stripFrameResult
	if len(points) > 0 {
		eval := e.newStripBatchEvaluator(ctx, chunkIdx, layout)
		for start := 0; start < len(points); start += visionStripBatchSize {
			end := min(start+visionStripBatchSize, len(points))
			eval.submit(start, points[start:end])
		}
		var err error
		pointResults, err = eval.finish(len(points))
		if err != nil {
			return nil, err
		}
	}
	return expandStripResults(chunkStartMS, totalFrames, frameIndices, pointResults), nil
}

// meanAbsDiffRect computes the mean L1 per-channel RGB difference strictly over rect
// inside two strideW×strideH RGB24 frame buffers.
func meanAbsDiffRect(a, b []byte, strideW, strideH int, rect cropRect) float64 {
	frameBytes := strideW * strideH * stripBytesPerPixel
	if strideW <= 0 || strideH <= 0 || len(a) != len(b) || len(a) < frameBytes {
		return 255.0
	}
	x0 := max(0, rect.X)
	y0 := max(0, rect.Y)
	x1 := min(strideW, rect.X+rect.W)
	y1 := min(strideH, rect.Y+rect.H)
	if x1 <= x0 || y1 <= y0 {
		return 255.0
	}

	rowStride := strideW * stripBytesPerPixel
	x0Off := x0 * stripBytesPerPixel
	x1Off := x1 * stripBytesPerPixel

	var sum int64
	for y := y0; y < y1; y++ {
		rowOff := y * rowStride
		aRow := a[rowOff+x0Off : rowOff+x1Off]
		bRow := b[rowOff+x0Off : rowOff+x1Off]
		for i := range aRow {
			d := int(aRow[i]) - int(bRow[i])
			if d < 0 {
				d = -d
			}
			sum += int64(d)
		}
	}
	return float64(sum) / float64(int64(x1-x0)*int64(y1-y0)*stripBytesPerPixel)
}

package links

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"strings"
)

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
// for a video of resolution frameW x frameH (defaulting to 1920x1080 when zero).
func NewStripLayout(frameW, frameH int) StripLayout {
	if frameW <= 0 || frameH <= 0 {
		frameW = baseFrameWidth
		frameH = baseFrameHeight
	}
	urlRect := scaledCropRect(frameW, frameH, urlCropX, urlCropY, urlCropW, urlCropH)
	tabRect := scaledCropRect(frameW, frameH, tabCropX, tabCropY, tabCropW, tabCropH)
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

func stripResultFromRow(row VisionStripRow) stripFrameResult {
	norm := normalizeVisionStripRow(row)
	if !norm.IsYouTube || norm.YouTubeID == "" {
		return stripFrameResult{}
	}
	return stripFrameResult{
		youtubeID:    norm.YouTubeID,
		ytStartSec:   norm.StartSec,
		tabTitleHint: norm.TabTitle,
	}
}

func stripResultForIndex(rows []VisionStripRow, wantIdx int) stripFrameResult {
	for _, r := range rows {
		if r.Idx == wantIdx {
			return stripResultFromRow(r)
		}
	}
	return stripFrameResult{}
}

// StripTracker incrementally processes raw 1x RGB24 top-chrome strip frames, gating
// single-row Vision LLM calls via URL-bar L1 RGB pixel diffs with periodic sanity checks.
type StripTracker struct {
	layout          StripLayout
	vision          VisionExtractor
	logger          *slog.Logger
	prevBuf         []byte
	frameCount      int
	lastVisionFrame int
	lastResult      stripFrameResult
}

// NewStripTracker constructs an incremental in-memory StripTracker backed by vision.
func NewStripTracker(layout StripLayout, vision VisionExtractor, logger *slog.Logger) *StripTracker {
	if logger == nil {
		logger = slog.Default()
	}
	return &StripTracker{
		layout:          layout,
		vision:          vision,
		logger:          logger,
		prevBuf:         make([]byte, layout.FrameBytes()),
		lastVisionFrame: -periodicVisionIntervalFrames,
	}
}

// ObserveStrip inspects one raw RGB24 strip frame at offsetMS, calling the Vision LLM
// only when the URL sub-rectangle changes beyond frameDiffThreshold or on the periodic
// check interval, and returns the resulting Observation.
func (t *StripTracker) ObserveStrip(ctx context.Context, offsetMS int64, stripBuf []byte) (Observation, bool, error) {
	if t.vision == nil {
		return Observation{}, false, fmt.Errorf("links: vision extractor is nil")
	}
	wantLen := t.layout.FrameBytes()
	if len(stripBuf) != wantLen {
		return Observation{}, false, fmt.Errorf("links: strip frame size %d != expected %d", len(stripBuf), wantLen)
	}

	isChanged := t.frameCount == 0 || meanAbsDiffRect(t.prevBuf, stripBuf, t.layout.StripRect.W, t.layout.StripRect.H, t.layout.RelURLRect) > frameDiffThreshold
	isPeriodic := t.frameCount-t.lastVisionFrame >= periodicVisionIntervalFrames

	if isChanged || isPeriodic {
		sheetPNG, err := composeContactSheetPNG([][]byte{stripBuf}, t.layout.StripRect.W, t.layout.StripRect.H)
		if err != nil {
			t.logger.Warn("links compose live strip contact sheet failed", "offset_ms", offsetMS, "error", err)
			t.lastResult = stripFrameResult{}
		} else {
			rows, err := t.vision.ExtractYouTubeStrips(ctx, sheetPNG, 1)
			if err != nil {
				t.logger.Warn("links vision strip extraction failed", "offset_ms", offsetMS, "error", err)
				t.lastResult = stripFrameResult{}
			} else {
				t.lastResult = stripResultForIndex(rows, 0)
			}
		}
		t.lastVisionFrame = t.frameCount
	}

	copy(t.prevBuf, stripBuf)
	t.frameCount++

	return Observation{
		OffsetMS:     offsetMS,
		YouTubeID:    t.lastResult.youtubeID,
		YTStartSec:   t.lastResult.ytStartSec,
		TabTitleHint: t.lastResult.tabTitleHint,
	}, isChanged, nil
}

// ExtractSingleKeyframeStrip decodes the first video keyframe from an in-memory MPEG-TS
// segment via FFmpeg pipe:0 -> pipe:1 and returns its raw 1x RGB24 top-chrome strip.
func ExtractSingleKeyframeStrip(ctx context.Context, ffmpegBin string, tsBytes []byte, layout StripLayout) ([]byte, error) {
	if len(tsBytes) == 0 {
		return nil, fmt.Errorf("links: empty ts segment")
	}
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}

	vf := fmt.Sprintf("crop=%d:%d:%d:%d,format=rgb24",
		layout.StripRect.W, layout.StripRect.H, layout.StripRect.X, layout.StripRect.Y,
	)
	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error",
		"-skip_frame", "nokey",
		"-f", "mpegts",
		"-i", "pipe:0",
		"-frames:v", "1",
		"-an", "-sn", "-dn",
		"-vf", vf,
		"-f", "rawvideo",
		"-pix_fmt", "rgb24",
		"pipe:1",
	}

	cmd := exec.CommandContext(ctx, ffmpegBin, args...)
	cmd.Stdin = bytes.NewReader(tsBytes)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, fmt.Errorf("links: keyframe strip stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("links: start ffmpeg keyframe strip: %w", err)
	}

	buf := make([]byte, layout.FrameBytes())
	_, readErr := io.ReadFull(stdout, buf)
	waitErr := cmd.Wait()
	if readErr != nil {
		return nil, fmt.Errorf("links: read keyframe strip: %w (ffmpeg stderr: %s)", readErr, strings.TrimSpace(stderr.String()))
	}
	if waitErr != nil {
		return nil, fmt.Errorf("links: ffmpeg keyframe strip failed: %w (stderr: %s)", waitErr, strings.TrimSpace(stderr.String()))
	}
	return buf, nil
}

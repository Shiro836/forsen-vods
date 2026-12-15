package links

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os/exec"
	"path/filepath"
	"strings"
)

// StripLayout holds the top-chrome grayscale bounding strip and relative URL/tab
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

// FrameBytes returns the expected raw 8-bit grayscale byte length of one strip frame.
func (l StripLayout) FrameBytes() int {
	return l.StripRect.W * l.StripRect.H
}

// ocrStripFrame upscales the URL bar crop 3x with Catmull-Rom bicubic interpolation,
// runs OCR, parses the YouTube URL, and (only when a YouTube URL is detected) upscales
// and OCRs the tab title crop from the same in-memory grayscale strip buffer.
func ocrStripFrame(
	ctx context.Context,
	stripBuf []byte,
	layout StripLayout,
	urlPNG, tabPNG string,
	ocrFn OCRFunc,
	onWarn func(msg string, err error),
) ocrFrameResult {
	urlImg, err := upscaleGrayRectBicubic(stripBuf, layout.StripRect.W, layout.StripRect.H, layout.RelURLRect, ocrUpscaleFactor)
	if err != nil {
		if onWarn != nil {
			onWarn("links url upscale failed", err)
		}
		return ocrFrameResult{}
	}
	if err := writeGrayPNG(urlPNG, urlImg); err != nil {
		if onWarn != nil {
			onWarn("links url png write failed", err)
		}
		return ocrFrameResult{}
	}

	urlText, err := ocrFn(ctx, urlPNG)
	if err != nil {
		if onWarn != nil {
			onWarn("links url ocr failed", err)
		}
		return ocrFrameResult{}
	}

	ytID, ytStartSec, ok := ParseYouTubeURL(urlText)
	if !ok {
		return ocrFrameResult{}
	}

	var tabHint string
	if tabImg, tabScaleErr := upscaleGrayRectBicubic(stripBuf, layout.StripRect.W, layout.StripRect.H, layout.RelTabRect, ocrUpscaleFactor); tabScaleErr != nil {
		if onWarn != nil {
			onWarn("links tab upscale failed", tabScaleErr)
		}
	} else if tabWriteErr := writeGrayPNG(tabPNG, tabImg); tabWriteErr != nil {
		if onWarn != nil {
			onWarn("links tab png write failed", tabWriteErr)
		}
	} else if tabText, tabErr := ocrFn(ctx, tabPNG); tabErr != nil {
		if onWarn != nil {
			onWarn("links tab ocr failed", tabErr)
		}
	} else {
		tabHint = strings.TrimSpace(tabText)
	}

	return ocrFrameResult{
		youtubeID:    ytID,
		ytStartSec:   ytStartSec,
		tabTitleHint: tabHint,
	}
}

// StripTracker incrementally processes top-chrome grayscale strip frames, gating OCR
// via URL-bar L1 pixel diffs with periodic static sanity checks.
type StripTracker struct {
	layout       StripLayout
	urlPNG       string
	tabPNG       string
	ocrFn        OCRFunc
	logger       *slog.Logger
	prevBuf      []byte
	frameCount   int
	lastOCRFrame int
	lastResult   ocrFrameResult
}

// NewStripTracker constructs an incremental StripTracker writing transient OCR PNGs
// inside workDir.
func NewStripTracker(layout StripLayout, workDir string, ocrFn OCRFunc, logger *slog.Logger) *StripTracker {
	if logger == nil {
		logger = slog.Default()
	}
	return &StripTracker{
		layout:       layout,
		urlPNG:       filepath.Join(workDir, "ocr_url.png"),
		tabPNG:       filepath.Join(workDir, "ocr_tab.png"),
		ocrFn:        ocrFn,
		logger:       logger,
		prevBuf:      make([]byte, layout.FrameBytes()),
		lastOCRFrame: -periodicOCRIntervalFrames,
	}
}

// ObserveStrip inspects one grayscale strip frame at offsetMS, running OCR only when
// the URL sub-rectangle changes beyond frameDiffThreshold or on the periodic check
// interval, and returns the resulting Observation.
func (t *StripTracker) ObserveStrip(ctx context.Context, offsetMS int64, stripBuf []byte) (Observation, bool, error) {
	wantLen := t.layout.FrameBytes()
	if len(stripBuf) != wantLen {
		return Observation{}, false, fmt.Errorf("links: strip frame size %d != expected %d", len(stripBuf), wantLen)
	}

	isChanged := t.frameCount == 0 || meanAbsDiffRect(t.prevBuf, stripBuf, t.layout.StripRect.W, t.layout.StripRect.H, t.layout.RelURLRect) > frameDiffThreshold
	isPeriodic := t.frameCount-t.lastOCRFrame >= periodicOCRIntervalFrames

	if isChanged || isPeriodic {
		t.lastResult = ocrStripFrame(ctx, stripBuf, t.layout, t.urlPNG, t.tabPNG, t.ocrFn, func(msg string, err error) {
			t.logger.Warn(msg, "offset_ms", offsetMS, "error", err)
		})
		t.lastOCRFrame = t.frameCount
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
// segment via FFmpeg pipe:0 -> pipe:1 and returns its raw 8-bit grayscale top-chrome strip.
func ExtractSingleKeyframeStrip(ctx context.Context, ffmpegBin string, tsBytes []byte, layout StripLayout) ([]byte, error) {
	if len(tsBytes) == 0 {
		return nil, fmt.Errorf("links: empty ts segment")
	}
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}

	vf := fmt.Sprintf("crop=%d:%d:%d:%d,format=gray",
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
		"-pix_fmt", "gray",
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

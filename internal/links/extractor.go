package links

import (
	"bytes"
	"context"
	"fmt"
	"image"
	"image/png"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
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
	baseFrameWidth  = 1920
	baseFrameHeight = 1080

	// 1080p Forsen Chrome layout crop coordinates (calibrated against live stream captures).
	urlCropX = 154
	urlCropY = 44
	urlCropW = 586
	urlCropH = 28

	tabCropX = 68
	tabCropY = 8
	tabCropW = 184
	tabCropH = 24

	frameDiffThreshold            = 2.5
	periodicOCRIntervalFrames     = 15 // 15 * 2s = 30s static sanity check
	ocrUpscaleFactor              = 3
	maxOCRWarnsPerChunk           = 5
	maxScanChunkDurationMS        = 30 * 60 * 1000
	defaultNoChapterLimitMS       = 90 * 60 * 1000
	minWarningJustChattingMS      = 10 * 60 * 1000
	downloadConcurrency           = 6
	unavailableYouTubeChannelName = "Unavailable on YouTube"
)

// ExtractResult summarizes the outcome of a VOD link extraction pass.
type ExtractResult struct {
	ArchiveID        uuid.UUID `json:"archive_id"`
	LinksFound       int       `json:"links_found"`
	ChaptersScanned  int       `json:"chapters_scanned"`
	KeyframesScanned int       `json:"keyframes_scanned"`
	ChangedFrames    int       `json:"changed_frames"`
	ScanStatus       string    `json:"scan_status"`
	ScanWarning      string    `json:"scan_warning,omitempty"`
}

// OCRFunc extracts text from a local image file (defaults to Tesseract CLI).
type OCRFunc func(ctx context.Context, imagePath string) (string, error)

// Extractor extracts YouTube links from archived VODs via keyframe URL-bar diffing,
// Tesseract OCR, hide/return coalescing, and YouTube Data API v3 / oEmbed verification.
type Extractor struct {
	cfg        config.Config
	store      *db.Store
	storage    *storage.Client
	quota      *storage.QuotaGuard
	logger     *slog.Logger
	httpClient *http.Client
	eventBus   atomic.Pointer[events.Bus]

	Resolver      *YouTubeResolver
	OCRFunc       OCRFunc
	SparseOCRFunc OCRFunc
	Vision        VisionExtractor
}

// SetVisionExtractor configures an optional Vision LLM extractor for recovering full
// YouTube title and channel metadata from captured frames of unavailable videos.
func (e *Extractor) SetVisionExtractor(v VisionExtractor) {
	e.Vision = v
}

// SetEventBus configures the optional in-process event bus for real-time SSE notifications.
func (e *Extractor) SetEventBus(bus *events.Bus) {
	e.eventBus.Store(bus)
}

func (e *Extractor) publishLinksUpdated(archiveID uuid.UUID, scanStatus string, linksFound int) {
	bus := e.eventBus.Load()
	if bus == nil {
		return
	}
	scope := map[string]string{"archive_id": archiveID.String()}
	data := map[string]any{
		"archive_id":  archiveID,
		"scan_status": scanStatus,
		"links_found": linksFound,
		"reason":      "links_extracted",
	}
	bus.Publish(events.TopicLinks, events.Event{
		Type:  events.LinksUpdated,
		Scope: scope,
		Data:  data,
	})
	bus.Publish(events.TopicArchives, events.Event{
		Type:  events.ArchiveUpdated,
		Scope: scope,
		Data:  data,
	})
}

// NewExtractor constructs an Extractor wired to the DB store, MinIO storage, and scratch quota guard.
func NewExtractor(
	cfg config.Config,
	store *db.Store,
	storageClient *storage.Client,
	quota *storage.QuotaGuard,
	logger *slog.Logger,
) *Extractor {
	if logger == nil {
		logger = slog.Default()
	}
	httpClient := &http.Client{Timeout: 15 * time.Second}
	e := &Extractor{
		cfg:        cfg,
		store:      store,
		storage:    storageClient,
		quota:      quota,
		logger:     logger,
		httpClient: httpClient,
		Resolver:   NewYouTubeResolver(cfg.YouTubeAPIKey, httpClient),
	}
	e.OCRFunc = e.defaultOCR
	e.SparseOCRFunc = e.defaultSparseOCR
	return e
}

func (e *Extractor) defaultOCR(ctx context.Context, imagePath string) (string, error) {
	return RunTesseract(ctx, e.tesseractBin(), imagePath)
}

func (e *Extractor) defaultSparseOCR(ctx context.Context, imagePath string) (string, error) {
	return RunTesseractSparse(ctx, e.tesseractBin(), imagePath)
}

func (e *Extractor) sparseOCR(ctx context.Context, imagePath string) (string, error) {
	if e.SparseOCRFunc != nil {
		return e.SparseOCRFunc(ctx, imagePath)
	}
	return e.defaultSparseOCR(ctx, imagePath)
}

func (e *Extractor) ffmpegBin() string {
	if strings.TrimSpace(e.cfg.FFmpegBin) != "" {
		return e.cfg.FFmpegBin
	}
	return "ffmpeg"
}

func (e *Extractor) tesseractBin() string {
	if strings.TrimSpace(e.cfg.TesseractBin) != "" {
		return e.cfg.TesseractBin
	}
	return "tesseract"
}

// RunTesseract invokes tesseract in single-line mode (--psm 7 -l eng) on imagePath
// and returns the trimmed recognized text.
func RunTesseract(ctx context.Context, tesseractBin, imagePath string) (string, error) {
	return runTesseractPSM(ctx, tesseractBin, imagePath, "7")
}

// RunTesseractSparse invokes tesseract in sparse-text mode (--psm 11 -l eng) on imagePath
// and returns the trimmed multiline recognized text.
func RunTesseractSparse(ctx context.Context, tesseractBin, imagePath string) (string, error) {
	return runTesseractPSM(ctx, tesseractBin, imagePath, "11")
}

func runTesseractPSM(ctx context.Context, tesseractBin, imagePath, psm string) (string, error) {
	if strings.TrimSpace(tesseractBin) == "" {
		tesseractBin = "tesseract"
	}
	cmd := exec.CommandContext(ctx, tesseractBin, imagePath, "stdout", "--psm", psm, "-l", "eng")
	cmd.Env = append(os.Environ(), "OMP_THREAD_LIMIT=1")
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("links: tesseract failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}
	return strings.TrimSpace(stdout.String()), nil
}

type scanWindow struct {
	StartMS int64
	EndMS   int64
	Label   string
}

type cropRect struct {
	X, Y, W, H int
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

	// Calculate total Just Chatting duration from chapters (used for zero-links warning logic).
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

	if fullVOD {
		if len(sortedChapters) == 0 {
			jcTotalMS = durationMS
		}
		return []scanWindow{{
			StartMS: 0,
			EndMS:   durationMS,
			Label:   "Full VOD",
		}}, jcTotalMS
	}

	if len(sortedChapters) == 0 {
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

// ExtractArchiveLinks scans an archive's Just Chatting chapters (or the entire VOD when fullVOD is true),
// detects YouTube links in the browser address bar, coalesces hide/return spans, verifies via
// YouTube Data API v3 / oEmbed, mirrors thumbnails to MinIO, and atomically replaces auto links in Postgres.
func (e *Extractor) ExtractArchiveLinks(
	ctx context.Context,
	archiveID uuid.UUID,
	fullVOD bool,
	progressFn func(cur, total int, msg string),
) (*ExtractResult, error) {
	if e.store == nil {
		return nil, fmt.Errorf("links: db store is nil")
	}
	if e.storage == nil {
		return nil, fmt.Errorf("links: storage client is nil")
	}

	archive, err := e.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return nil, fmt.Errorf("links: load archive %s: %w", archiveID, err)
	}

	chapters, err := e.store.ListChapters(ctx, archiveID)
	if err != nil {
		return nil, fmt.Errorf("links: load chapters for archive %s: %w", archiveID, err)
	}

	segIdx, err := e.loadSegmentIndex(ctx, archive)
	if err != nil {
		_ = e.store.UpdateArchiveLinksScanStatus(ctx, archiveID, db.LinksScanFailed, err.Error())
		return nil, err
	}

	durationMS := archive.DurationMS
	if durationMS <= 0 {
		durationMS = segIdx.TotalDurationMS
	}
	if durationMS <= 0 && len(segIdx.Segments) > 0 {
		durationMS = segIdx.Segments[len(segIdx.Segments)-1].EndMS()
	}

	windows, justChattingMS := computeScanWindows(durationMS, chapters, fullVOD)
	if len(windows) == 0 {
		if err := e.store.ReplaceAutoArchiveLinks(ctx, archiveID, nil); err != nil {
			return nil, err
		}
		if err := e.store.UpdateArchiveLinksScanStatus(ctx, archiveID, db.LinksScanOK, ""); err != nil {
			return nil, err
		}
		e.publishLinksUpdated(archiveID, db.LinksScanOK, 0)
		return &ExtractResult{
			ArchiveID:  archiveID,
			ScanStatus: db.LinksScanOK,
		}, nil
	}

	// Split scan windows into bounded 30-minute chunks to cap peak tmpfs usage.
	chunks := splitWindowsIntoChunks(windows, maxScanChunkDurationMS)
	if progressFn != nil {
		progressFn(0, len(chunks), fmt.Sprintf("Scanning %d window(s) for YouTube links", len(windows)))
	}

	workDir, err := e.ensureWorkDir(filepath.Join("links", archiveID.String()))
	if err != nil {
		_ = e.store.UpdateArchiveLinksScanStatus(ctx, archiveID, db.LinksScanFailed, err.Error())
		return nil, err
	}
	defer func() {
		if rmErr := os.RemoveAll(workDir); rmErr != nil {
			e.logger.Warn("links extractor failed to remove workdir", "archive_id", archiveID, "workdir", workDir, "error", rmErr)
		}
	}()

	layout := NewStripLayout(segIdx.Width, segIdx.Height)

	var (
		allObs           []Observation
		keyframesScanned int
		changedFrames    int
	)

	for chunkIdx, chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if e.quota != nil {
			if err := e.quota.RequireFree(e.cfg.TmpMinFreeGiB); err != nil {
				_ = e.store.UpdateArchiveLinksScanStatus(ctx, archiveID, db.LinksScanFailed, err.Error())
				return nil, fmt.Errorf("links: scratch quota check failed: %w", err)
			}
		}

		chunkObs, kf, chg, err := e.scanChunk(ctx, workDir, chunkIdx, segIdx, chunk, layout)
		if err != nil {
			_ = e.store.UpdateArchiveLinksScanStatus(ctx, archiveID, db.LinksScanFailed, err.Error())
			return nil, err
		}
		allObs = append(allObs, chunkObs...)
		keyframesScanned += kf
		changedFrames += chg

		if progressFn != nil {
			progressFn(chunkIdx+1, len(chunks), fmt.Sprintf("Scanned chunk %d/%d (%d keyframes, %d transitions)", chunkIdx+1, len(chunks), keyframesScanned, changedFrames))
		}
	}

	minPresenceMS, hideMergeWindowMS := e.coalesceParams()
	rawSegments := CoalesceObservations(allObs, minPresenceMS, hideMergeWindowMS)

	fallbackCapture := func(captureCtx context.Context, offsetMS int64, tabTitleHint string) (unavailableFallbackCapture, error) {
		return e.captureFrameFromIndex(captureCtx, archiveID, segIdx, offsetMS, tabTitleHint, true)
	}

	// Resolve each coalesced segment against YouTube Data API v3 / oEmbed (with homoglyph expansion).
	resolvedLinks := make([]db.ArchiveLink, 0, len(rawSegments))
	metaCache := make(map[string]*VideoMeta)
	for _, seg := range rawSegments {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		resolved, ok := e.resolveAndMirrorSegment(ctx, archiveID, seg, metaCache, fallbackCapture)
		if !ok {
			continue
		}
		resolvedLinks = append(resolvedLinks, resolved)
	}

	// Deduplicate adjacent segments that resolved to the exact same verified YouTube ID
	// within hideMergeWindowMS (catches OCR I/l flips on return from hide/fullscreen).
	resolvedLinks = MergeAdjacentResolvedLinks(resolvedLinks, hideMergeWindowMS)

	if err := e.store.ReplaceAutoArchiveLinks(ctx, archiveID, resolvedLinks); err != nil {
		_ = e.store.UpdateArchiveLinksScanStatus(ctx, archiveID, db.LinksScanFailed, err.Error())
		return nil, fmt.Errorf("links: persist auto links for archive %s: %w", archiveID, err)
	}

	scanStatus := db.LinksScanOK
	scanWarning := ""
	if len(resolvedLinks) == 0 && justChattingMS >= minWarningJustChattingMS {
		mins := int(math.Round(float64(justChattingMS) / 60000.0))
		if mins < 1 {
			mins = 1
		}
		scanStatus = db.LinksScanWarning
		scanWarning = fmt.Sprintf(
			"0 YouTube links detected in %dm Just Chatting segment (may be a non-links intro, game showcase, or different browser layout)",
			mins,
		)
	}

	if err := e.store.UpdateArchiveLinksScanStatus(ctx, archiveID, scanStatus, scanWarning); err != nil {
		return nil, fmt.Errorf("links: update scan status for archive %s: %w", archiveID, err)
	}
	e.publishLinksUpdated(archiveID, scanStatus, len(resolvedLinks))

	return &ExtractResult{
		ArchiveID:        archiveID,
		LinksFound:       len(resolvedLinks),
		ChaptersScanned:  len(windows),
		KeyframesScanned: keyframesScanned,
		ChangedFrames:    changedFrames,
		ScanStatus:       scanStatus,
		ScanWarning:      scanWarning,
	}, nil
}

// CaptureFrameThumbnail extracts a single 16:9 480x270 JPEG frame at offsetMS from the archive's
// segment index (downloading only the 1 covering segment + init.mp4 for fMP4), uploads it to
// MinIO under archives/{archiveID}/links/custom_{uuid}.jpg, and returns the MinIO key.
func (e *Extractor) CaptureFrameThumbnail(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (string, error) {
	if e.store == nil {
		return "", fmt.Errorf("links: db store is nil")
	}
	if e.storage == nil {
		return "", fmt.Errorf("links: storage client is nil")
	}

	archive, err := e.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return "", fmt.Errorf("links: load archive %s: %w", archiveID, err)
	}

	segIdx, err := e.loadSegmentIndex(ctx, archive)
	if err != nil {
		return "", err
	}
	captured, err := e.captureFrameFromIndex(ctx, archiveID, segIdx, offsetMS, "", false)
	if err != nil {
		return "", err
	}
	return captured.ThumbnailKey, nil
}

type unavailableFallbackCapture struct {
	ThumbnailKey string
	YouTubeID    string
	FullTitle    string
	ChannelName  string
}

type unavailableFallbackFunc func(ctx context.Context, offsetMS int64, tabTitleHint string) (unavailableFallbackCapture, error)

func (e *Extractor) captureFrameFromIndex(
	ctx context.Context,
	archiveID uuid.UUID,
	segIdx *storage.SegmentIndex,
	offsetMS int64,
	tabTitleHint string,
	extractMetadata bool,
) (unavailableFallbackCapture, error) {
	if e.storage == nil {
		return unavailableFallbackCapture{}, fmt.Errorf("links: storage client is nil")
	}
	if segIdx == nil || len(segIdx.Segments) == 0 {
		return unavailableFallbackCapture{}, fmt.Errorf("links: archive %s has no indexed segments", archiveID)
	}

	totalDur := segIdx.TotalDurationMS
	if totalDur <= 0 {
		totalDur = segIdx.Segments[len(segIdx.Segments)-1].EndMS()
	}
	if offsetMS < 0 {
		offsetMS = 0
	}
	if totalDur > 1000 && offsetMS >= totalDur {
		offsetMS = totalDur - 1000
	}

	firstIdx, _, ok := segIdx.FindOverlappingRange(offsetMS, offsetMS+1000)
	if !ok {
		// Fall back to last segment if offsetMS is right at the tail.
		firstIdx = len(segIdx.Segments) - 1
	}

	if e.quota != nil {
		if err := e.quota.RequireFree(e.cfg.TmpMinFreeGiB); err != nil {
			return unavailableFallbackCapture{}, fmt.Errorf("links: scratch quota check failed: %w", err)
		}
	}

	thumbID := uuid.New()
	workDir, err := e.ensureWorkDir(filepath.Join("links", "thumb-"+thumbID.String()))
	if err != nil {
		return unavailableFallbackCapture{}, err
	}
	defer func() { _ = os.RemoveAll(workDir) }()

	seg := segIdx.Segments[firstIdx]
	playlistPath, err := e.prepareLocalPlaylist(ctx, workDir, segIdx, []storage.SegmentEntry{seg})
	if err != nil {
		return unavailableFallbackCapture{}, fmt.Errorf("links: prepare single-segment playlist: %w", err)
	}

	relMS := offsetMS - seg.StartMS
	if relMS < 0 {
		relMS = 0
	}
	if seg.DurationMS > 500 && relMS >= seg.DurationMS {
		relMS = seg.DurationMS - 500
	}

	ssArg := fmt.Sprintf("%.3f", float64(relMS)/1000.0)
	outJPG := filepath.Join(workDir, "thumb.jpg")
	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-allowed_extensions", "ALL",
		"-i", playlistPath,
		"-ss", ssArg,
		"-frames:v", "1",
		"-an", "-sn", "-dn",
		"-vf", "scale=480:270:force_original_aspect_ratio=decrease,pad=480:270:(ow-iw)/2:(oh-ih)/2,format=yuvj420p",
		"-strict", "unofficial",
		"-q:v", "3",
		"-update", "1",
		outJPG,
	}
	if err := runFFmpegCommand(ctx, e.ffmpegBin(), args); err != nil {
		return unavailableFallbackCapture{}, fmt.Errorf("links: capture frame thumbnail ffmpeg failed: %w", err)
	}

	key := fmt.Sprintf("archives/%s/links/custom_%s.jpg", archiveID.String(), thumbID.String())
	if _, err := e.storage.PutFile(ctx, key, outJPG, "image/jpeg"); err != nil {
		return unavailableFallbackCapture{}, fmt.Errorf("links: upload custom thumbnail %q: %w", key, err)
	}

	res := unavailableFallbackCapture{ThumbnailKey: key}
	if !extractMetadata {
		return res, nil
	}

	// Unavailable-video metadata recovery (never runs for live YouTube videos or manual captures):
	// 1. Try Vision LLM first on a native-resolution browser-region JPEG (x=0..1280 scaled).
	// 2. Otherwise fall back to sparse Tesseract OCR (--psm 11) on the lower page body
	//    (x=0..1280 scaled, y=160..frameHeight) matched against Chrome's truncated tabTitleHint.
	var visionFrameJPEG []byte
	if e.Vision != nil {
		visionJPG := filepath.Join(workDir, "vision.jpg")
		visionArgs := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-allowed_extensions", "ALL",
			"-i", playlistPath,
			"-ss", ssArg,
			"-frames:v", "1",
			"-an", "-sn", "-dn",
			"-vf", "crop=trunc(iw*1280/1920):ih:0:0,format=yuvj420p",
			"-strict", "unofficial",
			"-q:v", "3",
			"-update", "1",
			visionJPG,
		}
		if err := runFFmpegCommand(ctx, e.ffmpegBin(), visionArgs); err != nil {
			e.logger.Warn("links failed to capture vision fallback frame",
				"archive_id", archiveID,
				"offset_ms", offsetMS,
				"error", err,
			)
		} else if data, readErr := os.ReadFile(visionJPG); readErr != nil {
			e.logger.Warn("links failed to read vision fallback frame",
				"archive_id", archiveID,
				"offset_ms", offsetMS,
				"error", readErr,
			)
		} else {
			visionFrameJPEG = data
		}
	}

	visionID, fullTitle, channelName := e.recoverUnavailableMetaFromFrame(ctx, archiveID, offsetMS, visionFrameJPEG, func() (string, error) {
		bodyPNG := filepath.Join(workDir, "body.png")
		bodyArgs := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-allowed_extensions", "ALL",
			"-i", playlistPath,
			"-ss", ssArg,
			"-frames:v", "1",
			"-an", "-sn", "-dn",
			"-vf", "crop=trunc(iw*1280/1920):ih-trunc(ih*160/1080):0:trunc(ih*160/1080),format=gray",
			"-update", "1",
			bodyPNG,
		}
		if err := runFFmpegCommand(ctx, e.ffmpegBin(), bodyArgs); err != nil {
			return "", err
		}
		return bodyPNG, nil
	}, tabTitleHint)

	res.YouTubeID = visionID
	res.FullTitle = fullTitle
	res.ChannelName = channelName
	return res, nil
}

// recoverUnavailableMetaFromFrame attempts Vision LLM extraction first (when configured)
// and falls back to sparse Tesseract OCR (--psm 11) matched against tabTitleHint.
func (e *Extractor) recoverUnavailableMetaFromFrame(
	ctx context.Context,
	archiveID uuid.UUID,
	offsetMS int64,
	visionFrameJPEG []byte,
	prepareBodyPNG func() (string, error),
	tabTitleHint string,
) (visionYouTubeID string, fullTitle string, channelName string) {
	if e.Vision != nil && len(visionFrameJPEG) > 0 {
		vMeta, err := e.Vision.ExtractYouTubeFrameMeta(ctx, visionFrameJPEG, tabTitleHint)
		if err != nil {
			e.logger.Warn("links vision metadata extraction failed; falling back to sparse ocr",
				"archive_id", archiveID,
				"offset_ms", offsetMS,
				"error", err,
			)
		} else if vMeta != nil {
			if vid := strings.TrimSpace(vMeta.YouTubeID); IsValidYouTubeID(vid) {
				visionYouTubeID = vid
			}
			if vMeta.TitlePresent && strings.TrimSpace(vMeta.Title) != "" {
				return visionYouTubeID, strings.TrimSpace(vMeta.Title), strings.TrimSpace(vMeta.ChannelName)
			}
		}
	}

	cleanHint := cleanTabTitleHint(tabTitleHint)
	if len([]rune(strings.TrimRight(cleanHint, ".… "))) < 8 || prepareBodyPNG == nil {
		return visionYouTubeID, "", ""
	}

	bodyPNG, err := prepareBodyPNG()
	if err != nil {
		e.logger.Warn("links failed to capture sparse ocr body crop",
			"archive_id", archiveID,
			"offset_ms", offsetMS,
			"error", err,
		)
		return visionYouTubeID, "", ""
	}
	sparseText, err := e.sparseOCR(ctx, bodyPNG)
	if err != nil {
		e.logger.Warn("links sparse ocr failed",
			"archive_id", archiveID,
			"offset_ms", offsetMS,
			"error", err,
		)
		return visionYouTubeID, "", ""
	}
	return visionYouTubeID, matchFullTitleFromSparseOCR(tabTitleHint, sparseText), ""
}

// ResolveYouTubeLink parses a manually supplied YouTube URL (or 11-char video ID),
// resolves its exact metadata via YouTubeResolver, mirrors its thumbnail to MinIO,
// and returns the metadata, MinIO thumbnail key, and parsed YouTube start timestamp (seconds).
func (e *Extractor) ResolveYouTubeLink(ctx context.Context, rawURL string) (*VideoMeta, string, int, error) {
	videoID, ytStartSec, ok := ParseYouTubeURL(rawURL)
	if !ok {
		trimmed := strings.TrimSpace(rawURL)
		if IsValidYouTubeID(trimmed) {
			videoID = trimmed
			ok = true
		}
	}
	if !ok {
		return nil, "", 0, fmt.Errorf("links: invalid YouTube URL %q", rawURL)
	}

	resolved, err := e.Resolver.ResolveBatch(ctx, []string{videoID})
	if err != nil {
		return nil, "", 0, err
	}
	meta, exists := resolved[videoID]
	if !exists {
		return nil, "", 0, fmt.Errorf("links: YouTube video %q not found or unavailable", videoID)
	}

	var thumbKey string
	if e.storage != nil {
		thumbKey, err = e.mirrorYouTubeThumbnail(ctx, meta.ID, meta.ThumbnailURL)
		if err != nil {
			e.logger.Warn("links failed to mirror manual youtube thumbnail",
				"youtube_id", meta.ID,
				"error", err,
			)
		}
	}
	return &meta, thumbKey, ytStartSec, nil
}

func (e *Extractor) loadSegmentIndex(ctx context.Context, archive *db.Archive) (*storage.SegmentIndex, error) {
	candidates := make([]string, 0, 3)
	if strings.TrimSpace(archive.SegmentIndexKey) != "" {
		candidates = append(candidates, archive.SegmentIndexKey)
	}
	av1Key := fmt.Sprintf("archives/%s/av1/segments.json", archive.ID.String())
	h264Key := fmt.Sprintf("archives/%s/h264/segments.json", archive.ID.String())
	if archive.ActiveCodec == db.CodecAV1 {
		candidates = append(candidates, av1Key, h264Key)
	} else {
		candidates = append(candidates, h264Key, av1Key)
	}

	seen := make(map[string]struct{}, len(candidates))
	var lastErr error
	for _, key := range candidates {
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		idx, err := e.storage.GetSegmentIndex(ctx, key)
		if err == nil && idx != nil {
			return idx, nil
		}
		lastErr = err
	}
	return nil, fmt.Errorf("links: load segment index for archive %s: %w", archive.ID, lastErr)
}

func (e *Extractor) ensureWorkDir(relSubpath string) (string, error) {
	if e.quota != nil {
		return e.quota.EnsureDir(relSubpath)
	}
	base := strings.TrimSpace(e.cfg.TmpDir)
	if base == "" {
		base = os.TempDir()
	}
	dir := filepath.Join(base, relSubpath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return "", fmt.Errorf("links: mkdir scratch %q: %w", dir, err)
	}
	return dir, nil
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

type ocrSamplePoint struct {
	frameIdx int
	offsetMS int64
	stripBuf []byte
}

type ocrFrameResult struct {
	youtubeID    string
	ytStartSec   int
	tabTitleHint string
}

func (e *Extractor) coalesceParams() (minPresenceMS, hideMergeWindowMS int64) {
	minPresenceMS = int64(e.cfg.LinksMinPresenceSec) * 1000
	if minPresenceMS <= 0 {
		minPresenceMS = 4000
	}
	hideMergeWindowMS = int64(e.cfg.LinksHideMergeWindowSec) * 1000
	if hideMergeWindowMS < 0 {
		hideMergeWindowMS = 0
	}
	return minPresenceMS, hideMergeWindowMS
}

// resolveAndMirrorSegment resolves a coalesced RawSegment via YouTubeResolver (using metaCache),
// mirrors its thumbnail to MinIO, and builds a ready-to-persist db.ArchiveLink.
// When YouTube confirms no live metadata (removed, private, unavailable, or age-restricted),
// reliably observed segments fall back to an OCR/Vision-derived ArchiveLink (optionally capturing
// a VOD frame thumbnail and full title/channel via fallbackCapture) rather than being dropped.
// Shared cleanly by both offline ExtractArchiveLinks and live LiveSession.
func (e *Extractor) resolveAndMirrorSegment(
	ctx context.Context,
	archiveID uuid.UUID,
	seg RawSegment,
	metaCache map[string]*VideoMeta,
	fallbackCapture unavailableFallbackFunc,
) (db.ArchiveLink, bool) {
	if e.Resolver == nil {
		return db.ArchiveLink{}, false
	}
	rawID := strings.TrimSpace(seg.YouTubeID)
	cacheKey := rawID + "\x00" + seg.TabTitleHint
	meta, cached := metaCache[cacheKey]
	if !cached {
		var resolveErr error
		meta, resolveErr = e.Resolver.ResolveCandidateGroup(ctx, rawID, seg.TabTitleHint)
		if resolveErr != nil {
			e.logger.Warn("links youtube resolve failed",
				"archive_id", archiveID,
				"raw_id", rawID,
				"error", resolveErr,
			)
			return db.ArchiveLink{}, false
		}
		if metaCache != nil {
			metaCache[cacheKey] = meta
		}
	}
	if meta == nil {
		if !IsValidYouTubeID(rawID) {
			return db.ArchiveLink{}, false
		}
		minPresenceMS, _ := e.coalesceParams()
		effectiveWatchedMS := seg.WatchedMS
		if effectiveWatchedMS <= 0 && seg.EndMS > seg.StartMS {
			effectiveWatchedMS = seg.EndMS - seg.StartMS
		}
		cleanTitle := cleanTabTitleHint(seg.TabTitleHint)
		if cleanTitle == "" && seg.Observations < 2 && effectiveWatchedMS < minPresenceMS {
			return db.ArchiveLink{}, false
		}

		title := cleanTitle
		channelName := unavailableYouTubeChannelName
		resolvedID := rawID
		var thumbKey string
		if fallbackCapture != nil {
			spanMS := seg.EndMS - seg.StartMS
			if spanMS < 0 {
				spanMS = 0
			}
			// Sample near the latter half of short segments so playlist SPA title/UI updates finish.
			offsetWithin := spanMS / 2
			if spanMS >= 2000 && spanMS <= 10000 {
				offsetWithin = spanMS - 1000
			} else if offsetWithin > 5000 {
				offsetWithin = 5000
			}
			captureOffsetMS := seg.StartMS + offsetWithin
			captured, capErr := fallbackCapture(ctx, captureOffsetMS, seg.TabTitleHint)
			if capErr != nil {
				e.logger.Warn("links failed to capture fallback frame thumbnail",
					"archive_id", archiveID,
					"youtube_id", rawID,
					"offset_ms", captureOffsetMS,
					"error", capErr,
				)
			} else {
				// If Vision LLM read a different valid 11-char video ID from the address bar
				// (fixing multi-char Tesseract OCR errors), re-resolve it against YouTube first.
				if IsValidYouTubeID(captured.YouTubeID) && captured.YouTubeID != rawID {
					if vMeta, vErr := e.Resolver.ResolveCandidateGroup(ctx, captured.YouTubeID, captured.FullTitle); vErr == nil && vMeta != nil {
						meta = vMeta
						if metaCache != nil {
							metaCache[cacheKey] = vMeta
						}
					} else {
						resolvedID = captured.YouTubeID
					}
				}
				thumbKey = captured.ThumbnailKey
				if recovered := strings.TrimSpace(captured.FullTitle); recovered != "" {
					title = recovered
				}
				if ch := strings.TrimSpace(captured.ChannelName); ch != "" {
					channelName = ch
				}
			}
		}
		if meta == nil {
			if title == "" {
				title = fmt.Sprintf("YouTube Video (%s)", resolvedID)
			}

			e.logger.Info("persisted unavailable YouTube link using OCR fallback",
				"archive_id", archiveID,
				"youtube_id", resolvedID,
				"title", title,
				"channel_name", channelName,
				"start_ms", seg.StartMS,
				"watched_ms", seg.WatchedMS,
				"thumbnail_key", thumbKey,
			)

			return db.ArchiveLink{
				ArchiveID:    archiveID,
				Kind:         db.LinkKindYouTube,
				Source:       db.LinkSourceAuto,
				YouTubeID:    resolvedID,
				URL:          "https://www.youtube.com/watch?v=" + resolvedID,
				Title:        title,
				ChannelName:  channelName,
				ThumbnailKey: thumbKey,
				StartMS:      seg.StartMS,
				EndMS:        seg.EndMS,
				WatchedMS:    seg.WatchedMS,
				YTStartSec:   seg.YTStartSec,
			}, true
		}
	}

	var thumbKey string
	if e.storage != nil {
		var thumbErr error
		thumbKey, thumbErr = e.mirrorYouTubeThumbnail(ctx, meta.ID, meta.ThumbnailURL)
		if thumbErr != nil {
			e.logger.Warn("links failed to mirror youtube thumbnail",
				"archive_id", archiveID,
				"youtube_id", meta.ID,
				"error", thumbErr,
			)
		}
	}

	return db.ArchiveLink{
		ArchiveID:    archiveID,
		Kind:         db.LinkKindYouTube,
		Source:       db.LinkSourceAuto,
		YouTubeID:    meta.ID,
		URL:          "https://www.youtube.com/watch?v=" + meta.ID,
		Title:        meta.Title,
		ChannelName:  meta.ChannelName,
		ChannelURL:   meta.ChannelURL,
		ThumbnailKey: thumbKey,
		StartMS:      seg.StartMS,
		EndMS:        seg.EndMS,
		WatchedMS:    seg.WatchedMS,
		YTDurationMS: meta.DurationMS,
		YTStartSec:   seg.YTStartSec,
	}, true
}

func (e *Extractor) scanChunk(
	ctx context.Context,
	workDir string,
	chunkIdx int,
	segIdx *storage.SegmentIndex,
	chunk scanWindow,
	layout StripLayout,
) ([]Observation, int, int, error) {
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

	// Single FFmpeg pass: stream 0.5 fps keyframe-only gray top-chrome strip covering both URL bar and tab title.
	vf := fmt.Sprintf("fps=0.5:eof_action=pass,crop=%d:%d:%d:%d,format=gray", stripRect.W, stripRect.H, stripRect.X, stripRect.Y)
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
		"-pix_fmt", "gray",
		"pipe:1",
	}

	cmd := exec.CommandContext(ctx, e.ffmpegBin(), args...)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, 0, 0, fmt.Errorf("links: ffmpeg stdout pipe: %w", err)
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	if err := cmd.Start(); err != nil {
		return nil, 0, 0, fmt.Errorf("links: start ffmpeg scan: %w", err)
	}

	frameSize := stripRect.W * stripRect.H
	curBuf := make([]byte, frameSize)
	prevBuf := make([]byte, frameSize)

	var (
		totalFrames   int
		changedFrames int
		lastOCRFrame  = -periodicOCRIntervalFrames
		points        []ocrSamplePoint
	)

	for {
		_, readErr := io.ReadFull(stdout, curBuf)
		if readErr == io.EOF || readErr == io.ErrUnexpectedEOF {
			break
		}
		if readErr != nil {
			_ = cmd.Wait()
			return nil, 0, 0, fmt.Errorf("links: read raw gray frame %d: %w", totalFrames, readErr)
		}

		isChanged := totalFrames == 0 || meanAbsDiffRect(prevBuf, curBuf, stripRect.W, stripRect.H, relURLRect) > frameDiffThreshold
		isPeriodic := totalFrames-lastOCRFrame >= periodicOCRIntervalFrames
		if isChanged || isPeriodic {
			if isChanged {
				changedFrames++
			}
			stripCopy := make([]byte, len(curBuf))
			copy(stripCopy, curBuf)
			points = append(points, ocrSamplePoint{
				frameIdx: totalFrames,
				offsetMS: chunk.StartMS + int64(totalFrames)*defaultSampleStepMS,
				stripBuf: stripCopy,
			})
			lastOCRFrame = totalFrames
		}

		copy(prevBuf, curBuf)
		totalFrames++
	}

	if err := cmd.Wait(); err != nil {
		return nil, 0, 0, fmt.Errorf("links: ffmpeg keyframe scan failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}

	if totalFrames == 0 {
		return nil, 0, 0, nil
	}

	// Upscale buffered transition / periodic strip crops 3x in pure Go and run OCR without re-seeking FFmpeg.
	urlPNG := filepath.Join(chunkDir, "ocr_url.png")
	tabPNG := filepath.Join(chunkDir, "ocr_tab.png")

	var ocrErrCount int
	logOCRWarn := func(msg string, offsetMS int64, err error) {
		ocrErrCount++
		if ocrErrCount <= maxOCRWarnsPerChunk {
			e.logger.Warn(msg,
				"chunk", chunkIdx,
				"offset_ms", offsetMS,
				"error", err,
			)
		}
	}

	pointResults := make([]ocrFrameResult, len(points))
	for i := range points {
		pt := &points[i]
		if err := ctx.Err(); err != nil {
			return nil, 0, 0, err
		}
		pointResults[i] = ocrStripFrame(ctx, pt.stripBuf, layout, urlPNG, tabPNG, e.OCRFunc, func(msg string, err error) {
			logOCRWarn(msg, pt.offsetMS, err)
		})
		pt.stripBuf = nil
	}

	if ocrErrCount > maxOCRWarnsPerChunk {
		e.logger.Warn("links ocr errors suppressed in chunk",
			"chunk", chunkIdx,
			"total_errors", ocrErrCount,
			"suppressed", ocrErrCount-maxOCRWarnsPerChunk,
		)
	}

	// Expand cached OCR results across all consecutive static frames between transitions.
	obs := make([]Observation, totalFrames)
	ptCursor := 0
	var active ocrFrameResult
	for f := 0; f < totalFrames; f++ {
		if ptCursor < len(points) && points[ptCursor].frameIdx == f {
			active = pointResults[ptCursor]
			ptCursor++
		}
		obs[f] = Observation{
			OffsetMS:     chunk.StartMS + int64(f)*defaultSampleStepMS,
			YouTubeID:    active.youtubeID,
			YTStartSec:   active.ytStartSec,
			TabTitleHint: active.tabTitleHint,
		}
	}

	return obs, totalFrames, changedFrames, nil
}

type segDownloadTask struct {
	key     string
	dstPath string
}

func (e *Extractor) prepareLocalPlaylist(
	ctx context.Context,
	dir string,
	segIdx *storage.SegmentIndex,
	segs []storage.SegmentEntry,
) (string, error) {
	isFMP4 := strings.EqualFold(segIdx.Container, "fmp4")
	ext := ".ts"
	if isFMP4 {
		ext = ".m4s"
	}

	tasks := make([]segDownloadTask, 0, len(segs)+1)
	if isFMP4 {
		if strings.TrimSpace(segIdx.InitKey) == "" {
			return "", fmt.Errorf("fmp4 segment index missing init_key")
		}
		tasks = append(tasks, segDownloadTask{
			key:     segIdx.InitKey,
			dstPath: filepath.Join(dir, "init.mp4"),
		})
	}

	localNames := make([]string, len(segs))
	for i, seg := range segs {
		name := fmt.Sprintf("seg_%06d%s", i, ext)
		localNames[i] = name
		tasks = append(tasks, segDownloadTask{
			key:     seg.Key,
			dstPath: filepath.Join(dir, name),
		})
	}

	if err := e.downloadConcurrently(ctx, tasks, downloadConcurrency); err != nil {
		return "", err
	}

	playlistPath := filepath.Join(dir, "playlist.m3u8")
	if err := writeLocalHLSPlaylist(playlistPath, isFMP4, segs, localNames); err != nil {
		return "", err
	}
	return playlistPath, nil
}

func (e *Extractor) downloadConcurrently(ctx context.Context, tasks []segDownloadTask, maxWorkers int) error {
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

	ch := make(chan segDownloadTask, len(tasks))
	for _, t := range tasks {
		ch <- t
	}
	close(ch)

	var (
		wg       sync.WaitGroup
		errOnce  sync.Once
		firstErr error
	)

	for range maxWorkers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for t := range ch {
				if dlCtx.Err() != nil {
					return
				}
				if _, err := e.storage.DownloadToFile(dlCtx, t.key, t.dstPath); err != nil {
					errOnce.Do(func() {
						firstErr = fmt.Errorf("download %q: %w", t.key, err)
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

func writeLocalHLSPlaylist(path string, isFMP4 bool, segs []storage.SegmentEntry, localNames []string) error {
	maxDurSec := 2
	for _, s := range segs {
		d := int(math.Ceil(float64(s.DurationMS) / 1000.0))
		if d > maxDurSec {
			maxDurSec = d
		}
	}

	var b strings.Builder
	b.WriteString("#EXTM3U\n")
	if isFMP4 {
		b.WriteString("#EXT-X-VERSION:7\n")
	} else {
		b.WriteString("#EXT-X-VERSION:3\n")
	}
	fmt.Fprintf(&b, "#EXT-X-TARGETDURATION:%d\n", maxDurSec)
	b.WriteString("#EXT-X-MEDIA-SEQUENCE:0\n")
	b.WriteString("#EXT-X-PLAYLIST-TYPE:VOD\n")
	if isFMP4 {
		b.WriteString("#EXT-X-MAP:URI=\"init.mp4\"\n")
	}
	for i, s := range segs {
		if s.Discontinuity && i > 0 {
			b.WriteString("#EXT-X-DISCONTINUITY\n")
		}
		durSec := float64(s.DurationMS) / 1000.0
		if durSec <= 0 {
			durSec = 2.0
		}
		fmt.Fprintf(&b, "#EXTINF:%.3f,\n%s\n", durSec, localNames[i])
	}
	b.WriteString("#EXT-X-ENDLIST\n")

	if err := os.WriteFile(path, []byte(b.String()), 0o640); err != nil {
		return fmt.Errorf("write local playlist %q: %w", path, err)
	}
	return nil
}

func (e *Extractor) mirrorYouTubeThumbnail(ctx context.Context, videoID, thumbURL string) (string, error) {
	if e.storage == nil || strings.TrimSpace(videoID) == "" {
		return "", nil
	}
	key := fmt.Sprintf("assets/yt/%s.jpg", videoID)
	exists, err := e.storage.Exists(ctx, key)
	if err == nil && exists {
		return key, nil
	}

	if strings.TrimSpace(thumbURL) == "" {
		thumbURL = fmt.Sprintf("https://i.ytimg.com/vi/%s/hqdefault.jpg", videoID)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, thumbURL, nil)
	if err != nil {
		return "", fmt.Errorf("links: build thumbnail request: %w", err)
	}
	resp, err := e.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("links: fetch thumbnail %q: %w", thumbURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("links: fetch thumbnail %q returned status %d", thumbURL, resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", fmt.Errorf("links: read thumbnail %q: %w", thumbURL, err)
	}
	if len(data) == 0 {
		return "", fmt.Errorf("links: empty thumbnail body from %q", thumbURL)
	}

	contentType := resp.Header.Get("Content-Type")
	if !strings.HasPrefix(contentType, "image/") {
		contentType = "image/jpeg"
	}
	if err := e.storage.PutBytes(ctx, key, data, contentType, ""); err != nil {
		return "", fmt.Errorf("links: upload thumbnail %q: %w", key, err)
	}
	return key, nil
}

// meanAbsDiffRect computes the mean L1 grayscale difference strictly over rect
// inside two strideW×strideH grayscale frame buffers.
func meanAbsDiffRect(a, b []byte, strideW, strideH int, rect cropRect) float64 {
	if strideW <= 0 || strideH <= 0 || len(a) != len(b) || len(a) < strideW*strideH {
		return 255.0
	}
	x0 := max(0, rect.X)
	y0 := max(0, rect.Y)
	x1 := min(strideW, rect.X+rect.W)
	y1 := min(strideH, rect.Y+rect.H)
	if x1 <= x0 || y1 <= y0 {
		return 255.0
	}

	var sum int64
	for y := y0; y < y1; y++ {
		rowOff := y * strideW
		aRow := a[rowOff+x0 : rowOff+x1]
		bRow := b[rowOff+x0 : rowOff+x1]
		for x := range aRow {
			d := int(aRow[x]) - int(bRow[x])
			if d < 0 {
				d = -d
			}
			sum += int64(d)
		}
	}
	return float64(sum) / float64(int64(x1-x0)*int64(y1-y0))
}

type bicubicTap struct {
	i0, i1, i2, i3 int
	w0, w1, w2, w3 float64
}

func catmullRomWeights(f float64) (w0, w1, w2, w3 float64) {
	f2 := f * f
	f3 := f2 * f
	w0 = -0.5*f3 + f2 - 0.5*f
	w1 = 1.5*f3 - 2.5*f2 + 1.0
	w2 = -1.5*f3 + 2.0*f2 + 0.5*f
	w3 = 0.5*f3 - 0.5*f2
	return
}

func clampInt(v, lo, hi int) int {
	if v < lo {
		return lo
	}
	if v > hi {
		return hi
	}
	return v
}

// upscaleGrayRectBicubic extracts rect from a strideW×strideH grayscale strip buffer
// and upscales it by scale using separable Catmull-Rom bicubic interpolation.
func upscaleGrayRectBicubic(strip []byte, stripW, stripH int, rect cropRect, scale int) (*image.Gray, error) {
	if scale < 1 {
		return nil, fmt.Errorf("links: invalid upscale factor %d", scale)
	}
	if stripW <= 0 || stripH <= 0 || len(strip) < stripW*stripH {
		return nil, fmt.Errorf("links: invalid strip buffer (%dx%d, len=%d)", stripW, stripH, len(strip))
	}
	x0 := max(0, rect.X)
	y0 := max(0, rect.Y)
	x1 := min(stripW, rect.X+rect.W)
	y1 := min(stripH, rect.Y+rect.H)
	srcW := x1 - x0
	srcH := y1 - y0
	if srcW <= 0 || srcH <= 0 {
		return nil, fmt.Errorf("links: empty crop rect %+v inside %dx%d strip", rect, stripW, stripH)
	}

	dstW := srcW * scale
	dstH := srcH * scale
	invScale := 1.0 / float64(scale)

	xTaps := make([]bicubicTap, dstW)
	for dx := 0; dx < dstW; dx++ {
		srcX := (float64(dx)+0.5)*invScale - 0.5
		ix := int(math.Floor(srcX))
		fx := srcX - float64(ix)
		w0, w1, w2, w3 := catmullRomWeights(fx)
		xTaps[dx] = bicubicTap{
			i0: x0 + clampInt(ix-1, 0, srcW-1),
			i1: x0 + clampInt(ix, 0, srcW-1),
			i2: x0 + clampInt(ix+1, 0, srcW-1),
			i3: x0 + clampInt(ix+2, 0, srcW-1),
			w0: w0,
			w1: w1,
			w2: w2,
			w3: w3,
		}
	}

	// Horizontal pass into float64 intermediate buffer (srcH × dstW).
	tmp := make([]float64, srcH*dstW)
	for sy := 0; sy < srcH; sy++ {
		srcRow := strip[(y0+sy)*stripW:]
		tmpRow := tmp[sy*dstW : (sy+1)*dstW]
		for dx := 0; dx < dstW; dx++ {
			t := xTaps[dx]
			tmpRow[dx] = float64(srcRow[t.i0])*t.w0 +
				float64(srcRow[t.i1])*t.w1 +
				float64(srcRow[t.i2])*t.w2 +
				float64(srcRow[t.i3])*t.w3
		}
	}

	// Vertical pass into final *image.Gray (dstW × dstH).
	out := image.NewGray(image.Rect(0, 0, dstW, dstH))
	for dy := 0; dy < dstH; dy++ {
		srcY := (float64(dy)+0.5)*invScale - 0.5
		iy := int(math.Floor(srcY))
		fy := srcY - float64(iy)
		w0, w1, w2, w3 := catmullRomWeights(fy)

		r0 := tmp[clampInt(iy-1, 0, srcH-1)*dstW:]
		r1 := tmp[clampInt(iy, 0, srcH-1)*dstW:]
		r2 := tmp[clampInt(iy+1, 0, srcH-1)*dstW:]
		r3 := tmp[clampInt(iy+2, 0, srcH-1)*dstW:]
		outRow := out.Pix[dy*out.Stride : dy*out.Stride+dstW]

		for dx := 0; dx < dstW; dx++ {
			v := r0[dx]*w0 + r1[dx]*w1 + r2[dx]*w2 + r3[dx]*w3
			if v <= 0 {
				outRow[dx] = 0
			} else if v >= 255 {
				outRow[dx] = 255
			} else {
				outRow[dx] = uint8(math.Round(v))
			}
		}
	}

	return out, nil
}

func writeGrayPNG(path string, img *image.Gray) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	enc := png.Encoder{CompressionLevel: png.BestSpeed}
	if err := enc.Encode(f, img); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

func runFFmpegCommand(ctx context.Context, ffmpegBin string, args []string) error {
	cmd := exec.CommandContext(ctx, ffmpegBin, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

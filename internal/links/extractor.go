package links

import (
	"bytes"
	"context"
	"fmt"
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
	// StripRect covers (0, 0, 740, 76): the full Chrome tab bar + address bar at raw 1x RGB24.
	urlCropX = 154
	urlCropY = 44
	urlCropW = 586
	urlCropH = 32

	tabCropX = 68
	tabCropY = 8
	tabCropW = 184
	tabCropH = 24

	frameDiffThreshold            = 2.5
	periodicVisionIntervalFrames  = 15 // 15 * 2s = 30s static sanity check
	visionStripBatchSize          = contactSheetMaxRows
	visionBatchConcurrency        = 2
	maxVisionWarnsPerChunk        = 5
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

// Extractor extracts YouTube links from archived VODs and live broadcasts via raw-1x RGB24
// top-chrome contact sheets read by a Vision LLM, hide/return coalescing, and YouTube Data
// API v3 / oEmbed verification.
type Extractor struct {
	cfg        config.Config
	store      *db.Store
	storage    *storage.Client
	quota      *storage.QuotaGuard
	logger     *slog.Logger
	httpClient *http.Client
	eventBus   atomic.Pointer[events.Bus]

	Resolver *YouTubeResolver
	Vision   VisionExtractor
}

// SetVisionExtractor configures the Vision LLM extractor used for top-chrome strip
// contact sheets and unavailable-video full-frame metadata recovery.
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
	if strings.TrimSpace(cfg.VisionLLMURL) != "" && strings.TrimSpace(cfg.VisionLLMModel) != "" {
		e.Vision = NewVisionClient(VisionClientConfig{
			BaseURL: cfg.VisionLLMURL,
			Model:   cfg.VisionLLMModel,
			APIKey:  cfg.VisionLLMAPIKey,
		})
	}
	return e
}

func (e *Extractor) ffmpegBin() string {
	if strings.TrimSpace(e.cfg.FFmpegBin) != "" {
		return e.cfg.FFmpegBin
	}
	return "ffmpeg"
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
	if e.Vision == nil {
		return nil, fmt.Errorf("links: vision extractor is nil")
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

	_, hideMergeWindowMS := e.coalesceParams()
	// Coalesce down to a single 2s keyframe so instant-skipped videos that verify cleanly
	// against YouTube Data API v3 are kept; resolveAndMirrorSegment still enforces
	// minPresenceMS for unverified/unavailable OCR fallbacks.
	rawSegments := CoalesceObservations(allObs, defaultSampleStepMS, hideMergeWindowMS)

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
	// capture a native-resolution browser-region JPEG (x=0..1280 scaled) and read title/channel/ID
	// via Vision LLM.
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

	visionID, fullTitle, channelName := e.recoverUnavailableMetaFromFrame(ctx, archiveID, offsetMS, visionFrameJPEG, tabTitleHint)

	res.YouTubeID = visionID
	res.FullTitle = fullTitle
	res.ChannelName = channelName
	return res, nil
}

// recoverUnavailableMetaFromFrame calls the configured Vision LLM to recover a video's
// ID, full title, and channel name from a captured browser screenshot of an unavailable video.
func (e *Extractor) recoverUnavailableMetaFromFrame(
	ctx context.Context,
	archiveID uuid.UUID,
	offsetMS int64,
	visionFrameJPEG []byte,
	tabTitleHint string,
) (visionYouTubeID string, fullTitle string, channelName string) {
	if e.Vision == nil || len(visionFrameJPEG) == 0 {
		return "", "", ""
	}
	vMeta, err := e.Vision.ExtractYouTubeFrameMeta(ctx, visionFrameJPEG, tabTitleHint)
	if err != nil {
		e.logger.Warn("links vision metadata extraction failed",
			"archive_id", archiveID,
			"offset_ms", offsetMS,
			"error", err,
		)
		return "", "", ""
	}
	if vMeta == nil {
		return "", "", ""
	}
	e.logger.Info("links vision metadata extracted",
		"archive_id", archiveID,
		"offset_ms", offsetMS,
		"youtube_id", vMeta.YouTubeID,
		"title_present", vMeta.TitlePresent,
		"title", vMeta.Title,
		"channel_name", vMeta.ChannelName,
	)
	if vid := strings.TrimSpace(vMeta.YouTubeID); IsValidYouTubeID(vid) {
		visionYouTubeID = vid
	}
	if vMeta.TitlePresent && strings.TrimSpace(vMeta.Title) != "" {
		return visionYouTubeID, strings.TrimSpace(vMeta.Title), strings.TrimSpace(vMeta.ChannelName)
	}
	return visionYouTubeID, "", ""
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

type visionSamplePoint struct {
	frameIdx int
	offsetMS int64
	stripBuf []byte
}

type stripFrameResult struct {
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
		if effectiveWatchedMS < minPresenceMS {
			return db.ArchiveLink{}, false
		}
		if cleanTitle == "" && seg.Observations < 2 {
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
				// If full-frame Vision read a different valid 11-char video ID from the address bar,
				// re-resolve it against YouTube first.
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

			e.logger.Info("persisted unavailable YouTube link using Vision fallback",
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
			_ = cmd.Wait()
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
		return nil, 0, 0, fmt.Errorf("links: ffmpeg keyframe scan failed: %w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}

	if totalFrames == 0 {
		return nil, 0, 0, nil
	}

	obs, err := e.evaluateStripPoints(ctx, chunkIdx, chunk.StartMS, totalFrames, points, layout)
	if err != nil {
		return nil, 0, 0, err
	}
	return obs, totalFrames, changedFrames, nil
}

type stripBatchRange struct {
	batchIdx   int
	startIndex int
	endIndex   int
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
		return nil, fmt.Errorf("links: vision extractor is nil")
	}
	if totalFrames <= 0 {
		return nil, nil
	}

	pointResults := make([]stripFrameResult, len(points))
	if len(points) > 0 {
		var batches []stripBatchRange
		for start := 0; start < len(points); start += visionStripBatchSize {
			end := start + visionStripBatchSize
			if end > len(points) {
				end = len(points)
			}
			batches = append(batches, stripBatchRange{
				batchIdx:   len(batches),
				startIndex: start,
				endIndex:   end,
			})
		}

		batchCh := make(chan stripBatchRange, len(batches))
		for _, b := range batches {
			batchCh <- b
		}
		close(batchCh)

		workers := min(visionBatchConcurrency, len(batches))
		var (
			wg            sync.WaitGroup
			errMu         sync.Mutex
			visionWarns   int
			failedBatches int
			firstBatchErr error
		)

		logVisionWarn := func(msg string, b stripBatchRange, err error) {
			errMu.Lock()
			visionWarns++
			count := visionWarns
			if firstBatchErr == nil {
				firstBatchErr = err
			}
			errMu.Unlock()
			if count <= maxVisionWarnsPerChunk {
				e.logger.Warn(msg,
					"chunk", chunkIdx,
					"batch", b.batchIdx,
					"offset_ms", points[b.startIndex].offsetMS,
					"rows", b.endIndex-b.startIndex,
					"error", err,
				)
			}
		}

		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for b := range batchCh {
					if ctx.Err() != nil {
						return
					}
					rowCount := b.endIndex - b.startIndex
					strips := make([][]byte, rowCount)
					for k := 0; k < rowCount; k++ {
						strips[k] = points[b.startIndex+k].stripBuf
					}
					sheetPNG, composeErr := composeContactSheetPNG(strips, layout.StripRect.W, layout.StripRect.H)
					for k := 0; k < rowCount; k++ {
						points[b.startIndex+k].stripBuf = nil
					}
					if composeErr != nil {
						errMu.Lock()
						failedBatches++
						errMu.Unlock()
						logVisionWarn("links compose strip contact sheet failed", b, composeErr)
						continue
					}

					rows, visionErr := e.Vision.ExtractYouTubeStrips(ctx, sheetPNG, rowCount)
					if visionErr != nil {
						if ctx.Err() != nil {
							return
						}
						errMu.Lock()
						failedBatches++
						errMu.Unlock()
						logVisionWarn("links vision batch strip extraction failed", b, visionErr)
						continue
					}

					for _, row := range rows {
						if row.Idx < 0 || row.Idx >= rowCount {
							continue
						}
						pointResults[b.startIndex+row.Idx] = stripResultFromRow(row)
					}
				}
			}()
		}

		wg.Wait()

		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if visionWarns > maxVisionWarnsPerChunk {
			e.logger.Warn("links vision batch errors suppressed in chunk",
				"chunk", chunkIdx,
				"total_errors", visionWarns,
				"suppressed", visionWarns-maxVisionWarnsPerChunk,
			)
		}
		if failedBatches == len(batches) {
			return nil, fmt.Errorf("links: all %d vision strip batches failed in chunk %d: %w", len(batches), chunkIdx, firstBatchErr)
		}
	}

	// Expand evaluated transition/periodic results across all consecutive static frames.
	obs := make([]Observation, totalFrames)
	ptCursor := 0
	var active stripFrameResult
	for f := 0; f < totalFrames; f++ {
		if ptCursor < len(points) && points[ptCursor].frameIdx == f {
			active = pointResults[ptCursor]
			ptCursor++
		}
		obs[f] = Observation{
			OffsetMS:     chunkStartMS + int64(f)*defaultSampleStepMS,
			YouTubeID:    active.youtubeID,
			YTStartSec:   active.ytStartSec,
			TabTitleHint: active.tabTitleHint,
		}
	}
	return obs, nil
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

func runFFmpegCommand(ctx context.Context, ffmpegBin string, args []string) error {
	cmd := exec.CommandContext(ctx, ffmpegBin, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("%w (stderr: %s)", err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

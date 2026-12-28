package links

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const unavailableYouTubeChannelName = "Unavailable on YouTube"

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

// ArchiveLinkStore is the narrow database contract required by Extractor.
type ArchiveLinkStore interface {
	LiveLinkStore
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	ListChapters(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error)
	ReplaceAutoArchiveLinks(ctx context.Context, archiveID uuid.UUID, links []db.ArchiveLink) error
	UpdateArchiveLinksScanStatus(ctx context.Context, archiveID uuid.UUID, status, warning string) error
}

// ExtractorObjectStore is the narrow object storage contract required by Extractor.
type ExtractorObjectStore interface {
	ImageMirrorStore
	GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error)
	DownloadToFile(ctx context.Context, key, dstPath string) (int64, error)
	PutFile(ctx context.Context, key, filePath, contentType string) (int64, error)
}

var (
	_ ArchiveLinkStore     = (*db.Store)(nil)
	_ ExtractorObjectStore = (*storage.Client)(nil)
)

// Extractor extracts YouTube links from archived VODs and live broadcasts via raw-1x RGB24
// top-chrome contact sheets read by a Vision LLM, hide/return coalescing, and YouTube Data
// API v3 / oEmbed verification.
type Extractor struct {
	cfg        config.Config
	store      ArchiveLinkStore
	storage    ExtractorObjectStore
	downloader mediautil.FileDownloader
	sampler    chunkSampler
	quota      *storage.QuotaGuard
	logger     *slog.Logger
	httpClient *http.Client
	eventBus   atomic.Pointer[events.Bus]

	Resolver LinkResolver
	Vision   VisionExtractor
}

func (e *Extractor) fileDownloader() mediautil.FileDownloader {
	if e.downloader != nil {
		return e.downloader
	}
	return storageFileDownloader{c: e.storage}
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

// ExtractorDeps holds dependencies for constructing an Extractor.
// When Resolver or Vision are nil, NewExtractor builds the default concrete implementations
// from Config (leaving Vision nil when VisionLLMURL/VisionLLMModel are unset).
type ExtractorDeps struct {
	Config     config.Config
	Store      ArchiveLinkStore
	Storage    ExtractorObjectStore
	Downloader mediautil.FileDownloader
	Quota      *storage.QuotaGuard
	Logger     *slog.Logger
	EventBus   *events.Bus
	Resolver   LinkResolver
	Vision     VisionExtractor

	sampler chunkSampler
}

// NewExtractor constructs an Extractor wired to the provided dependencies.
func NewExtractor(deps ExtractorDeps) *Extractor {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	httpClient := &http.Client{Timeout: 15 * time.Second}
	resolver := deps.Resolver
	if resolver == nil {
		resolver = NewYouTubeResolver(deps.Config.YouTubeAPIKey, httpClient)
	}
	vision := deps.Vision
	if vision == nil && strings.TrimSpace(deps.Config.VisionLLMURL) != "" && strings.TrimSpace(deps.Config.VisionLLMModel) != "" {
		vision = NewVisionClient(VisionClientConfig{
			BaseURL:         deps.Config.VisionLLMURL,
			Model:           deps.Config.VisionLLMModel,
			APIKey:          deps.Config.VisionLLMAPIKey,
			DisableThinking: deps.Config.VisionDisableThinking,
		})
	}
	e := &Extractor{
		cfg:        deps.Config,
		store:      deps.Store,
		storage:    deps.Storage,
		downloader: deps.Downloader,
		sampler:    deps.sampler,
		quota:      deps.Quota,
		logger:     logger,
		httpClient: httpClient,
		Resolver:   resolver,
		Vision:     vision,
	}
	if deps.EventBus != nil {
		e.eventBus.Store(deps.EventBus)
	}
	return e
}

func (e *Extractor) ffmpegBin() string {
	if strings.TrimSpace(e.cfg.FFmpegBin) != "" {
		return e.cfg.FFmpegBin
	}
	return "ffmpeg"
}

func (e *Extractor) stripLayout(frameW, frameH int) StripLayout {
	return NewStripLayoutWithCrop(frameW, frameH, CropConfigFromConfig(e.cfg.LinksConfig))
}

func (e *Extractor) ensureWorkDir(relSubpath string) (string, error) {
	if e.quota == nil {
		return "", errors.New("links: QuotaGuard is required for scratch staging")
	}
	return e.quota.EnsureDir(relSubpath)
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
		return nil, jobs.NewPermanentError(fmt.Errorf("%w: db store is nil", ErrMissingDependency))
	}
	if e.storage == nil {
		return nil, jobs.NewPermanentError(fmt.Errorf("%w: storage client is nil", ErrMissingDependency))
	}
	if e.Vision == nil {
		return nil, jobs.NewPermanentError(ErrVisionNotConfigured)
	}

	archive, err := e.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, jobs.NewPermanentError(fmt.Errorf("%w: archive %s: %w", ErrArchiveNotFound, archiveID, err))
		}
		return nil, fmt.Errorf("links: load archive %s: %w", archiveID, err)
	}

	chapters, err := e.store.ListChapters(ctx, archiveID)
	if err != nil {
		return nil, fmt.Errorf("links: load chapters for archive %s: %w", archiveID, err)
	}

	markScanFailed := func(scanErr error) {
		if info, ok := jobs.AttemptInfoFromContext(ctx); ok && info.WillRetry() && !jobs.IsPermanent(scanErr) {
			return
		}
		statusCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if err := e.store.UpdateArchiveLinksScanStatus(statusCtx, archiveID, db.LinksScanFailed, scanErr.Error()); err != nil {
			e.logger.Warn("links: failed to persist scan failed status", "archive_id", archiveID, "err", err)
		}
	}

	segIdx, err := e.loadSegmentIndex(ctx, archive)
	if err != nil {
		markScanFailed(err)
		return nil, err
	}

	durationMS := archive.DurationMS
	if durationMS <= 0 {
		durationMS = segIdx.TotalDurationMS
	}
	if durationMS <= 0 && len(segIdx.Segments) > 0 {
		durationMS = segIdx.Segments[len(segIdx.Segments)-1].EndMS()
	}

	outcome, err := e.extractLinksFromIndex(ctx, archiveID, durationMS, chapters, segIdx, fullVOD, progressFn)
	if err != nil {
		markScanFailed(err)
		return nil, err
	}

	if err := e.store.ReplaceAutoArchiveLinks(ctx, archiveID, outcome.Links); err != nil {
		markScanFailed(err)
		return nil, fmt.Errorf("links: persist auto links for archive %s: %w", archiveID, err)
	}
	if len(outcome.Links) > 0 {
		metrics.LinksExtractedTotal.WithLabelValues("offline").Add(float64(len(outcome.Links)))
	}

	scanStatus := db.LinksScanOK
	scanWarning := ""
	if outcome.ChaptersScanned > 0 && len(outcome.Links) == 0 && outcome.JustChattingMS >= minWarningJustChattingMS {
		mins := max(1, int(math.Round(float64(outcome.JustChattingMS)/60000.0)))
		scanStatus = db.LinksScanWarning
		scanWarning = fmt.Sprintf(
			"0 YouTube links detected in %dm Just Chatting segment (may be a non-links intro, game showcase, or different browser layout)",
			mins,
		)
	}

	if err := e.store.UpdateArchiveLinksScanStatus(ctx, archiveID, scanStatus, scanWarning); err != nil {
		return nil, fmt.Errorf("links: update scan status for archive %s: %w", archiveID, err)
	}
	e.publishLinksUpdated(archiveID, scanStatus, len(outcome.Links))

	return &ExtractResult{
		ArchiveID:        archiveID,
		LinksFound:       len(outcome.Links),
		ChaptersScanned:  outcome.ChaptersScanned,
		KeyframesScanned: outcome.KeyframesScanned,
		ChangedFrames:    outcome.ChangedFrames,
		ScanStatus:       scanStatus,
		ScanWarning:      scanWarning,
	}, nil
}

type indexExtractOutcome struct {
	Links            []db.ArchiveLink
	JustChattingMS   int64
	ChaptersScanned  int
	KeyframesScanned int
	ChangedFrames    int
}

func (e *Extractor) extractLinksFromIndex(
	ctx context.Context,
	archiveID uuid.UUID,
	durationMS int64,
	chapters []db.ArchiveChapter,
	segIdx *mediautil.SegmentIndex,
	fullVOD bool,
	progressFn func(cur, total int, msg string),
) (indexExtractOutcome, error) {
	if e.Vision == nil {
		return indexExtractOutcome{}, jobs.NewPermanentError(ErrVisionNotConfigured)
	}

	windows, justChattingMS := computeScanWindows(durationMS, chapters, fullVOD)
	if len(windows) == 0 {
		return indexExtractOutcome{JustChattingMS: justChattingMS}, nil
	}

	// Split scan windows into bounded 30-minute chunks to cap peak tmpfs usage.
	chunks := splitWindowsIntoChunks(windows, maxScanChunkDurationMS)
	if progressFn != nil {
		progressFn(0, len(chunks), fmt.Sprintf("Scanning %d window(s) for YouTube links", len(windows)))
	}

	workDir, err := e.ensureWorkDir(filepath.Join("links", archiveID.String()))
	if err != nil {
		return indexExtractOutcome{}, err
	}
	defer func() {
		if rmErr := os.RemoveAll(workDir); rmErr != nil {
			e.logger.Warn("links extractor failed to remove workdir", "archive_id", archiveID, "workdir", workDir, "err", rmErr)
		}
	}()

	layout := e.stripLayout(segIdx.Width, segIdx.Height)

	var (
		allObs           []Observation
		keyframesScanned int
		changedFrames    int
	)

	for chunkIdx, chunk := range chunks {
		if err := ctx.Err(); err != nil {
			return indexExtractOutcome{}, err
		}
		if e.quota != nil {
			if err := e.quota.RequireFree(e.cfg.TmpMinFreeGiB); err != nil {
				return indexExtractOutcome{}, fmt.Errorf("links: scratch quota check failed: %w", err)
			}
		}

		chunkObs, kf, chg, err := e.scanChunk(ctx, workDir, chunkIdx, segIdx, chunk, layout)
		if err != nil {
			return indexExtractOutcome{}, err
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

	resolvedLinks := make([]db.ArchiveLink, 0, len(rawSegments))
	metaCache := make(map[string]*VideoMeta)
	for _, seg := range rawSegments {
		if err := ctx.Err(); err != nil {
			return indexExtractOutcome{}, err
		}
		resolved, ok := e.resolveAndMirrorSegmentOpts(ctx, archiveID, seg, metaCache, fallbackCapture, false, "offline")
		if !ok {
			continue
		}
		resolvedLinks = append(resolvedLinks, resolved)
	}

	e.batchMirrorChannelAvatars(ctx, archiveID, resolvedLinks)
	resolvedLinks = MergeAdjacentResolvedLinks(resolvedLinks, hideMergeWindowMS)

	return indexExtractOutcome{
		Links:            resolvedLinks,
		JustChattingMS:   justChattingMS,
		ChaptersScanned:  len(windows),
		KeyframesScanned: keyframesScanned,
		ChangedFrames:    changedFrames,
	}, nil
}

// CaptureFrameThumbnail extracts a single 16:9 480x270 JPEG frame at offsetMS from the archive's
// segment index (downloading only the 1 covering segment + init.mp4 for fMP4), uploads it to
// MinIO under archives/{archiveID}/links/custom_{uuid}.jpg, and returns the MinIO key.
func (e *Extractor) CaptureFrameThumbnail(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (string, error) {
	if e.store == nil {
		return "", fmt.Errorf("%w: db store is nil", ErrMissingDependency)
	}
	if e.storage == nil {
		return "", fmt.Errorf("%w: storage client is nil", ErrMissingDependency)
	}

	archive, err := e.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return "", fmt.Errorf("%w: archive %s: %w", ErrArchiveNotFound, archiveID, err)
		}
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
				"err", err,
			)
		}
		if avatarKey, avErr := e.mirrorChannelAvatar(ctx, meta.ChannelID, meta.ChannelURL); avErr != nil {
			e.logger.Warn("links failed to mirror manual channel avatar",
				"channel_id", meta.ChannelID,
				"err", avErr,
			)
		} else {
			meta.ChannelAvatarKey = avatarKey
		}
	}
	return &meta, thumbKey, ytStartSec, nil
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
	return e.resolveAndMirrorSegmentOpts(ctx, archiveID, seg, metaCache, fallbackCapture, true, "offline")
}

func (e *Extractor) resolveAndMirrorSegmentOpts(
	ctx context.Context,
	archiveID uuid.UUID,
	seg RawSegment,
	metaCache map[string]*VideoMeta,
	fallbackCapture unavailableFallbackFunc,
	mirrorAvatar bool,
	mode string,
) (db.ArchiveLink, bool) {
	if e.Resolver == nil {
		return db.ArchiveLink{}, false
	}
	if mode == "" {
		mode = "offline"
	}
	rawID := strings.TrimSpace(seg.YouTubeID)
	cacheKey := rawID + "\x00" + seg.TabTitleHint
	meta, cached := metaCache[cacheKey]
	if !cached && rawID != "" {
		if m, ok := metaCache[rawID]; ok && m != nil {
			meta = m
			cached = true
		}
	}
	if !cached {
		var resolveErr error
		meta, resolveErr = e.Resolver.ResolveCandidateGroup(ctx, rawID, seg.TabTitleHint)
		if resolveErr != nil {
			metrics.LinksResolvedTotal.WithLabelValues(mode, "resolve_error").Inc()
			e.logger.Warn("links youtube resolve failed",
				"archive_id", archiveID,
				"raw_id", rawID,
				"err", resolveErr,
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
			// Keep captureOffsetMS within [StartMS, lastVisibleMS] (EndMS - defaultSampleStepMS)
			// so short segments never sample after the browser was already closed.
			visibleSpanMS := max(int64(0), seg.EndMS-seg.StartMS-defaultSampleStepMS)
			offsetWithin := visibleSpanMS / 2
			if visibleSpanMS > 0 && visibleSpanMS <= 10000 {
				offsetWithin = visibleSpanMS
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
					"err", capErr,
				)
			} else {
				if captured.NotYouTubePage {
					metrics.LinksResolvedTotal.WithLabelValues(mode, "dropped_not_youtube").Inc()
					e.logger.Info("dropped unverified link after full-frame Vision confirmed no YouTube page",
						"archive_id", archiveID,
						"youtube_id", rawID,
						"offset_ms", captureOffsetMS,
					)
					return db.ArchiveLink{}, false
				}
				// If full-frame Vision read a different valid 11-char video ID from the address bar,
				// re-resolve it against YouTube first.
				if IsValidYouTubeID(captured.YouTubeID) && captured.YouTubeID != rawID {
					if vMeta, vErr := e.Resolver.ResolveCandidateGroup(ctx, captured.YouTubeID, captured.FullTitle); vErr == nil && vMeta != nil {
						meta = vMeta
						if metaCache != nil {
							metaCache[cacheKey] = vMeta
							metaCache[captured.YouTubeID] = vMeta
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
			metrics.LinksResolvedTotal.WithLabelValues(mode, "vision_fallback").Inc()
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

	outcome := meta.ResolutionStage
	if outcome != "api_primary" && outcome != "api_secondary" {
		outcome = "api_primary"
	}
	metrics.LinksResolvedTotal.WithLabelValues(mode, outcome).Inc()

	var thumbKey, avatarKey string
	if e.storage != nil {
		var thumbErr error
		thumbKey, thumbErr = e.mirrorYouTubeThumbnail(ctx, meta.ID, meta.ThumbnailURL)
		if thumbErr != nil {
			e.logger.Warn("links failed to mirror youtube thumbnail",
				"archive_id", archiveID,
				"youtube_id", meta.ID,
				"err", thumbErr,
			)
		}
		if mirrorAvatar {
			var avErr error
			avatarKey, avErr = e.mirrorChannelAvatar(ctx, meta.ChannelID, meta.ChannelURL)
			if avErr != nil {
				e.logger.Warn("links failed to mirror channel avatar",
					"archive_id", archiveID,
					"channel_id", meta.ChannelID,
					"err", avErr,
				)
			}
		}
	}

	return db.ArchiveLink{
		ArchiveID:        archiveID,
		Kind:             db.LinkKindYouTube,
		Source:           db.LinkSourceAuto,
		YouTubeID:        meta.ID,
		URL:              "https://www.youtube.com/watch?v=" + meta.ID,
		Title:            meta.Title,
		ChannelName:      meta.ChannelName,
		ChannelURL:       meta.ChannelURL,
		ChannelAvatarKey: avatarKey,
		ThumbnailKey:     thumbKey,
		StartMS:      seg.StartMS,
		EndMS:        seg.EndMS,
		WatchedMS:    seg.WatchedMS,
		YTDurationMS: meta.DurationMS,
		YTStartSec:   seg.YTStartSec,
		YTViewCount:  meta.ViewCount,
	}, true
}

type channelAvatarFetcher interface {
	FetchChannelAvatars(ctx context.Context, channelIDs []string) (map[string]string, error)
}

// ChannelAvatarKey returns the deterministic MinIO key for a mirrored YouTube channel avatar.
func ChannelAvatarKey(channelID string) string {
	return fmt.Sprintf("assets/yt/ch/%s.jpg", channelID)
}

// ArchiveLinkExtractor is the narrow interface satisfied by *Extractor for DAG job registration.
type ArchiveLinkExtractor interface {
	ExtractArchiveLinks(ctx context.Context, archiveID uuid.UUID, fullVOD bool, progressFn func(current, total int, message string)) (*ExtractResult, error)
}

// RegisterJobHandlers registers the extract_links DAG job handler on pool for this Extractor.
func (e *Extractor) RegisterJobHandlers(pool *jobs.Pool) {
	RegisterJobHandlers(pool, e, e.eventBus.Load())
}

// RegisterJobHandlers registers the extract_links DAG job handler on pool.
func RegisterJobHandlers(pool *jobs.Pool, ext ArchiveLinkExtractor, bus *events.Bus) {
	if pool == nil {
		return
	}
	type extractLinksPayload struct {
		ArchiveID uuid.UUID `json:"archive_id"`
		FullVOD   bool      `json:"full_vod,omitempty"`
	}
	pool.Handle(jobs.TypeExtractLinks, func(ctx context.Context, job *jobs.Job) error {
		var payload extractLinksPayload
		if err := job.DecodePayload(&payload); err != nil {
			return jobs.NewPermanentError(err)
		}
		if payload.ArchiveID == uuid.Nil {
			return jobs.NewPermanentError(errors.New("links: extract_links payload missing archive_id"))
		}
		if ext == nil {
			return jobs.NewPermanentError(errors.New("links: link extractor is not configured"))
		}

		var progressFn func(current, total int, message string)
		if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
			progressFn = func(current, total int, message string) {
				pct := 0
				if total > 0 && current > 0 {
					pct = min(99, (current*100)/total)
				}
				_ = hb(&jobs.JobProgress{
					Current: current,
					Total:   total,
					Pct:     pct,
					Message: message,
				})
			}
		}

		res, err := ext.ExtractArchiveLinks(ctx, payload.ArchiveID, payload.FullVOD, progressFn)
		if err != nil {
			return ClassifyExtractError(err)
		}

		if hb, ok := jobs.HeartbeatFromContext(ctx); ok {
			msg := "Link extraction complete"
			if res != nil {
				if res.ScanStatus == db.LinksScanWarning && strings.TrimSpace(res.ScanWarning) != "" {
					msg = fmt.Sprintf("Warning: %s", strings.TrimSpace(res.ScanWarning))
				} else {
					msg = fmt.Sprintf("Extracted %d YouTube link(s) across %d window(s)", res.LinksFound, res.ChaptersScanned)
				}
			}
			_ = hb(&jobs.JobProgress{
				Current: 1,
				Total:   1,
				Pct:     100,
				Message: msg,
			})
		}

		if bus != nil {
			updateData := map[string]any{
				"archive_id": payload.ArchiveID,
				"reason":     "links_extracted",
				"full_vod":   payload.FullVOD,
			}
			if res != nil {
				updateData["links_found"] = res.LinksFound
				updateData["chapters_scanned"] = res.ChaptersScanned
				updateData["keyframes_scanned"] = res.KeyframesScanned
				updateData["changed_frames"] = res.ChangedFrames
				updateData["links_scan_status"] = res.ScanStatus
				if res.ScanWarning != "" {
					updateData["links_scan_warning"] = res.ScanWarning
				}
			}
			bus.Publish(events.TopicArchives, events.Event{
				Type:  events.ArchiveUpdated,
				Scope: map[string]string{"archive_id": payload.ArchiveID.String()},
				Data:  updateData,
			})
		}
		return nil
	})
}

// ClassifyExtractError marks deterministic non-retryable link extraction errors as permanent.
func ClassifyExtractError(err error) error {
	if err == nil || jobs.IsPermanent(err) || jobs.IsTransient(err) {
		return err
	}
	if errors.Is(err, db.ErrNotFound) ||
		errors.Is(err, ErrMissingDependency) ||
		errors.Is(err, ErrEmptySegmentIndex) ||
		errors.Is(err, ErrNoH264Segments) ||
		errors.Is(err, ErrArchiveNotFound) ||
		errors.Is(err, ErrVisionNotConfigured) ||
		storage.IsNotFound(err) {
		return jobs.NewPermanentError(err)
	}
	return err
}

// batchMirrorChannelAvatars resolves all missing YouTube channel avatars across links in a
// single batched YouTube API lookup, mirrors them concurrently, and stamps ChannelAvatarKey.
func (e *Extractor) batchMirrorChannelAvatars(ctx context.Context, archiveID uuid.UUID, linksList []db.ArchiveLink) {
	if e.storage == nil || len(linksList) == 0 {
		return
	}
	channelIDByIdx := make([]string, len(linksList))
	resolvedKeys := make(map[string]string)
	missingIDs := make([]string, 0)
	seen := make(map[string]struct{})
	for i, l := range linksList {
		if l.ChannelAvatarKey != "" {
			continue
		}
		cid := ExtractYouTubeChannelID(l.ChannelURL)
		if cid == "" {
			continue
		}
		channelIDByIdx[i] = cid
		if _, dup := seen[cid]; dup {
			continue
		}
		seen[cid] = struct{}{}
		key := ChannelAvatarKey(cid)
		if exists, err := e.storage.Exists(ctx, key); err == nil && exists {
			resolvedKeys[cid] = key
			continue
		}
		missingIDs = append(missingIDs, cid)
	}

	if len(missingIDs) > 0 {
		if fetcher, ok := e.Resolver.(channelAvatarFetcher); ok {
			avatars, err := fetcher.FetchChannelAvatars(ctx, missingIDs)
			if err != nil {
				e.logger.Warn("links batch fetch channel avatars failed", "archive_id", archiveID, "channels", len(missingIDs), "err", err)
			} else if len(avatars) > 0 {
				var mu sync.Mutex
				if poolErr := mediautil.RunPool(ctx, missingIDs, 6, func(pCtx context.Context, cid string) error {
					avatarURL := strings.TrimSpace(avatars[cid])
					if avatarURL == "" {
						return nil
					}
					key, mErr := MirrorImage(pCtx, e.httpClient, e.storage, ChannelAvatarKey(cid), avatarURL, false)
					if mErr != nil {
						e.logger.Warn("links mirror channel avatar failed", "archive_id", archiveID, "channel_id", cid, "err", mErr)
						return nil
					}
					if key != "" {
						mu.Lock()
						resolvedKeys[cid] = key
						mu.Unlock()
					}
					return nil
				}); poolErr != nil {
					e.logger.Warn("links batch mirror channel avatars pool failed", "archive_id", archiveID, "err", poolErr)
				}
			}
		}
	}

	for i, cid := range channelIDByIdx {
		if cid == "" {
			continue
		}
		if key, ok := resolvedKeys[cid]; ok {
			linksList[i].ChannelAvatarKey = key
		}
	}
}

func (e *Extractor) mirrorChannelAvatar(ctx context.Context, channelID, channelURL string) (string, error) {
	if e.storage == nil {
		return "", nil
	}
	cid := strings.TrimSpace(channelID)
	if cid == "" {
		cid = ExtractYouTubeChannelID(channelURL)
	}
	if cid == "" {
		return "", nil
	}
	key := ChannelAvatarKey(cid)
	if exists, err := e.storage.Exists(ctx, key); err == nil && exists {
		return key, nil
	}
	fetcher, ok := e.Resolver.(channelAvatarFetcher)
	if !ok {
		return "", nil
	}
	avatars, err := fetcher.FetchChannelAvatars(ctx, []string{cid})
	if err != nil {
		return "", err
	}
	avatarURL := strings.TrimSpace(avatars[cid])
	if avatarURL == "" {
		return "", nil
	}
	return MirrorImage(ctx, e.httpClient, e.storage, key, avatarURL, false)
}

func (e *Extractor) mirrorYouTubeThumbnail(ctx context.Context, videoID, thumbURL string) (string, error) {
	if e.storage == nil || strings.TrimSpace(videoID) == "" {
		return "", nil
	}
	if strings.TrimSpace(thumbURL) == "" {
		thumbURL = fmt.Sprintf("https://i.ytimg.com/vi/%s/hqdefault.jpg", videoID)
	}
	return MirrorImage(ctx, e.httpClient, e.storage, fmt.Sprintf("assets/yt/%s.jpg", videoID), thumbURL, false)
}

// ImageMirrorStore is the narrow storage contract required by MirrorImage.
type ImageMirrorStore interface {
	Exists(ctx context.Context, key string) (bool, error)
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
}

// MirrorImage downloads imageURL and uploads it to MinIO at key (skipping if already present unless force is true).
func MirrorImage(ctx context.Context, client *http.Client, store ImageMirrorStore, key, imageURL string, force bool) (string, error) {
	if store == nil || strings.TrimSpace(key) == "" || strings.TrimSpace(imageURL) == "" {
		return "", nil
	}
	if !force {
		if exists, err := store.Exists(ctx, key); err == nil && exists {
			return key, nil
		}
	}
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, imageURL, nil)
	if err != nil {
		return "", fmt.Errorf("links: build image request: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		return "", fmt.Errorf("links: fetch image %q: %w", imageURL, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("links: fetch image %q returned status %d", imageURL, resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", fmt.Errorf("links: read image %q: %w", imageURL, err)
	}
	if len(data) == 0 {
		return "", fmt.Errorf("links: empty image body from %q", imageURL)
	}

	contentType := resp.Header.Get("Content-Type")
	if !strings.HasPrefix(contentType, "image/") {
		contentType = "image/jpeg"
	}
	if err := store.PutBytes(ctx, key, data, contentType, ""); err != nil {
		return "", fmt.Errorf("links: upload image %q: %w", key, err)
	}
	return key, nil
}

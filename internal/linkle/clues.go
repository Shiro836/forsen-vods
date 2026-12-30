package linkle

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"image"
	"log/slog"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const defaultVisionGraceWindow = 300 * time.Millisecond

// visionGateProvider is an optional consumer-side interface implemented by VisionFrameAnalyzer
// so interactive requests can skip the grace wait when Vision slots are already saturated.
type visionGateProvider interface {
	Gate() *VisionGate
}

// MediaClueServiceConfig configures MediaClueService.
type MediaClueServiceConfig struct {
	Store             LinkleStore
	Storage           MediaObjectStore
	Vision            FrameAnalyzer
	Quota             *storage.QuotaGuard
	TmpDir            string
	TmpMinFreeGiB     int
	FFmpegBin         string
	AssetSecret       []byte
	ExtractTimeout    time.Duration
	VisionGraceWindow time.Duration // optional override; defaults to 300ms (<0 disables wait)
	Logger            *slog.Logger
}

// MediaClueService implements ClueProvider with tmpfs single-segment staging,
// double-path visual layout resolution (authoritative Vision LLM + fast pure-Go
// programmatic CV fallback when a player clicks ahead of Vision), bounded in-memory
// segment-index and 1080p JPEG caches, opaque MinIO derivative caching, singleflight
// deduplication, and 3-offset fallback schedules.
type MediaClueService struct {
	store             LinkleStore
	storage           MediaObjectStore
	vision            FrameAnalyzer
	quota             *storage.QuotaGuard
	tmpDir            string
	tmpMinFreeGiB     int
	ffmpegBin         string
	assetSecret       []byte
	extractTimeout    time.Duration
	visionGraceWindow time.Duration
	logger            *slog.Logger

	segIdxCache *boundedTTLCache[*mediautil.SegmentIndex]
	frameCache  *boundedTTLCache[cachedFrame]

	frameExtractSF singleflightGroup[cachedFrame]
	visionSF       singleflightGroup[*db.FrameLayout]
	audioSF        singleflightGroup[ClueAssetRef]
	thumbSF        singleflightGroup[ClueAssetRef]

	// Optional test hooks for offline unit testing without FFmpeg subprocesses.
	frameExtractor func(ctx context.Context, archiveID uuid.UUID, offsetMS int64) ([]byte, int, int, error)
	audioExtractor func(ctx context.Context, archiveID uuid.UUID, startMS, durationMS int64) ([]byte, error)
}

var _ ClueProvider = (*MediaClueService)(nil)

// NewMediaClueService constructs a MediaClueService.
func NewMediaClueService(cfg MediaClueServiceConfig) *MediaClueService {
	ffBin := strings.TrimSpace(cfg.FFmpegBin)
	if ffBin == "" {
		ffBin = "ffmpeg"
	}
	timeout := cfg.ExtractTimeout
	if timeout <= 0 {
		timeout = defaultMediaExtractTimeout
	}
	grace := cfg.VisionGraceWindow
	if grace == 0 {
		grace = defaultVisionGraceWindow
	} else if grace < 0 {
		grace = 0
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &MediaClueService{
		store:             cfg.Store,
		storage:           cfg.Storage,
		vision:            cfg.Vision,
		quota:             cfg.Quota,
		tmpDir:            cfg.TmpDir,
		tmpMinFreeGiB:     cfg.TmpMinFreeGiB,
		ffmpegBin:         ffBin,
		assetSecret:       append([]byte(nil), cfg.AssetSecret...),
		extractTimeout:    timeout,
		visionGraceWindow: grace,
		logger:            logger,
		segIdxCache:       newBoundedTTLCache[*mediautil.SegmentIndex](segIndexCacheMaxEntries, segIndexCacheTTL),
		frameCache:        newBoundedTTLCache[cachedFrame](frameByteCacheMaxEntries, frameByteCacheTTL),
	}
}

// PrewarmRawFrame extracts the 1080p JPEG for (archiveID, offsetMS) into the in-memory
// frame cache without blocking on Vision LLM, so fast players clicking ahead of Vision
// get sub-20ms programmatic visual clue rendering.
func (s *MediaClueService) PrewarmRawFrame(ctx context.Context, archiveID uuid.UUID, offsetMS int64) error {
	if s == nil || s.store == nil || s.storage == nil || archiveID == uuid.Nil {
		return nil
	}
	_, err := s.extractFrameCached(ctx, archiveID, offsetMS)
	return err
}

func (s *MediaClueService) EnsureLinkVisualClues(ctx context.Context, link db.LinkCandidate, req LayoutRequirement) (*VisualClueSet, error) {
	offsets := LinkSafeOffsets(link)
	return s.EnsureVisualCluesAtOffsets(ctx, link.ArchiveID, offsets, req)
}

func (s *MediaClueService) EnsureChapterVisualClues(ctx context.Context, ch db.ChapterCandidate, req LayoutRequirement) (*VisualClueSet, error) {
	if req.GameName == "" {
		req.GameName = ch.GameName
	}
	offsets := ChapterSafeOffsets(ch)
	return s.EnsureVisualCluesAtOffsets(ctx, ch.ArchiveID, offsets, req)
}

// EnsureVisualCluesAtOffsets evaluates up to 3 candidate timestamps in order, always
// persisting every Vision-inspected FrameLayout to PostgreSQL and falling forward to
// the next timestamp on occlusion, over-masking, or unsatisfied layout requirements.
func (s *MediaClueService) EnsureVisualCluesAtOffsets(
	ctx context.Context,
	archiveID uuid.UUID,
	offsets []int64,
	req LayoutRequirement,
) (*VisualClueSet, error) {
	if s == nil || s.store == nil || s.storage == nil {
		return nil, fmt.Errorf("linkle: media clue service is not initialized")
	}
	if archiveID == uuid.Nil || len(offsets) == 0 {
		return nil, ErrLayoutUnsatisfied
	}

	var lastErr error
	for i, offsetMS := range offsets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		set, err := s.ensureSingleOffsetVisualClues(ctx, archiveID, offsetMS, req)
		if err == nil {
			set.FallbackUsed = i > 0
			return set, nil
		}
		lastErr = err
		if isFallbackEligibleError(err) {
			s.logger.Info("linkle visual clue offset rejected, trying fallback",
				"archive_id", archiveID,
				"offset_ms", offsetMS,
				"attempt", i+1,
				"err", err,
			)
			continue
		}
		return nil, err
	}
	if lastErr != nil {
		return nil, lastErr
	}
	return nil, ErrLayoutUnsatisfied
}

func isFallbackEligibleError(err error) bool {
	return errors.Is(err, ErrLayoutUnsatisfied) ||
		errors.Is(err, ErrCamOccluded) ||
		errors.Is(err, ErrFrameOverMasked)
}

type clueAssetKeys struct {
	cam    string
	ytLogo string
	player string
}

func (s *MediaClueService) visualAssetKeys(archiveID uuid.UUID, offsetMS int64, req LayoutRequirement, programmatic bool) clueAssetKeys {
	baseDisc := fmt.Sprintf("%s:%d", archiveID.String(), offsetMS)
	playerDisc := fmt.Sprintf("%s:hc=%t:g=%s", baseDisc, req.HideCamInFrame, strings.ToLower(strings.TrimSpace(req.GameName)))
	prefix := ""
	if programmatic {
		prefix = "prog_"
	}
	return clueAssetKeys{
		cam:    ClueAssetKey(s.assetSecret, prefix+"cam", baseDisc, "jpg"),
		ytLogo: ClueAssetKey(s.assetSecret, prefix+"ytlogo", baseDisc, "jpg"),
		player: ClueAssetKey(s.assetSecret, prefix+"player", playerDisc, "jpg"),
	}
}

func (s *MediaClueService) isVisionGateBusy() bool {
	if s.vision == nil {
		return false
	}
	if gp, ok := s.vision.(visionGateProvider); ok {
		if gate := gp.Gate(); gate != nil {
			return gate.IsBusy()
		}
	}
	return false
}

func (s *MediaClueService) ensureSingleOffsetVisualClues(
	ctx context.Context,
	archiveID uuid.UUID,
	offsetMS int64,
	req LayoutRequirement,
) (*VisualClueSet, error) {
	start := time.Now()
	canonicalKeys := s.visualAssetKeys(archiveID, offsetMS, req, false)

	// Fast path 0: authoritative Vision layout already cached in PostgreSQL!
	cachedLayout, err := s.store.GetFrameLayout(ctx, archiveID, offsetMS)
	if err == nil && cachedLayout != nil && !IsProgrammaticLayout(cachedLayout) {
		if !layoutSatisfiesReq(cachedLayout, req) {
			return nil, ErrLayoutUnsatisfied
		}
		if fastSet, ok := s.tryBuildCachedVisualSet(ctx, cachedLayout, req, canonicalKeys); ok {
			metrics.LinkleVisualPathTotal.WithLabelValues("vision_cache").Inc()
			metrics.LinkleClueResolveDurationSeconds.WithLabelValues("visual_vision_cache").Observe(time.Since(start).Seconds())
			return fastSet, nil
		}
		// Layout is cached in PG, only missing a derivative crop in MinIO -> extract/reuse JPEG & render.
		cf, err := s.extractFrameCached(ctx, archiveID, offsetMS)
		if err != nil {
			return nil, err
		}
		set, err := s.renderAndStoreVisualSet(ctx, archiveID, offsetMS, cf.jpegBytes, cachedLayout, req, canonicalKeys)
		if err != nil {
			return nil, err
		}
		metrics.LinkleVisualPathTotal.WithLabelValues("vision_cache").Inc()
		metrics.LinkleClueResolveDurationSeconds.WithLabelValues("visual_vision_cache").Observe(time.Since(start).Seconds())
		return set, nil
	} else if err != nil && !errors.Is(err, db.ErrNotFound) {
		return nil, fmt.Errorf("linkle: lookup frame layout %s@%d: %w", archiveID, offsetMS, err)
	}

	if s.vision == nil {
		return nil, ErrVisionUnavailable
	}

	// Extract (or hit in-memory cache for) the native 1080p JPEG once. Both Vision and
	// Programmatic share this exact JPEG so FFmpeg never runs twice for the same frame.
	cf, err := s.extractFrameCached(ctx, archiveID, offsetMS)
	if err != nil {
		return nil, err
	}

	priority := VisionPriorityFromContext(ctx)

	// Background prewarm path (VisionPriorityLow): wait for authoritative Vision, persist to PG,
	// and render canonical MinIO derivatives without touching the programmatic fast path.
	if priority == VisionPriorityLow {
		vCall, _ := s.startOrJoinVision(archiveID, offsetMS, cf, VisionPriorityLow)
		select {
		case <-vCall.done:
			if vCall.err != nil {
				return nil, vCall.err
			}
			layout := vCall.val
			if !layoutSatisfiesReq(layout, req) {
				return nil, ErrLayoutUnsatisfied
			}
			set, err := s.renderAndStoreVisualSet(ctx, archiveID, offsetMS, cf.jpegBytes, layout, req, canonicalKeys)
			if err != nil {
				return nil, err
			}
			metrics.LinkleVisualPathTotal.WithLabelValues("vision_live").Inc()
			metrics.LinkleClueResolveDurationSeconds.WithLabelValues("visual_vision_live").Observe(time.Since(start).Seconds())
			return set, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	// Interactive player path (VisionPriorityHigh) — Double Path:
	// 1. Ensure background Vision analysis is running (deduplicated via visionSF, detached so
	//    it finishes and upgrades PostgreSQL frame_layouts for all future requests).
	vCall, wasInFlight := s.startOrJoinVision(archiveID, offsetMS, cf, VisionPriorityHigh)

	// 2. Short grace window: if Vision is finishing right now (or idle and fast), use Vision!
	//    Skip waiting if Vision wasn't already in-flight and all VisionGate slots are saturated.
	var visionLayout *db.FrameLayout
	var visionErr error
	visionReady := false

	grace := s.visionGraceWindow
	if !wasInFlight && s.isVisionGateBusy() {
		grace = 0
	}
	if grace > 0 {
		timer := time.NewTimer(grace)
		select {
		case <-vCall.done:
			visionReady = true
			visionLayout = vCall.val
			visionErr = vCall.err
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		}
		timer.Stop()
	} else {
		select {
		case <-vCall.done:
			visionReady = true
			visionLayout = vCall.val
			visionErr = vCall.err
		default:
		}
	}

	if visionReady && visionErr == nil && visionLayout != nil {
		if !layoutSatisfiesReq(visionLayout, req) {
			return nil, ErrLayoutUnsatisfied
		}
		set, err := s.renderAndStoreVisualSet(ctx, archiveID, offsetMS, cf.jpegBytes, visionLayout, req, canonicalKeys)
		if err != nil {
			return nil, err
		}
		metrics.LinkleVisualPathTotal.WithLabelValues("vision_live").Inc()
		metrics.LinkleClueResolveDurationSeconds.WithLabelValues("visual_vision_live").Observe(time.Since(start).Seconds())
		return set, nil
	}

	if visionReady && visionErr != nil {
		s.logger.Warn("linkle vision analysis failed during interactive request, falling back to programmatic layout",
			"archive_id", archiveID,
			"offset_ms", offsetMS,
			"err", visionErr,
		)
	} else {
		s.logger.Info("linkle visual clue using programmatic fast path while vision finishes asynchronously",
			"archive_id", archiveID,
			"offset_ms", offsetMS,
			"vision_was_in_flight", wasInFlight,
			"grace_ms", grace.Milliseconds(),
		)
	}

	// 3. Path B (Programmatic Fast Path): analyze the already-extracted 1080p frame in ~12ms
	//    and store derivatives under distinct prog_* MinIO keys so canonical Vision keys are
	//    never poisoned when async Vision completes and upgrades PostgreSQL.
	img, _, err := image.Decode(bytes.NewReader(cf.jpegBytes))
	if err != nil {
		return nil, fmt.Errorf("linkle: decode native frame jpeg: %w", err)
	}
	progLayout := AnalyzeFrameProgrammatic(img)
	progLayout.ArchiveID = archiveID
	progLayout.OffsetMS = offsetMS
	if progLayout.FrameWidth <= 0 {
		progLayout.FrameWidth = cf.width
	}
	if progLayout.FrameHeight <= 0 {
		progLayout.FrameHeight = cf.height
	}

	if !layoutSatisfiesReq(progLayout, req) {
		return nil, ErrLayoutUnsatisfied
	}

	progKeys := s.visualAssetKeys(archiveID, offsetMS, req, true)
	if fastProg, ok := s.tryBuildCachedVisualSet(ctx, progLayout, req, progKeys); ok {
		metrics.LinkleVisualPathTotal.WithLabelValues("programmatic").Inc()
		metrics.LinkleClueResolveDurationSeconds.WithLabelValues("visual_programmatic").Observe(time.Since(start).Seconds())
		return fastProg, nil
	}

	set, err := s.renderAndStoreVisualSetFromImage(ctx, archiveID, offsetMS, img, progLayout, req, progKeys)
	if err != nil {
		return nil, err
	}
	metrics.LinkleVisualPathTotal.WithLabelValues("programmatic").Inc()
	metrics.LinkleClueResolveDurationSeconds.WithLabelValues("visual_programmatic").Observe(time.Since(start).Seconds())
	return set, nil
}

// startOrJoinVision runs Vision LLM analysis in a detached, singleflight-deduplicated
// goroutine and persists the authoritative Vision FrameLayout to PostgreSQL.
func (s *MediaClueService) startOrJoinVision(
	archiveID uuid.UUID,
	offsetMS int64,
	cf cachedFrame,
	priority VisionPriority,
) (*sfCall[*db.FrameLayout], bool) {
	sfKey := fmt.Sprintf("%s:%d", archiveID.String(), offsetMS)
	return s.visionSF.StartOrJoin(sfKey, func() (*db.FrameLayout, error) {
		vCtx, cancel := context.WithTimeout(
			ContextWithVisionPriority(context.Background(), priority),
			s.extractTimeout,
		)
		defer cancel()

		// Double-check PostgreSQL in case another worker persisted it right before us.
		if existing, err := s.store.GetFrameLayout(vCtx, archiveID, offsetMS); err == nil && existing != nil && !IsProgrammaticLayout(existing) {
			return existing, nil
		}

		analyzed, err := s.vision.AnalyzeFrame(vCtx, cf.jpegBytes, cf.width, cf.height)
		if err != nil {
			s.logger.Warn("linkle async vision frame analysis failed",
				"archive_id", archiveID,
				"offset_ms", offsetMS,
				"err", err,
			)
			return nil, err
		}
		analyzed.ArchiveID = archiveID
		analyzed.OffsetMS = offsetMS
		if analyzed.FrameWidth <= 0 {
			analyzed.FrameWidth = cf.width
		}
		if analyzed.FrameHeight <= 0 {
			analyzed.FrameHeight = cf.height
		}
		if err := s.store.UpsertFrameLayout(vCtx, analyzed); err != nil {
			s.logger.Warn("linkle persist vision frame layout failed",
				"archive_id", archiveID,
				"offset_ms", offsetMS,
				"err", err,
			)
			return nil, fmt.Errorf("linkle: persist frame layout %s@%d: %w", archiveID, offsetMS, err)
		}
		return analyzed, nil
	})
}

func (s *MediaClueService) renderAndStoreVisualSet(
	ctx context.Context,
	archiveID uuid.UUID,
	offsetMS int64,
	jpegBytes []byte,
	layout *db.FrameLayout,
	req LayoutRequirement,
	keys clueAssetKeys,
) (*VisualClueSet, error) {
	img, _, err := image.Decode(bytes.NewReader(jpegBytes))
	if err != nil {
		return nil, fmt.Errorf("linkle: decode native frame jpeg: %w", err)
	}
	return s.renderAndStoreVisualSetFromImage(ctx, archiveID, offsetMS, img, layout, req, keys)
}

func (s *MediaClueService) renderAndStoreVisualSetFromImage(
	ctx context.Context,
	archiveID uuid.UUID,
	offsetMS int64,
	img image.Image,
	layout *db.FrameLayout,
	req LayoutRequirement,
	keys clueAssetKeys,
) (*VisualClueSet, error) {
	set := &VisualClueSet{
		ArchiveID: archiveID,
		OffsetMS:  offsetMS,
		Layout:    layout,
	}

	// 1. Player/gameplay frame (always rendered for visual clue sets).
	playerRender, err := RenderPlayerFrame(img, layout, req)
	if err != nil {
		return nil, err
	}
	playerRef, err := s.encodeAndStoreJPEG(ctx, keys.player, playerRender.Image)
	if err != nil {
		return nil, err
	}
	set.PlayerAsset = &playerRef
	set.MaskedCount += playerRender.MaskedCount

	// 2. Webcam crop (rendered when required or available on demand).
	if req.NeedCam || layout.CamVisible {
		camRender, camErr := RenderCamCrop(img, layout)
		if camErr != nil {
			if req.NeedCam {
				return nil, camErr
			}
		} else {
			camRef, err := s.encodeAndStoreJPEG(ctx, keys.cam, camRender.Image)
			if err != nil {
				return nil, err
			}
			set.CamAsset = &camRef
			set.MaskedCount += camRender.MaskedCount
		}
	}

	// 3. YouTube masthead logo crop (rendered when required or available).
	if req.NeedYTLogo || layout.YTLogoVisible {
		logoRender, logoErr := RenderYTLogoCrop(img, layout)
		if logoErr != nil {
			if req.NeedYTLogo {
				return nil, logoErr
			}
		} else {
			logoRef, err := s.encodeAndStoreJPEG(ctx, keys.ytLogo, logoRender.Image)
			if err != nil {
				return nil, err
			}
			set.YTLogoAsset = &logoRef
			set.MaskedCount += logoRender.MaskedCount
		}
	}

	return set, nil
}

func (s *MediaClueService) tryBuildCachedVisualSet(
	ctx context.Context,
	layout *db.FrameLayout,
	req LayoutRequirement,
	keys clueAssetKeys,
) (*VisualClueSet, bool) {
	playerExists, err := s.storage.Exists(ctx, keys.player)
	if err != nil || !playerExists {
		return nil, false
	}
	set := &VisualClueSet{
		ArchiveID: layout.ArchiveID,
		OffsetMS:  layout.OffsetMS,
		Layout:    layout,
		PlayerAsset: &ClueAssetRef{
			StorageKey:  keys.player,
			ContentType: "image/jpeg",
		},
	}
	if req.NeedCam || layout.CamVisible {
		ok, err := s.storage.Exists(ctx, keys.cam)
		if err == nil && ok {
			set.CamAsset = &ClueAssetRef{StorageKey: keys.cam, ContentType: "image/jpeg"}
		} else if req.NeedCam {
			return nil, false
		}
	}
	if req.NeedYTLogo || layout.YTLogoVisible {
		ok, err := s.storage.Exists(ctx, keys.ytLogo)
		if err == nil && ok {
			set.YTLogoAsset = &ClueAssetRef{StorageKey: keys.ytLogo, ContentType: "image/jpeg"}
		} else if req.NeedYTLogo {
			return nil, false
		}
	}
	return set, true
}

func layoutSatisfiesReq(layout *db.FrameLayout, req LayoutRequirement) bool {
	if layout == nil {
		return false
	}
	if req.NeedCam && !layout.CamVisible {
		return false
	}
	if req.NeedLinkBox && !layout.LinkBoxVisible {
		return false
	}
	if req.NeedYTLogo && !layout.YTLogoVisible {
		return false
	}
	return true
}

func (s *MediaClueService) encodeAndStoreJPEG(ctx context.Context, key string, img *image.RGBA) (ClueAssetRef, error) {
	data, err := EncodeCleanJPEG(img, 86)
	if err != nil {
		return ClueAssetRef{}, err
	}
	if err := s.storage.PutBytes(ctx, key, data, "image/jpeg", ""); err != nil {
		return ClueAssetRef{}, fmt.Errorf("linkle: store clue image %q: %w", key, err)
	}
	b := img.Bounds()
	return ClueAssetRef{
		StorageKey:  key,
		ContentType: "image/jpeg",
		Width:       b.Dx(),
		Height:      b.Dy(),
	}, nil
}

func (s *MediaClueService) LoadCleanChatBurst(
	ctx context.Context,
	archiveID uuid.UUID,
	centerMS, windowMS int64,
	spoilerHints ...string,
) ([]ChatBurstMsg, error) {
	return LoadCleanChatBurstFromMinIO(ctx, s.storage, archiveID, centerMS, windowMS, spoilerHints...)
}

func (s *MediaClueService) EnsureAudioClipAsset(
	ctx context.Context,
	archiveID uuid.UUID,
	startMS, durationMS int64,
) (ClueAssetRef, error) {
	if s == nil || s.store == nil || s.storage == nil {
		return ClueAssetRef{}, fmt.Errorf("linkle: media clue service is not initialized")
	}
	start := time.Now()
	if durationMS <= 0 {
		durationMS = 10_000
	}
	if startMS < 0 {
		startMS = 0
	}
	disc := fmt.Sprintf("%s:%d:%d", archiveID.String(), startMS, durationMS)
	key := ClueAssetKey(s.assetSecret, "audio", disc, "m4a")

	if exists, err := s.storage.Exists(ctx, key); err == nil && exists {
		metrics.LinkleClueResolveDurationSeconds.WithLabelValues("audio").Observe(time.Since(start).Seconds())
		return ClueAssetRef{
			StorageKey:  key,
			ContentType: "audio/mp4",
			DurationMS:  durationMS,
		}, nil
	}

	ref, err := s.audioSF.Do(ctx, key, func() (ClueAssetRef, error) {
		sfCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.extractTimeout)
		defer cancel()

		archive, err := s.store.GetArchiveByID(sfCtx, archiveID)
		if err != nil {
			return ClueAssetRef{}, fmt.Errorf("linkle: get archive %s for audio clue: %w", archiveID, err)
		}
		data, err := s.extractAudioSliceM4A(sfCtx, archive, startMS, durationMS)
		if err != nil {
			return ClueAssetRef{}, err
		}
		if err := s.storage.PutBytes(sfCtx, key, data, "audio/mp4", ""); err != nil {
			return ClueAssetRef{}, fmt.Errorf("linkle: store audio clue %q: %w", key, err)
		}
		return ClueAssetRef{
			StorageKey:  key,
			ContentType: "audio/mp4",
			DurationMS:  durationMS,
		}, nil
	})
	if err == nil {
		metrics.LinkleClueResolveDurationSeconds.WithLabelValues("audio").Observe(time.Since(start).Seconds())
	}
	return ref, err
}

func (s *MediaClueService) EnsureThumbAsset(ctx context.Context, minioThumbKey string, crop bool) (ClueAssetRef, error) {
	if s == nil || s.storage == nil {
		return ClueAssetRef{}, fmt.Errorf("linkle: media clue service is not initialized")
	}
	start := time.Now()
	thumbKey := strings.TrimSpace(minioThumbKey)
	if thumbKey == "" {
		return ClueAssetRef{}, fmt.Errorf("linkle: thumbnail key is empty")
	}
	disc := fmt.Sprintf("%s:crop=%t", thumbKey, crop)
	key := ClueAssetKey(s.assetSecret, "thumb", disc, "jpg")

	if exists, err := s.storage.Exists(ctx, key); err == nil && exists {
		metrics.LinkleClueResolveDurationSeconds.WithLabelValues("thumb").Observe(time.Since(start).Seconds())
		return ClueAssetRef{
			StorageKey:  key,
			ContentType: "image/jpeg",
		}, nil
	}

	ref, err := s.thumbSF.Do(ctx, key, func() (ClueAssetRef, error) {
		sfCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), s.extractTimeout)
		defer cancel()

		raw, err := s.storage.GetBytes(sfCtx, thumbKey)
		if err != nil {
			return ClueAssetRef{}, fmt.Errorf("linkle: fetch source thumbnail %q: %w", thumbKey, err)
		}
		srcImg, _, err := image.Decode(bytes.NewReader(raw))
		if err != nil {
			return ClueAssetRef{}, fmt.Errorf("linkle: decode source thumbnail %q: %w", thumbKey, err)
		}
		rendered, err := RenderThumbCrop(srcImg, crop)
		if err != nil {
			return ClueAssetRef{}, err
		}
		return s.encodeAndStoreJPEG(sfCtx, key, rendered)
	})
	if err == nil {
		metrics.LinkleClueResolveDurationSeconds.WithLabelValues("thumb").Observe(time.Since(start).Seconds())
	}
	return ref, err
}

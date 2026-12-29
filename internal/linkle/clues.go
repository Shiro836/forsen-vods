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
	"github.com/Shiro836/forsen-vods/internal/storage"
)

// MediaClueServiceConfig configures MediaClueService.
type MediaClueServiceConfig struct {
	Store          LinkleStore
	Storage        MediaObjectStore
	Vision         FrameAnalyzer
	Quota          *storage.QuotaGuard
	TmpDir         string
	TmpMinFreeGiB  int
	FFmpegBin      string
	AssetSecret    []byte
	ExtractTimeout time.Duration
	Logger         *slog.Logger
}

// MediaClueService implements ClueProvider with tmpfs single-segment staging,
// Vision LLM layout caching in PostgreSQL, opaque MinIO derivative caching,
// singleflight deduplication, and 3-offset fallback schedules.
type MediaClueService struct {
	store          LinkleStore
	storage        MediaObjectStore
	vision         FrameAnalyzer
	quota          *storage.QuotaGuard
	tmpDir         string
	tmpMinFreeGiB  int
	ffmpegBin      string
	assetSecret    []byte
	extractTimeout time.Duration
	logger         *slog.Logger

	frameSF singleflightGroup[*analyzedFrameResult]
	audioSF singleflightGroup[ClueAssetRef]
	thumbSF singleflightGroup[ClueAssetRef]

	// Optional test hooks for offline unit testing without FFmpeg subprocesses.
	frameExtractor func(ctx context.Context, archiveID uuid.UUID, offsetMS int64) ([]byte, int, int, error)
	audioExtractor func(ctx context.Context, archiveID uuid.UUID, startMS, durationMS int64) ([]byte, error)
}

var _ ClueProvider = (*MediaClueService)(nil)

type analyzedFrameResult struct {
	layout    *db.FrameLayout
	jpegBytes []byte
}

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
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &MediaClueService{
		store:          cfg.Store,
		storage:        cfg.Storage,
		vision:         cfg.Vision,
		quota:          cfg.Quota,
		tmpDir:         cfg.TmpDir,
		tmpMinFreeGiB:  cfg.TmpMinFreeGiB,
		ffmpegBin:      ffBin,
		assetSecret:    append([]byte(nil), cfg.AssetSecret...),
		extractTimeout: timeout,
		logger:         logger,
	}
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

func (s *MediaClueService) ensureSingleOffsetVisualClues(
	ctx context.Context,
	archiveID uuid.UUID,
	offsetMS int64,
	req LayoutRequirement,
) (*VisualClueSet, error) {
	wantCam := req.NeedCam
	wantYTLogo := req.NeedYTLogo
	baseDisc := fmt.Sprintf("%s:%d", archiveID.String(), offsetMS)
	playerDisc := fmt.Sprintf("%s:hc=%t:g=%s", baseDisc, req.HideCamInFrame, strings.ToLower(strings.TrimSpace(req.GameName)))

	camKey := ClueAssetKey(s.assetSecret, "cam", baseDisc, "jpg")
	ytLogoKey := ClueAssetKey(s.assetSecret, "ytlogo", baseDisc, "jpg")
	playerKey := ClueAssetKey(s.assetSecret, "player", playerDisc, "jpg")

	// Fast path: layout cached in PostgreSQL AND all required derivatives already cached in MinIO.
	cachedLayout, err := s.store.GetFrameLayout(ctx, archiveID, offsetMS)
	if err == nil && cachedLayout != nil {
		if !layoutSatisfiesReq(cachedLayout, req) {
			return nil, ErrLayoutUnsatisfied
		}
		if fastSet, ok := s.tryBuildCachedVisualSet(ctx, cachedLayout, req, camKey, ytLogoKey, playerKey); ok {
			return fastSet, nil
		}
	} else if err != nil && !errors.Is(err, db.ErrNotFound) {
		return nil, fmt.Errorf("linkle: lookup frame layout %s@%d: %w", archiveID, offsetMS, err)
	}

	// Singleflight frame extraction + Vision analysis keyed by archive_id:offset_ms under
	// context.WithoutCancel + 45s timeout so coalesced waiters survive individual disconnects.
	sfKey := fmt.Sprintf("%s:%d", archiveID.String(), offsetMS)
	priority := VisionPriorityFromContext(ctx)
	res, err := s.frameSF.Do(ctx, sfKey, func() (*analyzedFrameResult, error) {
		sfCtx, cancel := context.WithTimeout(
			ContextWithVisionPriority(context.WithoutCancel(ctx), priority),
			s.extractTimeout,
		)
		defer cancel()
		return s.loadOrAnalyzeFrame(sfCtx, archiveID, offsetMS)
	})
	if err != nil {
		return nil, err
	}

	layout := res.layout
	if !layoutSatisfiesReq(layout, req) {
		return nil, ErrLayoutUnsatisfied
	}

	// Decode native JPEG once for all crop/mask derivatives.
	if len(res.jpegBytes) == 0 {
		archive, err := s.store.GetArchiveByID(ctx, archiveID)
		if err != nil {
			return nil, fmt.Errorf("linkle: load archive %s for frame crops: %w", archiveID, err)
		}
		jpg, _, _, err := s.extractFrame1080pJPEG(ctx, archive, offsetMS)
		if err != nil {
			return nil, err
		}
		res.jpegBytes = jpg
	}
	img, _, err := image.Decode(bytes.NewReader(res.jpegBytes))
	if err != nil {
		return nil, fmt.Errorf("linkle: decode native frame jpeg: %w", err)
	}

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
	playerRef, err := s.encodeAndStoreJPEG(ctx, playerKey, playerRender.Image)
	if err != nil {
		return nil, err
	}
	set.PlayerAsset = &playerRef
	set.MaskedCount += playerRender.MaskedCount

	// 2. Webcam crop (rendered when required or available on demand).
	if wantCam || layout.CamVisible {
		camRender, camErr := RenderCamCrop(img, layout)
		if camErr != nil {
			if wantCam {
				return nil, camErr
			}
		} else {
			camRef, err := s.encodeAndStoreJPEG(ctx, camKey, camRender.Image)
			if err != nil {
				return nil, err
			}
			set.CamAsset = &camRef
			set.MaskedCount += camRender.MaskedCount
		}
	}

	// 3. YouTube masthead logo crop (rendered when required or available).
	if wantYTLogo || layout.YTLogoVisible {
		logoRender, logoErr := RenderYTLogoCrop(img, layout)
		if logoErr != nil {
			if wantYTLogo {
				return nil, logoErr
			}
		} else {
			logoRef, err := s.encodeAndStoreJPEG(ctx, ytLogoKey, logoRender.Image)
			if err != nil {
				return nil, err
			}
			set.YTLogoAsset = &logoRef
			set.MaskedCount += logoRender.MaskedCount
		}
	}

	return set, nil
}

func (s *MediaClueService) loadOrAnalyzeFrame(ctx context.Context, archiveID uuid.UUID, offsetMS int64) (*analyzedFrameResult, error) {
	layout, err := s.store.GetFrameLayout(ctx, archiveID, offsetMS)
	if err != nil && !errors.Is(err, db.ErrNotFound) {
		return nil, fmt.Errorf("linkle: get frame layout %s@%d: %w", archiveID, offsetMS, err)
	}

	archive, err := s.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return nil, fmt.Errorf("linkle: get archive %s: %w", archiveID, err)
	}

	jpegBytes, w, h, err := s.extractFrame1080pJPEG(ctx, archive, offsetMS)
	if err != nil {
		return nil, err
	}

	if layout == nil {
		if s.vision == nil {
			return nil, ErrVisionUnavailable
		}
		analyzed, err := s.vision.AnalyzeFrame(ctx, jpegBytes, w, h)
		if err != nil {
			return nil, err
		}
		analyzed.ArchiveID = archiveID
		analyzed.OffsetMS = offsetMS
		if analyzed.FrameWidth <= 0 {
			analyzed.FrameWidth = w
		}
		if analyzed.FrameHeight <= 0 {
			analyzed.FrameHeight = h
		}
		// Always persist inspected layouts even if a specific game's requirement rejects this offset.
		if err := s.store.UpsertFrameLayout(ctx, analyzed); err != nil {
			return nil, fmt.Errorf("linkle: persist frame layout %s@%d: %w", archiveID, offsetMS, err)
		}
		layout = analyzed
	}

	return &analyzedFrameResult{
		layout:    layout,
		jpegBytes: jpegBytes,
	}, nil
}

func (s *MediaClueService) tryBuildCachedVisualSet(
	ctx context.Context,
	layout *db.FrameLayout,
	req LayoutRequirement,
	camKey, ytLogoKey, playerKey string,
) (*VisualClueSet, bool) {
	playerExists, err := s.storage.Exists(ctx, playerKey)
	if err != nil || !playerExists {
		return nil, false
	}
	set := &VisualClueSet{
		ArchiveID: layout.ArchiveID,
		OffsetMS:  layout.OffsetMS,
		Layout:    layout,
		PlayerAsset: &ClueAssetRef{
			StorageKey:  playerKey,
			ContentType: "image/jpeg",
		},
	}
	if req.NeedCam || layout.CamVisible {
		ok, err := s.storage.Exists(ctx, camKey)
		if err == nil && ok {
			set.CamAsset = &ClueAssetRef{StorageKey: camKey, ContentType: "image/jpeg"}
		} else if req.NeedCam {
			return nil, false
		}
	}
	if req.NeedYTLogo || layout.YTLogoVisible {
		ok, err := s.storage.Exists(ctx, ytLogoKey)
		if err == nil && ok {
			set.YTLogoAsset = &ClueAssetRef{StorageKey: ytLogoKey, ContentType: "image/jpeg"}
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
	if durationMS <= 0 {
		durationMS = 10_000
	}
	if startMS < 0 {
		startMS = 0
	}
	disc := fmt.Sprintf("%s:%d:%d", archiveID.String(), startMS, durationMS)
	key := ClueAssetKey(s.assetSecret, "audio", disc, "m4a")

	if exists, err := s.storage.Exists(ctx, key); err == nil && exists {
		return ClueAssetRef{
			StorageKey:  key,
			ContentType: "audio/mp4",
			DurationMS:  durationMS,
		}, nil
	}

	return s.audioSF.Do(ctx, key, func() (ClueAssetRef, error) {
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
}

func (s *MediaClueService) EnsureThumbAsset(ctx context.Context, minioThumbKey string, crop bool) (ClueAssetRef, error) {
	if s == nil || s.storage == nil {
		return ClueAssetRef{}, fmt.Errorf("linkle: media clue service is not initialized")
	}
	thumbKey := strings.TrimSpace(minioThumbKey)
	if thumbKey == "" {
		return ClueAssetRef{}, fmt.Errorf("linkle: thumbnail key is empty")
	}
	disc := fmt.Sprintf("%s:crop=%t", thumbKey, crop)
	key := ClueAssetKey(s.assetSecret, "thumb", disc, "jpg")

	if exists, err := s.storage.Exists(ctx, key); err == nil && exists {
		return ClueAssetRef{
			StorageKey:  key,
			ContentType: "image/jpeg",
		}, nil
	}

	return s.thumbSF.Do(ctx, key, func() (ClueAssetRef, error) {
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
}

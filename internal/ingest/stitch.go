package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/dbtx"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// StitchResult summarizes the outcome of Manager.StitchArchiveGaps.
type StitchResult struct {
	ArchiveID         uuid.UUID `json:"archive_id"`
	TwitchVODID       string    `json:"twitch_vod_id"`
	GapsFound         int       `json:"gaps_found"`
	GapsStitched      int       `json:"gaps_stitched"`
	PrefixShiftMS     int64     `json:"prefix_shift_ms"`
	SegmentsAdded     int       `json:"segments_added"`
	NewDurationMS     int64     `json:"new_duration_ms"`
	ChatChunks        int       `json:"chat_chunks"`
	ChatMessagesAdded int       `json:"chat_messages_added"`
	SkippedReason     string    `json:"skipped_reason,omitempty"`
}

type stitchDB interface {
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	UpdateArchiveVODLink(ctx context.Context, id uuid.UUID, vodID string, muted []db.MutedSegment) error
	ShiftArchiveTimelineOffsets(ctx context.Context, archiveID uuid.UUID, shifts []db.OffsetShift) error
	ListChapters(ctx context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error)
	InsertChapterIfAbsent(ctx context.Context, ch db.ArchiveChapter) (bool, error)
	UpsertGame(ctx context.Context, g db.Game) error
	UpdateArchiveAfterStitch(ctx context.Context, p db.StitchArchiveUpdateParams) error
	UpdateArchiveEmoteManifest(ctx context.Context, id uuid.UUID, emoteManifestKey string, chatChunkCount int) error
}

type stitchStore interface {
	chat.ChatObjectStore
	GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error)
	PutSegmentIndex(ctx context.Context, key string, idx *mediautil.SegmentIndex) error
}

type stitchHelix interface {
	GetVideoByID(ctx context.Context, vodID string) (*twitch.Video, error)
	GetArchiveVideos(ctx context.Context, broadcasterID string, limit int) ([]twitch.Video, error)
	GetGames(ctx context.Context, gameIDs []string) ([]twitch.Game, error)
}

type stitchGQL interface {
	vodTokenFetcher
	GetVODChapters(ctx context.Context, vodID string) ([]twitch.VODChapter, error)
}

type stitchDeps struct {
	cfg           config.Config
	db            stitchDB
	tx            dbtx.Transact
	store         stitchStore
	quota         *storage.QuotaGuard
	helix         stitchHelix
	gql           stitchGQL
	httpClient    *http.Client
	emoteMirror   *chat.EmoteMirror
	logger        *slog.Logger
	broadcasterFn func(context.Context) (string, error)
	publishFn     func(uuid.UUID, map[string]any)
}

type preparedPrefixChapters struct {
	chapters []twitch.VODChapter
	games    map[string]twitch.Game
}

// StitchArchiveGaps detects prefix, mid-stream, and tail gaps in a live H.264 archive
// compared to Twitch's published 1080p60 VOD, losslessly splices only the missing VOD
// segments (with keyframe-exact stream-copy boundary trimming), merges missing chat
// windows from JustLog, shifts chapter/viewer/link offsets in DB, and atomically publishes
// the updated H.264 playlist + segment index last.
func (m *Manager) StitchArchiveGaps(
	ctx context.Context,
	archiveID uuid.UUID,
	progressFn func(current, total int, msg string),
) (*StitchResult, error) {
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for gap stitching")
	}
	if m.db == nil || m.store == nil || m.helix == nil || m.gql == nil {
		return nil, errors.New("ingest: Manager requires non-nil db, store, helix, and gql clients")
	}
	return stitchArchiveGaps(ctx, stitchDeps{
		cfg:           m.cfg,
		db:            m.db,
		tx:            m.db,
		store:         m.store,
		quota:         m.quota,
		helix:         m.helix,
		gql:           m.gql,
		httpClient:    m.httpClient,
		emoteMirror:   m.emoteMirror,
		logger:        m.logger,
		broadcasterFn: m.resolveBroadcasterID,
		publishFn:     m.publishArchiveUpdated,
	}, archiveID, progressFn)
}

func stitchArchiveGaps(
	ctx context.Context,
	d stitchDeps,
	archiveID uuid.UUID,
	progressFn func(current, total int, msg string),
) (*StitchResult, error) {
	if archiveID == uuid.Nil {
		return nil, errors.New("ingest: archiveID is required for gap stitching")
	}
	if d.db == nil || d.store == nil || d.helix == nil || d.gql == nil {
		return nil, errors.New("ingest: stitch requires non-nil db, store, helix, and gql clients")
	}
	if d.quota == nil {
		return nil, errors.New("ingest: stitch requires QuotaGuard (never stage scratch on /)")
	}
	logger := d.logger
	if logger == nil {
		logger = slog.Default()
	}

	report := func(current, total int, msg string) {
		if progressFn != nil {
			progressFn(current, total, msg)
		}
	}

	// 1. Load archive from DB and verify H.264 source segments still exist.
	archive, err := d.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, fmt.Errorf("ingest: stitch load archive %s: %w: %w", archiveID, ErrArchiveNotFound, err)
		}
		return nil, fmt.Errorf("ingest: stitch load archive %s: %w", archiveID, err)
	}
	if archive.H264DeletedAt != nil {
		return nil, fmt.Errorf("%w: archive %s deleted at %s",
			ErrH264Deleted, archiveID, archive.H264DeletedAt.UTC().Format(time.RFC3339))
	}

	// 2. Load H.264 SegmentIndex from MinIO.
	hlsKey := h264PlaylistKey(archive.ID)
	segIdxKey := h264SegmentIndexKey(archive.ID)
	segIdx, err := d.store.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return nil, fmt.Errorf("ingest: stitch load H.264 segment index %q: %w", segIdxKey, err)
	}
	if len(segIdx.Segments) == 0 {
		return nil, fmt.Errorf("%w: archive %s", ErrEmptyH264Index, archiveID)
	}

	// 3. Resolve matching Twitch VOD via Helix.
	report(0, 1, "Resolving matching Twitch VOD")
	broadcasterID := strings.TrimSpace(d.cfg.TwitchBroadcasterID)
	if d.broadcasterFn != nil {
		var rErr error
		broadcasterID, rErr = d.broadcasterFn(ctx)
		if rErr != nil {
			return nil, rErr
		}
	}
	video, err := resolveStitchVOD(ctx, d, archive, broadcasterID, logger)
	if err != nil {
		return nil, err
	}

	// 4. Fetch 1080p60 chunked VOD media playlist (with <80% anti-bot slate guard).
	report(0, 1, fmt.Sprintf("Fetching 1080p60 VOD playlist for %s", video.ID))
	vodSrc, err := fetchVOD1080pSegments(ctx, d.gql, d.httpClient, d.cfg.TwitchMinSourceHeight, video)
	if err != nil {
		return nil, err
	}
	vodSegs := vodSrc.Segments

	// 5. Detect gaps >= 15s between live segment PDTs and Twitch VOD timeline.
	gaps, err := DetectGaps(video.CreatedAt, video.DurationMS, segIdx.Segments, defaultMinStitchGap)
	if err != nil {
		return nil, fmt.Errorf("ingest: detect gaps for archive %s (vod %s): %w", archiveID, video.ID, err)
	}
	if len(gaps) == 0 {
		return &StitchResult{
			ArchiveID:     archiveID,
			TwitchVODID:   video.ID,
			GapsFound:     0,
			NewDurationMS: segIdx.TotalDurationMS,
			SkippedReason: "no gaps >= 15s detected",
		}, nil
	}

	logger.Info("stitch: detected live archive gaps",
		"archive_id", archiveID,
		"twitch_vod_id", video.ID,
		"gaps_found", len(gaps),
	)

	// 6. Plan ONLY the VOD segments overlapping each detected gap.
	vodStartUTC := video.CreatedAt.UTC()
	plans := planStitchSegments(archiveID, vodStartUTC, vodSegs, video.MutedSegments, segIdx.Segments, gaps)
	if len(plans) == 0 {
		return &StitchResult{
			ArchiveID:     archiveID,
			TwitchVODID:   video.ID,
			GapsFound:     len(gaps),
			NewDurationMS: segIdx.TotalDurationMS,
			SkippedReason: "no overlapping VOD segments >= 1.5s found for detected gaps",
		}, nil
	}

	// 7. Enforce QuotaGuard free-space floor and allocate scratch dir strictly under TMP_DIR.
	if err := d.quota.RequireFree(0); err != nil {
		return nil, fmt.Errorf("ingest: stitch scratch space check: %w", err)
	}
	scratchDir, err := d.quota.EnsureDir(filepath.Join("stitch", archiveID.String()))
	if err != nil {
		return nil, fmt.Errorf("ingest: create stitch scratch dir: %w", err)
	}
	defer func() { _ = os.RemoveAll(scratchDir) }()

	ffmpegBin := strings.TrimSpace(d.cfg.FFmpegBin)
	if ffmpegBin == "" {
		ffmpegBin = "ffmpeg"
	}
	ffprobeBin := strings.TrimSpace(d.cfg.FFprobeBin)
	if ffprobeBin == "" {
		ffprobeBin = "ffprobe"
	}

	// 8. Upload additive stitch_*.ts blobs FIRST (immutable new keys; safe on retry).
	stitchedByGap := make([][]timelineEntry, len(gaps))
	segmentsAdded := 0

	for i, plan := range plans {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		report(i, len(plans), fmt.Sprintf("Fetching VOD gap segment %d/%d", i+1, len(plans)))

		segCtx, cancelSeg := context.WithTimeout(ctx, backfillSegmentTimeout)
		dlStart := time.Now()
		rawBytes, err := downloadSegmentWithRetry(segCtx, d.httpClient, plan.vodSpan.seg.URL, maxSegmentBytes, segmentDownloadAttempts)
		metrics.IngestSegmentFetchDurationSeconds.WithLabelValues("stitch").Observe(time.Since(dlStart).Seconds())
		cancelSeg()
		if err != nil {
			metrics.IngestSegmentsTotal.WithLabelValues("stitch", "download_error").Inc()
			return nil, fmt.Errorf("ingest: download VOD segment %d for stitch: %w", plan.vodSpan.index, err)
		}
		metrics.IngestSegmentsTotal.WithLabelValues("stitch", "ok").Inc()
		metrics.IngestBytesTotal.WithLabelValues("stitch").Add(float64(len(rawBytes)))

		var uploadBytes []byte
		var actualDurMS int64

		if !plan.needsTrim {
			uploadBytes = rawBytes
			actualDurMS = plan.vodSpan.endMS - plan.vodSpan.startMS
		} else {
			rawPath := filepath.Join(scratchDir, fmt.Sprintf("raw_%06d.ts", plan.stitchSeq))
			trimmedPath := filepath.Join(scratchDir, fmt.Sprintf("trim_%06d.ts", plan.stitchSeq))
			if err := os.WriteFile(rawPath, rawBytes, 0o600); err != nil {
				return nil, fmt.Errorf("ingest: write stitch scratch input %q: %w", rawPath, err)
			}

			trimDurMS, trimErr := TrimMPEGTSStreamCopy(ctx, ffmpegBin, ffprobeBin, rawPath, trimmedPath, plan.trimStart, plan.trimDur)
			_ = os.Remove(rawPath)
			if errors.Is(trimErr, ErrTrimSliverTooShort) {
				logger.Info("stitch: skipping degenerate boundary sliver",
					"archive_id", archiveID,
					"vod_seg", plan.vodSpan.index,
					"reason", trimErr,
				)
				continue
			}
			if trimErr != nil {
				return nil, fmt.Errorf("ingest: trim VOD boundary segment %d: %w", plan.vodSpan.index, trimErr)
			}

			trimmedData, readErr := os.ReadFile(trimmedPath)
			_ = os.Remove(trimmedPath)
			if readErr != nil {
				return nil, fmt.Errorf("ingest: read trimmed segment %q: %w", trimmedPath, readErr)
			}
			uploadBytes = trimmedData
			actualDurMS = trimDurMS
		}

		putCtx, cancelPut := context.WithTimeout(ctx, backfillSegmentTimeout)
		err = putBytesWithRetry(putCtx, d.store, plan.targetKey, uploadBytes, "video/mp2t")
		cancelPut()
		if err != nil {
			return nil, fmt.Errorf("ingest: upload stitched segment %q: %w", plan.targetKey, err)
		}

		stitchedByGap[plan.gapIdx] = append(stitchedByGap[plan.gapIdx], timelineEntry{
			entry: mediautil.SegmentEntry{
				Key:           plan.targetKey,
				DurationMS:    actualDurMS,
				Bytes:         int64(len(uploadBytes)),
				Discontinuity: plan.vodSpan.seg.Discontinuity,
				Muted:         plan.vodSpan.muted,
				PDT:           plan.pdtUTC.Format(time.RFC3339Nano),
			},
			isVOD:     true,
			isTrimmed: plan.needsTrim,
		})
		segmentsAdded++
	}

	if segmentsAdded == 0 {
		return &StitchResult{
			ArchiveID:     archiveID,
			TwitchVODID:   video.ID,
			GapsFound:     len(gaps),
			NewDurationMS: segIdx.TotalDurationMS,
			SkippedReason: "all boundary segments were below 1.5s sliver threshold",
		}, nil
	}

	// 9. Compute newSegIdx, chatOffsetShifts, and prefixShiftMS in memory BEFORE mutating
	// DB or overwriting h264/playlist.m3u8 and h264/segments.json.
	gapsByInsertIdx := make(map[int][]int, len(gaps))
	gapsStitched := 0
	var stitchedGapWindows []chat.TimeWindow
	var prefixShiftMS int64

	for gIdx, gap := range gaps {
		if len(stitchedByGap[gIdx]) == 0 {
			continue
		}
		gapsStitched++
		gapsByInsertIdx[gap.InsertBeforeLiveIdx] = append(gapsByInsertIdx[gap.InsertBeforeLiveIdx], gIdx)
		stitchedGapWindows = append(stitchedGapWindows, chat.TimeWindow{
			Start: gap.StartUTC,
			End:   gap.EndUTC,
		})
		if gap.Kind == GapPrefix {
			for _, se := range stitchedByGap[gIdx] {
				prefixShiftMS += se.entry.DurationMS
			}
		}
	}

	combined := make([]timelineEntry, 0, len(segIdx.Segments)+segmentsAdded)
	for liveIdx := 0; liveIdx <= len(segIdx.Segments); liveIdx++ {
		if gIndices, ok := gapsByInsertIdx[liveIdx]; ok {
			for _, gIdx := range gIndices {
				combined = append(combined, stitchedByGap[gIdx]...)
			}
		}
		if liveIdx < len(segIdx.Segments) {
			le := segIdx.Segments[liveIdx]
			le.Muted = false // Preserve Muted: false on all live segments.
			combined = append(combined, timelineEntry{entry: le, isVOD: false})
		}
	}

	rebuilt, cursorMS, totalBytes := rebuildStitchedTimeline(combined)
	chatOffsetShifts := computeChatOffsetShifts(combined, rebuilt)

	newSegIdx := &mediautil.SegmentIndex{
		Version:         mediautil.SegmentIndexVersion,
		ArchiveID:       archive.ID.String(),
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           segIdx.Width,
		Height:          segIdx.Height,
		FPS:             segIdx.FPS,
		InitKey:         segIdx.InitKey,
		TotalDurationMS: cursorMS,
		Segments:        rebuilt,
	}

	newStartedAt := archive.StartedAt.UTC()
	if prefixShiftMS > 0 {
		newStartedAt = vodStartUTC
	}
	newEndedAt := newStartedAt.Add(time.Duration(newSegIdx.TotalDurationMS) * time.Millisecond)

	// 10. Merge missing chat windows from JustLog and fetch prefix VOD chapters BEFORE
	// committing DB shifts or overwriting h264/playlist.m3u8 and h264/segments.json.
	report(len(plans), len(plans), "Merging missing chat windows from JustLog")
	chatRes, chatErr := chat.MergeChatGaps(ctx, chat.MergeChatGapsParams{
		ArchiveID:          archive.ID,
		ChannelLogin:       d.cfg.TwitchChannelLogin,
		BroadcasterID:      broadcasterID,
		NewStartedAt:       newStartedAt,
		PrefixShiftMS:      prefixShiftMS,
		OffsetShifts:       chatOffsetShifts,
		ExistingChunkCount: archive.ChatChunkCount,
		GapWindows:         stitchedGapWindows,
		JustLogBaseURL:     d.cfg.JustLogBaseURL,
		BucketMS:           d.cfg.ChatChunkDurationMS,
		Store:              d.store,
		EmoteMirror:        d.emoteMirror,
		HTTPClient:         d.httpClient,
		Logger:             logger,
	})
	if chatErr != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		logger.Warn("stitch: JustLog chat gap merge failed",
			"archive_id", archiveID,
			"err", chatErr,
		)
		chatRes.ChunkCount = archive.ChatChunkCount
		if len(chatOffsetShifts) > 0 {
			// Fallback: still shift existing live chat chunks so chat stays aligned with shifted video.
			if shiftRes, shiftErr := chat.MergeChatGaps(ctx, chat.MergeChatGapsParams{
				ArchiveID:          archive.ID,
				ChannelLogin:       d.cfg.TwitchChannelLogin,
				BroadcasterID:      broadcasterID,
				NewStartedAt:       newStartedAt,
				PrefixShiftMS:      prefixShiftMS,
				OffsetShifts:       chatOffsetShifts,
				ExistingChunkCount: archive.ChatChunkCount,
				GapWindows:         nil,
				BucketMS:           d.cfg.ChatChunkDurationMS,
				Store:              d.store,
				HTTPClient:         d.httpClient,
				Logger:             logger,
			}); shiftErr == nil {
				chatRes = shiftRes
			} else {
				logger.Warn("stitch: fallback live chat shift also failed",
					"archive_id", archiveID,
					"err", shiftErr,
				)
			}
		}
	}

	var prefixPrep *preparedPrefixChapters
	if prefixShiftMS > 0 {
		prep, prepErr := fetchPrefixVODChapters(ctx, d, video, prefixShiftMS)
		if prepErr != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			logger.Warn("stitch: prefix VOD chapter fetch failed; continuing",
				"archive_id", archiveID,
				"twitch_vod_id", video.ID,
				"err", prepErr,
			)
		} else {
			prefixPrep = prep
		}
	}

	// 11. Commit DB timeline shifts (chapters, viewer samples, and archive_links),
	// prefix chapters, and archive metadata atomically BEFORE overwriting H.264 manifest/index.
	// Guard against double-shifting if a prior attempt committed DB state but failed during MinIO upload.
	dbAlreadyCommitted := newSegIdx.TotalDurationMS > segIdx.TotalDurationMS &&
		archive.DurationMS == newSegIdx.TotalDurationMS &&
		archive.SourceSizeBytes == totalBytes &&
		archive.StartedAt.UTC().Equal(newStartedAt)

	finalMuted := collectMutedSegmentsFromIndex(rebuilt)
	if !dbAlreadyCommitted {
		commitDB := func(txCtx context.Context) error {
			if len(chatOffsetShifts) > 0 {
				report(len(plans), len(plans), "Shifting chapter, viewer sample, and link offsets")
				dbShifts := make([]db.OffsetShift, len(chatOffsetShifts))
				for i, sh := range chatOffsetShifts {
					dbShifts[i] = db.OffsetShift{
						PreStitchOffsetMS: sh.PreStitchOffsetMS,
						DeltaMS:           sh.DeltaMS,
					}
				}
				if err := d.db.ShiftArchiveTimelineOffsets(txCtx, archiveID, dbShifts); err != nil {
					return fmt.Errorf("ingest: shift archive timeline offsets: %w", err)
				}
			}
			if prefixPrep != nil && len(prefixPrep.chapters) > 0 {
				if err := persistPrefixVODChapters(txCtx, d.db, archiveID, video.Title, prefixShiftMS, prefixPrep); err != nil {
					if txCtx.Err() != nil {
						return txCtx.Err()
					}
					logger.Warn("stitch: prefix VOD chapter persist failed; continuing",
						"archive_id", archiveID,
						"twitch_vod_id", video.ID,
						"err", err,
					)
				}
			}
			if err := d.db.UpdateArchiveAfterStitch(txCtx, db.StitchArchiveUpdateParams{
				ArchiveID:       archive.ID,
				StartedAt:       newStartedAt,
				EndedAt:         newEndedAt,
				DurationMS:      newSegIdx.TotalDurationMS,
				SourceSizeBytes: totalBytes,
				ChatChunkCount:  chatRes.ChunkCount,
				MutedSegments:   finalMuted,
				HLSH264Key:      hlsKey,
				SegmentIndexKey: segIdxKey,
			}); err != nil {
				return fmt.Errorf("ingest: update archive %s after stitch: %w", archiveID, err)
			}
			return nil
		}

		var commitErr error
		if d.tx != nil {
			commitErr = dbtx.Execute(ctx, d.tx, dbtx.ReadCommitted, commitDB)
		} else {
			commitErr = commitDB(ctx)
		}
		if commitErr != nil {
			logger.Error("stitch: DB commit failed; H.264 manifest was NOT overwritten",
				"archive_id", archiveID,
				"shifts_applied", len(chatOffsetShifts),
				"err", commitErr,
			)
			return nil, commitErr
		}
	} else {
		logger.Info("stitch: DB timeline shift already committed on prior attempt; retrying manifest upload only",
			"archive_id", archiveID,
			"duration_ms", newSegIdx.TotalDurationMS,
		)
	}

	if chatRes.ManifestKey != "" && archive.EmoteManifestKey == "" {
		if err := d.db.UpdateArchiveEmoteManifest(ctx, archive.ID, chatRes.ManifestKey, chatRes.ChunkCount); err != nil {
			logger.Warn("stitch: failed updating archive emote manifest metadata",
				"archive_id", archive.ID,
				"err", err,
			)
		}
	}

	// 12. Publish h264/playlist.m3u8 and h264/segments.json LAST so partial failures
	// never leave a stitched manifest ahead of unshifted DB/chat state.
	report(len(plans), len(plans), "Uploading stitched H.264 playlist and segment index")
	m3u8 := RenderHLSPlaylist(newSegIdx, true)
	if err := putBytesWithRetry(ctx, d.store, hlsKey, []byte(m3u8), "application/vnd.apple.mpegurl"); err != nil {
		logger.Error("stitch: failed uploading stitched H.264 playlist after DB commit",
			"archive_id", archiveID,
			"key", hlsKey,
			"err", err,
		)
		return nil, fmt.Errorf("ingest: upload stitched playlist %q: %w", hlsKey, err)
	}
	var segIdxErr error
	for attempt := 0; attempt < segmentDownloadAttempts; attempt++ {
		segIdxErr = d.store.PutSegmentIndex(ctx, segIdxKey, newSegIdx)
		if segIdxErr == nil {
			break
		}
		if ctx.Err() != nil {
			break
		}
		if attempt+1 < segmentDownloadAttempts {
			if !sleepContext(ctx, segmentRetryBaseWait<<attempt) {
				segIdxErr = ctx.Err()
				break
			}
		}
	}
	if segIdxErr != nil {
		logger.Error("stitch: failed uploading stitched H.264 segment index after DB commit",
			"archive_id", archiveID,
			"key", segIdxKey,
			"err", segIdxErr,
		)
		return nil, fmt.Errorf("ingest: upload stitched segment index %q: %w", segIdxKey, segIdxErr)
	}

	if d.publishFn != nil {
		d.publishFn(archive.ID, map[string]any{
			"duration_ms": newSegIdx.TotalDurationMS,
			"reason":      "gaps_stitched",
		})
	}

	res := &StitchResult{
		ArchiveID:         archiveID,
		TwitchVODID:       video.ID,
		GapsFound:         len(gaps),
		GapsStitched:      gapsStitched,
		PrefixShiftMS:     prefixShiftMS,
		SegmentsAdded:     segmentsAdded,
		NewDurationMS:     newSegIdx.TotalDurationMS,
		ChatChunks:        chatRes.ChunkCount,
		ChatMessagesAdded: chatRes.GapMessagesAdded,
	}
	metrics.StitchGapsTotal.WithLabelValues("spliced").Inc()
	if addedMS := newSegIdx.TotalDurationMS - segIdx.TotalDurationMS; addedMS > 0 {
		metrics.StitchRecoveredSecondsTotal.Add(float64(addedMS) / 1000.0)
	}

	logger.Info("stitch: completed lossless VOD gap stitch",
		"archive_id", archiveID,
		"twitch_vod_id", video.ID,
		"gaps_found", res.GapsFound,
		"gaps_stitched", res.GapsStitched,
		"prefix_shift_ms", res.PrefixShiftMS,
		"segments_added", res.SegmentsAdded,
		"new_duration_ms", res.NewDurationMS,
		"chat_chunks", res.ChatChunks,
		"chat_messages_added", res.ChatMessagesAdded,
		"muted_ranges", len(finalMuted),
	)
	return res, nil
}

func resolveStitchVOD(ctx context.Context, d stitchDeps, archive *db.Archive, broadcasterID string, logger *slog.Logger) (*twitch.Video, error) {
	if archive.TwitchVODID != nil && strings.TrimSpace(*archive.TwitchVODID) != "" {
		vodID := strings.TrimSpace(*archive.TwitchVODID)
		video, err := d.helix.GetVideoByID(ctx, vodID)
		if err != nil {
			if errors.Is(err, twitch.ErrNotFound) {
				return nil, fmt.Errorf("%w: vod %s", ErrVODNotPublishedYet, vodID)
			}
			return nil, fmt.Errorf("ingest: fetch linked twitch VOD %q: %w", vodID, err)
		}
		return video, nil
	}

	if archive.TwitchStreamID == nil || strings.TrimSpace(*archive.TwitchStreamID) == "" {
		return nil, fmt.Errorf("%w: archive %s", ErrNoTwitchIdentity, archive.ID)
	}
	streamID := strings.TrimSpace(*archive.TwitchStreamID)

	videos, err := d.helix.GetArchiveVideos(ctx, broadcasterID, stitchVODLookupLimit)
	if err != nil {
		return nil, fmt.Errorf("ingest: list twitch archive videos for stitch: %w", err)
	}
	for i := range videos {
		if videos[i].StreamID == streamID {
			v := videos[i]
			if err := d.db.UpdateArchiveVODLink(ctx, archive.ID, v.ID, helixMutedToDB(v.MutedSegments)); err != nil {
				logger.Warn("stitch: failed persisting resolved twitch_vod_id",
					"archive_id", archive.ID,
					"twitch_vod_id", v.ID,
					"err", err,
				)
			}
			return &v, nil
		}
	}
	return nil, fmt.Errorf("%w: stream_id=%s", ErrVODNotPublishedYet, streamID)
}

func fetchPrefixVODChapters(ctx context.Context, d stitchDeps, video *twitch.Video, prefixShiftMS int64) (*preparedPrefixChapters, error) {
	vodChapters, err := d.gql.GetVODChapters(ctx, video.ID)
	if err != nil {
		return nil, err
	}
	if len(vodChapters) == 0 {
		return nil, nil
	}

	prefixChapters := make([]twitch.VODChapter, 0, len(vodChapters))
	gameIDs := make([]string, 0, len(vodChapters))
	for _, ch := range vodChapters {
		offsetMS := ch.OffsetMS
		if offsetMS < 0 {
			offsetMS = 0
		}
		if offsetMS >= prefixShiftMS {
			continue
		}
		ch.OffsetMS = offsetMS
		prefixChapters = append(prefixChapters, ch)
		if id := strings.TrimSpace(ch.GameID); id != "" {
			gameIDs = append(gameIDs, id)
		}
	}
	if len(prefixChapters) == 0 {
		return nil, nil
	}

	sort.SliceStable(prefixChapters, func(i, j int) bool {
		return prefixChapters[i].OffsetMS < prefixChapters[j].OffsetMS
	})

	gameMap := make(map[string]twitch.Game)
	if len(gameIDs) > 0 {
		if games, gErr := d.helix.GetGames(ctx, gameIDs); gErr == nil {
			for _, g := range games {
				gameMap[g.ID] = g
			}
		}
	}

	return &preparedPrefixChapters{
		chapters: prefixChapters,
		games:    gameMap,
	}, nil
}

func persistPrefixVODChapters(
	ctx context.Context,
	store stitchDB,
	archiveID uuid.UUID,
	videoTitle string,
	prefixShiftMS int64,
	prep *preparedPrefixChapters,
) error {
	for _, g := range prep.games {
		if err := store.UpsertGame(ctx, db.Game{
			GameID:    g.ID,
			Name:      g.Name,
			BoxArtURL: g.BoxArtURL,
			IGDBID:    g.IGDBID,
		}); err != nil {
			slog.Warn("stitch: upsert prefix game cache failed", "archive_id", archiveID, "game_id", g.ID, "err", err)
		}
	}

	existingChapters, _ := store.ListChapters(ctx, archiveID)
	var firstLiveChapter *db.ArchiveChapter
	if len(existingChapters) > 0 {
		firstLiveChapter = &existingChapters[0]
	}

	for i, ch := range prep.chapters {
		gameName := strings.TrimSpace(ch.GameName)
		boxArt := strings.TrimSpace(ch.BoxArtURL)
		if g, ok := prep.games[ch.GameID]; ok {
			if gameName == "" {
				gameName = g.Name
			}
			if boxArt == "" {
				boxArt = g.BoxArtURL
			}
		}
		title := strings.TrimSpace(ch.Description)
		if title == "" {
			title = videoTitle
		}

		// Avoid duplicating the first live chapter right at the prefix/live splice seam.
		if firstLiveChapter != nil &&
			absDurationMS(firstLiveChapter.OffsetMS-ch.OffsetMS) <= stitchPrefixChapterTolMS &&
			sameChapterGame(firstLiveChapter.GameID, firstLiveChapter.GameName, ch.GameID, gameName) {
			continue
		}

		endMS := prefixShiftMS
		if i+1 < len(prep.chapters) && prep.chapters[i+1].OffsetMS > ch.OffsetMS {
			endMS = prep.chapters[i+1].OffsetMS
		}
		durMS := ch.DurationMS
		if durMS <= 0 || ch.OffsetMS+durMS > endMS {
			durMS = endMS - ch.OffsetMS
		}
		if durMS < 0 {
			durMS = 0
		}

		if _, err := store.InsertChapterIfAbsent(ctx, db.ArchiveChapter{
			ArchiveID:  archiveID,
			OffsetMS:   ch.OffsetMS,
			DurationMS: durMS,
			GameID:     ch.GameID,
			GameName:   gameName,
			Title:      title,
			BoxArtURL:  boxArt,
		}); err != nil {
			return err
		}
	}
	return nil
}

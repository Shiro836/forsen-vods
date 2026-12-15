package ingest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	defaultBackfillLimit       = 20
	defaultBackfillConcurrency = 8
	backfillSegmentTimeout     = 30 * time.Second
	maxBackfillErrLen          = 1000
)

// ErrBackfillInProgress is returned when Backfill is called while another backfill run is active.
var ErrBackfillInProgress = errors.New("ingest: VOD backfill is already in progress")

// BackfillReport summarizes the outcome of a VOD backfill run.
type BackfillReport struct {
	Checked     int         `json:"checked"`
	Imported    int         `json:"imported"`
	Skipped     int         `json:"skipped"`
	Failed      int         `json:"failed"`
	ImportedIDs []uuid.UUID `json:"imported_ids"`
}

// Backfill imports past Twitch archive VODs (1080p source MPEG-TS segments, merged muted ranges,
// chapters, and historical VOD chat replay) into MinIO and PostgreSQL, enqueueing post-stream
// AV1 transcoding when enabled.
//
// If vodID is non-empty, only that specific Twitch VOD is checked/imported; otherwise up to limit
// recent archive VODs (default 20) for the configured channel are scanned.
func (m *Manager) Backfill(ctx context.Context, vodID string, limit int) (BackfillReport, error) {
	return m.BackfillWithProgress(ctx, vodID, limit, nil)
}

// BackfillWithProgress runs Backfill while reporting incremental download, chapter,
// and JustLog chat import progress via progressFn.
func (m *Manager) BackfillWithProgress(
	ctx context.Context,
	vodID string,
	limit int,
	progressFn func(current, total int, msg string),
) (BackfillReport, error) {
	if !m.backfillRunning.CompareAndSwap(false, true) {
		return BackfillReport{}, ErrBackfillInProgress
	}
	defer m.backfillRunning.Store(false)

	if m.db == nil || m.store == nil || m.helix == nil || m.gql == nil {
		return BackfillReport{}, errors.New("ingest: Manager requires non-nil db, store, helix, and gql clients")
	}

	reportProgress := func(current, total int, msg string) {
		if progressFn != nil {
			progressFn(current, total, msg)
		}
	}

	reportProgress(0, 1, "Resolving Twitch channel metadata")
	broadcasterID, err := m.resolveBroadcasterID(ctx)
	if err != nil {
		return BackfillReport{}, err
	}

	vodID = strings.TrimSpace(vodID)
	maxImports := limit
	var videos []twitch.Video
	if vodID != "" {
		maxImports = 1
		v, err := m.helix.GetVideoByID(ctx, vodID)
		if err != nil {
			return BackfillReport{}, fmt.Errorf("ingest: fetch twitch video %q: %w", vodID, err)
		}
		videos = []twitch.Video{*v}
	} else {
		if maxImports <= 0 {
			maxImports = defaultBackfillLimit
		}
		// Fetch full recent Twitch archive list (Partner VODs are retained ~60 days)
		// so skipping already-imported VODs still imports up to maxImports NEW VODs.
		fetchLimit := 100
		if maxImports*2 > fetchLimit {
			fetchLimit = maxImports * 2
		}
		fetched, err := m.helix.GetArchiveVideos(ctx, broadcasterID, fetchLimit)
		if err != nil {
			return BackfillReport{}, fmt.Errorf("ingest: list archive videos: %w", err)
		}
		videos = fetched
	}

	report := BackfillReport{
		ImportedIDs: []uuid.UUID{},
	}

	for _, video := range videos {
		if err := ctx.Err(); err != nil {
			return report, err
		}

		report.Checked++

		var retryArchive *db.Archive
		existing, err := m.db.GetArchiveByVODID(ctx, video.ID)
		if err == nil && existing != nil {
			if existing.Status != db.StatusFailed || existing.HLSH264Key != "" {
				m.logger.Info("backfill: skipping VOD already present in archives",
					"twitch_vod_id", video.ID,
					"archive_id", existing.ID,
					"status", existing.Status,
				)
				report.Skipped++
				continue
			}
			// Previously failed incomplete backfill (no uploaded playlist): safely retry under same archive row.
			retryArchive = existing
		} else if err != nil && !errors.Is(err, db.ErrNotFound) {
			m.logger.Error("backfill: lookup archive by vod_id failed",
				"twitch_vod_id", video.ID,
				"err", err,
			)
			report.Failed++
			continue
		}

		// Avoid duplicating a stream that was already captured live (even if VOD link reconciler hasn't run yet).
		if retryArchive == nil && video.StreamID != "" {
			byStream, sErr := m.db.GetArchiveByStreamID(ctx, video.StreamID)
			if sErr == nil && byStream != nil {
				if byStream.TwitchVODID == nil || *byStream.TwitchVODID == "" {
					if linkErr := m.db.UpdateArchiveVODLink(ctx, byStream.ID, video.ID, helixMutedToDB(video.MutedSegments)); linkErr != nil {
						m.logger.Warn("backfill: failed to link twitch_vod_id onto existing live archive",
							"archive_id", byStream.ID,
							"twitch_vod_id", video.ID,
							"err", linkErr,
						)
					}
				}
				m.logger.Info("backfill: skipping VOD already captured live",
					"twitch_vod_id", video.ID,
					"stream_id", video.StreamID,
					"archive_id", byStream.ID,
				)
				report.Skipped++
				continue
			} else if sErr != nil && !errors.Is(sErr, db.ErrNotFound) {
				m.logger.Warn("backfill: lookup archive by stream_id failed",
					"twitch_vod_id", video.ID,
					"stream_id", video.StreamID,
					"err", sErr,
				)
			}
		}

		archiveID, importErr := m.backfillOneVOD(ctx, broadcasterID, video, retryArchive, progressFn)
		if importErr != nil {
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			m.logger.Error("backfill: failed to import VOD",
				"twitch_vod_id", video.ID,
				"title", video.Title,
				"err", importErr,
			)
			report.Failed++
			continue
		}

		report.Imported++
		report.ImportedIDs = append(report.ImportedIDs, archiveID)
		if report.Imported >= maxImports {
			break
		}
	}

	m.logger.Info("backfill run complete",
		"checked", report.Checked,
		"imported", report.Imported,
		"skipped", report.Skipped,
		"failed", report.Failed,
	)
	return report, nil
}

func (m *Manager) backfillOneVOD(
	ctx context.Context,
	broadcasterID string,
	video twitch.Video,
	retryArchive *db.Archive,
	progressFn func(current, total int, msg string),
) (uuid.UUID, error) {
	reportProgress := func(current, total int, msg string) {
		if progressFn != nil {
			progressFn(current, total, msg)
		}
	}

	m.logger.Info("backfill: starting VOD import",
		"twitch_vod_id", video.ID,
		"title", video.Title,
		"duration", video.Duration,
	)
	reportProgress(0, 1, fmt.Sprintf("Fetching 1080p60 playlist for VOD %s", video.ID))

	// 1. Acquire VOD playback token & Usher master playlist; strictly assert >=1080p chunked source.
	tok, err := m.gql.GetVODPlaybackToken(ctx, video.ID)
	if err != nil {
		return uuid.Nil, fmt.Errorf("ingest: get VOD playback token for %s: %w", video.ID, err)
	}

	masterURL := twitch.VODMasterPlaylistURL(video.ID, tok)
	masterCtx, cancelMaster := context.WithTimeout(ctx, playlistFetchTimeout)
	masterBody, statusCode, err := fetchPlaylist(masterCtx, m.httpClient, masterURL)
	cancelMaster()
	if err != nil {
		return uuid.Nil, fmt.Errorf("ingest: fetch VOD master playlist for %s: %w", video.ID, err)
	}
	if statusCode != http.StatusOK {
		return uuid.Nil, &httpStatusError{URL: masterURL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	variants, err := twitch.ParseMasterPlaylist(masterBody)
	if err != nil {
		return uuid.Nil, fmt.Errorf("ingest: parse VOD master playlist for %s: %w", video.ID, err)
	}

	minHeight := m.cfg.TwitchMinSourceHeight
	if minHeight < 1080 {
		minHeight = 1080
	}
	variant, err := twitch.SelectSourceVariant(variants, minHeight)
	if err != nil {
		m.logger.Error("backfill: REFUSING VOD without >=1080p chunked source variant",
			"twitch_vod_id", video.ID,
			"min_height", minHeight,
			"err", err,
		)
		return uuid.Nil, err
	}
	if variant.Width < minSourceWidth {
		return uuid.Nil, fmt.Errorf("%w: VOD %s chunked source width %d < %d (%dx%d)",
			twitch.ErrNo1080pSource, video.ID, variant.Width, minSourceWidth, variant.Width, variant.Height)
	}

	// 2. Fetch and parse the VOD media playlist.
	mediaCtx, cancelMedia := context.WithTimeout(ctx, playlistFetchTimeout)
	mediaBody, statusCode, err := fetchPlaylist(mediaCtx, m.httpClient, variant.URL)
	cancelMedia()
	if err != nil {
		return uuid.Nil, fmt.Errorf("ingest: fetch VOD media playlist for %s: %w", video.ID, err)
	}
	if statusCode != http.StatusOK {
		return uuid.Nil, &httpStatusError{URL: variant.URL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	pl, err := twitch.ParseMediaPlaylist(mediaBody, variant.URL)
	if err != nil {
		return uuid.Nil, fmt.Errorf("ingest: parse VOD media playlist for %s: %w", video.ID, err)
	}

	segments := make([]twitch.Segment, 0, len(pl.Segments))
	for _, seg := range pl.Segments {
		if seg.IsAd {
			continue
		}
		segments = append(segments, seg)
	}
	if len(segments) == 0 {
		return uuid.Nil, fmt.Errorf("ingest: VOD %s media playlist has 0 playable segments", video.ID)
	}

	// Hard guard against Twitch 30-second anti-bot/slate playlists: never silently import a truncated VOD.
	var playlistDurMS int64
	for _, seg := range segments {
		playlistDurMS += seg.DurationMS
	}
	if video.DurationMS >= 60_000 && playlistDurMS < (video.DurationMS*80)/100 {
		return uuid.Nil, fmt.Errorf(
			"ingest: REFUSING truncated/slate VOD playlist for %s: playlist duration %dms < 80%% of Helix duration %dms (segments=%d)",
			video.ID, playlistDurMS, video.DurationMS, len(segments),
		)
	}

	// 3. Reconcile Helix muted_segments with playlist -muted.ts detection.
	mergedMuted := mergeMutedSegments(video.MutedSegments, segments)

	// 4. Allocate/reuse archive row WITHOUT using status='recording' so idx_archives_single_active_recording
	// never conflicts even if a live stream starts during backfill.
	fps := sanitizeFPS(variant.FrameRate)
	startedAt := video.CreatedAt.UTC()
	if startedAt.IsZero() {
		startedAt = time.Now().UTC()
	}

	var archive *db.Archive
	if retryArchive != nil {
		archive = retryArchive
		_ = m.db.UpdateArchiveVODLink(ctx, archive.ID, video.ID, mergedMuted)
		_ = m.db.MarkArchiveFailed(ctx, archive.ID, "vod backfill in progress")
	} else {
		vodIDCopy := video.ID
		created, err := m.db.CreateArchive(ctx, db.CreateArchiveParams{
			TwitchVODID:   &vodIDCopy,
			Source:        db.SourceVODBackfill,
			Status:        db.StatusFailed,
			ActiveCodec:   db.CodecH264,
			Title:         video.Title,
			Width:         variant.Width,
			Height:        variant.Height,
			FPS:           fps,
			StartedAt:     startedAt,
			MutedSegments: mergedMuted,
		})
		if err != nil {
			return uuid.Nil, fmt.Errorf("ingest: create backfill archive row for VOD %s: %w", video.ID, err)
		}
		archive = created
		_ = m.db.MarkArchiveFailed(ctx, archive.ID, "vod backfill in progress")
	}

	failArchive := func(cause error) (uuid.UUID, error) {
		msg := cause.Error()
		if len(msg) > maxBackfillErrLen {
			msg = msg[:maxBackfillErrLen]
		}
		markCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = m.db.MarkArchiveFailed(markCtx, archive.ID, msg)
		cancel()
		return uuid.Nil, cause
	}

	// 5. Download all .ts segments concurrently via bounded worker pool directly to MinIO (zero disk staging).
	reportProgress(0, len(segments), fmt.Sprintf("Downloading VOD %s segments (0/%d)", video.ID, len(segments)))
	segBytes, err := m.downloadVODSegmentsToMinIO(ctx, archive.ID, segments, func(done, total int) {
		reportProgress(done, total, fmt.Sprintf("Downloading VOD %s segments (%d/%d)", video.ID, done, total))
	})
	if err != nil {
		return failArchive(fmt.Errorf("ingest: download VOD %s segments: %w", video.ID, err))
	}

	// 6. Build SegmentIndex, upload finalized VOD playlist.m3u8 and segments.json.
	entries := make([]storage.SegmentEntry, len(segments))
	var cursorMS int64
	var totalBytes int64
	for i, seg := range segments {
		durMS := seg.DurationMS
		if durMS < 0 {
			durMS = 0
		}
		pdtStr := ""
		if !seg.ProgramDate.IsZero() {
			pdtStr = seg.ProgramDate.UTC().Format(time.RFC3339Nano)
		}
		muted := seg.Muted || overlapsMutedRange(cursorMS, cursorMS+durMS, mergedMuted)
		entries[i] = storage.SegmentEntry{
			Seq:           i,
			Key:           h264SegmentKey(archive.ID, i),
			StartMS:       cursorMS,
			DurationMS:    durMS,
			Bytes:         segBytes[i],
			Discontinuity: seg.Discontinuity,
			Muted:         muted,
			PDT:           pdtStr,
		}
		cursorMS += durMS
		totalBytes += segBytes[i]
	}

	segIdx := &storage.SegmentIndex{
		Version:         storage.SegmentIndexVersion,
		ArchiveID:       archive.ID.String(),
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           variant.Width,
		Height:          variant.Height,
		FPS:             fps,
		TotalDurationMS: cursorMS,
		Segments:        entries,
	}

	hlsKey := h264PlaylistKey(archive.ID)
	segIdxKey := h264SegmentIndexKey(archive.ID)

	m3u8 := RenderHLSPlaylist(segIdx, true)
	if err := m.store.PutBytes(ctx, hlsKey, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return failArchive(fmt.Errorf("ingest: upload VOD %s playlist: %w", video.ID, err))
	}
	if err := m.store.PutSegmentIndex(ctx, segIdxKey, segIdx); err != nil {
		return failArchive(fmt.Errorf("ingest: upload VOD %s segments.json: %w", video.ID, err))
	}

	// 7. Fetch chapters via GQL, cache game metadata, and persist archive_chapters.
	reportProgress(len(segments), len(segments), fmt.Sprintf("Importing chapters for VOD %s", video.ID))
	if err := m.importVODChapters(ctx, archive.ID, video, cursorMS); err != nil {
		if ctx.Err() != nil {
			return failArchive(ctx.Err())
		}
		m.logger.Warn("backfill: chapter import failed; continuing",
			"archive_id", archive.ID,
			"twitch_vod_id", video.ID,
			"err", err,
		)
	}

	// 8. Import historical VOD chat replay via JustLog (raw IRCv3 logs with full tags).
	reportProgress(len(segments), len(segments), fmt.Sprintf("Importing JustLog chat for VOD %s", video.ID))
	endedAt := startedAt.Add(time.Duration(cursorMS) * time.Millisecond)
	chatChunks := 0
	importer := chat.NewVODImporter(m.cfg, m.db, m.store, m.emoteMirror, m.logger)
	if _, chunks, chatErr := importer.ImportFromJustLog(ctx, archive.ID, m.cfg.TwitchChannelLogin, broadcasterID, startedAt, endedAt, m.cfg.JustLogBaseURL); chatErr != nil {
		if ctx.Err() != nil {
			return failArchive(ctx.Err())
		}
		m.logger.Warn("backfill: JustLog VOD chat import failed; finalizing video without chat replay",
			"archive_id", archive.ID,
			"twitch_vod_id", video.ID,
			"justlog_url", m.cfg.JustLogBaseURL,
			"err", chatErr,
		)
	} else {
		chatChunks = chunks
	}

	// 9. Atomically transition archive to status='recorded' and enqueue transcode job when enabled.
	useDAG := m.jobSvc.Load() != nil
	skipTranscode := !m.cfg.TranscodeEnabled || useDAG
	if _, err := m.db.FinalizeRecording(ctx, db.FinalizeRecordingParams{
		ArchiveID:       archive.ID,
		EndedAt:         endedAt,
		DurationMS:      cursorMS,
		SourceSizeBytes: totalBytes,
		HLSH264Key:      hlsKey,
		SegmentIndexKey: segIdxKey,
		ChatChunkCount:  chatChunks,
		TranscodePreset: m.cfg.SVTAV1Preset,
		SkipTranscode:   skipTranscode,
	}); err != nil {
		return failArchive(fmt.Errorf("ingest: finalize backfilled archive %s: %w", archive.ID, err))
	}

	m.logger.Info("backfill: completed VOD import",
		"archive_id", archive.ID,
		"twitch_vod_id", video.ID,
		"segments", len(entries),
		"duration_ms", cursorMS,
		"source_size_bytes", totalBytes,
		"chat_chunks", chatChunks,
		"muted_ranges", len(mergedMuted),
		"transcode_enqueued", !skipTranscode,
	)

	m.publishArchiveUpdated(archive.ID, map[string]any{
		"status":        db.StatusRecorded,
		"twitch_vod_id": video.ID,
		"duration_ms":   cursorMS,
		"reason":        "vod_backfilled",
	})

	if !useDAG && m.onRecorded != nil {
		m.onRecorded(archive.ID)
	}
	return archive.ID, nil
}

func (m *Manager) downloadVODSegmentsToMinIO(
	ctx context.Context,
	archiveID uuid.UUID,
	segments []twitch.Segment,
	onProgress func(done, total int),
) ([]int64, error) {
	concurrency := m.cfg.BackfillConcurrency
	if concurrency <= 0 {
		concurrency = defaultBackfillConcurrency
	}
	if concurrency > len(segments) {
		concurrency = len(segments)
	}

	type segJob struct {
		index int
		url   string
	}

	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	jobsCh := make(chan segJob, concurrency*2)
	segBytes := make([]int64, len(segments))

	var (
		errOnce  sync.Once
		firstErr error
		wg       sync.WaitGroup
		doneCnt  atomic.Int64
	)
	recordErr := func(err error) {
		errOnce.Do(func() {
			firstErr = err
			cancel()
		})
	}

	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobsCh {
				if workCtx.Err() != nil {
					return
				}

				segCtx, cancelSeg := context.WithTimeout(workCtx, backfillSegmentTimeout)
				data, err := downloadSegmentWithRetry(segCtx, m.httpClient, job.url, maxSegmentBytes, segmentDownloadAttempts)
				if err != nil {
					cancelSeg()
					recordErr(fmt.Errorf("segment %d (%s): %w", job.index, job.url, err))
					return
				}

				key := h264SegmentKey(archiveID, job.index)
				if err := m.putBytesWithRetry(segCtx, key, data, "video/mp2t"); err != nil {
					cancelSeg()
					recordErr(fmt.Errorf("upload segment %d (%s): %w", job.index, key, err))
					return
				}
				cancelSeg()

				segBytes[job.index] = int64(len(data))
				done := int(doneCnt.Add(1))
				if onProgress != nil {
					onProgress(done, len(segments))
				}
			}
		}()
	}

enqueueLoop:
	for i, seg := range segments {
		select {
		case <-workCtx.Done():
			break enqueueLoop
		case jobsCh <- segJob{index: i, url: seg.URL}:
		}
	}
	close(jobsCh)
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return segBytes, nil
}

func (m *Manager) putBytesWithRetry(ctx context.Context, key string, data []byte, contentType string) error {
	var lastErr error
	for attempt := 0; attempt < segmentDownloadAttempts; attempt++ {
		if err := m.store.PutBytes(ctx, key, data, contentType, ""); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt+1 < segmentDownloadAttempts {
			if !sleepContext(ctx, segmentRetryBaseWait<<attempt) {
				return ctx.Err()
			}
		}
	}
	return lastErr
}

func (m *Manager) importVODChapters(ctx context.Context, archiveID uuid.UUID, video twitch.Video, totalDurationMS int64) error {
	vodChapters, err := m.gql.GetVODChapters(ctx, video.ID)
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		m.logger.Warn("backfill: GQL GetVODChapters failed; using single fallback chapter",
			"archive_id", archiveID,
			"twitch_vod_id", video.ID,
			"err", err,
		)
		vodChapters = nil
	}

	if len(vodChapters) == 0 {
		fallback := []db.ArchiveChapter{
			{
				ArchiveID:  archiveID,
				OffsetMS:   0,
				DurationMS: totalDurationMS,
				Title:      video.Title,
			},
		}
		return m.db.ReplaceArchiveChapters(ctx, archiveID, fallback)
	}

	// Cache all referenced games in PostgreSQL via Helix GetGames.
	gameIDs := make([]string, 0, len(vodChapters))
	for _, ch := range vodChapters {
		if id := strings.TrimSpace(ch.GameID); id != "" {
			gameIDs = append(gameIDs, id)
		}
	}
	gameMap := make(map[string]twitch.Game)
	if len(gameIDs) > 0 {
		if games, gErr := m.helix.GetGames(ctx, gameIDs); gErr == nil {
			for _, g := range games {
				gameMap[g.ID] = g
				_ = m.db.UpsertGame(ctx, db.Game{
					GameID:    g.ID,
					Name:      g.Name,
					BoxArtURL: g.BoxArtURL,
					IGDBID:    g.IGDBID,
				})
			}
		} else if ctx.Err() == nil {
			m.logger.Warn("backfill: helix GetGames failed while caching chapters",
				"archive_id", archiveID,
				"err", gErr,
			)
		}
	}

	sort.SliceStable(vodChapters, func(i, j int) bool {
		return vodChapters[i].OffsetMS < vodChapters[j].OffsetMS
	})

	chapters := make([]db.ArchiveChapter, 0, len(vodChapters))
	for _, ch := range vodChapters {
		offsetMS := ch.OffsetMS
		if offsetMS < 0 {
			offsetMS = 0
		}
		gameName := strings.TrimSpace(ch.GameName)
		boxArt := strings.TrimSpace(ch.BoxArtURL)
		if g, ok := gameMap[ch.GameID]; ok {
			if gameName == "" {
				gameName = g.Name
			}
			if boxArt == "" {
				boxArt = g.BoxArtURL
			}
		}
		title := strings.TrimSpace(ch.Description)
		if title == "" {
			title = video.Title
		}
		durMS := ch.DurationMS
		if durMS < 0 {
			durMS = 0
		}

		// Deduplicate chapters sharing the exact same offset_ms (DB UNIQUE constraint).
		if n := len(chapters); n > 0 && chapters[n-1].OffsetMS == offsetMS {
			chapters[n-1].GameID = ch.GameID
			chapters[n-1].GameName = gameName
			chapters[n-1].Title = title
			chapters[n-1].BoxArtURL = boxArt
			if durMS > 0 {
				chapters[n-1].DurationMS = durMS
			}
			continue
		}

		chapters = append(chapters, db.ArchiveChapter{
			ArchiveID:  archiveID,
			OffsetMS:   offsetMS,
			DurationMS: durMS,
			GameID:     ch.GameID,
			GameName:   gameName,
			Title:      title,
			BoxArtURL:  boxArt,
		})
	}

	// Fill any zero durations using the next chapter's offset or total VOD duration.
	for i := range chapters {
		if chapters[i].DurationMS > 0 {
			continue
		}
		var endMS int64
		if i+1 < len(chapters) {
			endMS = chapters[i+1].OffsetMS
		} else {
			endMS = totalDurationMS
		}
		if endMS > chapters[i].OffsetMS {
			chapters[i].DurationMS = endMS - chapters[i].OffsetMS
		}
	}

	return m.db.ReplaceArchiveChapters(ctx, archiveID, chapters)
}

type timeInterval struct {
	start int64
	end   int64
}

// mergeMutedSegments combines Helix API MutedRange intervals with muted segments
// detected in the HLS media playlist (-muted.ts / -muted.m4s), sorting and coalescing
// any overlapping or adjacent ranges into canonical db.MutedSegment entries.
func mergeMutedSegments(helixMuted []twitch.MutedRange, segments []twitch.Segment) []db.MutedSegment {
	var intervals []timeInterval

	for _, r := range helixMuted {
		if r.DurationMS <= 0 {
			continue
		}
		start := r.OffsetMS
		if start < 0 {
			start = 0
		}
		intervals = append(intervals, timeInterval{
			start: start,
			end:   start + r.DurationMS,
		})
	}

	var cursorMS int64
	for _, seg := range segments {
		durMS := seg.DurationMS
		if durMS < 0 {
			durMS = 0
		}
		if seg.Muted && durMS > 0 {
			intervals = append(intervals, timeInterval{
				start: cursorMS,
				end:   cursorMS + durMS,
			})
		}
		cursorMS += durMS
	}

	if len(intervals) == 0 {
		return []db.MutedSegment{}
	}

	sort.Slice(intervals, func(i, j int) bool {
		if intervals[i].start != intervals[j].start {
			return intervals[i].start < intervals[j].start
		}
		return intervals[i].end < intervals[j].end
	})

	merged := make([]timeInterval, 0, len(intervals))
	cur := intervals[0]
	for _, next := range intervals[1:] {
		if next.start <= cur.end {
			if next.end > cur.end {
				cur.end = next.end
			}
			continue
		}
		merged = append(merged, cur)
		cur = next
	}
	merged = append(merged, cur)

	out := make([]db.MutedSegment, len(merged))
	for i, iv := range merged {
		out[i] = db.MutedSegment{
			OffsetMS:   iv.start,
			DurationMS: iv.end - iv.start,
		}
	}
	return out
}

func overlapsMutedRange(startMS, endMS int64, muted []db.MutedSegment) bool {
	if endMS <= startMS {
		return false
	}
	for _, m := range muted {
		mEnd := m.OffsetMS + m.DurationMS
		if m.OffsetMS < endMS && mEnd > startMS {
			return true
		}
	}
	return false
}

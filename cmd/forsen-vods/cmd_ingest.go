package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/ingest"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

func parseBackfillDateFlag(raw string) (time.Time, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, nil
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02"} {
		if t, err := time.Parse(layout, s); err == nil {
			return t.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("invalid date %q (expected YYYY-MM-DD or RFC3339)", raw)
}

func runBackfill(args []string) error {
	fs := flag.NewFlagSet("backfill", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	source := fs.String("source", ingest.TwitchSourceName, "VOD source name (twitch, archive_org, archive_org_hls, archive_org_ts)")
	vodID := fs.String("vod-id", "", "Specific VOD ID or external source ID to backfill (alias for --id)")
	idFlag := fs.String("id", "", "Specific external source ID or Twitch VOD ID to backfill (optional)")
	fromStr := fs.String("from", "", "Inclusive UTC start date filter (YYYY-MM-DD or RFC3339)")
	toStr := fs.String("to", "", "Exclusive UTC end date filter (YYYY-MM-DD or RFC3339)")
	limit := fs.Int("limit", 20, "Maximum number of new VODs to import when --id/--vod-id is empty")
	oldestFirst := fs.Bool("oldest-first", false, "Process candidates chronologically oldest-first instead of newest-first")
	dryRun := fs.Bool("dry-run", false, "Discover, enrich, and deduplicate candidates without writing to DB or MinIO")
	enqueue := fs.Bool("enqueue", false, "Enqueue generate_sprites -> transcode_av1 and extract_links DAG batches for imported archives")
	queueDAG := fs.Bool("queue", false, "Enqueue a per-VOD backfill DAG batch into PostgreSQL for the running daemon instead of downloading inline")
	maxPendingH264 := fs.Int("max-pending-h264", 0, "Stop importing once pending H.264 archives reach this cap (0 = disabled)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	targetID := strings.TrimSpace(*idFlag)
	if targetID == "" {
		targetID = strings.TrimSpace(*vodID)
	}
	fromTime, err := parseBackfillDateFlag(*fromStr)
	if err != nil {
		return fmt.Errorf("backfill: --from: %w", err)
	}
	toTime, err := parseBackfillDateFlag(*toStr)
	if err != nil {
		return fmt.Errorf("backfill: --to: %w", err)
	}

	cfg, err := config.LoadForMode(config.ModeBackfill)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "backfill", cfg, !*dryRun)
	if err != nil {
		return err
	}
	defer store.Close()

	twitchHTTP, helixClient, gqlClient, err := newTwitchClients("backfill", cfg, false)
	if err != nil {
		return err
	}
	archiveOrgHTTP, err := newArchiveOrgHTTPClient("backfill", cfg, logger)
	if err != nil {
		return err
	}

	var quota *storage.QuotaGuard
	if !*dryRun {
		quota, err = storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
		if err != nil {
			return fmt.Errorf("backfill: init scratch quota guard: %w", err)
		}
	}

	var jobSvc *jobs.Service
	if (*enqueue || *queueDAG) && !*dryRun {
		jobSvc = jobs.NewService(jobs.NewPGRepo(store), nil)
	}

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	ingestDeps := ingest.ManagerDeps{
		Config:           cfg,
		DB:               store,
		Store:            minioClient,
		Quota:            quota,
		Helix:            helixClient,
		GQL:              gqlClient,
		EmoteMirror:      emoteMirror,
		HTTPClient:       twitchHTTP,
		DirectHTTPClient: archiveOrgHTTP,
		JobService:       jobSvc,
		Logger:           logger,
	}
	closeTwitchTracker, _ := attachTwitchTracker(cfg, logger, &ingestDeps)
	defer closeTwitchTracker()
	ingestMgr := ingest.NewManager(ingestDeps)

	if *queueDAG {
		if *dryRun {
			return fmt.Errorf("backfill: --queue cannot be combined with --dry-run")
		}
		payload := ingest.BackfillVODPayload{
			Source:         *source,
			VODID:          targetID,
			Limit:          *limit,
			SortAsc:        *oldestFirst,
			MaxPendingH264: *maxPendingH264,
			CreatedBy:      "cli",
		}
		if !fromTime.IsZero() {
			t := fromTime
			payload.From = &t
		}
		if !toTime.IsZero() {
			t := toTime
			payload.To = &t
		}
		batch, qErr := ingestMgr.EnqueueBackfillSourceBatch(ctx, payload)
		if qErr != nil {
			return fmt.Errorf("backfill: enqueue DAG batch: %w", qErr)
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{
			"batch_id": batch.ID,
			"name":     batch.Name,
			"source":   payload.Source,
		})
	}

	var onImported func(ctx context.Context, archiveID uuid.UUID)
	if *enqueue && !*dryRun && jobSvc != nil {
		onImported = func(cbCtx context.Context, archiveID uuid.UUID) {
			batch, bErr := ingestMgr.EnqueueBackfillPostProcessBatch(cbCtx, archiveID, "cli")
			if bErr != nil {
				logger.Error("backfill: failed to enqueue post-process DAG batch", "archive_id", archiveID, "err", bErr)
				return
			}
			if batch != nil {
				logger.Info("backfill: enqueued post-process DAG batch", "archive_id", archiveID, "batch_id", batch.ID)
			}
		}
	}

	report, err := ingestMgr.BackfillSource(ctx, ingest.BackfillOptions{
		Source:         *source,
		ID:             targetID,
		From:           fromTime,
		To:             toTime,
		Limit:          *limit,
		SortAsc:        *oldestFirst,
		DryRun:         *dryRun,
		MaxPendingH264: *maxPendingH264,
		OnImported:     onImported,
	}, func(cur, total int, msg string) {
		if total <= 1 || cur == 0 || cur == total || cur%100 == 0 {
			logger.Info("backfill progress", "current", cur, "total", total, "message", msg)
		}
	})

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if encErr := enc.Encode(report); encErr != nil {
		logger.Warn("failed to write backfill JSON report", "err", encErr)
	}

	logger.Info("backfill finished",
		"source", report.Source,
		"dry_run", report.DryRun,
		"checked", report.Checked,
		"imported", report.Imported,
		"skipped", report.Skipped,
		"failed", report.Failed,
		"imported_ids", report.ImportedIDs,
	)
	if err != nil {
		return fmt.Errorf("backfill: %w", err)
	}
	return nil
}

func runBackfillChapters(args []string) error {
	fs := flag.NewFlagSet("backfill-chapters", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	archiveIDStr := fs.String("archive-id", "", "Specific archive UUID to backfill (optional; scans archives missing chapter data if omitted)")
	limit := fs.Int("limit", 0, "Maximum number of archives to process when --archive-id is omitted (0 = all)")
	force := fs.Bool("force", false, "Overwrite existing chapters even when the archive already has chapter data")
	dryRun := fs.Bool("dry-run", false, "Fetch and report planned chapter updates without writing to PostgreSQL")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var targetID uuid.UUID
	if raw := strings.TrimSpace(*archiveIDStr); raw != "" {
		parsed, err := uuid.Parse(raw)
		if err != nil {
			return fmt.Errorf("backfill-chapters: invalid --archive-id: %w", err)
		}
		targetID = parsed
	}

	cfg, err := config.LoadForMode(config.ModeBackfill)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, _, err := openDBAndStorage(ctx, "backfill-chapters", cfg, false)
	if err != nil {
		return err
	}
	defer store.Close()

	_, helixClient, _, err := newTwitchClients("backfill-chapters", cfg, false)
	if err != nil {
		return err
	}

	jobSvc := jobs.NewService(jobs.NewPGRepo(store), nil)
	ingestDeps := ingest.ManagerDeps{
		Config:     cfg,
		DB:         store,
		Helix:      helixClient,
		JobService: jobSvc,
		Logger:     logger,
	}
	closeTwitchTracker, trackerEnabled := attachTwitchTracker(cfg, logger, &ingestDeps)
	if !trackerEnabled {
		return fmt.Errorf("backfill-chapters: TWITCHTRACKER_ENABLED is disabled")
	}
	defer closeTwitchTracker()
	mgr := ingest.NewManager(ingestDeps)

	started := time.Now()
	report, runErr := mgr.BackfillMissingChapters(ctx, ingest.ChapterBackfillOptions{
		ArchiveID: targetID,
		Limit:     *limit,
		Force:     *force,
		DryRun:    *dryRun,
	})
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if encErr := enc.Encode(report); encErr != nil {
		logger.Warn("failed to write chapters report JSON", "err", encErr)
	}
	logger.Info("backfill-chapters finished",
		"dry_run", report.DryRun,
		"checked", report.Checked,
		"updated", report.Updated,
		"planned", report.Planned,
		"skipped", report.Skipped,
		"failed", report.Failed,
		"elapsed", time.Since(started).Round(time.Second),
	)
	if runErr != nil {
		return fmt.Errorf("backfill-chapters: %w", runErr)
	}
	if report.Failed > 0 {
		return fmt.Errorf("backfill-chapters: %d archive(s) failed", report.Failed)
	}
	return nil
}

func runSyncCatalog(args []string) error {
	fs := flag.NewFlagSet("sync-catalog", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	source := fs.String("source", ingest.ArchiveOrgCompositeSourceName, "VOD source name (archive_org, archive_org_hls, archive_org_ts, twitch)")
	fromStr := fs.String("from", "", "Inclusive UTC start date filter (YYYY-MM-DD or RFC3339)")
	toStr := fs.String("to", "", "Exclusive UTC end date filter (YYYY-MM-DD or RFC3339)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	fromTime, err := parseBackfillDateFlag(*fromStr)
	if err != nil {
		return fmt.Errorf("sync-catalog: --from: %w", err)
	}
	toTime, err := parseBackfillDateFlag(*toStr)
	if err != nil {
		return fmt.Errorf("sync-catalog: --to: %w", err)
	}

	cfg, err := config.LoadForMode(config.ModeBackfill)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, _, err := openDBAndStorage(ctx, "sync-catalog", cfg, false)
	if err != nil {
		return err
	}
	defer store.Close()

	twitchHTTP, helixClient, gqlClient, err := newTwitchClients("sync-catalog", cfg, false)
	if err != nil {
		return err
	}
	archiveOrgHTTP, err := newArchiveOrgHTTPClient("sync-catalog", cfg, logger)
	if err != nil {
		return err
	}

	ingestMgr := ingest.NewManager(ingest.ManagerDeps{
		Config:           cfg,
		DB:               store,
		Helix:            helixClient,
		GQL:              gqlClient,
		HTTPClient:       twitchHTTP,
		DirectHTTPClient: archiveOrgHTTP,
		Logger:           logger,
	})

	rep, err := ingestMgr.SyncVODCatalog(ctx, ingest.SyncCatalogOptions{
		Source: *source,
		From:   fromTime,
		To:     toTime,
	}, func(cur, total int, msg string) {
		logger.Info("sync-catalog progress", "current", cur, "total", total, "message", msg)
	})
	if err != nil {
		return fmt.Errorf("sync-catalog: %w", err)
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	_ = enc.Encode(rep)
	return nil
}

func runStitch(args []string) error {
	fs := flag.NewFlagSet("stitch", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	archiveIDStr := fs.String("archive-id", "", "Archive UUID to detect and stitch missing VOD gaps for (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	archiveID, err := uuid.Parse(strings.TrimSpace(*archiveIDStr))
	if err != nil {
		return fmt.Errorf("stitch: invalid --archive-id: %w", err)
	}

	cfg, err := config.LoadForMode(config.ModeBackfill)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "stitch", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	twitchHTTP, helixClient, gqlClient, err := newTwitchClients("stitch", cfg, false)
	if err != nil {
		return err
	}

	quota, err := storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
	if err != nil {
		return fmt.Errorf("stitch: init scratch quota guard: %w", err)
	}

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	ingestMgr := ingest.NewManager(ingest.ManagerDeps{
		Config:      cfg,
		DB:          store,
		Store:       minioClient,
		Quota:       quota,
		Helix:       helixClient,
		GQL:         gqlClient,
		EmoteMirror: emoteMirror,
		HTTPClient:  twitchHTTP,
		Logger:      logger,
	})

	res, err := ingestMgr.StitchArchiveGaps(ctx, archiveID, func(cur, total int, msg string) {
		logger.Info("stitch progress", "archive_id", archiveID, "current", cur, "total", total, "message", msg)
	})
	if res != nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
	}
	if err != nil {
		return fmt.Errorf("stitch: %w", err)
	}
	logger.Info("stitch completed",
		"archive_id", res.ArchiveID,
		"twitch_vod_id", res.TwitchVODID,
		"gaps_found", res.GapsFound,
		"gaps_stitched", res.GapsStitched,
		"segments_added", res.SegmentsAdded,
		"prefix_shift_ms", res.PrefixShiftMS,
		"new_duration_ms", res.NewDurationMS,
	)
	return nil
}

func runExtractLinks(args []string) error {
	fs := flag.NewFlagSet("extract-links", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	archiveIDStr := fs.String("archive-id", "", "Archive UUID to extract reacted YouTube links from (required)")
	fullVOD := fs.Bool("full-vod", false, "Scan the entire VOD instead of only Just Chatting chapters")
	if err := fs.Parse(args); err != nil {
		return err
	}
	archiveID, err := uuid.Parse(strings.TrimSpace(*archiveIDStr))
	if err != nil {
		return fmt.Errorf("extract-links: invalid --archive-id: %w", err)
	}

	cfg, err := config.LoadForMode(config.ModeExtractLinks)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "extract-links", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	quota, err := storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
	if err != nil {
		return fmt.Errorf("extract-links: init scratch quota guard: %w", err)
	}

	ext := links.NewExtractor(links.ExtractorDeps{
		Config:  cfg,
		Store:   store,
		Storage: minioClient,
		Quota:   quota,
		Logger:  logger,
	})
	res, err := ext.ExtractArchiveLinks(ctx, archiveID, *fullVOD, func(cur, total int, msg string) {
		logger.Info("extract-links progress", "archive_id", archiveID, "current", cur, "total", total, "message", msg)
	})
	if res != nil {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(res)
	}
	if err != nil {
		return fmt.Errorf("extract-links: %w", err)
	}
	return nil
}

func runImportChat(args []string) error {
	fs := flag.NewFlagSet("import-chat", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	archiveIDStr := fs.String("archive-id", "", "Archive UUID to import JustLog chat for (required)")
	syncArchiveTimeline := fs.Bool("sync-archive-timeline", false, "Resolve piecewise ID3v2.4 TDEN gap timeline from matching Archive.org HLS stream")
	if err := fs.Parse(args); err != nil {
		return err
	}
	archiveID, err := uuid.Parse(strings.TrimSpace(*archiveIDStr))
	if err != nil {
		return fmt.Errorf("import-chat: invalid --archive-id: %w", err)
	}

	cfg, err := config.LoadForMode(config.ModeBackfill)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "import-chat", cfg, false)
	if err != nil {
		return err
	}
	defer store.Close()

	archive, err := store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return fmt.Errorf("import-chat: load archive %s: %w", archiveID, err)
	}
	endedAt := archive.StartedAt.Add(time.Duration(archive.DurationMS) * time.Millisecond)
	if archive.DurationMS <= 0 && archive.EndedAt != nil && archive.EndedAt.After(archive.StartedAt) {
		endedAt = *archive.EndedAt
	}

	var timeline *chat.Timeline
	if *syncArchiveTimeline {
		extID, matchErr := ingest.FindArchiveOrgHLSMatch(ctx, store, archive)
		if matchErr != nil {
			return fmt.Errorf("import-chat: find archive.org HLS match: %w", matchErr)
		}
		if extID == "" {
			return fmt.Errorf("import-chat: no matching archive_org_hls entry found for archive %s", archive.ID)
		}
		archiveOrgHTTP, err := newArchiveOrgHTTPClient("import-chat", cfg, logger)
		if err != nil {
			return err
		}
		hlsSrc := ingest.NewArchiveOrgHLSSource(ingest.ArchiveOrgHLSSourceConfig{
			HTTPClient:      archiveOrgHTTP,
			FFprobeBin:      cfg.FFprobeBin,
			MinSourceHeight: cfg.TwitchMinSourceHeight,
		})
		tl, tlErr := hlsSrc.ResolveArchiveOrgHLSTimeline(ctx, extID, archive.StartedAt)
		if tlErr != nil {
			return fmt.Errorf("import-chat: resolve Archive.org ID3 timeline for %s: %w", extID, tlErr)
		}
		timeline = tl
		logger.Info("import-chat: resolved piecewise ID3 timeline from Archive.org",
			"archive_id", archive.ID,
			"external_id", extID,
			"spans", len(tl.Spans),
			"start_utc", tl.StartUTC().Format(time.RFC3339),
			"end_utc", tl.EndUTC().Format(time.RFC3339),
		)
	} else {
		if segIdx, sErr := minioClient.GetSegmentIndex(ctx, fmt.Sprintf("archives/%s/h264/segments.json", archive.ID)); sErr == nil && segIdx != nil {
			timeline = chat.BuildTimelineFromSegments(segIdx.Segments)
		}
	}
	if !timeline.Valid() {
		timeline = chat.NewLinearTimeline(archive.StartedAt, endedAt)
	}

	_, helixClient, _, err := newTwitchClients("import-chat", cfg, false)
	if err != nil {
		return err
	}

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	importer := chat.NewVODImporter(cfg, store, minioClient, emoteMirror, logger.With("component", "chat"))
	manifestKey, chunks, err := importer.ImportFromJustLogTimeline(
		ctx,
		archive.ID,
		cfg.TwitchChannelLogin,
		cfg.TwitchBroadcasterID,
		timeline,
		cfg.JustLogBaseURL,
	)
	if err != nil {
		return err
	}
	logger.Info("import-chat complete", "archive_id", archive.ID, "manifest_key", manifestKey, "chunks", chunks, "spans", len(timeline.Spans))
	return nil
}

func runIndexChatUsers(args []string) error {
	fs := flag.NewFlagSet("index-chat-users", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	archiveIDStr := fs.String("archive-id", "", "Specific archive UUID to index (optional; indexes all archives if omitted)")
	force := fs.Bool("force", false, "Rebuild users.idx.gz + users.dat even if already present")
	backfillUIDs := fs.Bool("backfill-uids", false, "Enrich pre-uid chat chunks with Twitch user-ids from JustLog before indexing")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeBackfill)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "index-chat-users", cfg, false)
	if err != nil {
		return err
	}
	defer store.Close()

	var targetArchiveID uuid.UUID
	if rawID := strings.TrimSpace(*archiveIDStr); rawID != "" {
		parsed, parseErr := uuid.Parse(rawID)
		if parseErr != nil {
			return fmt.Errorf("index-chat-users: invalid --archive-id: %w", parseErr)
		}
		targetArchiveID = parsed
	}

	started := time.Now()
	res, err := chat.IndexArchiveUsers(ctx, store, minioClient, chat.IndexArchiveUsersParams{
		ArchiveID:      targetArchiveID,
		Force:          *force,
		BackfillUIDs:   *backfillUIDs,
		JustLogBaseURL: cfg.JustLogBaseURL,
		ChannelLogin:   cfg.TwitchChannelLogin,
		HTTPClient:     &http.Client{Timeout: 60 * time.Second},
		Logger:         logger,
	})
	if err != nil {
		return fmt.Errorf("index-chat-users: %w", err)
	}

	logger.Info("index-chat-users complete",
		"archive_id", targetArchiveID,
		"built", res.Built,
		"skipped", res.Skipped,
		"failed", res.Failed,
		"total_users", res.TotalUsers,
		"total_messages", res.TotalMsgs,
		"total_stamped_uids", res.TotalStamped,
		"total_missing_uids", res.TotalMissing,
		"elapsed", time.Since(started).Round(time.Millisecond),
	)
	if res.Failed > 0 {
		return fmt.Errorf("index-chat-users: %d archive(s) failed", res.Failed)
	}
	return nil
}

func runUnmuteFromArchive(args []string) error {
	fs := flag.NewFlagSet("unmute-from-archive", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	archiveIDStr := fs.String("archive-id", "", "Specific archive UUID to unmute (optional; scans all ready AV1 candidates if omitted)")
	limit := fs.Int("limit", 0, "Maximum number of candidate archives to process when --archive-id is omitted (0 = all)")
	dryRun := fs.Bool("dry-run", false, "Inspect matching Archive.org playlists and print plan without modifying MinIO or DB")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var targetID uuid.UUID
	if raw := strings.TrimSpace(*archiveIDStr); raw != "" {
		parsed, err := uuid.Parse(raw)
		if err != nil {
			return fmt.Errorf("unmute-from-archive: invalid --archive-id: %w", err)
		}
		targetID = parsed
	}

	cfg, err := config.LoadForMode(config.ModeBackfill)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "unmute-from-archive", cfg, false)
	if err != nil {
		return err
	}
	defer store.Close()

	quota, err := storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
	if err != nil {
		return fmt.Errorf("unmute-from-archive: init scratch quota guard: %w", err)
	}

	archiveOrgHTTP, err := newArchiveOrgHTTPClient("unmute-from-archive", cfg, logger)
	if err != nil {
		return err
	}

	aoSource := ingest.NewArchiveOrgHLSSource(ingest.ArchiveOrgHLSSourceConfig{
		HTTPClient:      archiveOrgHTTP,
		Quota:           quota,
		FFprobeBin:      cfg.FFprobeBin,
		MinSourceHeight: cfg.TwitchMinSourceHeight,
	})
	aoTSSource := ingest.NewArchiveOrgTSSource(ingest.ArchiveOrgTSSourceConfig{
		HTTPClient: archiveOrgHTTP,
	})

	unmuter, err := ingest.NewUnmuter(ingest.UnmuteDeps{
		DB:           store,
		Store:        minioClient,
		Quota:        quota,
		ArchiveOrg:   aoSource,
		ArchiveOrgTS: aoTSSource,
		HTTPClient:   archiveOrgHTTP,
		FFmpegBin:    cfg.FFmpegBin,
		FFprobeBin:   cfg.FFprobeBin,
		MinFreeGiB:   cfg.TmpMinFreeGiB,
		Logger:       logger,
	})
	if err != nil {
		return err
	}

	started := time.Now()
	report, runErr := unmuter.Run(ctx, ingest.UnmuteOptions{
		ArchiveID: targetID,
		Limit:     *limit,
		DryRun:    *dryRun,
	})

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if encErr := enc.Encode(report); encErr != nil {
		logger.Warn("failed to write unmute report JSON", "err", encErr)
	}

	logger.Info("unmute-from-archive finished",
		"dry_run", report.DryRun,
		"checked", report.Checked,
		"patched", report.Patched,
		"metadata_updated", report.MetadataUpdated,
		"skipped", report.Skipped,
		"failed", report.Failed,
		"segments_patched", report.SegmentsPatched,
		"recovered_seconds", report.RecoveredSeconds,
		"elapsed", time.Since(started).Round(time.Second),
	)
	if runErr != nil {
		return fmt.Errorf("unmute-from-archive: %w", runErr)
	}
	return nil
}

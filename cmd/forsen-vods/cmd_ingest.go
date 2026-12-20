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
	"github.com/Shiro836/forsen-vods/internal/db"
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

	var quota *storage.QuotaGuard
	if !*dryRun {
		quota, err = storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
		if err != nil {
			return fmt.Errorf("backfill: init scratch quota guard: %w", err)
		}
	}

	var jobSvc *jobs.Service
	if *enqueue && !*dryRun {
		jobSvc = jobs.NewService(jobs.NewPGRepo(store.Pool()), nil)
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
		JobService:  jobSvc,
		Logger:      logger,
	})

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

	ingestMgr := ingest.NewManager(ingest.ManagerDeps{
		Config:     cfg,
		DB:         store,
		Helix:      helixClient,
		GQL:        gqlClient,
		HTTPClient: twitchHTTP,
		Logger:     logger,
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
	if archive.EndedAt != nil && archive.EndedAt.After(archive.StartedAt) {
		endedAt = *archive.EndedAt
	}

	_, helixClient, _, err := newTwitchClients("import-chat", cfg, false)
	if err != nil {
		return err
	}

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	importer := chat.NewVODImporter(cfg, store, minioClient, emoteMirror, logger.With("component", "chat"))
	manifestKey, chunks, err := importer.ImportFromJustLog(
		ctx,
		archive.ID,
		cfg.TwitchChannelLogin,
		cfg.TwitchBroadcasterID,
		archive.StartedAt,
		endedAt,
		cfg.JustLogBaseURL,
	)
	if err != nil {
		return err
	}
	logger.Info("import-chat complete", "archive_id", archive.ID, "manifest_key", manifestKey, "chunks", chunks)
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

	httpClient := &http.Client{Timeout: 60 * time.Second}
	dayCache := make(map[string]*chat.JustLogDayUserIDs)
	getDayMaps := func(arch *db.Archive) ([]*chat.JustLogDayUserIDs, error) {
		startUTC := arch.StartedAt.UTC().Add(-1 * time.Hour)
		endUTC := arch.StartedAt.UTC().Add(time.Duration(arch.DurationMS)*time.Millisecond + time.Hour)
		if arch.EndedAt != nil && arch.EndedAt.After(arch.StartedAt) {
			endUTC = arch.EndedAt.UTC().Add(1 * time.Hour)
		}
		cur := time.Date(startUTC.Year(), startUTC.Month(), startUTC.Day(), 0, 0, 0, 0, time.UTC)
		last := time.Date(endUTC.Year(), endUTC.Month(), endUTC.Day(), 0, 0, 0, 0, time.UTC)
		var maps []*chat.JustLogDayUserIDs
		for !cur.After(last) {
			dayKey := cur.Format("2006-01-02")
			dm, cached := dayCache[dayKey]
			if !cached {
				var fetchErr error
				dm, fetchErr = chat.FetchJustLogDayUserIDs(ctx, httpClient, cfg.JustLogBaseURL, cfg.TwitchChannelLogin, cur)
				if fetchErr != nil {
					return nil, fetchErr
				}
				dayCache[dayKey] = dm
				logger.Info("fetched justlog user-id map for day", "day", dayKey, "msg_ids", len(dm.ByMsgID), "users", len(dm.ByUser))
			}
			maps = append(maps, dm)
			cur = cur.AddDate(0, 0, 1)
		}
		return maps, nil
	}

	indexOne := func(arch *db.Archive) (indexed bool, users int, msgs int, stamped int, missing int, err error) {
		if arch == nil || arch.Status == db.StatusRecording || arch.Status == db.StatusImporting || arch.ChatChunkCount <= 0 {
			return false, 0, 0, 0, 0, nil
		}
		if !*force && !*backfillUIDs {
			exists, exErr := minioClient.Exists(ctx, chat.UserIndexKey(arch.ID))
			if exErr != nil {
				return false, 0, 0, 0, 0, exErr
			}
			if exists {
				return false, 0, 0, 0, 0, nil
			}
		}
		if *backfillUIDs {
			dayMaps, dmErr := getDayMaps(arch)
			if dmErr != nil {
				return false, 0, 0, 0, 0, dmErr
			}
			res, bfErr := chat.BackfillUserIDsAndBuildIndex(ctx, minioClient, arch.ID, arch.ChatChunkCount, dayMaps)
			if bfErr != nil {
				return false, 0, 0, 0, 0, bfErr
			}
			if res.ChunksRewritten > 0 {
				if err := store.UpdateArchiveEmoteManifest(ctx, arch.ID, arch.EmoteManifestKey, arch.ChatChunkCount); err != nil {
					logger.Warn("bump archive updated_at after uid backfill failed", "archive_id", arch.ID, "error", err)
				}
			}
			return true, res.IndexedUsers, res.IndexedMessages, res.StampedUIDs, res.MissingUIDs, nil
		}
		u, m, buildErr := chat.BuildUserIndexFromChunks(ctx, minioClient, arch.ID, arch.ChatChunkCount)
		if buildErr != nil {
			return false, 0, 0, 0, 0, buildErr
		}
		return true, u, m, 0, 0, nil
	}

	started := time.Now()
	if rawID := strings.TrimSpace(*archiveIDStr); rawID != "" {
		archiveID, parseErr := uuid.Parse(rawID)
		if parseErr != nil {
			return fmt.Errorf("index-chat-users: invalid --archive-id: %w", parseErr)
		}
		arch, getErr := store.GetArchiveByID(ctx, archiveID)
		if getErr != nil {
			return fmt.Errorf("index-chat-users: load archive %s: %w", archiveID, getErr)
		}
		indexed, users, msgs, stamped, missing, idxErr := indexOne(arch)
		if idxErr != nil {
			return fmt.Errorf("index-chat-users: %s: %w", archiveID, idxErr)
		}
		logger.Info("index-chat-users complete",
			"archive_id", arch.ID,
			"indexed", indexed,
			"users", users,
			"messages", msgs,
			"stamped_uids", stamped,
			"missing_uids", missing,
			"elapsed", time.Since(started).Round(time.Millisecond),
		)
		return nil
	}

	var built, skipped, failed, totalUsers, totalMsgs, totalStamped, totalMissing int
	for page := 1; ; page++ {
		res, listErr := store.ListArchives(ctx, db.ArchiveFilter{Page: page, PerPage: 100})
		if listErr != nil {
			return fmt.Errorf("index-chat-users: list archives page %d: %w", page, listErr)
		}
		for i := range res.Items {
			arch := &res.Items[i].Archive
			indexed, users, msgs, stamped, missing, idxErr := indexOne(arch)
			if idxErr != nil {
				failed++
				logger.Error("index-chat-users failed for archive", "archive_id", arch.ID, "error", idxErr)
				continue
			}
			if indexed {
				built++
				totalUsers += users
				totalMsgs += msgs
				totalStamped += stamped
				totalMissing += missing
				logger.Info("indexed archive chat users",
					"archive_id", arch.ID,
					"chunks", arch.ChatChunkCount,
					"users", users,
					"messages", msgs,
					"stamped_uids", stamped,
					"missing_uids", missing,
				)
			} else {
				skipped++
			}
		}
		if page >= res.TotalPages || len(res.Items) == 0 {
			break
		}
	}

	logger.Info("index-chat-users batch complete",
		"built", built,
		"skipped", skipped,
		"failed", failed,
		"total_users", totalUsers,
		"total_messages", totalMsgs,
		"total_stamped_uids", totalStamped,
		"total_missing_uids", totalMissing,
		"elapsed", time.Since(started).Round(time.Millisecond),
	)
	if failed > 0 {
		return fmt.Errorf("index-chat-users: %d archive(s) failed", failed)
	}
	return nil
}

package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/ingest"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

func runBackfill(args []string) error {
	fs := flag.NewFlagSet("backfill", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	vodID := fs.String("vod-id", "", "Specific Twitch VOD ID to backfill (optional)")
	limit := fs.Int("limit", 20, "Maximum number of recent archive VODs to scan when --vod-id is empty")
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

	store, minioClient, err := openDBAndStorage(ctx, "backfill", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	twitchHTTP, helixClient, gqlClient, err := newTwitchClients("backfill", cfg, false)
	if err != nil {
		return err
	}

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	ingestMgr := ingest.NewManager(ingest.ManagerDeps{
		Config:      cfg,
		DB:          store,
		Store:       minioClient,
		Helix:       helixClient,
		GQL:         gqlClient,
		EmoteMirror: emoteMirror,
		HTTPClient:  twitchHTTP,
		Logger:      logger,
	})

	report, err := ingestMgr.Backfill(ctx, *vodID, *limit)
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if encErr := enc.Encode(report); encErr != nil {
		logger.Warn("failed to write backfill JSON report", "err", encErr)
	}

	logger.Info("backfill finished",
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

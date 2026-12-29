package main

import (
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/linkle"
)

func runComputeLinkSignals(args []string) error {
	fs := flag.NewFlagSet("compute-link-signals", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	archiveIDStr := fs.String("archive-id", "", "Specific archive UUID to analyze (optional; processes all pending archives if omitted)")
	force := fs.Bool("force", false, "Recompute signals even for archives that already have computed signals")
	if err := fs.Parse(args); err != nil {
		return err
	}

	var targetID uuid.UUID
	if raw := strings.TrimSpace(*archiveIDStr); raw != "" {
		parsed, err := uuid.Parse(raw)
		if err != nil {
			return fmt.Errorf("compute-link-signals: invalid --archive-id %q: %w", raw, err)
		}
		targetID = parsed
	}

	cfg, err := config.LoadForMode(config.ModeReap)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "compute-link-signals", cfg, false)
	if err != nil {
		return err
	}
	defer store.Close()

	sc := linkle.NewSignalComputer(store, minioClient, logger.With("component", "linkle_signals"))

	var archiveIDs []uuid.UUID
	if targetID != uuid.Nil {
		archiveIDs = []uuid.UUID{targetID}
	} else {
		ids, err := store.ListArchiveIDsForLinkSignals(ctx, *force)
		if err != nil {
			return fmt.Errorf("compute-link-signals: list archives: %w", err)
		}
		archiveIDs = ids
	}

	if len(archiveIDs) == 0 {
		logger.Info("no archives require link signal computation", "force", *force)
		return nil
	}

	startedAt := time.Now()
	logger.Info("starting link & chapter signal computation",
		"archives", len(archiveIDs),
		"force", *force,
	)

	var (
		processed      int
		failed         int
		totalLinks     int
		totalChapters  int
		totalChunks    int
		totalMessages  int
		lastErr        error
	)

	for i, id := range archiveIDs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		summary, err := sc.ComputeArchiveSignals(ctx, id)
		if err != nil {
			failed++
			lastErr = err
			logger.Warn("compute link signals failed for archive",
				"progress", fmt.Sprintf("%d/%d", i+1, len(archiveIDs)),
				"archive_id", id,
				"err", err,
			)
			if targetID != uuid.Nil {
				return fmt.Errorf("compute-link-signals: archive %s: %w", id, err)
			}
			continue
		}
		processed++
		totalLinks += summary.LinksComputed
		totalChapters += summary.ChaptersComputed
		totalChunks += summary.ChunksRead
		totalMessages += summary.TotalMessages

		logger.Info("computed archive link signals",
			"progress", fmt.Sprintf("%d/%d", i+1, len(archiveIDs)),
			"archive_id", id,
			"links", summary.LinksComputed,
			"chapters", summary.ChaptersComputed,
			"chunks", summary.ChunksRead,
			"messages", summary.TotalMessages,
		)
	}

	logger.Info("link signal computation finished",
		"archives_ok", processed,
		"archives_failed", failed,
		"links_computed", totalLinks,
		"chapters_computed", totalChapters,
		"chunks_read", totalChunks,
		"messages_scanned", totalMessages,
		"elapsed", time.Since(startedAt).Round(time.Millisecond).String(),
	)

	if failed > 0 {
		return fmt.Errorf("compute-link-signals: %d/%d archives failed (last error: %w)", failed, len(archiveIDs), lastErr)
	}
	return nil
}

package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

func runTranscode(args []string) error {
	fs := flag.NewFlagSet("transcode", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	archiveIDStr := fs.String("archive-id", "", "Archive UUID to process (required)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	rawID := strings.TrimSpace(*archiveIDStr)
	if rawID == "" {
		return errors.New("transcode: --archive-id is required")
	}
	archiveID, err := uuid.Parse(rawID)
	if err != nil {
		return fmt.Errorf("transcode: invalid --archive-id %q: %w", rawID, err)
	}

	cfg, err := config.LoadForMode(config.ModeTranscode)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "transcode", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	quota, err := storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
	if err != nil {
		return fmt.Errorf("transcode: init scratch quota guard: %w", err)
	}

	worker := transcode.NewWorker(cfg, store, minioClient, quota, logger)
	if err := worker.ProcessArchive(ctx, archiveID); err != nil {
		return fmt.Errorf("transcode: process archive %s: %w", archiveID, err)
	}

	logger.Info("archive transcode completed", "archive_id", archiveID)
	return nil
}

func runBench(args []string) error {
	fs := flag.NewFlagSet("bench", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	samplesDir := fs.String("samples", "", "Directory containing sample clips (.mp4/.ts/.mkv) (required)")
	outDir := fs.String("out-dir", "", "Optional directory to write bench_report.json and bench_report.md")
	outJSON := fs.String("out", "", "Optional explicit path to write JSON benchmark report")
	presetsStr := fs.String("presets", "4,5,6", "Comma-separated SVT-AV1 presets to sweep")
	crfsStr := fs.String("crfs", "24,26,28,30", "Comma-separated CRF/CQ values to sweep")
	scmsStr := fs.String("scms", "", "Optional comma-separated SVT-AV1 scm values (default: auto by sample name)")
	var compareNVENC bool
	fs.BoolVar(&compareNVENC, "nvenc", false, "Also run av1_nvenc comparison sweep")
	fs.BoolVar(&compareNVENC, "compare-nvenc", false, "Alias for --nvenc")
	nvencGPU := fs.Int("gpu", 0, "CUDA GPU index for av1_nvenc sweep")
	workers := fs.Int("workers", 0, "Worker count for projected 6h wall-clock calculation (defaults to TRANSCODE_WORKERS)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(*samplesDir) == "" {
		return errors.New("bench: --samples directory is required")
	}

	presets, err := parseCSVInts(*presetsStr)
	if err != nil {
		return fmt.Errorf("bench: invalid --presets: %w", err)
	}
	crfs, err := parseCSVInts(*crfsStr)
	if err != nil {
		return fmt.Errorf("bench: invalid --crfs: %w", err)
	}
	var scms []int
	if strings.TrimSpace(*scmsStr) != "" {
		scms, err = parseCSVInts(*scmsStr)
		if err != nil {
			return fmt.Errorf("bench: invalid --scms: %w", err)
		}
	}

	cfg, err := config.LoadForMode(config.ModeBench)
	if err != nil {
		return err
	}

	effectiveWorkers := *workers
	if effectiveWorkers <= 0 {
		effectiveWorkers = cfg.TranscodeWorkers
	}

	outJSONPath := strings.TrimSpace(*outJSON)
	trimmedOutDir := strings.TrimSpace(*outDir)
	if outJSONPath == "" && trimmedOutDir != "" {
		outJSONPath = filepath.Join(trimmedOutDir, "bench_report.json")
	}

	ctx, cancel := signalContext()
	defer cancel()

	rows, err := transcode.RunBench(ctx, transcode.BenchOptions{
		SamplesDir:   *samplesDir,
		Presets:      presets,
		CRFs:         crfs,
		SCMs:         scms,
		CompareNVENC: compareNVENC,
		NVENCGPU:     *nvencGPU,
		Workers:      effectiveWorkers,
		LP:           cfg.SVTAV1LP,
		GOPSeconds:   cfg.SVTAV1GOPSeconds,
		FFmpegBin:    cfg.FFmpegBin,
		FFprobeBin:   cfg.FFprobeBin,
		TmpDir:       cfg.TmpDir,
		OutJSONPath:  outJSONPath,
		Writer:       os.Stdout,
	})
	if err != nil {
		return fmt.Errorf("bench: %w", err)
	}

	if trimmedOutDir != "" {
		if err := os.MkdirAll(trimmedOutDir, 0o750); err != nil {
			return fmt.Errorf("bench: create --out-dir %q: %w", trimmedOutDir, err)
		}
		mdPath := filepath.Join(trimmedOutDir, "bench_report.md")
		if err := os.WriteFile(mdPath, []byte(transcode.FormatBenchMarkdown(rows)), 0o644); err != nil {
			return fmt.Errorf("bench: write markdown report %q: %w", mdPath, err)
		}
	}
	return nil
}

func runReap(args []string) error {
	fs := flag.NewFlagSet("reap", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeReap)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "reap", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	reaper := cutter.NewReaper(cfg, store, minioClient, logger.With("component", "reaper"))
	stats, err := reaper.ReapOnce(ctx)

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if encErr := enc.Encode(stats); encErr != nil {
		logger.Warn("failed to write reap stats JSON", "err", encErr)
	}

	logger.Info("reap completed",
		"expired_clips_deleted", stats.ExpiredClipsDeleted,
		"scratch_dirs_removed", stats.ScratchDirsRemoved,
		"h264_archives_cleaned", stats.H264ArchivesCleaned,
		"h264_objects_deleted", stats.H264ObjectsDeleted,
	)
	if err != nil {
		return fmt.Errorf("reap: %w", err)
	}
	return nil
}

func runBackfillPosters(args []string) error {
	fs := flag.NewFlagSet("backfill-posters", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	force := fs.Bool("force", false, "Regenerate poster.webp even if it already exists")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeTranscode)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "backfill-posters", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	quota, err := storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
	if err != nil {
		return fmt.Errorf("backfill-posters: init scratch quota guard: %w", err)
	}
	worker := transcode.NewWorker(cfg, store, minioClient, quota, logger)

	var generated, skipped, failed int
	for page := 1; ; page++ {
		res, err := store.ListArchives(ctx, db.ArchiveFilter{Page: page, PerPage: 100})
		if err != nil {
			return fmt.Errorf("backfill-posters: list archives page %d: %w", page, err)
		}
		for i := range res.Items {
			arch := &res.Items[i].Archive
			if arch.Status == db.StatusRecording || strings.TrimSpace(arch.SegmentIndexKey) == "" {
				skipped++
				continue
			}
			ok, err := worker.GeneratePosterOnly(ctx, arch, *force)
			if err != nil {
				failed++
				logger.Error("poster generation failed", "archive_id", arch.ID, "error", err)
				continue
			}
			if ok {
				generated++
				logger.Info("generated poster.webp", "archive_id", arch.ID, "title", arch.Title)
			} else {
				skipped++
			}
		}
		if page >= res.TotalPages || len(res.Items) == 0 {
			break
		}
	}

	logger.Info("backfill-posters completed", "generated", generated, "skipped", skipped, "failed", failed)
	if failed > 0 {
		return fmt.Errorf("backfill-posters: %d archive(s) failed", failed)
	}
	return nil
}

func runBackfillLinkViews(args []string) error {
	fs := flag.NewFlagSet("backfill-link-views", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	all := fs.Bool("all", false, "Refresh view counts for all YouTube links, not only those missing counts")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeMigrate)
	if err != nil {
		return err
	}
	if strings.TrimSpace(cfg.YouTubeAPIKey) == "" {
		return errors.New("backfill-link-views: YOUTUBE_API_KEY is required")
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("backfill-link-views: open database: %w", err)
	}
	defer store.Close()

	ids, err := store.ListYouTubeIDsMissingViews(ctx, *all)
	if err != nil {
		return fmt.Errorf("backfill-link-views: list youtube ids: %w", err)
	}
	if len(ids) == 0 {
		logger.Info("backfill-link-views: no YouTube links to update", "all", *all)
		return nil
	}

	resolver := links.NewYouTubeResolver(cfg.YouTubeAPIKey, nil)
	const chunkSize = 500
	var resolved, withViews int
	var updated int64
	for start := 0; start < len(ids); start += chunkSize {
		end := min(start+chunkSize, len(ids))
		batchIDs := ids[start:end]
		metaMap, err := resolver.ResolveBatch(ctx, batchIDs)
		if err != nil {
			return fmt.Errorf("backfill-link-views: resolve batch [%d:%d]: %w", start, end, err)
		}
		counts := make(map[string]int64, len(metaMap))
		for id, meta := range metaMap {
			resolved++
			if meta.ViewCount != nil {
				counts[id] = *meta.ViewCount
				withViews++
			}
		}
		n, err := store.UpdateLinkViewCounts(ctx, counts)
		if err != nil {
			return fmt.Errorf("backfill-link-views: update batch [%d:%d]: %w", start, end, err)
		}
		updated += n
		logger.Info("backfill-link-views batch completed",
			"processed", end,
			"total_ids", len(ids),
			"resolved", len(metaMap),
			"rows_updated", n,
		)
	}

	logger.Info("backfill-link-views completed",
		"total_ids", len(ids),
		"resolved", resolved,
		"with_views", withViews,
		"rows_updated", updated,
		"unavailable", len(ids)-resolved,
	)
	return nil
}

func runBackfillChannelAvatars(args []string) error {
	fs := flag.NewFlagSet("backfill-channel-avatars", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	all := fs.Bool("all", false, "Re-fetch avatars for all channels, not only those missing keys")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeReap)
	if err != nil {
		return err
	}
	if strings.TrimSpace(cfg.YouTubeAPIKey) == "" {
		return errors.New("backfill-channel-avatars: YOUTUBE_API_KEY is required")
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "backfill-channel-avatars", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	urls, err := store.ListChannelURLsMissingAvatars(ctx, *all)
	if err != nil {
		return fmt.Errorf("backfill-channel-avatars: list channel urls: %w", err)
	}
	urlByID := make(map[string]string, len(urls))
	channelIDs := make([]string, 0, len(urls))
	for _, u := range urls {
		if cid := links.ExtractYouTubeChannelID(u); cid != "" {
			if _, exists := urlByID[cid]; !exists {
				urlByID[cid] = u
				channelIDs = append(channelIDs, cid)
			}
		}
	}
	if len(channelIDs) == 0 {
		logger.Info("backfill-channel-avatars: no YouTube channels to update", "all", *all)
		return nil
	}

	httpClient := &http.Client{Timeout: 15 * time.Second}
	resolver := links.NewYouTubeResolver(cfg.YouTubeAPIKey, httpClient)
	avatarURLs, err := resolver.FetchChannelAvatars(ctx, channelIDs)
	if err != nil {
		return fmt.Errorf("backfill-channel-avatars: fetch channel avatars: %w", err)
	}

	type mirrorJob struct {
		cid       string
		chURL     string
		avatarURL string
	}
	jobsCh := make(chan mirrorJob, len(avatarURLs))
	for cid, avURL := range avatarURLs {
		jobsCh <- mirrorJob{cid: cid, chURL: urlByID[cid], avatarURL: avURL}
	}
	close(jobsCh)

	var (
		mu       sync.Mutex
		mirrored = make(map[string]string, len(avatarURLs))
		failed   int
		wg       sync.WaitGroup
	)
	const workers = 12
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for job := range jobsCh {
				key, mErr := links.MirrorImage(ctx, httpClient, minioClient, links.ChannelAvatarKey(job.cid), job.avatarURL, *all)
				mu.Lock()
				if mErr != nil {
					failed++
					logger.Warn("mirror channel avatar failed", "channel_id", job.cid, "error", mErr)
				} else if key != "" {
					mirrored[job.chURL] = key
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	updated, err := store.UpdateChannelAvatars(ctx, mirrored)
	if err != nil {
		return fmt.Errorf("backfill-channel-avatars: update db: %w", err)
	}

	logger.Info("backfill-channel-avatars completed",
		"total_channels", len(channelIDs),
		"resolved", len(avatarURLs),
		"mirrored", len(mirrored),
		"failed", failed,
		"rows_updated", updated,
	)
	return nil
}

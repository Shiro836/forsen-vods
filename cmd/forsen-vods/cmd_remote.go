package main

import (
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/ingest"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

func runPrepareRemote(args []string) error {
	fs := flag.NewFlagSet("prepare-remote", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	vodID := fs.String("vod-id", "", "Specific Twitch VOD ID to prepare (optional)")
	limit := fs.Int("limit", 10, "Maximum number of new VODs to prepare when --vod-id is empty")
	outDir := fs.String("out-dir", "", "Directory to write <vod_id>.json manifests (if empty, prints JSON report to stdout)")
	skipChat := fs.Bool("skip-chat", false, "Skip JustLog chat import during prepare")
	noSprites := fs.Bool("no-sprites", false, "Disable hover sprite + poster generation on the remote worker")
	uploadBase := fs.String("upload-base-url", "", "Override PUBLIC_BASE_URL for worker bundle uploads")
	tokenTTL := fs.Duration("token-ttl", 6*time.Hour, "Validity duration for per-archive upload bearer tokens")
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeBackfill)
	if err != nil {
		return err
	}
	if strings.TrimSpace(cfg.SessionSecret) == "" {
		return errors.New("prepare-remote: SESSION_SECRET is required")
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, minioClient, err := openDBAndStorage(ctx, "prepare-remote", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	twitchHTTP, helixClient, gqlClient, err := newTwitchClients("prepare-remote", cfg, false)
	if err != nil {
		return err
	}
	archiveOrgHTTP, err := newArchiveOrgHTTPClient("prepare-remote", cfg, logger)
	if err != nil {
		return err
	}

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	ingestDeps := ingest.ManagerDeps{
		Config:           cfg,
		DB:               store,
		Store:            minioClient,
		Helix:            helixClient,
		GQL:              gqlClient,
		EmoteMirror:      emoteMirror,
		HTTPClient:       twitchHTTP,
		DirectHTTPClient: archiveOrgHTTP,
		Logger:           logger,
	}
	closeTwitchTracker, _ := attachTwitchTracker(cfg, logger, &ingestDeps)
	defer closeTwitchTracker()
	mgr := ingest.NewManager(ingestDeps)

	report, err := mgr.PrepareRemoteBackfill(ctx, ingest.PrepareRemoteOptions{
		VODID:         *vodID,
		Limit:         *limit,
		SkipChat:      *skipChat,
		SpriteEnabled: !*noSprites,
		UploadBaseURL: *uploadBase,
		TokenSecret:   cfg.SessionSecret,
		TokenTTL:      *tokenTTL,
	})
	if err != nil {
		return fmt.Errorf("prepare-remote: %w", err)
	}

	trimmedOut := strings.TrimSpace(*outDir)
	if trimmedOut != "" {
		if err := os.MkdirAll(trimmedOut, 0o700); err != nil {
			return fmt.Errorf("prepare-remote: mkdir %q: %w", trimmedOut, err)
		}
		written := make([]string, 0, len(report.Jobs))
		for _, job := range report.Jobs {
			p := filepath.Join(trimmedOut, job.TwitchVODID+".json")
			raw, mErr := json.Marshal(job)
			if mErr != nil {
				return fmt.Errorf("prepare-remote: marshal job %s: %w", job.TwitchVODID, mErr)
			}
			if wErr := os.WriteFile(p, raw, 0o600); wErr != nil {
				return fmt.Errorf("prepare-remote: write %q: %w", p, wErr)
			}
			written = append(written, p)
		}
		summary := map[string]any{
			"checked":  report.Checked,
			"prepared": report.Prepared,
			"skipped":  report.Skipped,
			"failed":   report.Failed,
			"files":    written,
		}
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(summary)
	}

	enc := json.NewEncoder(os.Stdout)
	return enc.Encode(report)
}

func runRemoteTranscode(args []string) error {
	fs := flag.NewFlagSet("remote-transcode", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	jobPath := fs.String("job", "", "Path to RemoteJobManifest JSON file (required)")
	workDir := fs.String("work-dir", "/tmp/forsen-remote", "Scratch directory for downloads and intermediate chunks")
	slotsStr := fs.String("slots", "", "Comma-separated CUDA GPU indices (e.g. 0,0,0,0); auto-detected via nvidia-smi when empty")
	dlConc := fs.Int("download-concurrency", 16, "Concurrent .ts segment downloads")
	ffmpegBin := fs.String("ffmpeg", "ffmpeg", "Path to ffmpeg binary")
	ffprobeBin := fs.String("ffprobe", "ffprobe", "Path to ffprobe binary")
	skipUpload := fs.Bool("skip-upload", false, "Leave output bundle in work-dir without uploading")
	keepWork := fs.Bool("keep-work-dir", false, "Do not delete work-dir after successful upload")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if strings.TrimSpace(*jobPath) == "" {
		return errors.New("remote-transcode: --job is required")
	}
	raw, err := os.ReadFile(*jobPath)
	if err != nil {
		return fmt.Errorf("remote-transcode: read job %q: %w", *jobPath, err)
	}
	var job transcode.RemoteJobManifest
	if err := json.Unmarshal(raw, &job); err != nil {
		return fmt.Errorf("remote-transcode: parse job %q: %w", *jobPath, err)
	}

	var slots []int
	if strings.TrimSpace(*slotsStr) != "" {
		slots, err = parseCSVInts(*slotsStr)
		if err != nil {
			return fmt.Errorf("remote-transcode: invalid --slots: %w", err)
		}
	}

	logger := newLogger("info")
	ctx, cancel := signalContext()
	defer cancel()

	res, err := transcode.RunRemoteTranscode(ctx, &job, transcode.RemoteTranscodeOptions{
		WorkDir:             *workDir,
		FFmpegBin:           *ffmpegBin,
		FFprobeBin:          *ffprobeBin,
		NVENCSlots:          slots,
		DownloadConcurrency: *dlConc,
		SkipUpload:          *skipUpload,
		KeepWorkDir:         *keepWork,
	}, logger)
	if err != nil {
		return fmt.Errorf("remote-transcode: %w", err)
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	return enc.Encode(res)
}

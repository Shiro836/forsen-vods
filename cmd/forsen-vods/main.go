package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/ingest"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/transcode"
	"github.com/Shiro836/forsen-vods/internal/twitch"
	"github.com/Shiro836/forsen-vods/internal/web"
)

const (
	startupTimeout      = 30 * time.Second
	httpShutdownTimeout = 5 * time.Second
	workerDrainTimeout  = 35 * time.Second
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) == 0 {
		printUsage(os.Stderr)
		return 2
	}

	subcmd := args[0]
	switch subcmd {
	case "-h", "--help", "help":
		printUsage(os.Stdout)
		return 0
	case "serve":
		return exitOnErr(runServe(args[1:]))
	case "migrate":
		return exitOnErr(runMigrate(args[1:]))
	case "backfill":
		return exitOnErr(runBackfill(args[1:]))
	case "stitch":
		return exitOnErr(runStitch(args[1:]))
	case "extract-links":
		return exitOnErr(runExtractLinks(args[1:]))
	case "import-chat":
		return exitOnErr(runImportChat(args[1:]))
	case "transcode":
		return exitOnErr(runTranscode(args[1:]))
	case "bench":
		return exitOnErr(runBench(args[1:]))
	case "reap":
		return exitOnErr(runReap(args[1:]))
	case "grant-role":
		return exitOnErr(runGrantRole(args[1:]))
	case "revoke-role":
		return exitOnErr(runRevokeRole(args[1:]))
	default:
		fmt.Fprintf(os.Stderr, "unknown subcommand %q\n\n", subcmd)
		printUsage(os.Stderr)
		return 2
	}
}

func exitOnErr(err error) int {
	if err == nil {
		return 0
	}
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	fmt.Fprintf(os.Stderr, "error: %v\n", err)
	return 1
}

func printUsage(w io.Writer) {
	fmt.Fprint(w, `forsen-vods — Self-hosted Twitch live DVR, AV1 VOD archive & clip cutter

Usage:
  forsen-vods <command> [flags]

Commands:
  serve       Run the full daemon (HTTP server, live HLS/chat recorder, transcode worker, cutter, reaper)
  migrate     Apply pending embedded PostgreSQL migrations and exit
  backfill    Import past Twitch archive VODs (1080p source, chapters, chat replay)
  stitch        Detect and losslessly splice missing prefix/mid/tail gaps from Twitch VOD + JustLog chat
  extract-links Scan Just Chatting (or full VOD) for reacted YouTube links via Vision LLM + YouTube API
  import-chat   Import JustLog chat replay + 7TV/BTTV/FFZ emotes for an existing archive
  transcode   Manually run sprite generation and SVT-AV1 transcode for one archive
  bench       Run the SVT-AV1 / av1_nvenc + libvmaf calibration benchmark suite
  reap        One-shot cleanup of expired clips, orphaned scratch dirs, and aged H.264 sources
  grant-role  Grant a DB-backed role (admin|mod) to a Twitch user
  revoke-role Revoke a DB-backed role (admin|mod) from a Twitch user

Run "forsen-vods <command> --help" for command-specific flags.
`)
}

func newLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: level,
	}))
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
}

func newTwitchHTTPClient(proxyRaw string) (*http.Client, error) {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if p := strings.TrimSpace(proxyRaw); p != "" {
		u, err := url.Parse(p)
		if err != nil {
			return nil, fmt.Errorf("parse TWITCH_PROXY_URL: %w", err)
		}
		transport.Proxy = http.ProxyURL(u)
	}
	return &http.Client{
		Transport: transport,
		Timeout:   45 * time.Second,
	}, nil
}

// ingestWebAdapter bridges *ingest.Manager to web.IngestController and web.PipelineController,
// translating recorder states and enqueueing admin-triggered DAG batches.
type ingestWebAdapter struct {
	baseCtx context.Context
	mgr     *ingest.Manager
	logger  *slog.Logger

	mu     sync.Mutex
	closed bool
}

func newIngestWebAdapter(baseCtx context.Context, mgr *ingest.Manager, logger *slog.Logger) *ingestWebAdapter {
	return &ingestWebAdapter{
		baseCtx: baseCtx,
		mgr:     mgr,
		logger:  logger.With("component", "admin_pipeline"),
	}
}

func (a *ingestWebAdapter) StopAccepting() {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
}

func (a *ingestWebAdapter) LiveState() web.LiveState {
	snap := a.mgr.LiveSnapshot()
	state := snap.State
	if state == "" || state == ingest.StateOffline {
		state = "idle"
	}
	archiveID := ""
	if snap.ArchiveID != uuid.Nil {
		archiveID = snap.ArchiveID.String()
	}
	return web.LiveState{
		State:       state,
		ArchiveID:   archiveID,
		Title:       snap.Title,
		GameName:    snap.GameName,
		ViewerCount: snap.ViewerCount,
		DurationMS:  snap.DurationMS,
		HasAdWarn:   snap.HasAdWarn,
	}
}

func (a *ingestWebAdapter) TriggerBackfillBatch(ctx context.Context, vodID string, limit int, createdBy string) (*jobs.JobBatch, error) {
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueBackfillBatch(ctx, vodID, limit, createdBy)
}

func (a *ingestWebAdapter) TriggerStitchBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueStitchBatch(ctx, archiveID, createdBy)
}

func (a *ingestWebAdapter) TriggerTranscodeBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueTranscodeBatch(ctx, archiveID, createdBy)
}

func (a *ingestWebAdapter) TriggerExtractLinksBatch(ctx context.Context, archiveID uuid.UUID, fullVOD bool, createdBy string) (*jobs.JobBatch, error) {
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueExtractLinksBatch(ctx, archiveID, fullVOD, createdBy)
}

type liveLinkObserverAdapter struct {
	ext *links.Extractor
}

func (a liveLinkObserverAdapter) StartLiveSession(archiveID uuid.UUID, width, height int) (ingest.LiveLinkSession, error) {
	return a.ext.StartLiveSession(archiveID, width, height)
}

func runServe(args []string) error {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeServe)
	if err != nil {
		return err
	}

	logger := newLogger(cfg.LogLevel)
	slog.SetDefault(logger)

	logger.Info("starting forsen-vods daemon",
		"env", cfg.AppEnv,
		"http_addr", cfg.HTTPAddr,
		"channel", cfg.TwitchChannelLogin,
		"minio_bucket", cfg.MinIOBucket,
		"tmp_dir", cfg.TmpDir,
	)

	startupCtx, cancelStartup := context.WithTimeout(context.Background(), startupTimeout)
	defer cancelStartup()

	store, err := db.Open(startupCtx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("serve: open database: %w", err)
	}
	defer store.Close()

	if cfg.AutoMigrate {
		if err := store.Migrate(startupCtx); err != nil {
			return fmt.Errorf("serve: migrate database: %w", err)
		}
		logger.Info("database migrations up to date")
	}

	clipsReset, err := store.ResetOrphanedJobs(startupCtx)
	if err != nil {
		return fmt.Errorf("serve: reset orphaned jobs: %w", err)
	}
	if clipsReset > 0 {
		logger.Warn("re-queued orphaned clip jobs from previous run",
			"clips_reset", clipsReset,
		)
	}

	minioClient, err := storage.New(cfg)
	if err != nil {
		return fmt.Errorf("serve: init minio: %w", err)
	}
	if err := minioClient.EnsureBucket(startupCtx); err != nil {
		return fmt.Errorf("serve: ensure minio bucket: %w", err)
	}

	quota, err := storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
	if err != nil {
		return fmt.Errorf("serve: init scratch quota guard: %w", err)
	}

	reaper := cutter.NewReaper(cfg, store, minioClient, logger.With("component", "reaper"))
	// Clean all leftover scratch directories BEFORE starting transcode or cutter workers.
	if _, err := reaper.CleanAllScratchOnStartup(); err != nil {
		logger.Warn("startup scratch cleanup reported errors", "err", err)
	}

	twitchHTTP, err := newTwitchHTTPClient(cfg.TwitchProxyURL)
	if err != nil {
		return fmt.Errorf("serve: init twitch http client: %w", err)
	}

	helixClient, err := twitch.NewHelixClient(twitch.HelixConfig{
		ClientID:     cfg.TwitchClientID,
		ClientSecret: cfg.TwitchClientSecret,
		HTTPClient:   twitchHTTP,
	})
	if err != nil {
		return fmt.Errorf("serve: init twitch helix client: %w", err)
	}

	gqlClient, err := twitch.NewGQLClient(twitch.GQLConfig{
		ClientID:          cfg.TwitchGQLClientID,
		TurboOAuthToken:   cfg.TwitchTurboOAuthToken,
		AssertTurboAdFree: cfg.TwitchAssertTurboAdFree,
		HTTPClient:        twitchHTTP,
	})
	if err != nil {
		return fmt.Errorf("serve: init twitch gql client: %w", err)
	}

	eventBus := events.NewBus()
	defer eventBus.Close()

	jobRepo := jobs.NewPGRepo(store.Pool())
	jobSvc := jobs.NewService(jobRepo, eventBus)
	if dagReset, err := jobSvc.ResetOrphanedJobs(startupCtx); err != nil {
		return fmt.Errorf("serve: reset orphaned DAG jobs: %w", err)
	} else if dagReset > 0 {
		logger.Warn("re-queued orphaned DAG jobs from previous run", "jobs_reset", dagReset)
	}

	jobPool := jobs.NewPool(jobRepo, eventBus, logger.With("component", "jobs"), jobs.PoolConfig{})
	jobPool.AddLane("io_ingest", 2, jobs.TypeReconcileVOD, jobs.TypeStitchGaps, jobs.TypeBackfillVOD, jobs.TypeImportChat, jobs.TypeExtractLinks)
	jobPool.AddLane("cpu_sprites", 1, jobs.TypeGenerateSprites)
	jobPool.AddLane("gpu_transcode", 1, jobs.TypeTranscodeAV1)
	jobSvc.AttachPool(jobPool)

	linkExtractor := links.NewExtractor(cfg, store, minioClient, quota, logger)
	linkExtractor.SetEventBus(eventBus)
	if cfg.VisionLLMURL != "" && cfg.VisionLLMModel != "" {
		linkExtractor.SetVisionExtractor(links.NewVisionClient(links.VisionClientConfig{
			BaseURL: cfg.VisionLLMURL,
			Model:   cfg.VisionLLMModel,
			APIKey:  cfg.VisionLLMAPIKey,
		}))
	}
	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	transcodeWorker := transcode.NewWorker(cfg, store, minioClient, quota, logger)
	transcodeWorker.SetEventBus(eventBus)
	clipSvc := cutter.NewService(cfg, store, minioClient, quota, logger.With("component", "cutter"))
	clipSvc.SetEventBus(eventBus)

	ingestMgr := ingest.NewManager(
		cfg,
		store,
		minioClient,
		helixClient,
		gqlClient,
		emoteMirror,
		logger,
	)
	ingestMgr.SetHTTPClient(twitchHTTP)
	ingestMgr.SetEventBus(eventBus)
	ingestMgr.SetJobService(jobSvc)
	ingestMgr.RegisterJobHandlers(jobPool, transcodeWorker)
	ingestMgr.RegisterLinkExtractorHandler(jobPool, linkExtractor)
	ingestMgr.SetLiveLinkObserver(liveLinkObserverAdapter{ext: linkExtractor})

	daemonCtx, cancelDaemon := context.WithCancel(context.Background())
	defer cancelDaemon()

	var wg sync.WaitGroup
	ingestAdapter := newIngestWebAdapter(daemonCtx, ingestMgr, logger)

	webSrv, err := web.NewServer(cfg, store, minioClient, quota, clipSvc, ingestAdapter, transcodeWorker, logger)
	if err != nil {
		return fmt.Errorf("serve: init web server: %w", err)
	}
	webSrv.SetEventBus(eventBus)
	webSrv.SetJobController(jobSvc)
	webSrv.SetPipelineController(ingestAdapter)
	webSrv.SetLinkHelper(linkExtractor)
	webSrv.SetTwitchUserResolver(helixClient)

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("serve: listen %s: %w", cfg.HTTPAddr, err)
	}

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           webSrv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	httpErrCh := make(chan error, 1)
	go func() {
		logger.Info("http server listening", "addr", ln.Addr().String())
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErrCh <- err
		}
		close(httpErrCh)
	}()

	var metricsSrv *http.Server
	if addr := strings.TrimSpace(cfg.MetricsAddr); addr != "" {
		mln, err := net.Listen("tcp", addr)
		if err != nil {
			_ = httpSrv.Close()
			return fmt.Errorf("serve: listen metrics %s: %w", addr, err)
		}
		metricsSrv = metrics.NewMetricsServer(addr)
		go func() {
			logger.Info("prometheus metrics server listening", "addr", mln.Addr().String())
			if err := metricsSrv.Serve(mln); err != nil && !errors.Is(err, http.ErrServerClosed) {
				logger.Error("prometheus metrics server failed", "err", err)
			}
		}()
	}

	startWorker := func(name string, fn func(context.Context) error) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := fn(daemonCtx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Error("background worker exited with error", "worker", name, "err", err)
			}
		}()
	}

	startWorker("ingest", ingestMgr.Run)
	startWorker("jobs", func(ctx context.Context) error {
		jobPool.Run(ctx)
		return nil
	})
	startWorker("cutter", clipSvc.Run)
	startWorker("reaper", reaper.Run)
	startWorker("metrics", func(ctx context.Context) error {
		metrics.StartSnapshotCollector(
			ctx,
			store.GetPublicStats,
			quota.FreeGiB,
			func() (bool, int, int64) {
				snap := ingestMgr.LiveSnapshot()
				recording := snap.State == ingest.StateRecording || snap.State == ingest.StateGracePeriod
				return recording, snap.ViewerCount, snap.DurationMS
			},
			15*time.Second,
			logger.With("component", "metrics"),
		)
		return nil
	})

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	var serveErr error
	select {
	case sig := <-sigCh:
		logger.Info("received shutdown signal", "signal", sig.String())
	case err, ok := <-httpErrCh:
		if ok && err != nil {
			serveErr = fmt.Errorf("serve: http server failed: %w", err)
			logger.Error("http server terminated unexpectedly", "err", err)
		}
	}

	// Deterministic bounded 40s shutdown sequence:
	// 1. Close event bus so long-lived SSE connections exit cleanly before HTTP drain.
	ingestAdapter.StopAccepting()
	eventBus.Close()
	httpShutdownCtx, cancelHTTP := context.WithTimeout(context.Background(), httpShutdownTimeout)
	if err := httpSrv.Shutdown(httpShutdownCtx); err != nil {
		logger.Warn("http server graceful shutdown timed out; closing", "err", err)
		_ = httpSrv.Close()
	}
	if metricsSrv != nil {
		if err := metricsSrv.Shutdown(httpShutdownCtx); err != nil {
			logger.Warn("prometheus metrics server graceful shutdown timed out; closing", "err", err)
			_ = metricsSrv.Close()
		}
	}
	cancelHTTP()

	// 2. Cancel daemon context so cutter, transcode worker, reaper, and live recorder checkpoint/flush cleanly.
	cancelDaemon()

	// 3. Wait for all background goroutines with a 35s deadline.
	doneCh := make(chan struct{})
	go func() {
		wg.Wait()
		close(doneCh)
	}()

	select {
	case <-doneCh:
		logger.Info("all background workers stopped cleanly")
	case <-time.After(workerDrainTimeout):
		logger.Warn("shutdown deadline reached before all background workers exited", "timeout", workerDrainTimeout)
	}

	// 4. Close PostgreSQL pool explicitly before exiting.
	store.Close()
	logger.Info("forsen-vods daemon shutdown complete")
	return serveErr
}

func runMigrate(args []string) error {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	if err := fs.Parse(args); err != nil {
		return err
	}

	cfg, err := config.LoadForMode(config.ModeMigrate)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("migrate: open database: %w", err)
	}
	defer store.Close()

	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate: apply migrations: %w", err)
	}
	logger.Info("database migrations applied successfully")
	return nil
}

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

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("backfill: open database: %w", err)
	}
	defer store.Close()

	minioClient, err := storage.New(cfg)
	if err != nil {
		return fmt.Errorf("backfill: init minio: %w", err)
	}
	if err := minioClient.EnsureBucket(ctx); err != nil {
		return fmt.Errorf("backfill: ensure minio bucket: %w", err)
	}

	twitchHTTP, err := newTwitchHTTPClient(cfg.TwitchProxyURL)
	if err != nil {
		return fmt.Errorf("backfill: init twitch http client: %w", err)
	}

	helixClient, err := twitch.NewHelixClient(twitch.HelixConfig{
		ClientID:     cfg.TwitchClientID,
		ClientSecret: cfg.TwitchClientSecret,
		HTTPClient:   twitchHTTP,
	})
	if err != nil {
		return fmt.Errorf("backfill: init twitch helix client: %w", err)
	}

	gqlClient, err := twitch.NewGQLClient(twitch.GQLConfig{
		ClientID:          cfg.TwitchGQLClientID,
		TurboOAuthToken:   cfg.TwitchTurboOAuthToken,
		AssertTurboAdFree: false,
		HTTPClient:        twitchHTTP,
	})
	if err != nil {
		return fmt.Errorf("backfill: init twitch gql client: %w", err)
	}

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	ingestMgr := ingest.NewManager(cfg, store, minioClient, helixClient, gqlClient, emoteMirror, logger)
	ingestMgr.SetHTTPClient(twitchHTTP)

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

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("stitch: open database: %w", err)
	}
	defer store.Close()

	minioClient, err := storage.New(cfg)
	if err != nil {
		return fmt.Errorf("stitch: init minio: %w", err)
	}
	if err := minioClient.EnsureBucket(ctx); err != nil {
		return fmt.Errorf("stitch: ensure minio bucket: %w", err)
	}

	twitchHTTP, err := newTwitchHTTPClient(cfg.TwitchProxyURL)
	if err != nil {
		return fmt.Errorf("stitch: init twitch http client: %w", err)
	}

	helixClient, err := twitch.NewHelixClient(twitch.HelixConfig{
		ClientID:     cfg.TwitchClientID,
		ClientSecret: cfg.TwitchClientSecret,
		HTTPClient:   twitchHTTP,
	})
	if err != nil {
		return fmt.Errorf("stitch: init twitch helix client: %w", err)
	}

	gqlClient, err := twitch.NewGQLClient(twitch.GQLConfig{
		ClientID:          cfg.TwitchGQLClientID,
		TurboOAuthToken:   cfg.TwitchTurboOAuthToken,
		AssertTurboAdFree: false,
		HTTPClient:        twitchHTTP,
	})
	if err != nil {
		return fmt.Errorf("stitch: init twitch gql client: %w", err)
	}

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	ingestMgr := ingest.NewManager(cfg, store, minioClient, helixClient, gqlClient, emoteMirror, logger)
	ingestMgr.SetHTTPClient(twitchHTTP)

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

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("extract-links: open database: %w", err)
	}
	defer store.Close()

	minioClient, err := storage.New(cfg)
	if err != nil {
		return fmt.Errorf("extract-links: init minio: %w", err)
	}
	if err := minioClient.EnsureBucket(ctx); err != nil {
		return fmt.Errorf("extract-links: ensure minio bucket: %w", err)
	}

	quota, err := storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
	if err != nil {
		return fmt.Errorf("extract-links: init scratch quota guard: %w", err)
	}

	ext := links.NewExtractor(cfg, store, minioClient, quota, logger)
	if cfg.VisionLLMURL != "" && cfg.VisionLLMModel != "" {
		ext.SetVisionExtractor(links.NewVisionClient(links.VisionClientConfig{
			BaseURL: cfg.VisionLLMURL,
			Model:   cfg.VisionLLMModel,
			APIKey:  cfg.VisionLLMAPIKey,
		}))
	}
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

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("import-chat: open database: %w", err)
	}
	defer store.Close()

	minioClient, err := storage.New(cfg)
	if err != nil {
		return fmt.Errorf("import-chat: init minio: %w", err)
	}

	archive, err := store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		return fmt.Errorf("import-chat: load archive %s: %w", archiveID, err)
	}
	endedAt := archive.StartedAt.Add(time.Duration(archive.DurationMS) * time.Millisecond)
	if archive.EndedAt != nil && archive.EndedAt.After(archive.StartedAt) {
		endedAt = *archive.EndedAt
	}

	twitchHTTP, err := newTwitchHTTPClient(cfg.TwitchProxyURL)
	if err != nil {
		return fmt.Errorf("import-chat: init twitch http client: %w", err)
	}
	helixClient, err := twitch.NewHelixClient(twitch.HelixConfig{
		ClientID:     cfg.TwitchClientID,
		ClientSecret: cfg.TwitchClientSecret,
		HTTPClient:   twitchHTTP,
	})
	if err != nil {
		return fmt.Errorf("import-chat: init helix client: %w", err)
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

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("transcode: open database: %w", err)
	}
	defer store.Close()

	minioClient, err := storage.New(cfg)
	if err != nil {
		return fmt.Errorf("transcode: init minio: %w", err)
	}
	if err := minioClient.EnsureBucket(ctx); err != nil {
		return fmt.Errorf("transcode: ensure minio bucket: %w", err)
	}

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

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("reap: open database: %w", err)
	}
	defer store.Close()

	minioClient, err := storage.New(cfg)
	if err != nil {
		return fmt.Errorf("reap: init minio: %w", err)
	}
	if err := minioClient.EnsureBucket(ctx); err != nil {
		return fmt.Errorf("reap: ensure minio bucket: %w", err)
	}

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

func runGrantRole(args []string) error {
	return runRoleCommand("grant-role", true, args)
}

func runRevokeRole(args []string) error {
	return runRoleCommand("revoke-role", false, args)
}

func runRoleCommand(cmdName string, grant bool, args []string) error {
	fs := flag.NewFlagSet(cmdName, flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	roleFlag := fs.String("role", "", "Role to grant or revoke: admin or mod (required)")
	loginFlag := fs.String("login", "", "Twitch login name (required unless --twitch-id is given for revoke-role)")
	twitchIDFlag := fs.String("twitch-id", "", "Twitch numeric user ID (optional; resolved via Helix API when omitted)")
	if err := fs.Parse(args); err != nil {
		return err
	}

	role, err := db.NormalizeRole(*roleFlag)
	if err != nil {
		return fmt.Errorf("%s: invalid --role: %w", cmdName, err)
	}
	login := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(*loginFlag), "@"))
	twitchID := strings.TrimSpace(*twitchIDFlag)

	if grant && login == "" {
		return fmt.Errorf("%s: --login is required", cmdName)
	}
	if !grant && login == "" && twitchID == "" {
		return fmt.Errorf("%s: --login or --twitch-id is required", cmdName)
	}

	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if err := cfg.Validate(config.ModeMigrate); err != nil {
		return err
	}
	logger := newLogger(cfg.LogLevel)

	ctx, cancel := signalContext()
	defer cancel()

	if twitchID == "" {
		if strings.TrimSpace(cfg.TwitchClientID) == "" || strings.TrimSpace(cfg.TwitchClientSecret) == "" {
			return fmt.Errorf("%s: TWITCH_CLIENT_ID and TWITCH_CLIENT_SECRET are required to resolve --login via Helix (or pass --twitch-id explicitly)", cmdName)
		}
		twitchHTTP, err := newTwitchHTTPClient(cfg.TwitchProxyURL)
		if err != nil {
			return fmt.Errorf("%s: init twitch http client: %w", cmdName, err)
		}
		helixClient, err := twitch.NewHelixClient(twitch.HelixConfig{
			ClientID:     cfg.TwitchClientID,
			ClientSecret: cfg.TwitchClientSecret,
			HTTPClient:   twitchHTTP,
		})
		if err != nil {
			return fmt.Errorf("%s: init helix client: %w", cmdName, err)
		}
		u, err := helixClient.GetUserByLogin(ctx, login)
		if err != nil {
			return fmt.Errorf("%s: resolve twitch login %q: %w", cmdName, login, err)
		}
		twitchID = u.ID
		login = strings.ToLower(u.Login)
	}

	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return fmt.Errorf("%s: open database: %w", cmdName, err)
	}
	defer store.Close()

	if cfg.AutoMigrate {
		if err := store.Migrate(ctx); err != nil {
			return fmt.Errorf("%s: apply migrations: %w", cmdName, err)
		}
	}

	if grant {
		if err := store.GrantRole(ctx, twitchID, login, role, "cli"); err != nil {
			return fmt.Errorf("%s: %w", cmdName, err)
		}
		logger.Info("role granted", "role", role, "twitch_login", login, "twitch_user_id", twitchID)
		fmt.Fprintf(os.Stdout, "granted %s role to %s (twitch_user_id=%s)\n", role, login, twitchID)
		return nil
	}

	if err := store.RevokeRole(ctx, twitchID, role, "cli"); err != nil {
		return fmt.Errorf("%s: %w", cmdName, err)
	}
	logger.Info("role revoked", "role", role, "twitch_login", login, "twitch_user_id", twitchID)
	fmt.Fprintf(os.Stdout, "revoked %s role from %s (twitch_user_id=%s)\n", role, login, twitchID)
	return nil
}

func parseCSVInts(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("invalid integer %q", p)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("expected at least one integer")
	}
	return out, nil
}

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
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
	"github.com/Shiro836/forsen-vods/internal/linkle"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/reaper"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/transcode"
	"github.com/Shiro836/forsen-vods/internal/web"
)

const (
	startupTimeout      = 30 * time.Second
	httpShutdownTimeout = 5 * time.Second
	workerDrainTimeout  = 35 * time.Second
)

// ingestWebAdapter bridges *ingest.Manager to web.IngestController and web.PipelineController,
// translating recorder states and enqueueing admin-triggered DAG batches.
type ingestWebAdapter struct {
	mgr    *ingest.Manager
	logger *slog.Logger

	mu     sync.Mutex
	closed bool
}

func newIngestWebAdapter(mgr *ingest.Manager, logger *slog.Logger) *ingestWebAdapter {
	return &ingestWebAdapter{
		mgr:    mgr,
		logger: logger.With("component", "admin_pipeline"),
	}
}

func (a *ingestWebAdapter) StopAccepting() {
	a.mu.Lock()
	a.closed = true
	a.mu.Unlock()
}

func (a *ingestWebAdapter) isClosed() bool {
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	return closed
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

func (a *ingestWebAdapter) LiveUserMessageCount(archiveID uuid.UUID, twitchUserID string) (int, bool) {
	return a.mgr.LiveUserMessageCount(archiveID, twitchUserID)
}

func (a *ingestWebAdapter) LiveUserMessages(archiveID uuid.UUID, twitchUserID string) ([]chat.Message, bool) {
	return a.mgr.LiveUserMessages(archiveID, twitchUserID)
}

func (a *ingestWebAdapter) TriggerBackfillBatch(ctx context.Context, req web.BackfillRequest) (*jobs.JobBatch, error) {
	if a.isClosed() {
		return nil, errors.New("daemon is shutting down")
	}
	batch, err := a.mgr.EnqueueBackfillSourceBatch(ctx, ingest.BackfillVODPayload{
		Source:         req.Source,
		VODID:          req.VODID,
		From:           req.From,
		To:             req.To,
		Limit:          req.Limit,
		SortAsc:        req.SortAsc,
		MaxPendingH264: req.MaxPendingH264,
		CreatedBy:      req.CreatedBy,
	})
	if errors.Is(err, ingest.ErrNoBackfillCandidates) {
		return nil, web.ErrNoBackfillCandidates
	}
	return batch, err
}

func (a *ingestWebAdapter) TriggerSyncVODCatalogBatch(ctx context.Context, req web.SyncVODCatalogRequest) (*jobs.JobBatch, error) {
	if a.isClosed() {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueSyncVODCatalogBatch(ctx, ingest.SyncVODCatalogPayload{
		Source:    req.Source,
		From:      req.From,
		To:        req.To,
		CreatedBy: req.CreatedBy,
	})
}

func (a *ingestWebAdapter) TriggerStitchBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	if a.isClosed() {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueStitchBatch(ctx, archiveID, createdBy)
}

func (a *ingestWebAdapter) TriggerTranscodeBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	if a.isClosed() {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueTranscodeBatch(ctx, archiveID, createdBy)
}

func (a *ingestWebAdapter) TriggerExtractLinksBatch(ctx context.Context, archiveID uuid.UUID, fullVOD bool, createdBy string) (*jobs.JobBatch, error) {
	if a.isClosed() {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueExtractLinksBatch(ctx, archiveID, fullVOD, createdBy)
}

func (a *ingestWebAdapter) TriggerImportChatBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	if a.isClosed() {
		return nil, errors.New("daemon is shutting down")
	}
	return a.mgr.EnqueueImportChatBatch(ctx, archiveID, createdBy)
}

func (a *ingestWebAdapter) TriggerUnmuteBatch(ctx context.Context, archiveID uuid.UUID, createdBy string) (*jobs.JobBatch, error) {
	if a.isClosed() {
		return nil, errors.New("daemon is shutting down")
	}
	batch, err := a.mgr.EnqueueUnmuteBatch(ctx, archiveID, createdBy)
	if errors.Is(err, ingest.ErrNoUnmuteCandidates) {
		return nil, web.ErrNoUnmuteCandidates
	}
	if errors.Is(err, ingest.ErrArchiveNotReadyAV1) {
		return nil, web.ErrArchiveNotReadyAV1
	}
	if errors.Is(err, ingest.ErrArchiveNotFound) {
		return nil, db.ErrNotFound
	}
	return batch, err
}

func (a *ingestWebAdapter) TriggerComputeSignalsBatch(ctx context.Context, force bool, createdBy string) (*jobs.JobBatch, error) {
	if a.isClosed() {
		return nil, errors.New("daemon is shutting down")
	}
	batch, err := a.mgr.EnqueueComputeSignalsBatch(ctx, force, createdBy)
	if errors.Is(err, ingest.ErrNoSignalsCandidates) {
		return nil, web.ErrNoSignalsCandidates
	}
	return batch, err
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

	store, minioClient, err := openDBAndStorage(startupCtx, "serve", cfg, true)
	if err != nil {
		return err
	}
	defer store.Close()

	if cfg.AutoMigrate {
		if err := store.Migrate(startupCtx); err != nil {
			return fmt.Errorf("serve: migrate database: %w", err)
		}
		logger.Info("database migrations up to date")
	}

	quota, err := storage.NewQuotaGuard(cfg.TmpDir, cfg.TmpMinFreeGiB)
	if err != nil {
		return fmt.Errorf("serve: init scratch quota guard: %w", err)
	}

	storageReaper := reaper.New(cfg, store, minioClient, logger.With("component", "reaper"))
	// Clean all leftover scratch directories BEFORE starting transcode or cutter workers.
	if _, err := storageReaper.CleanAllScratchOnStartup(); err != nil {
		logger.Warn("startup scratch cleanup reported errors", "err", err)
	}

	twitchHTTP, helixClient, gqlClient, err := newTwitchClients("serve", cfg, cfg.TwitchAssertTurboAdFree)
	if err != nil {
		return err
	}

	eventBus := events.NewBus()
	defer eventBus.Close()

	workerPrefix := "worker"
	if host, err := os.Hostname(); err == nil && strings.TrimSpace(host) != "" {
		workerPrefix = strings.TrimSpace(host)
	}

	jobRepo := jobs.NewPGRepo(store)
	jobSvc := jobs.NewService(jobRepo, eventBus)
	if dagReset, err := jobSvc.ResetOrphanedJobs(startupCtx, workerPrefix); err != nil {
		return fmt.Errorf("serve: reset orphaned DAG jobs: %w", err)
	} else if dagReset > 0 {
		logger.Warn("re-queued orphaned DAG jobs from previous run", "jobs_reset", dagReset, "worker_prefix", workerPrefix)
	}

	jobPool := jobs.NewPool(jobRepo, eventBus, logger.With("component", "jobs"), jobs.PoolConfig{
		WorkerPrefix:   workerPrefix,
		WakeupListener: store,
	})
	jobPool.AddLane("vod_download", 3, jobs.TypeDownloadVOD)
	jobPool.AddLane("io_ingest", 2, jobs.TypeReconcileVOD, jobs.TypeStitchGaps, jobs.TypeSyncVODCatalog, jobs.TypeImportChat, jobs.TypeUnmuteAudio, jobs.TypeExtractLinks, jobs.TypeComputeLinkSignals)
	jobPool.AddLane("cpu_sprites", 1, jobs.TypeGenerateSprites)
	jobPool.AddLane("gpu_transcode", 1, jobs.TypeTranscodeAV1)
	jobPool.AddLane("clip_copy", cfg.CutMaxConcurrentCopy, jobs.TypeCutClipCopy)
	jobPool.AddLane("clip_nvenc", cfg.CutMaxConcurrentNVENC, jobs.TypeCutClipH264)
	jobSvc.AttachPool(jobPool)

	// links.NewExtractor already initializes Vision with DisableThinking from cfg.
	linkExtractor := links.NewExtractor(links.ExtractorDeps{
		Config:   cfg,
		Store:    store,
		Storage:  minioClient,
		Quota:    quota,
		Logger:   logger,
		EventBus: eventBus,
	})

	emoteMirror := chat.NewEmoteMirror(store, minioClient, helixClient, nil, logger.With("component", "chat"))
	transcodeWorker := transcode.NewWorker(cfg, store, minioClient, quota, logger)
	transcodeWorker.SetEventBus(eventBus)
	transcodeWorker.RegisterJobHandlers(jobPool)
	linkExtractor.RegisterJobHandlers(jobPool)
	bundleImporter := transcode.NewBundleImporter(cfg, store, minioClient, quota, logger)
	clipSvc := cutter.NewService(cfg, store, minioClient, quota, logger.With("component", "cutter"))
	clipSvc.SetEventBus(eventBus)
	clipSvc.SetJobService(jobSvc)
	clipSvc.RegisterJobHandlers(jobPool)

	archiveOrgHTTP, err := newArchiveOrgHTTPClient("serve", cfg, logger)
	if err != nil {
		return err
	}

	chatImporter := chat.NewVODImporter(cfg, store, minioClient, emoteMirror, logger.With("component", "chat"))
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
		EventBus:         eventBus,
		JobService:       jobSvc,
		LiveLinkObserver: liveLinkObserverAdapter{ext: linkExtractor},
		ChatImporter:     chatImporter,
		Logger:           logger,
	}
	closeTwitchTracker, _ := attachTwitchTracker(cfg, logger, &ingestDeps)
	defer closeTwitchTracker()
	ingestMgr := ingest.NewManager(ingestDeps)
	ingestMgr.RegisterJobHandlers(jobPool)
	jobSvc.SetCancelHook(ingestMgr.CleanupCancelledDownloadJobs)

	signalComputer := linkle.NewSignalComputer(store, minioClient, logger.With("component", "linkle_signals"))
	linkle.RegisterDAGHandlers(jobPool, signalComputer)

	var frameAnalyzer linkle.FrameAnalyzer
	if strings.TrimSpace(cfg.VisionLLMURL) != "" {
		frameAnalyzer = linkle.NewVisionFrameAnalyzer(linkle.VisionFrameConfig{
			BaseURL:         cfg.VisionLLMURL,
			Model:           cfg.VisionLLMModel,
			APIKey:          cfg.VisionLLMAPIKey,
			DisableThinking: cfg.VisionDisableThinking,
			IsLiveRecording: func() bool {
				snap := ingestMgr.LiveSnapshot()
				return snap.State == ingest.StateRecording || snap.State == ingest.StateGracePeriod
			},
			Logger: logger.With("component", "linkle_vision"),
		})
	}
	linkleAssetSecret := []byte(cfg.SessionSecret)
	clueSvc := linkle.NewMediaClueService(linkle.MediaClueServiceConfig{
		Store:         store,
		Storage:       minioClient,
		Vision:        frameAnalyzer,
		Quota:         quota,
		TmpDir:        cfg.TmpDir,
		TmpMinFreeGiB: cfg.TmpMinFreeGiB,
		FFmpegBin:     cfg.FFmpegBin,
		AssetSecret:   linkleAssetSecret,
		Logger:        logger.With("component", "linkle_clues"),
	})
	linkleEngine := linkle.NewEngine(linkle.EngineConfig{
		Store:       store,
		Clues:       clueSvc,
		AssetSecret: linkleAssetSecret,
		Logger:      logger.With("component", "linkle"),
	})
	linkleEngine.Register(linkle.DefaultPlugins()...)

	daemonCtx, cancelDaemon := context.WithCancel(context.Background())
	defer cancelDaemon()

	var wg sync.WaitGroup
	ingestAdapter := newIngestWebAdapter(ingestMgr, logger)

	webSrv, err := web.NewServer(web.Deps{
		Config:         cfg,
		DB:             store,
		Store:          minioClient,
		Quota:          quota,
		Cutter:         clipSvc,
		Ingest:         ingestAdapter,
		Transcode:      transcodeWorker,
		BundleImporter: bundleImporter,
		EventBus:       eventBus,
		Jobs:           jobSvc,
		Pipeline:       ingestAdapter,
		LinkHelper:     linkExtractor,
		TwitchUsers:    helixClient,
		Games:          linkleEngine,
		Logger:         logger,
	})
	if err != nil {
		return fmt.Errorf("serve: init web server: %w", err)
	}

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("serve: listen %s: %w", cfg.HTTPAddr, err)
	}

	httpSrv := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           webSrv.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    1 << 20,
		// WriteTimeout stays 0 so long-lived SSE streams are never severed.
	}

	httpErrCh := make(chan error, 1)
	go func() {
		logger.Info("http server listening", "addr", ln.Addr().String())
		if err := httpSrv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErrCh <- err
		}
		close(httpErrCh)
	}()

	// Register Prometheus collectors before opening the metrics listener so the first scrape is complete.
	metrics.RegisterDBPoolCollector(dbPoolStatsAdapter{store: store})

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
	startWorker("reaper", storageReaper.Run)
	startWorker("metrics", func(ctx context.Context) error {
		fetchSnapshotStats := func(qCtx context.Context) (*metrics.SnapshotStats, error) {
			webSrv.FlushPendingCounters(qCtx)
			st, err := store.GetPublicStats(qCtx)
			if err != nil || st == nil {
				return nil, err
			}
			return toMetricsSnapshotStats(st), nil
		}
		freeGiB := func() (float64, error) {
			freeBytes, totalBytes, err := quota.SpaceBytes()
			if err != nil {
				return 0, err
			}
			metrics.TmpfsTotalBytes.Set(float64(totalBytes))
			return float64(freeBytes) / float64(1<<30), nil
		}
		metrics.StartSnapshotCollector(
			ctx,
			fetchSnapshotStats,
			freeGiB,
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
	cancelHTTP()
	flushCtx, cancelFlush := context.WithTimeout(context.Background(), 3*time.Second)
	webSrv.FlushPendingCounters(flushCtx)
	cancelFlush()
	if metricsSrv != nil {
		metricsShutdownCtx, cancelMetrics := context.WithTimeout(context.Background(), 5*time.Second)
		if err := metricsSrv.Shutdown(metricsShutdownCtx); err != nil {
			logger.Warn("prometheus metrics server graceful shutdown timed out; closing", "err", err)
			_ = metricsSrv.Close()
		}
		cancelMetrics()
	}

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

type dbPoolStatsAdapter struct {
	store *db.Store
}

func (a dbPoolStatsAdapter) PoolStats() metrics.PoolStats {
	st := a.store.PoolStats()
	return metrics.PoolStats{
		AcquiredConns:           st.AcquiredConns,
		IdleConns:               st.IdleConns,
		ConstructingConns:       st.ConstructingConns,
		TotalConns:              st.TotalConns,
		MaxConns:                st.MaxConns,
		AcquireCount:            st.AcquireCount,
		AcquireDuration:         st.AcquireDuration,
		EmptyAcquireCount:       st.EmptyAcquireCount,
		CanceledAcquireCount:    st.CanceledAcquireCount,
		NewConnsCount:           st.NewConnsCount,
		MaxLifetimeDestroyCount: st.MaxLifetimeDestroyCount,
		MaxIdleDestroyCount:     st.MaxIdleDestroyCount,
	}
}

func toMetricsSnapshotStats(st *db.PublicStats) *metrics.SnapshotStats {
	return &metrics.SnapshotStats{
		TotalArchives:        st.TotalArchives,
		ReadyArchives:        st.ReadyArchives,
		AV1Archives:          st.AV1Archives,
		RecordingArchives:    st.RecordingArchives,
		ImportingArchives:    st.ImportingArchives,
		RecordedArchives:     st.RecordedArchives,
		TranscodingArchives:  st.TranscodingArchives,
		FailedArchives:       st.FailedArchives,
		H264RetainedArchives: st.H264RetainedArchives,
		LinksWarningArchives: st.LinksWarningArchives,
		ChatArchivedCount:      st.ChatArchivedCount,
		SpritesReadyCount:      st.SpritesReadyCount,
		MutedArchives:          int64(st.MutedArchives),
		MissingChapterArchives: int64(st.MissingChapterArchives),
		TotalDurationMS:        st.TotalDurationMS,
		TotalSourceBytes:     st.TotalSourceBytes,
		TotalArchivedBytes:   st.TotalArchivedBytes,
		TotalLinks:           st.TotalLinks,
		YouTubeLinks:         st.YouTubeLinks,
		CustomSegments:       st.CustomSegments,
		AutoLinks:            st.AutoLinks,
		ManualLinks:          st.ManualLinks,
		TotalLinksWatchedMS:  st.TotalLinksWatchedMS,
		TotalClips:           st.TotalClips,
		ReadyClips:           st.ReadyClips,
		QueuedClips:          st.QueuedClips,
		RunningClips:         st.RunningClips,
		FailedClips:          st.FailedClips,
		ClipsCopyCount:       st.ClipsCopyCount,
		ClipsH264Count:       st.ClipsH264Count,
		ReadyClipsBytes:      st.ReadyClipsBytes,
		ReadyClipsDurationMS: st.ReadyClipsDurationMS,
		JobsRunning:          st.JobsRunning,
		JobsPending:          st.JobsPending,
		JobsBlocked:          st.JobsBlocked,
		JobsFailed:           st.JobsFailed,
		JobsCompleted:        st.JobsCompleted,
		JobsCancelled:        st.JobsCancelled,
		TotalUsers:                st.TotalUsers,
		ActiveUsers24h:            st.ActiveUsers24h,
		ActiveUsers7d:             st.ActiveUsers7d,
		ActiveUsers30d:            st.ActiveUsers30d,
		EmoteAssetsTotal:          st.EmoteAssetsTotal,
		UniqueGames:               st.UniqueGames,
		LinkleSessionsTotal:       st.LinkleSessionsTotal,
		LifetimeVODDownloads:      st.LifetimeVODDownloads,
		LifetimeVODDownloadBytes:  st.LifetimeVODDownloadBytes,
		LifetimeClipDownloads:     st.LifetimeClipDownloads,
		LifetimeClipDownloadBytes: st.LifetimeClipDownloadBytes,
		LifetimeClipsCreated:      st.LifetimeClipsCreated,
		LifetimeVODViews:          st.LifetimeVODViews,
		LifetimeWatchedSeconds:    st.LifetimeWatchedSeconds,
	}
}

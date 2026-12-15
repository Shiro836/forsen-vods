package ingest

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	vodReconcileInterval = 30 * time.Second
	vodReconcileTimeout  = 10 * time.Minute
	vodReconcileFetchN   = 5
)

// LiveSnapshot represents the current live capture state for /partials/live-banner and /api/health.
type LiveSnapshot struct {
	State       string    `json:"state"`
	ArchiveID   uuid.UUID `json:"archive_id,omitempty"`
	Title       string    `json:"title,omitempty"`
	GameName    string    `json:"game_name,omitempty"`
	ViewerCount int       `json:"viewer_count"`
	DurationMS  int64     `json:"duration_ms"`
	HasAdWarn   bool      `json:"has_ad_warning"`
}

type activeSession struct {
	archiveID  uuid.UUID
	streamID   string
	liveRec    *LiveRecorder
	chatRec    *chat.LiveRecorder
	lastGameID string
	lastTitle  string
	hasChapter bool
}

// Manager orchestrates Helix live stream polling, LiveRecorder + Live Chat Recorder lifecycle,
// chapter/viewer telemetry tracking, post-stream VOD reconciliation, and on-demand VOD backfill.
type Manager struct {
	cfg         config.Config
	db          *db.Store
	store       *storage.Client
	helix       *twitch.HelixClient
	gql         *twitch.GQLClient
	emoteMirror *chat.EmoteMirror
	httpClient  *http.Client
	logger      *slog.Logger
	onRecorded  func(uuid.UUID)

	broadcasterMu sync.Mutex
	broadcasterID string

	snapMu sync.RWMutex
	snap   LiveSnapshot

	activeMu  sync.Mutex
	active    *activeSession
	sessionWG sync.WaitGroup
	bgWG      sync.WaitGroup

	eventBus atomic.Pointer[events.Bus]
	jobSvc   atomic.Pointer[jobs.Service]

	backfillRunning atomic.Bool
}

// NewManager constructs an ingest Manager wiring Helix, GQL, MinIO, PostgreSQL, and Chat.
func NewManager(
	cfg config.Config,
	database *db.Store,
	store *storage.Client,
	helix *twitch.HelixClient,
	gql *twitch.GQLClient,
	emoteMirror *chat.EmoteMirror,
	logger *slog.Logger,
	onRecorded func(uuid.UUID),
) *Manager {
	if logger == nil {
		logger = slog.Default()
	}
	return &Manager{
		cfg:           cfg,
		db:            database,
		store:         store,
		helix:         helix,
		gql:           gql,
		emoteMirror:   emoteMirror,
		httpClient:    newIngestHTTPClient(),
		logger:        logger.With("component", "ingest"),
		onRecorded:    onRecorded,
		broadcasterID: strings.TrimSpace(cfg.TwitchBroadcasterID),
		snap: LiveSnapshot{
			State: StateOffline,
		},
	}
}

// SetHTTPClient overrides the HTTP client used for Usher/HLS requests (e.g. to route Twitch
// traffic through TWITCH_PROXY_URL). Must be called before Run or Backfill.
func (m *Manager) SetHTTPClient(c *http.Client) {
	if c != nil {
		m.httpClient = c
	}
}

// SetEventBus configures the optional in-process event bus for live state, telemetry,
// and archive update notifications.
func (m *Manager) SetEventBus(bus *events.Bus) {
	m.eventBus.Store(bus)
}

// SetJobService configures the DAG job service used for post-stream, backfill,
// stitch, and transcode batches.
func (m *Manager) SetJobService(svc *jobs.Service) {
	m.jobSvc.Store(svc)
}

func (m *Manager) publishLiveEvent(eventType string, snap LiveSnapshot) {
	bus := m.eventBus.Load()
	if bus == nil {
		return
	}
	var scope map[string]string
	if snap.ArchiveID != uuid.Nil {
		scope = map[string]string{"archive_id": snap.ArchiveID.String()}
	}
	bus.Publish(events.TopicLive, events.Event{
		Type:  eventType,
		Scope: scope,
		Data:  snap,
	})
}

func (m *Manager) publishArchiveUpdated(archiveID uuid.UUID, data map[string]any) {
	bus := m.eventBus.Load()
	if bus == nil || archiveID == uuid.Nil {
		return
	}
	payload := make(map[string]any, len(data)+1)
	for k, v := range data {
		payload[k] = v
	}
	payload["archive_id"] = archiveID
	bus.Publish(events.TopicArchives, events.Event{
		Type:  events.ArchiveUpdated,
		Scope: map[string]string{"archive_id": archiveID.String()},
		Data:  payload,
	})
}

// LiveSnapshot returns a thread-safe snapshot of the current live recording state.
func (m *Manager) LiveSnapshot() LiveSnapshot {
	m.snapMu.RLock()
	snap := m.snap
	m.snapMu.RUnlock()

	m.activeMu.Lock()
	sess := m.active
	m.activeMu.Unlock()

	if sess != nil && sess.liveRec != nil {
		snap.State = sess.liveRec.State()
		snap.ArchiveID = sess.archiveID
		snap.DurationMS = sess.liveRec.CurrentOffsetMS()
		snap.HasAdWarn = sess.liveRec.HasAdWarning()
	}
	return snap
}

func (m *Manager) resolveBroadcasterID(ctx context.Context) (string, error) {
	m.broadcasterMu.Lock()
	cached := m.broadcasterID
	m.broadcasterMu.Unlock()
	if cached != "" {
		return cached, nil
	}

	if m.helix == nil {
		return "", errors.New("ingest: helix client is required to resolve broadcaster ID")
	}
	user, err := m.helix.GetUserByLogin(ctx, m.cfg.TwitchChannelLogin)
	if err != nil {
		return "", fmt.Errorf("ingest: resolve broadcaster ID for %q: %w", m.cfg.TwitchChannelLogin, err)
	}

	m.broadcasterMu.Lock()
	m.broadcasterID = user.ID
	m.broadcasterMu.Unlock()
	m.logger.Info("resolved twitch broadcaster ID",
		"login", m.cfg.TwitchChannelLogin,
		"broadcaster_id", user.ID,
	)
	return user.ID, nil
}

// Run runs the Helix poller and live capture orchestrator until ctx is cancelled.
// On cancellation, it waits for any active recording to checkpoint cleanly and for
// background reconcilers to exit.
func (m *Manager) Run(ctx context.Context) error {
	if m.db == nil || m.store == nil || m.helix == nil || m.gql == nil {
		return errors.New("ingest: Manager requires non-nil db, store, helix, and gql clients")
	}

	broadcasterID, err := m.resolveBroadcasterID(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}

	pollInterval := m.cfg.PollerInterval()
	if pollInterval < 5*time.Second {
		pollInterval = 15 * time.Second
	}

	m.logger.Info("helix poller started",
		"channel", m.cfg.TwitchChannelLogin,
		"broadcaster_id", broadcasterID,
		"interval", pollInterval,
	)

	// Recover any interrupted 'recording' archive left behind by a prior daemon restart.
	pendingInterrupted := m.checkInterruptedRecording(ctx, broadcasterID)

	// Immediate first poll tick before waiting on the ticker.
	m.pollOnce(ctx, broadcasterID, &pendingInterrupted)

	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			m.logger.Info("helix poller shutting down; waiting for active recording checkpoint")
			m.sessionWG.Wait()
			m.bgWG.Wait()
			m.logger.Info("ingest manager stopped cleanly")
			return nil
		case <-ticker.C:
			m.pollOnce(ctx, broadcasterID, &pendingInterrupted)
		}
	}
}

func (m *Manager) checkInterruptedRecording(ctx context.Context, broadcasterID string) *db.Archive {
	existing, err := m.db.GetActiveRecording(ctx)
	if err != nil {
		if !errors.Is(err, db.ErrNotFound) && ctx.Err() == nil {
			m.logger.Error("startup recovery: failed to check active recording", "err", err)
		}
		return nil
	}

	m.logger.Warn("startup recovery: found interrupted 'recording' archive",
		"archive_id", existing.ID,
		"twitch_stream_id", derefString(existing.TwitchStreamID),
		"updated_at", existing.UpdatedAt.Format(time.RFC3339),
	)

	stream, err := m.helix.GetLiveStream(ctx, broadcasterID)
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		m.logger.Warn("startup recovery: helix check failed; deferring recovery to poller", "err", err)
		return existing
	}

	// Same stream is still live -> resume cleanly right away.
	if stream != nil && existing.TwitchStreamID != nil && *existing.TwitchStreamID == stream.ID {
		if err := m.startSession(ctx, broadcasterID, stream, existing); err != nil {
			m.logger.Error("startup recovery: failed to resume interrupted recording",
				"archive_id", existing.ID,
				"err", err,
			)
			return existing
		}
		return nil
	}

	// Stream is offline, but updated within disconnect grace window -> wait for reconnect or grace expiry.
	grace := m.cfg.DisconnectGrace()
	if grace <= 0 {
		grace = 5 * time.Minute
	}
	if stream == nil && time.Since(existing.UpdatedAt) < grace {
		m.logger.Info("startup recovery: interrupted archive is within disconnect grace window; monitoring for resume",
			"archive_id", existing.ID,
			"remaining", (grace - time.Since(existing.UpdatedAt)).Round(time.Second),
		)
		return existing
	}

	// Offline past grace period OR a different stream is now live -> finalize orphaned recording cleanly.
	if err := m.finalizeOrphanedArchive(ctx, broadcasterID, existing); err != nil {
		m.logger.Error("startup recovery: failed to finalize orphaned recording",
			"archive_id", existing.ID,
			"err", err,
		)
		return existing
	}
	return nil
}

func (m *Manager) pollOnce(ctx context.Context, broadcasterID string, pendingInterrupted **db.Archive) {
	if ctx.Err() != nil {
		return
	}

	stream, err := m.helix.GetLiveStream(ctx, broadcasterID)
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("helix GetLiveStream failed", "broadcaster_id", broadcasterID, "err", err)
		}
		return
	}

	// Handle any pending interrupted archive waiting on grace expiry or reconnect.
	if pendingInterrupted != nil && *pendingInterrupted != nil {
		pending := *pendingInterrupted
		grace := m.cfg.DisconnectGrace()
		if grace <= 0 {
			grace = 5 * time.Minute
		}

		if stream != nil && pending.TwitchStreamID != nil && *pending.TwitchStreamID == stream.ID {
			if err := m.startSession(ctx, broadcasterID, stream, pending); err != nil {
				m.logger.Error("failed to resume pending interrupted recording", "archive_id", pending.ID, "err", err)
				return
			}
			*pendingInterrupted = nil
			return
		}

		if stream != nil || time.Since(pending.UpdatedAt) >= grace {
			if err := m.finalizeOrphanedArchive(ctx, broadcasterID, pending); err != nil {
				m.logger.Error("failed to finalize pending orphaned archive", "archive_id", pending.ID, "err", err)
				return
			}
			*pendingInterrupted = nil
		} else {
			// Still waiting within grace period while stream is offline.
			m.snapMu.Lock()
			prevState := m.snap.State
			m.snap = LiveSnapshot{
				State:      StateGracePeriod,
				ArchiveID:  pending.ID,
				Title:      pending.Title,
				DurationMS: pending.DurationMS,
				HasAdWarn:  pending.HasAdWarning,
			}
			snap := m.snap
			m.snapMu.Unlock()
			if prevState != snap.State {
				m.publishLiveEvent(events.LiveStateChanged, snap)
			} else {
				m.publishLiveEvent(events.LiveTelemetry, snap)
			}
			return
		}
	}

	m.activeMu.Lock()
	sess := m.active
	m.activeMu.Unlock()

	if stream == nil {
		if sess == nil {
			m.snapMu.Lock()
			prevState := m.snap.State
			m.snap = LiveSnapshot{State: StateOffline}
			snap := m.snap
			m.snapMu.Unlock()
			if prevState != StateOffline {
				m.publishLiveEvent(events.LiveStateChanged, snap)
			}
		} else {
			m.snapMu.Lock()
			prevState := m.snap.State
			m.snap.State = sess.liveRec.State()
			m.snap.DurationMS = sess.liveRec.CurrentOffsetMS()
			m.snap.HasAdWarn = sess.liveRec.HasAdWarning()
			snap := m.snap
			m.snapMu.Unlock()
			if prevState != snap.State {
				m.publishLiveEvent(events.LiveStateChanged, snap)
			} else {
				m.publishLiveEvent(events.LiveTelemetry, snap)
			}
		}
		return
	}

	// Stream is live!
	if sess == nil {
		if err := m.startSession(ctx, broadcasterID, stream, nil); err != nil {
			m.logger.Error("failed to start live recording session",
				"stream_id", stream.ID,
				"title", stream.Title,
				"err", err,
			)
		}
		return
	}

	// Active recording is running: record chapter transitions and viewer count samples
	// anchored to the authoritative LiveRecorder committed offset clock.
	if sess.streamID == "" || sess.streamID == stream.ID {
		m.recordLiveTelemetry(ctx, sess, stream)
	}
}

func (m *Manager) startSession(ctx context.Context, broadcasterID string, stream *twitch.Stream, resumeArchive *db.Archive) error {
	m.activeMu.Lock()
	if m.active != nil {
		m.activeMu.Unlock()
		return nil
	}
	m.activeMu.Unlock()

	useDAG := m.jobSvc.Load() != nil
	var legacyOnRecorded func(uuid.UUID)
	if !useDAG {
		legacyOnRecorded = m.onRecorded
	}

	liveRec, err := NewLiveRecorder(LiveRecorderConfig{
		Config:              m.cfg,
		DB:                  m.db,
		Store:               m.store,
		GQL:                 m.gql,
		HTTPClient:          m.httpClient,
		Logger:              m.logger,
		Stream:              stream,
		ResumeArchive:       resumeArchive,
		OnArchiveRecorded:   legacyOnRecorded,
		SkipLegacyTranscode: useDAG,
	})
	if err != nil {
		return err
	}

	archive, err := liveRec.Prepare(ctx)
	if err != nil {
		if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
			m.snapMu.Lock()
			m.snap.HasAdWarn = true
			m.snapMu.Unlock()
		}
		return err
	}

	chatRec, err := chat.NewLiveRecorder(chat.LiveRecorderConfig{
		ArchiveID:     archive.ID,
		ChannelLogin:  m.cfg.TwitchChannelLogin,
		BroadcasterID: broadcasterID,
		Clock:         liveRec,
		BucketMS:      m.cfg.ChatChunkDurationMS,
		TailFlush:     m.cfg.ChatTailFlush(),
		EmoteRefresh:  m.cfg.EmoteRefreshInterval(),
		DB:            m.db,
		Store:         m.store,
		Mirror:        m.emoteMirror,
		Logger:        m.logger,
	})
	if err != nil {
		if resumeArchive == nil {
			failCtx, cancelFail := context.WithTimeout(context.Background(), 5*time.Second)
			_ = m.db.MarkArchiveFailed(failCtx, archive.ID, fmt.Sprintf("init live chat recorder: %v", err))
			cancelFail()
		}
		return fmt.Errorf("ingest: init live chat recorder: %w", err)
	}

	// Chat recorder uses its own lifecycle context so LiveRecorder can finish an in-flight
	// segment on SIGTERM and stop/seal chat in strict order.
	chatCtx, cancelChat := context.WithCancel(context.Background())
	chatDone := make(chan struct{})
	go func() {
		defer close(chatDone)
		if err := chatRec.Run(chatCtx); err != nil {
			m.logger.Warn("live chat recorder exited with error",
				"archive_id", archive.ID,
				"err", err,
			)
		}
	}()

	stopChat := func(stopCtx context.Context) int {
		if err := chatRec.Stop(stopCtx); err != nil {
			m.logger.Warn("stop live chat recorder failed",
				"archive_id", archive.ID,
				"err", err,
			)
		}
		cancelChat()
		select {
		case <-chatDone:
		case <-stopCtx.Done():
		}
		return chatRec.ChunkCount()
	}
	liveRec.SetChatHooks(chatRec.ChunkCount, stopChat)

	streamID := derefString(archive.TwitchStreamID)
	if streamID == "" && stream != nil {
		streamID = stream.ID
	}

	sess := &activeSession{
		archiveID: archive.ID,
		streamID:  streamID,
		liveRec:   liveRec,
		chatRec:   chatRec,
	}

	// When resuming, seed last chapter state so we don't duplicate an unchanged chapter.
	if resumeArchive != nil {
		if chapters, chErr := m.db.ListChapters(ctx, archive.ID); chErr == nil && len(chapters) > 0 {
			last := chapters[len(chapters)-1]
			sess.lastGameID = last.GameID
			sess.lastTitle = last.Title
			sess.hasChapter = true
		}
	}

	m.activeMu.Lock()
	if m.active != nil {
		m.activeMu.Unlock()
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		stopChat(stopCtx)
		stopCancel()
		return nil
	}
	m.active = sess
	m.activeMu.Unlock()

	if stream != nil {
		m.recordLiveTelemetry(ctx, sess, stream)
	} else {
		m.snapMu.Lock()
		prevState := m.snap.State
		m.snap = LiveSnapshot{
			State:      liveRec.State(),
			ArchiveID:  archive.ID,
			Title:      archive.Title,
			DurationMS: liveRec.CurrentOffsetMS(),
			HasAdWarn:  liveRec.HasAdWarning(),
		}
		snap := m.snap
		m.snapMu.Unlock()
		if prevState != snap.State {
			m.publishLiveEvent(events.LiveStateChanged, snap)
		}
	}

	liveRec.SetOnStateChange(func(state string) {
		m.snapMu.Lock()
		prevState := m.snap.State
		if state == StateOffline {
			m.snap = LiveSnapshot{State: StateOffline}
		} else {
			m.snap.State = state
			m.snap.ArchiveID = sess.archiveID
			m.snap.DurationMS = liveRec.CurrentOffsetMS()
			m.snap.HasAdWarn = liveRec.HasAdWarning()
		}
		snap := m.snap
		m.snapMu.Unlock()
		if prevState != state {
			m.publishLiveEvent(events.LiveStateChanged, snap)
		}
	})

	m.sessionWG.Add(1)
	go func() {
		defer m.sessionWG.Done()
		defer func() {
			// Safety net: ensure chat goroutine always terminates even if Run returns early.
			cancelChat()
			select {
			case <-chatDone:
			case <-time.After(10 * time.Second):
			}

			m.activeMu.Lock()
			if m.active == sess {
				m.active = nil
			}
			m.activeMu.Unlock()

			m.snapMu.Lock()
			prevState := m.snap.State
			m.snap = LiveSnapshot{State: StateOffline}
			snap := m.snap
			m.snapMu.Unlock()
			if prevState != StateOffline {
				m.publishLiveEvent(events.LiveStateChanged, snap)
			}
		}()

		res, runErr := liveRec.Run(ctx)
		if runErr != nil {
			m.logger.Error("live recorder terminated with error",
				"archive_id", archive.ID,
				"err", runErr,
			)
		}

		if res.Finalized && ctx.Err() == nil {
			m.publishArchiveUpdated(res.ArchiveID, map[string]any{
				"status":      db.StatusRecorded,
				"duration_ms": res.DurationMS,
				"reason":      "recording_finalized",
			})
			if m.jobSvc.Load() != nil {
				title := res.Title
				if title == "" {
					title = archive.Title
				}
				batchCtx, batchCancel := context.WithTimeout(ctx, 15*time.Second)
				if _, bErr := m.EnqueuePostStreamBatch(batchCtx, res.ArchiveID, res.StreamID, title); bErr != nil {
					m.logger.Error("failed to enqueue post-stream DAG batch",
						"archive_id", res.ArchiveID,
						"stream_id", res.StreamID,
						"err", bErr,
					)
				}
				batchCancel()
			} else if res.StreamID != "" {
				m.spawnVODReconciler(ctx, broadcasterID, res.ArchiveID, res.StreamID)
			}
		}
	}()

	return nil
}

func (m *Manager) recordLiveTelemetry(ctx context.Context, sess *activeSession, stream *twitch.Stream) {
	offsetMS := sess.liveRec.CurrentOffsetMS()

	m.activeMu.Lock()
	changed := !sess.hasChapter || stream.GameID != sess.lastGameID || stream.Title != sess.lastTitle
	m.activeMu.Unlock()

	if changed {
		gameName, boxArtURL := m.ensureGameCached(ctx, stream.GameID, stream.GameName)
		_, err := m.db.InsertChapterAndClosePrevious(ctx, db.ArchiveChapter{
			ArchiveID: sess.archiveID,
			OffsetMS:  offsetMS,
			GameID:    stream.GameID,
			GameName:  gameName,
			Title:     stream.Title,
			BoxArtURL: boxArtURL,
		})
		if err != nil {
			if ctx.Err() == nil {
				m.logger.Warn("failed to insert live chapter",
					"archive_id", sess.archiveID,
					"offset_ms", offsetMS,
					"game", gameName,
					"err", err,
				)
			}
		} else {
			m.activeMu.Lock()
			sess.lastGameID = stream.GameID
			sess.lastTitle = stream.Title
			sess.hasChapter = true
			m.activeMu.Unlock()
		}
	}

	if err := m.db.InsertViewerSample(ctx, db.ViewerSample{
		ArchiveID:   sess.archiveID,
		OffsetMS:    offsetMS,
		ViewerCount: stream.ViewerCount,
	}); err != nil && ctx.Err() == nil {
		m.logger.Warn("failed to insert viewer sample",
			"archive_id", sess.archiveID,
			"offset_ms", offsetMS,
			"err", err,
		)
	}

	m.snapMu.Lock()
	prevState := m.snap.State
	m.snap = LiveSnapshot{
		State:       sess.liveRec.State(),
		ArchiveID:   sess.archiveID,
		Title:       stream.Title,
		GameName:    stream.GameName,
		ViewerCount: stream.ViewerCount,
		DurationMS:  offsetMS,
		HasAdWarn:   sess.liveRec.HasAdWarning(),
	}
	snap := m.snap
	m.snapMu.Unlock()

	if prevState != snap.State {
		m.publishLiveEvent(events.LiveStateChanged, snap)
	} else {
		m.publishLiveEvent(events.LiveTelemetry, snap)
	}
}

func (m *Manager) ensureGameCached(ctx context.Context, gameID, fallbackName string) (name string, boxArtURL string) {
	name = strings.TrimSpace(fallbackName)
	gameID = strings.TrimSpace(gameID)
	if gameID == "" {
		return name, ""
	}

	cached, err := m.db.GetGame(ctx, gameID)
	if err == nil && cached != nil {
		if name == "" {
			name = cached.Name
		}
		return name, cached.BoxArtURL
	}

	games, err := m.helix.GetGames(ctx, []string{gameID})
	if err != nil {
		if ctx.Err() == nil {
			m.logger.Warn("helix GetGames failed; using fallback game metadata",
				"game_id", gameID,
				"err", err,
			)
		}
		return name, ""
	}
	if len(games) == 0 {
		return name, ""
	}

	g := games[0]
	if g.Name != "" {
		name = g.Name
	}
	if err := m.db.UpsertGame(ctx, db.Game{
		GameID:    g.ID,
		Name:      name,
		BoxArtURL: g.BoxArtURL,
		IGDBID:    g.IGDBID,
	}); err != nil && ctx.Err() == nil {
		m.logger.Warn("failed to upsert game cache", "game_id", g.ID, "err", err)
	}
	return name, g.BoxArtURL
}

func (m *Manager) finalizeOrphanedArchive(ctx context.Context, broadcasterID string, archive *db.Archive) error {
	hlsKey := archive.HLSH264Key
	if hlsKey == "" {
		hlsKey = h264PlaylistKey(archive.ID)
	}
	segIdxKey := archive.SegmentIndexKey
	if segIdxKey == "" {
		segIdxKey = h264SegmentIndexKey(archive.ID)
	}

	exists, err := m.store.Exists(ctx, segIdxKey)
	if err != nil {
		return fmt.Errorf("ingest: check orphaned segment index %q: %w", segIdxKey, err)
	}

	if !exists {
		m.logger.Warn("orphaned recording has no segment index; marking archive failed",
			"archive_id", archive.ID,
		)
		return m.db.MarkArchiveFailed(ctx, archive.ID, "interrupted recording had no committed segments")
	}

	idx, err := m.store.GetSegmentIndex(ctx, segIdxKey)
	if err != nil {
		return fmt.Errorf("ingest: load orphaned segment index %q: %w", segIdxKey, err)
	}
	if len(idx.Segments) == 0 {
		m.logger.Warn("orphaned recording has 0 committed segments; marking archive failed",
			"archive_id", archive.ID,
		)
		return m.db.MarkArchiveFailed(ctx, archive.ID, "interrupted recording had 0 committed segments")
	}

	var totalBytes int64
	var computedDurMS int64
	for _, seg := range idx.Segments {
		totalBytes += seg.Bytes
		if end := seg.EndMS(); end > computedDurMS {
			computedDurMS = end
		}
	}
	if idx.TotalDurationMS < computedDurMS {
		idx.TotalDurationMS = computedDurMS
	}
	if totalBytes == 0 {
		totalBytes = archive.SourceSizeBytes
	}

	m3u8 := RenderHLSPlaylist(idx, true)
	if err := m.store.PutBytes(ctx, hlsKey, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return fmt.Errorf("ingest: upload finalized orphaned playlist %q: %w", hlsKey, err)
	}
	if err := m.store.PutSegmentIndex(ctx, segIdxKey, idx); err != nil {
		return fmt.Errorf("ingest: upload finalized orphaned segment index %q: %w", segIdxKey, err)
	}

	// Close final chapter if open.
	if chapters, chErr := m.db.ListChapters(ctx, archive.ID); chErr == nil && len(chapters) > 0 {
		last := chapters[len(chapters)-1]
		if last.DurationMS == 0 && idx.TotalDurationMS > last.OffsetMS {
			last.DurationMS = idx.TotalDurationMS - last.OffsetMS
			_, _ = m.db.InsertChapterAndClosePrevious(ctx, last)
		}
	}

	endedAt := archive.UpdatedAt.UTC()
	if endedAt.IsZero() {
		endedAt = time.Now().UTC()
	}

	useDAG := m.jobSvc.Load() != nil
	if _, err := m.db.FinalizeRecording(ctx, db.FinalizeRecordingParams{
		ArchiveID:       archive.ID,
		EndedAt:         endedAt,
		DurationMS:      idx.TotalDurationMS,
		SourceSizeBytes: totalBytes,
		HLSH264Key:      hlsKey,
		SegmentIndexKey: segIdxKey,
		ChatChunkCount:  archive.ChatChunkCount,
		TranscodePreset: m.cfg.SVTAV1Preset,
		SkipTranscode:   !m.cfg.TranscodeEnabled || useDAG,
	}); err != nil {
		return fmt.Errorf("ingest: finalize orphaned archive %s: %w", archive.ID, err)
	}

	m.logger.Info("finalized orphaned recording archive on startup",
		"archive_id", archive.ID,
		"segments", len(idx.Segments),
		"duration_ms", idx.TotalDurationMS,
		"source_size_bytes", totalBytes,
	)

	m.publishArchiveUpdated(archive.ID, map[string]any{
		"status":      db.StatusRecorded,
		"duration_ms": idx.TotalDurationMS,
		"reason":      "orphaned_finalized",
	})

	if useDAG {
		if _, bErr := m.EnqueuePostStreamBatch(ctx, archive.ID, derefString(archive.TwitchStreamID), archive.Title); bErr != nil {
			m.logger.Error("failed to enqueue post-stream DAG batch for orphaned archive",
				"archive_id", archive.ID,
				"err", bErr,
			)
		}
		return nil
	}

	if m.onRecorded != nil {
		m.onRecorded(archive.ID)
	}

	if archive.TwitchStreamID != nil && *archive.TwitchStreamID != "" && (archive.TwitchVODID == nil || *archive.TwitchVODID == "") {
		m.spawnVODReconciler(ctx, broadcasterID, archive.ID, *archive.TwitchStreamID)
	}
	return nil
}

func (m *Manager) spawnVODReconciler(parentCtx context.Context, broadcasterID string, archiveID uuid.UUID, streamID string) {
	if streamID == "" {
		return
	}
	m.bgWG.Add(1)
	go func() {
		defer m.bgWG.Done()

		recCtx, cancel := context.WithTimeout(parentCtx, vodReconcileTimeout)
		defer cancel()

		m.logger.Info("starting post-stream Twitch VOD reconciler",
			"archive_id", archiveID,
			"stream_id", streamID,
		)

		ticker := time.NewTicker(vodReconcileInterval)
		defer ticker.Stop()

		for {
			videos, err := m.helix.GetArchiveVideos(recCtx, broadcasterID, vodReconcileFetchN)
			if err != nil {
				if recCtx.Err() != nil {
					return
				}
				m.logger.Warn("post-stream VOD reconciler helix fetch failed",
					"archive_id", archiveID,
					"stream_id", streamID,
					"err", err,
				)
			} else {
				for _, v := range videos {
					if v.StreamID == streamID {
						muted := helixMutedToDB(v.MutedSegments)
						if err := m.db.UpdateArchiveVODLink(recCtx, archiveID, v.ID, muted); err != nil {
							m.logger.Error("post-stream VOD reconciler failed to persist VOD link",
								"archive_id", archiveID,
								"vod_id", v.ID,
								"err", err,
							)
							return
						}
						m.logger.Info("reconciled live archive with Twitch VOD",
							"archive_id", archiveID,
							"stream_id", streamID,
							"twitch_vod_id", v.ID,
							"muted_ranges", len(muted),
						)
						return
					}
				}
			}

			select {
			case <-recCtx.Done():
				if parentCtx.Err() == nil {
					m.logger.Info("post-stream VOD reconciler timed out without matching VOD",
						"archive_id", archiveID,
						"stream_id", streamID,
					)
				}
				return
			case <-ticker.C:
			}
		}
	}()
}

func helixMutedToDB(ranges []twitch.MutedRange) []db.MutedSegment {
	if len(ranges) == 0 {
		return []db.MutedSegment{}
	}
	out := make([]db.MutedSegment, 0, len(ranges))
	for _, r := range ranges {
		if r.DurationMS <= 0 {
			continue
		}
		offset := r.OffsetMS
		if offset < 0 {
			offset = 0
		}
		out = append(out, db.MutedSegment{
			OffsetMS:   offset,
			DurationMS: r.DurationMS,
		})
	}
	return out
}

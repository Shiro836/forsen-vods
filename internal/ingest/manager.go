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
	"github.com/Shiro836/forsen-vods/internal/twitchtracker"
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

// ChatImporter imports historical JustLog chat replay for an existing archive.
// Satisfied by *chat.VODImporter.
type ChatImporter interface {
	ImportFromJustLog(
		ctx context.Context,
		archiveID uuid.UUID,
		channel, broadcasterID string,
		startedAt, endedAt time.Time,
		baseURL string,
	) (manifestKey string, chunkCount int, err error)
	ImportFromJustLogTimeline(
		ctx context.Context,
		archiveID uuid.UUID,
		channel, broadcasterID string,
		timeline *chat.Timeline,
		baseURL string,
	) (manifestKey string, chunkCount int, err error)
}

var _ ChatImporter = (*chat.VODImporter)(nil)

// ChapterFetcher resolves archive chapters from TwitchTracker when Twitch metadata lacks them.
// Satisfied by *twitchtracker.Fetcher.
type ChapterFetcher interface {
	FetchChaptersForArchive(
		ctx context.Context,
		channelLogin string,
		archiveStartedAt time.Time,
		durationMS int64,
		defaultTitle string,
	) ([]twitchtracker.Chapter, error)
}

// archiveReader abstracts the minimal DB read needed by DAG handlers such as import_chat.
type archiveReader interface {
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
}

// archiveFailureMarker abstracts marking a pre-created or active archive row as failed.
type archiveFailureMarker interface {
	MarkArchiveFailed(ctx context.Context, id uuid.UUID, errMsg string) error
}

// AudioUnmuter performs targeted AV1 CMAF audio unmuting for a single archive.
// Satisfied by *Unmuter.
type AudioUnmuter interface {
	UnmuteArchive(ctx context.Context, archiveID uuid.UUID) (UnmuteArchiveResult, error)
}

var _ AudioUnmuter = (*Unmuter)(nil)

// unmuteCandidateLister discovers ready AV1 archives that currently have muted audio ranges.
type unmuteCandidateLister interface {
	ListReadyAV1MutedArchives(ctx context.Context) ([]db.Archive, error)
}

// signalsCandidateLister discovers archives needing Linkle chat/link signal computation.
type signalsCandidateLister interface {
	ListArchiveIDsForLinkSignals(ctx context.Context, force bool) ([]uuid.UUID, error)
}

// ManagerDeps bundles all dependencies for constructing an ingest Manager.
type ManagerDeps struct {
	Config           config.Config
	DB               *db.Store
	Store            *storage.Client
	Quota            *storage.QuotaGuard
	Helix            *twitch.HelixClient
	GQL              *twitch.GQLClient
	EmoteMirror      *chat.EmoteMirror
	HTTPClient       *http.Client
	DirectHTTPClient *http.Client
	Sources          *SourceRegistry
	Enrichers        []MetadataEnricher
	EventBus         *events.Bus
	JobService       *jobs.Service
	LiveLinkObserver LiveLinkObserver
	ChatImporter     ChatImporter
	ChapterFetcher   ChapterFetcher
	AudioUnmuter     AudioUnmuter
	Logger           *slog.Logger
}

// Manager orchestrates Helix live stream polling, LiveRecorder + Live Chat Recorder lifecycle,
// chapter/viewer telemetry tracking, post-stream VOD reconciliation, gap stitching, and VOD backfill.
type Manager struct {
	cfg            config.Config
	db             *db.Store
	archiveReader  archiveReader
	archiveFailer  archiveFailureMarker
	unmuteLister   unmuteCandidateLister
	signalsLister  signalsCandidateLister
	store          *storage.Client
	quota          *storage.QuotaGuard
	helix          *twitch.HelixClient
	gql            *twitch.GQLClient
	emoteMirror    *chat.EmoteMirror
	httpClient     *http.Client
	directHTTP     *http.Client
	sources        *SourceRegistry
	enrichers      []MetadataEnricher
	eventBus       *events.Bus
	jobSvc         *jobs.Service
	liveLinkObs    LiveLinkObserver
	chatImporter   ChatImporter
	chapterFetcher ChapterFetcher
	audioUnmuter   AudioUnmuter
	logger         *slog.Logger

	broadcasterMu sync.Mutex
	broadcasterID string

	snapMu sync.RWMutex
	snap   LiveSnapshot

	activeMu        sync.Mutex
	active          *activeSession
	startingSession bool
	sessionWG       sync.WaitGroup

	backfillRunning   atomic.Bool
	singleFileSem     chan struct{} // Limits concurrent monolithic single-file .ts downloads to 2 to protect tmpfs
	singleFileSegSem  chan struct{} // Serializes peak-space FFmpeg -f hls segmentation + source.ts cleanup to 1
	knownSingleFileMu sync.Mutex
	knownSingleFile   map[string]struct{} // Candidates already discovered to require singleFileSem, avoiding resolve storms while parked
}

// NewManager constructs an ingest Manager with explicit constructor-injected dependencies.
func NewManager(deps ManagerDeps) *Manager {
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	httpClient := deps.HTTPClient
	if httpClient == nil {
		httpClient = newIngestHTTPClient()
	}
	directHTTP := deps.DirectHTTPClient
	if directHTTP == nil {
		var err error
		directHTTP, err = NewArchiveOrgHTTPClient(deps.Config.ArchiveOrgProxyURLs)
		if err != nil {
			logger.Error("ingest: invalid ARCHIVE_ORG_PROXY_URLS on Manager config", "err", err)
			directHTTP = newDirectExternalHTTPClient()
		}
	}
	chatImporter := deps.ChatImporter
	if chatImporter == nil && deps.DB != nil && deps.Store != nil {
		chatImporter = chat.NewVODImporter(deps.Config, deps.DB, deps.Store, deps.EmoteMirror, logger.With("component", "chat"))
	}

	m := &Manager{
		cfg:            deps.Config,
		db:             deps.DB,
		store:          deps.Store,
		quota:          deps.Quota,
		helix:          deps.Helix,
		gql:            deps.GQL,
		emoteMirror:    deps.EmoteMirror,
		httpClient:     httpClient,
		directHTTP:     directHTTP,
		sources:        deps.Sources,
		enrichers:      deps.Enrichers,
		eventBus:       deps.EventBus,
		jobSvc:         deps.JobService,
		liveLinkObs:    deps.LiveLinkObserver,
		chatImporter:   chatImporter,
		chapterFetcher: deps.ChapterFetcher,
		audioUnmuter:   deps.AudioUnmuter,
		logger:         logger.With("component", "ingest"),
		broadcasterID:  strings.TrimSpace(deps.Config.TwitchBroadcasterID),
		snap: LiveSnapshot{
			State: StateOffline,
		},
		singleFileSem:    make(chan struct{}, 2),
		singleFileSegSem: make(chan struct{}, 1),
		knownSingleFile:  make(map[string]struct{}),
	}
	if deps.DB != nil {
		m.archiveReader = deps.DB
		m.archiveFailer = deps.DB
		m.unmuteLister = deps.DB
		m.signalsLister = deps.DB
	}
	if m.sources == nil {
		m.sources = m.defaultSourceRegistry()
	}
	if m.audioUnmuter == nil && deps.DB != nil && deps.Store != nil && deps.Quota != nil {
		var aoHLS unmutePlanResolver
		if src, ok := m.sources.Get(ArchiveOrgHLSSourceName); ok {
			if resolver, ok := src.(unmutePlanResolver); ok {
				aoHLS = resolver
			}
		}
		if aoHLS == nil {
			aoHLS = NewArchiveOrgHLSSource(ArchiveOrgHLSSourceConfig{
				HTTPClient:      directHTTP,
				Quota:           deps.Quota,
				FFprobeBin:      deps.Config.FFprobeBin,
				MinSourceHeight: deps.Config.TwitchMinSourceHeight,
			})
		}
		var aoTS unmuteTSMatcher
		if src, ok := m.sources.Get(ArchiveOrgTSSourceName); ok {
			if matcher, ok := src.(unmuteTSMatcher); ok {
				aoTS = matcher
			}
		}
		if aoTS == nil {
			aoTS = NewArchiveOrgTSSource(ArchiveOrgTSSourceConfig{
				HTTPClient: directHTTP,
			})
		}
		if u, err := NewUnmuter(UnmuteDeps{
			DB:           deps.DB,
			Store:        deps.Store,
			Quota:        deps.Quota,
			ArchiveOrg:   aoHLS,
			ArchiveOrgTS: aoTS,
			HTTPClient:   directHTTP,
			FFmpegBin:    deps.Config.FFmpegBin,
			FFprobeBin:   deps.Config.FFprobeBin,
			MinFreeGiB:   deps.Config.TmpMinFreeGiB,
			Logger:       m.logger,
		}); err == nil {
			m.audioUnmuter = u
		} else {
			m.logger.Warn("ingest: default AudioUnmuter unavailable", "err", err)
		}
	}
	if deps.Enrichers == nil {
		m.enrichers = []MetadataEnricher{
			NewArchiveOrgChatHeaderEnricher(ArchiveOrgChatHeaderEnricherConfig{
				HTTPClient: directHTTP,
			}),
		}
	}
	return m
}

// isSingleFileSlotBusy reports whether a monolithic single-file download/segmentation is
// currently occupying the single-file tmpfs scratch slot.
func (m *Manager) isSingleFileSlotBusy() bool {
	if m == nil || m.singleFileSem == nil {
		return false
	}
	return len(m.singleFileSem) >= cap(m.singleFileSem)
}

func (m *Manager) markKnownSingleFile(key string) {
	if m == nil || key == "" {
		return
	}
	m.knownSingleFileMu.Lock()
	defer m.knownSingleFileMu.Unlock()
	if m.knownSingleFile == nil {
		m.knownSingleFile = make(map[string]struct{})
	}
	if len(m.knownSingleFile) >= 1024 {
		clear(m.knownSingleFile)
	}
	m.knownSingleFile[key] = struct{}{}
}

func (m *Manager) clearKnownSingleFile(key string) {
	if m == nil || key == "" {
		return
	}
	m.knownSingleFileMu.Lock()
	delete(m.knownSingleFile, key)
	m.knownSingleFileMu.Unlock()
}

func (m *Manager) isKnownSingleFile(key string) bool {
	if m == nil || key == "" {
		return false
	}
	m.knownSingleFileMu.Lock()
	_, ok := m.knownSingleFile[key]
	m.knownSingleFileMu.Unlock()
	return ok
}

// tryAcquireSingleFileSlot attempts to claim the 1-at-a-time single-file tmpfs scratch slot
// without blocking. Returns (releaseFn, true) on success or (nil, false) when occupied.
func (m *Manager) tryAcquireSingleFileSlot() (func(), bool) {
	if m == nil || m.singleFileSem == nil {
		return func() {}, true
	}
	select {
	case m.singleFileSem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-m.singleFileSem
			})
		}, true
	default:
		return nil, false
	}
}

// acquireSingleFileSegSlot serializes the brief FFmpeg segmentation + source removal
// phase so two concurrent single-file downloads never both double-occupy tmpfs.
func (m *Manager) acquireSingleFileSegSlot(ctx context.Context) (func(), error) {
	if m == nil || m.singleFileSegSem == nil {
		return func() {}, nil
	}
	select {
	case m.singleFileSegSem <- struct{}{}:
		var once sync.Once
		return func() {
			once.Do(func() {
				<-m.singleFileSegSem
			})
		}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (m *Manager) defaultSourceRegistry() *SourceRegistry {
	reg := NewSourceRegistry()
	if m.helix != nil && m.gql != nil {
		reg.Register(NewTwitchSource(TwitchSourceConfig{
			BroadcasterID:   m.resolveBroadcasterID,
			Helix:           m.helix,
			GQL:             m.gql,
			HTTPClient:      m.httpClient,
			MinSourceHeight: m.cfg.TwitchMinSourceHeight,
		}))
	}
	iaHLS := NewArchiveOrgHLSSource(ArchiveOrgHLSSourceConfig{
		HTTPClient:      m.directHTTP,
		Quota:           m.quota,
		FFprobeBin:      m.cfg.FFprobeBin,
		MinSourceHeight: m.cfg.TwitchMinSourceHeight,
	})
	iaTS := NewArchiveOrgTSSource(ArchiveOrgTSSourceConfig{
		HTTPClient: m.directHTTP,
	})
	reg.Register(iaHLS)
	reg.Register(iaTS)
	reg.Register(NewCompositeSource(ArchiveOrgCompositeSourceName, iaHLS, iaTS))
	return reg
}

// RegisterSource registers or replaces a pluggable VODSource on this Manager.
func (m *Manager) RegisterSource(src VODSource) {
	if m.sources == nil {
		m.sources = NewSourceRegistry()
	}
	m.sources.Register(src)
}

// RegisterEnricher appends a MetadataEnricher to this Manager.
func (m *Manager) RegisterEnricher(e MetadataEnricher) {
	if e != nil {
		m.enrichers = append(m.enrichers, e)
	}
}

// SourceNames returns all registered VOD source names in sorted order.
func (m *Manager) SourceNames() []string {
	return m.sources.Names()
}

func (m *Manager) publishLiveEvent(eventType string, snap LiveSnapshot) {
	if m.eventBus == nil {
		return
	}
	var scope map[string]string
	if snap.ArchiveID != uuid.Nil {
		scope = map[string]string{"archive_id": snap.ArchiveID.String()}
	}
	m.eventBus.Publish(events.TopicLive, events.Event{
		Type:  eventType,
		Scope: scope,
		Data:  snap,
	})
}

func (m *Manager) publishArchiveUpdated(archiveID uuid.UUID, data map[string]any) {
	if m.eventBus == nil {
		return
	}
	payload := make(map[string]any, len(data)+1)
	for k, v := range data {
		payload[k] = v
	}
	var scope map[string]string
	if archiveID != uuid.Nil {
		payload["archive_id"] = archiveID
		scope = map[string]string{"archive_id": archiveID.String()}
	}
	m.eventBus.Publish(events.TopicArchives, events.Event{
		Type:  events.ArchiveUpdated,
		Scope: scope,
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

// LiveUserMessageCount returns the live in-memory chat message count for twitchUserID
// if archiveID matches the currently active recording session.
func (m *Manager) LiveUserMessageCount(archiveID uuid.UUID, twitchUserID string) (int, bool) {
	if archiveID == uuid.Nil {
		return 0, false
	}
	m.activeMu.Lock()
	sess := m.active
	m.activeMu.Unlock()
	if sess == nil || sess.archiveID != archiveID || sess.chatRec == nil {
		return 0, false
	}
	return sess.chatRec.UserMessageCount(twitchUserID), true
}

// LiveUserMessages returns all live in-memory chat messages authored by twitchUserID
// if archiveID matches the currently active recording session.
func (m *Manager) LiveUserMessages(archiveID uuid.UUID, twitchUserID string) ([]chat.Message, bool) {
	if archiveID == uuid.Nil {
		return nil, false
	}
	m.activeMu.Lock()
	sess := m.active
	m.activeMu.Unlock()
	if sess == nil || sess.archiveID != archiveID || sess.chatRec == nil {
		return nil, false
	}
	return sess.chatRec.UserMessages(twitchUserID), true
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

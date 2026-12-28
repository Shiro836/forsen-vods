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

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	// Recorder states exposed via LiveSnapshot and health endpoints.
	StateOffline     = "offline"
	StateRecording   = "recording"
	StateGracePeriod = "grace_period"

	minSourceWidth           = 1920
	defaultSourceFPS         = 60.0
	maxSegmentBytes          = 64 << 20 // 64 MiB per-segment safety cap
	maxPlaylistBytes         = 8 << 20  // 8 MiB playlist safety cap
	segmentDownloadAttempts  = 3
	segmentRetryBaseWait     = 250 * time.Millisecond
	segmentTransferTimeout   = 25 * time.Second
	playlistFetchTimeout     = 10 * time.Second
	gracePollInterval        = 5 * time.Second
	stallThreshold           = 30 * time.Second
	dbProgressUpdateInterval = 10 * time.Second
	gracefulShutdownTimeout  = 10 * time.Second
	finalizeTimeout          = 30 * time.Second
	adRefusalBackoff         = 5 * time.Second
	maxOffsetInterpolationMS = 6000
)

type liveSegmentStore interface {
	Exists(ctx context.Context, key string) (bool, error)
	GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error)
	PutSegmentIndex(ctx context.Context, key string, idx *mediautil.SegmentIndex) error
	PutBytes(ctx context.Context, key string, data []byte, contentType string, contentEncoding string) error
}

// LiveLinkSession receives committed live MPEG-TS segments asynchronously for
// real-time YouTube reaction link extraction during Just Chatting.
type LiveLinkSession interface {
	OnSegment(offsetMS int64, durationMS int64, tsBytes []byte, gameName string)
	Close(finalize bool)
}

// LiveLinkObserver creates a LiveLinkSession when a live recording archive starts.
type LiveLinkObserver interface {
	StartLiveSession(archiveID uuid.UUID, width, height int) (LiveLinkSession, error)
}

// LiveRecorderConfig configures a LiveRecorder instance.
type LiveRecorderConfig struct {
	Config          config.Config
	DB              *db.Store
	Store           *storage.Client
	GQL             *twitch.GQLClient
	HTTPClient      *http.Client
	Logger          *slog.Logger
	Stream          *twitch.Stream
	ResumeArchive   *db.Archive
	ResumeArchiveID uuid.UUID
	OnStateChange   func(string)
	ChatChunkCount  func() int
	StopChat        func(context.Context) int
}

// LiveRunResult summarizes how a LiveRecorder.Run invocation terminated.
type LiveRunResult struct {
	ArchiveID   uuid.UUID
	StreamID    string
	Title       string
	Finalized   bool
	Interrupted bool
	DurationMS  int64
	TotalBytes  int64
}

// LiveRecorder captures a live 1080p ad-free Twitch HLS stream directly to MinIO
// without remuxing or root-filesystem staging, and implements chat.OffsetClock.
type LiveRecorder struct {
	cfg              config.Config
	db               *db.Store
	store            liveSegmentStore
	gql              *twitch.GQLClient
	httpClient       *http.Client
	logger           *slog.Logger
	stream           *twitch.Stream
	resumeArchive    *db.Archive
	resumeArchiveID  uuid.UUID
	chatChunkCountFn func() int
	stopChatFn       func(context.Context) int

	// Atomic / concurrency-safe state read by chat.OffsetClock and LiveSnapshot.
	// recordedMS always stays exact (sum of committed HLS segment durations);
	// CurrentOffsetMS interpolates smoothly between segment commits using clockMu.
	recordedMS          atomic.Int64
	clockMu             sync.Mutex
	lastSegmentWallTime time.Time
	lastReturnedOffset  int64
	nowFn               func() time.Time
	hasAdWarning        atomic.Bool
	stateMu             sync.RWMutex
	state               string
	onStateChange       func(string)
	gameMu              sync.RWMutex
	currentGame         string
	liveLinkMu          sync.Mutex
	liveLinks           LiveLinkSession

	// Recording session state (owned by Prepare/Run goroutine after Prepare returns).
	archive                *db.Archive
	hlsH264Key             string
	segmentIndexKey        string
	mediaPlaylistURL       string
	tokenExpiry            time.Time
	segIdx                 *mediautil.SegmentIndex
	sourceSizeBytes        int64
	nextSeq                int
	forceNextDiscontinuity bool
	deduper                *SegmentDeduper
}

// NewLiveRecorder constructs a LiveRecorder with keep-alive HTTP transport defaults.
func NewLiveRecorder(cfg LiveRecorderConfig) (*LiveRecorder, error) {
	if cfg.DB == nil {
		return nil, errors.New("ingest: LiveRecorderConfig.DB is required")
	}
	if cfg.Store == nil {
		return nil, errors.New("ingest: LiveRecorderConfig.Store is required")
	}
	if cfg.GQL == nil {
		return nil, errors.New("ingest: LiveRecorderConfig.GQL is required")
	}
	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = newIngestHTTPClient()
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	return &LiveRecorder{
		cfg:              cfg.Config,
		db:               cfg.DB,
		store:            cfg.Store,
		gql:              cfg.GQL,
		httpClient:       httpClient,
		logger:           logger.With("component", "live_hls"),
		stream:           cfg.Stream,
		resumeArchive:    cfg.ResumeArchive,
		resumeArchiveID:  cfg.ResumeArchiveID,
		chatChunkCountFn: cfg.ChatChunkCount,
		stopChatFn:       cfg.StopChat,
		state:            StateOffline,
		onStateChange:    cfg.OnStateChange,
		deduper:          NewSegmentDeduper(defaultDeduperRingSize),
	}, nil
}

func (r *LiveRecorder) now() time.Time {
	if r.nowFn != nil {
		return r.nowFn()
	}
	return time.Now()
}

func (r *LiveRecorder) resetOffsetClock(baseMS int64) {
	r.recordedMS.Store(baseMS)
	r.clockMu.Lock()
	r.lastSegmentWallTime = time.Time{}
	r.lastReturnedOffset = baseMS
	r.clockMu.Unlock()
}

func (r *LiveRecorder) advanceOffsetClock(totalMS int64) {
	now := r.now()
	r.recordedMS.Store(totalMS)
	r.clockMu.Lock()
	r.lastSegmentWallTime = now
	r.clockMu.Unlock()
}

// CurrentOffsetMS returns a smooth, monotonically non-decreasing playback offset in
// milliseconds for live chat, chapter, and viewer timestamping. It advances from the
// authoritative committed recordedMS with bounded wall-clock interpolation between
// segment uploads so chat timestamps never clump onto 2-6s segment boundaries, while
// recordedMS itself remains exact for HLS duration accounting.
func (r *LiveRecorder) CurrentOffsetMS() int64 {
	baseMS := r.recordedMS.Load()

	r.clockMu.Lock()
	defer r.clockMu.Unlock()

	offset := baseMS
	if !r.lastSegmentWallTime.IsZero() {
		elapsedMS := r.now().Sub(r.lastSegmentWallTime).Milliseconds()
		if elapsedMS < 0 {
			elapsedMS = 0
		} else if elapsedMS > maxOffsetInterpolationMS {
			elapsedMS = maxOffsetInterpolationMS
		}
		offset = baseMS + elapsedMS
	}

	if offset < r.lastReturnedOffset {
		offset = r.lastReturnedOffset
	} else {
		r.lastReturnedOffset = offset
	}
	return offset
}

// State returns the current recorder state ("offline", "recording", or "grace_period").
func (r *LiveRecorder) State() string {
	r.stateMu.RLock()
	defer r.stateMu.RUnlock()
	return r.state
}

// SetOnStateChange registers a callback invoked whenever the recorder transitions
// between offline, recording, and grace_period states.
func (r *LiveRecorder) SetOnStateChange(fn func(string)) {
	r.stateMu.Lock()
	r.onStateChange = fn
	r.stateMu.Unlock()
}

// SetCurrentGameName updates the current Twitch game category for live link tracking.
func (r *LiveRecorder) SetCurrentGameName(game string) {
	r.gameMu.Lock()
	r.currentGame = game
	r.gameMu.Unlock()
}

// CurrentGameName returns the most recently observed Twitch game category.
func (r *LiveRecorder) CurrentGameName() string {
	r.gameMu.RLock()
	g := r.currentGame
	r.gameMu.RUnlock()
	return g
}

// SetLiveLinkSession attaches an optional real-time link tracker to this live recorder.
func (r *LiveRecorder) SetLiveLinkSession(sess LiveLinkSession) {
	r.liveLinkMu.Lock()
	r.liveLinks = sess
	r.liveLinkMu.Unlock()
}

func (r *LiveRecorder) getLiveLinkSession() LiveLinkSession {
	r.liveLinkMu.Lock()
	s := r.liveLinks
	r.liveLinkMu.Unlock()
	return s
}

func (r *LiveRecorder) takeLiveLinkSession() LiveLinkSession {
	r.liveLinkMu.Lock()
	s := r.liveLinks
	r.liveLinks = nil
	r.liveLinkMu.Unlock()
	return s
}

func (r *LiveRecorder) setState(st string) {
	r.stateMu.Lock()
	changed := r.state != st
	r.state = st
	cb := r.onStateChange
	r.stateMu.Unlock()
	if changed && cb != nil {
		cb(st)
	}
}

// HasAdWarning reports whether an ad-free assertion violation or stitched ad marker was observed.
func (r *LiveRecorder) HasAdWarning() bool {
	return r.hasAdWarning.Load()
}

// Archive returns the active archive metadata prepared by Prepare.
func (r *LiveRecorder) Archive() *db.Archive {
	return r.archive
}

// SetChatHooks installs callbacks to read chat chunk count and stop/seal the live chat recorder.
func (r *LiveRecorder) SetChatHooks(chunkCountFn func() int, stopChatFn func(context.Context) int) {
	r.chatChunkCountFn = chunkCountFn
	r.stopChatFn = stopChatFn
}

// Prepare enforces strict Turbo ad-free and >=1080p source invariants, acquires the Usher
// media playlist URL, and either resumes an existing 'recording' archive or creates a new one.
func (r *LiveRecorder) Prepare(ctx context.Context) (*db.Archive, error) {
	if r.archive != nil {
		return r.archive, nil
	}

	// Determine whether we are resuming an existing 'recording' archive.
	resuming := r.resumeArchive != nil || r.resumeArchiveID != uuid.Nil
	if resuming {
		var archive *db.Archive
		if r.resumeArchive != nil {
			cp := *r.resumeArchive
			archive = &cp
		} else {
			loaded, err := r.db.GetArchiveByID(ctx, r.resumeArchiveID)
			if err != nil {
				return nil, fmt.Errorf("ingest: load resume archive %s: %w", r.resumeArchiveID, err)
			}
			archive = loaded
		}

		r.hasAdWarning.Store(archive.HasAdWarning)
		r.hlsH264Key = archive.HLSH264Key
		if r.hlsH264Key == "" {
			r.hlsH264Key = h264PlaylistKey(archive.ID)
		}
		r.segmentIndexKey = archive.SegmentIndexKey
		if r.segmentIndexKey == "" {
			r.segmentIndexKey = h264SegmentIndexKey(archive.ID)
		}

		// Load existing segments.json from MinIO to restore exact offset, sequence, and deduper state.
		if err := r.loadResumeSegmentIndex(ctx, archive); err != nil {
			return nil, err
		}

		// Acquire fresh Turbo token + strict 1080p source variant.
		variant, expiry, err := r.acquireSourceVariant(ctx)
		if err != nil {
			if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
				r.flagAdWarningForID(archive.ID)
			}
			return nil, err
		}
		r.archive = archive
		r.mediaPlaylistURL = variant.URL
		r.tokenExpiry = expiry

		if archive.HLSH264Key == "" || archive.SegmentIndexKey == "" {
			if err := r.db.UpdateArchiveHLSKeys(ctx, archive.ID, r.hlsH264Key, r.segmentIndexKey); err != nil {
				r.logger.Warn("failed to backfill archive hls keys on resume", "archive_id", archive.ID, "err", err)
			}
		}

		r.setState(StateRecording)
		r.logger.Info("resumed existing live archive",
			"archive_id", archive.ID,
			"existing_segments", len(r.segIdx.Segments),
			"recorded_ms", r.recordedMS.Load(),
			"next_seq", r.nextSeq,
			"force_discontinuity", r.forceNextDiscontinuity,
		)
		return r.archive, nil
	}

	// Brand-new live recording: enforce Turbo ad-free + >=1080p source BEFORE creating DB row.
	variant, expiry, err := r.acquireSourceVariant(ctx)
	if err != nil {
		if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
			r.hasAdWarning.Store(true)
		}
		return nil, err
	}

	fps := sanitizeFPS(variant.FrameRate)
	startedAt := time.Now().UTC()
	title := ""
	var streamIDPtr *string
	if r.stream != nil {
		if !r.stream.StartedAt.IsZero() {
			startedAt = r.stream.StartedAt.UTC()
		}
		title = r.stream.Title
		if sid := strings.TrimSpace(r.stream.ID); sid != "" {
			streamIDPtr = &sid
		}
	}

	archive, err := r.db.CreateArchive(ctx, db.CreateArchiveParams{
		TwitchStreamID: streamIDPtr,
		Source:         db.SourceLive,
		Status:         db.StatusRecording,
		ActiveCodec:    db.CodecH264,
		Title:          title,
		Width:          variant.Width,
		Height:         variant.Height,
		FPS:            fps,
		StartedAt:      startedAt,
	})
	if err != nil {
		return nil, fmt.Errorf("ingest: create live archive: %w", err)
	}

	hlsKey := h264PlaylistKey(archive.ID)
	segIdxKey := h264SegmentIndexKey(archive.ID)
	if err := r.db.UpdateArchiveHLSKeys(ctx, archive.ID, hlsKey, segIdxKey); err != nil {
		if failErr := r.db.MarkArchiveFailed(context.Background(), archive.ID, fmt.Sprintf("update hls keys: %v", err)); failErr != nil {
			r.logger.Warn("failed to mark live archive failed after HLS key error", "archive_id", archive.ID, "err", failErr)
		}
		return nil, fmt.Errorf("ingest: persist archive hls keys: %w", err)
	}
	archive.HLSH264Key = hlsKey
	archive.SegmentIndexKey = segIdxKey

	r.archive = archive
	r.hlsH264Key = hlsKey
	r.segmentIndexKey = segIdxKey
	r.mediaPlaylistURL = variant.URL
	r.tokenExpiry = expiry
	r.segIdx = &mediautil.SegmentIndex{
		Version:   mediautil.SegmentIndexVersion,
		ArchiveID: archive.ID.String(),
		Codec:     db.CodecH264,
		Container: "mpegts",
		Width:     variant.Width,
		Height:    variant.Height,
		FPS:       fps,
		Segments:  []mediautil.SegmentEntry{},
	}
	r.nextSeq = 0
	r.sourceSizeBytes = 0
	r.resetOffsetClock(0)
	r.setState(StateRecording)

	r.logger.Info("started live archive capture",
		"archive_id", archive.ID,
		"stream_id", derefString(streamIDPtr),
		"resolution", fmt.Sprintf("%dx%d@%.3ffps", variant.Width, variant.Height, fps),
		"token_expires", expiry.Format(time.RFC3339),
	)
	return r.archive, nil
}

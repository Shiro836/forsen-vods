package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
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
	GetSegmentIndex(ctx context.Context, key string) (*storage.SegmentIndex, error)
	PutSegmentIndex(ctx context.Context, key string, idx *storage.SegmentIndex) error
	PutBytes(ctx context.Context, key string, data []byte, contentType string, cacheControl string) error
}

// httpStatusError represents a non-2xx HTTP response returned when fetching HLS playlists or segments.
type httpStatusError struct {
	URL        string
	StatusCode int
	Status     string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("ingest: http %d (%s) for %s", e.StatusCode, e.Status, e.URL)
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
	Config              config.Config
	DB                  *db.Store
	Store               *storage.Client
	GQL                 *twitch.GQLClient
	HTTPClient          *http.Client
	Logger              *slog.Logger
	Stream              *twitch.Stream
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
	cfg                 config.Config
	db                  *db.Store
	store               liveSegmentStore
	gql                 *twitch.GQLClient
	httpClient          *http.Client
	logger              *slog.Logger
	stream              *twitch.Stream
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
	segIdx                 *storage.SegmentIndex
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
		cfg:                 cfg.Config,
		db:                  cfg.DB,
		store:               cfg.Store,
		gql:                 cfg.GQL,
		httpClient:          httpClient,
		logger:              logger.With("component", "live_hls"),
		stream:              cfg.Stream,
		resumeArchive:    cfg.ResumeArchive,
		resumeArchiveID:  cfg.ResumeArchiveID,
		chatChunkCountFn: cfg.ChatChunkCount,
		stopChatFn:       cfg.StopChat,
		state:               StateOffline,
		onStateChange:       cfg.OnStateChange,
		deduper:             NewSegmentDeduper(defaultDeduperRingSize),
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
		_ = r.db.MarkArchiveFailed(context.Background(), archive.ID, fmt.Sprintf("update hls keys: %v", err))
		return nil, fmt.Errorf("ingest: persist archive hls keys: %w", err)
	}
	archive.HLSH264Key = hlsKey
	archive.SegmentIndexKey = segIdxKey

	r.archive = archive
	r.hlsH264Key = hlsKey
	r.segmentIndexKey = segIdxKey
	r.mediaPlaylistURL = variant.URL
	r.tokenExpiry = expiry
	r.segIdx = &storage.SegmentIndex{
		Version:   storage.SegmentIndexVersion,
		ArchiveID: archive.ID.String(),
		Codec:     db.CodecH264,
		Container: "mpegts",
		Width:     variant.Width,
		Height:    variant.Height,
		FPS:       fps,
		Segments:  []storage.SegmentEntry{},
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

func (r *LiveRecorder) loadResumeSegmentIndex(ctx context.Context, archive *db.Archive) error {
	exists, err := r.store.Exists(ctx, r.segmentIndexKey)
	if err != nil {
		return fmt.Errorf("ingest: check resume segment index %q: %w", r.segmentIndexKey, err)
	}

	if !exists {
		r.segIdx = &storage.SegmentIndex{
			Version:   storage.SegmentIndexVersion,
			ArchiveID: archive.ID.String(),
			Codec:     db.CodecH264,
			Container: "mpegts",
			Width:     archive.Width,
			Height:    archive.Height,
			FPS:       sanitizeFPS(archive.FPS),
			Segments:  []storage.SegmentEntry{},
		}
		r.resetOffsetClock(archive.DurationMS)
		r.sourceSizeBytes = archive.SourceSizeBytes
		r.nextSeq = 0
		r.forceNextDiscontinuity = false
		return nil
	}

	idx, err := r.store.GetSegmentIndex(ctx, r.segmentIndexKey)
	if err != nil {
		return fmt.Errorf("ingest: load resume segment index %q: %w", r.segmentIndexKey, err)
	}

	var totalBytes int64
	var computedDurMS int64
	maxSeq := -1
	var maxPDT time.Time
	for _, seg := range idx.Segments {
		totalBytes += seg.Bytes
		end := seg.EndMS()
		if end > computedDurMS {
			computedDurMS = end
		}
		if seg.Seq > maxSeq {
			maxSeq = seg.Seq
		}
		if seg.PDT != "" {
			if parsed, pErr := time.Parse(time.RFC3339Nano, seg.PDT); pErr == nil && parsed.After(maxPDT) {
				maxPDT = parsed.UTC()
			}
		}
	}
	if idx.TotalDurationMS < computedDurMS {
		idx.TotalDurationMS = computedDurMS
	}

	r.segIdx = idx
	r.resetOffsetClock(idx.TotalDurationMS)
	r.sourceSizeBytes = totalBytes
	r.nextSeq = maxSeq + 1
	r.forceNextDiscontinuity = len(idx.Segments) > 0

	if !maxPDT.IsZero() {
		r.deduper.Seed(maxPDT, nil)
	}
	return nil
}

// Run executes the live HLS poll loop until either the stream ends (grace period expires)
// or ctx is cancelled for graceful daemon shutdown.
func (r *LiveRecorder) Run(ctx context.Context) (LiveRunResult, error) {
	if r.archive == nil {
		if _, err := r.Prepare(ctx); err != nil {
			return LiveRunResult{}, err
		}
	}

	pollInterval := r.cfg.HLSPollInterval()
	if pollInterval < 250*time.Millisecond {
		pollInterval = 1200 * time.Millisecond
	}
	disconnectGrace := r.cfg.DisconnectGrace()
	if disconnectGrace <= 0 {
		disconnectGrace = 5 * time.Minute
	}

	lastNewSegmentAt := time.Now()
	lastDBProgressAt := time.Now()
	inGrace := false
	var graceStartedAt time.Time
	graceExpired := false

	enterGrace := func(reason string) {
		if inGrace {
			return
		}
		inGrace = true
		graceStartedAt = time.Now()
		r.setState(StateGracePeriod)
		r.logger.Warn("entering streamer disconnect grace period",
			"archive_id", r.archive.ID,
			"reason", reason,
			"grace_duration", disconnectGrace,
		)
	}

	for {
		if ctx.Err() != nil {
			break
		}

		if inGrace {
			if time.Since(graceStartedAt) >= disconnectGrace {
				graceExpired = true
				r.logger.Info("disconnect grace period expired; finalizing archive",
					"archive_id", r.archive.ID,
					"recorded_ms", r.recordedMS.Load(),
					"segments", len(r.segIdx.Segments),
				)
				break
			}

			resumed, err := r.tryResumeFromGrace(ctx)
			if err != nil {
				if ctx.Err() != nil {
					break
				}
				if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
					r.flagAdWarning(ctx)
					r.logger.Error("REFUSING CAPTURE during grace resume: Turbo ad-free assertion failed",
						"archive_id", r.archive.ID,
						"err", err,
					)
				} else {
					r.logger.Debug("grace period poll: stream not resumed yet",
						"archive_id", r.archive.ID,
						"elapsed", time.Since(graceStartedAt).Round(time.Second),
						"err", err,
					)
				}
			} else if resumed {
				inGrace = false
				lastNewSegmentAt = time.Now()
				r.setState(StateRecording)
				r.logger.Info("stream resumed within disconnect grace period",
					"archive_id", r.archive.ID,
					"downtime", time.Since(graceStartedAt).Round(time.Second),
				)
				if time.Since(lastDBProgressAt) >= dbProgressUpdateInterval {
					r.persistProgress(ctx)
					lastDBProgressAt = time.Now()
				}
				if !sleepContext(ctx, pollInterval) {
					break
				}
				continue
			}

			if !sleepContext(ctx, gracePollInterval) {
				break
			}
			continue
		}

		// Proactive token refresh before expiry.
		if r.mediaPlaylistURL == "" || r.needsTokenRefresh(time.Now()) {
			if err := r.refreshSourceVariant(ctx); err != nil {
				if ctx.Err() != nil {
					break
				}
				if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
					r.flagAdWarning(ctx)
					r.mediaPlaylistURL = ""
					r.logger.Error("REFUSING CAPTURE: proactive Turbo token refresh failed ad-free assertion",
						"archive_id", r.archive.ID,
						"err", err,
					)
					if time.Since(lastNewSegmentAt) > stallThreshold {
						enterGrace("token refresh ad-free assertion failure")
						continue
					}
					if !sleepContext(ctx, adRefusalBackoff) {
						break
					}
					continue
				}
				var statusErr *httpStatusError
				if errors.As(err, &statusErr) && (statusErr.StatusCode == http.StatusNotFound || statusErr.StatusCode == http.StatusGone) {
					enterGrace(fmt.Sprintf("usher returned HTTP %d during token refresh", statusErr.StatusCode))
					continue
				}
				r.logger.Warn("proactive token refresh failed; will retry",
					"archive_id", r.archive.ID,
					"err", err,
				)
				if r.mediaPlaylistURL == "" {
					if time.Since(lastNewSegmentAt) > stallThreshold {
						enterGrace("media playlist unavailable")
						continue
					}
					if !sleepContext(ctx, gracePollInterval) {
						break
					}
					continue
				}
			}
		}

		// Fetch media playlist (with immediate 403 token refresh retry).
		body, statusCode, fetchErr := r.fetchMediaPlaylist(ctx)
		if fetchErr != nil && ctx.Err() != nil {
			break
		}

		if statusCode == http.StatusForbidden || statusCode == http.StatusUnauthorized {
			r.logger.Warn("media playlist returned auth error; refreshing playback token immediately",
				"archive_id", r.archive.ID,
				"status", statusCode,
			)
			if refErr := r.refreshSourceVariant(ctx); refErr != nil {
				if ctx.Err() != nil {
					break
				}
				if errors.Is(refErr, twitch.ErrAdFreeAssertionFailed) {
					r.flagAdWarning(ctx)
					r.mediaPlaylistURL = ""
					r.logger.Error("REFUSING CAPTURE: 403 token refresh failed Turbo ad-free assertion",
						"archive_id", r.archive.ID,
						"err", refErr,
					)
					if !sleepContext(ctx, adRefusalBackoff) {
						break
					}
					continue
				}
				var statusErr *httpStatusError
				if errors.As(refErr, &statusErr) && (statusErr.StatusCode == http.StatusNotFound || statusErr.StatusCode == http.StatusGone) {
					enterGrace(fmt.Sprintf("usher returned HTTP %d after media 403", statusErr.StatusCode))
					continue
				}
				r.logger.Warn("immediate token refresh failed after media auth error",
					"archive_id", r.archive.ID,
					"err", refErr,
				)
				if time.Since(lastNewSegmentAt) > stallThreshold {
					enterGrace("stalled after media auth failure")
					continue
				}
				if !sleepContext(ctx, pollInterval) {
					break
				}
				continue
			}

			body, statusCode, fetchErr = r.fetchMediaPlaylist(ctx)
			if fetchErr != nil && ctx.Err() != nil {
				break
			}
		}

		if statusCode == http.StatusNotFound || statusCode == http.StatusGone {
			enterGrace(fmt.Sprintf("media playlist returned HTTP %d", statusCode))
			continue
		}

		if fetchErr != nil {
			r.logger.Warn("media playlist poll failed",
				"archive_id", r.archive.ID,
				"status", statusCode,
				"err", fetchErr,
			)
			if time.Since(lastNewSegmentAt) > stallThreshold {
				enterGrace("media playlist stalled for >30s")
				continue
			}
			if !sleepContext(ctx, pollInterval) {
				break
			}
			continue
		}

		pl, err := twitch.ParseMediaPlaylist(body, r.mediaPlaylistURL)
		if err != nil {
			r.logger.Warn("parse media playlist failed",
				"archive_id", r.archive.ID,
				"err", err,
			)
			if time.Since(lastNewSegmentAt) > stallThreshold {
				enterGrace("media playlist parse errors >30s")
				continue
			}
			if !sleepContext(ctx, pollInterval) {
				break
			}
			continue
		}

		committed := r.ingestPlaylistSegments(ctx, pl)
		if committed > 0 {
			lastNewSegmentAt = time.Now()
			if err := r.flushLivePlaylistAndIndex(); err != nil {
				r.logger.Error("failed to upload live playlist/segments.json",
					"archive_id", r.archive.ID,
					"err", err,
				)
			}
			if time.Since(lastDBProgressAt) >= dbProgressUpdateInterval {
				r.persistProgress(ctx)
				lastDBProgressAt = time.Now()
			}
		}

		if ctx.Err() != nil {
			break
		}

		if pl.EndList {
			enterGrace("media playlist emitted #EXT-X-ENDLIST")
			continue
		}

		if committed == 0 && time.Since(lastNewSegmentAt) > stallThreshold {
			enterGrace("no new segments received for >30s")
			continue
		}

		if !sleepContext(ctx, pollInterval) {
			break
		}
	}

	if graceExpired {
		return r.finalizeStreamEnd()
	}

	return r.checkpointShutdown()
}

func (r *LiveRecorder) tryResumeFromGrace(ctx context.Context) (bool, error) {
	variant, expiry, err := r.acquireSourceVariant(ctx)
	if err != nil {
		return false, err
	}

	pollCtx, cancel := context.WithTimeout(ctx, playlistFetchTimeout)
	defer cancel()

	body, statusCode, err := fetchPlaylist(pollCtx, r.httpClient, variant.URL)
	if err != nil {
		return false, err
	}
	if statusCode != http.StatusOK {
		return false, &httpStatusError{URL: variant.URL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	pl, err := twitch.ParseMediaPlaylist(body, variant.URL)
	if err != nil {
		return false, err
	}
	if pl.EndList {
		return false, errors.New("ingest: grace playlist still has ENDLIST")
	}

	// Check whether this playlist actually contains fresh non-ad segments before resuming.
	hasFresh := false
	for _, seg := range pl.Segments {
		if seg.IsAd {
			continue
		}
		if !r.deduper.IsDuplicate(seg) {
			hasFresh = true
			break
		}
	}
	if !hasFresh {
		return false, errors.New("ingest: grace playlist has no new segments yet")
	}

	r.mediaPlaylistURL = variant.URL
	r.tokenExpiry = expiry
	r.deduper.OnPlaylistRefresh()
	if len(r.segIdx.Segments) > 0 {
		r.forceNextDiscontinuity = true
	}

	committed := r.ingestPlaylistSegments(ctx, pl)
	if committed > 0 {
		if err := r.flushLivePlaylistAndIndex(); err != nil {
			r.logger.Error("failed to flush playlist/index after grace resume", "archive_id", r.archive.ID, "err", err)
		}
		return true, nil
	}
	return false, errors.New("ingest: failed to commit resumed segments")
}

func (r *LiveRecorder) ingestPlaylistSegments(ctx context.Context, pl *twitch.MediaPlaylist) int {
	if pl == nil {
		return 0
	}

	if pl.HasAdMarker {
		r.flagAdWarning(ctx)
		r.logger.Error("AD MARKER DETECTED in live HLS media playlist; refusing ad segments",
			"archive_id", r.archive.ID,
			"reason", pl.AdMarkerReason,
		)
	}

	committed := 0
	for _, seg := range pl.Segments {
		if ctx.Err() != nil {
			break
		}
		if seg.IsAd {
			r.flagAdWarning(ctx)
			r.logger.Error("REFUSING AD SEGMENT in live HLS playlist",
				"archive_id", r.archive.ID,
				"seq", seg.Seq,
				"uri", seg.URI,
			)
			if len(r.segIdx.Segments) > 0 {
				r.forceNextDiscontinuity = true
			}
			continue
		}
		if r.deduper.IsDuplicate(seg) {
			continue
		}

		// Allow this single in-flight segment up to 10s to finish if daemon SIGTERM arrives mid-transfer.
		segCtx, cancelSeg := inFlightSegmentContext(ctx, segmentTransferTimeout, gracefulShutdownTimeout)
		data, err := downloadSegmentWithRetry(segCtx, r.httpClient, seg.URL, maxSegmentBytes, segmentDownloadAttempts)
		if err != nil {
			cancelSeg()
			r.logger.Warn("failed to download live segment",
				"archive_id", r.archive.ID,
				"source_seq", seg.Seq,
				"url", seg.URL,
				"err", err,
			)
			if len(r.segIdx.Segments) > 0 {
				r.forceNextDiscontinuity = true
			}
			var statusErr *httpStatusError
			if errors.As(err, &statusErr) && (statusErr.StatusCode == http.StatusForbidden || statusErr.StatusCode == http.StatusUnauthorized) {
				// Force immediate token refresh on next tick.
				r.tokenExpiry = time.Time{}
				break
			}
			continue
		}

		seq := r.nextSeq
		segKey := h264SegmentKey(r.archive.ID, seq)
		if err := r.uploadSegmentWithRetry(segCtx, segKey, data); err != nil {
			cancelSeg()
			r.logger.Error("failed to upload live segment to MinIO",
				"archive_id", r.archive.ID,
				"seq", seq,
				"key", segKey,
				"err", err,
			)
			if len(r.segIdx.Segments) > 0 {
				r.forceNextDiscontinuity = true
			}
			continue
		}
		cancelSeg()

		// Commit segment metadata and advance authoritative OffsetClock ONLY after MinIO commit succeeds.
		r.deduper.MarkSeen(seg)

		durMS := seg.DurationMS
		if durMS < 0 {
			durMS = 0
		}
		startMS := r.segIdx.TotalDurationMS
		discontinuity := seg.Discontinuity || r.forceNextDiscontinuity
		r.forceNextDiscontinuity = false

		pdtStr := ""
		if !seg.ProgramDate.IsZero() {
			pdtStr = seg.ProgramDate.UTC().Format(time.RFC3339Nano)
		}

		entry := storage.SegmentEntry{
			Seq:           seq,
			Key:           segKey,
			StartMS:       startMS,
			DurationMS:    durMS,
			Bytes:         int64(len(data)),
			Discontinuity: discontinuity,
			Muted:         seg.Muted,
			PDT:           pdtStr,
		}
		r.segIdx.Segments = append(r.segIdx.Segments, entry)
		r.segIdx.TotalDurationMS = startMS + durMS
		r.sourceSizeBytes += int64(len(data))
		r.nextSeq++
		r.advanceOffsetClock(r.segIdx.TotalDurationMS)
		if sess := r.getLiveLinkSession(); sess != nil {
			sess.OnSegment(startMS, durMS, data, r.CurrentGameName())
		}
		committed++
	}

	return committed
}

func (r *LiveRecorder) uploadSegmentWithRetry(ctx context.Context, key string, data []byte) error {
	var lastErr error
	for attempt := 0; attempt < segmentDownloadAttempts; attempt++ {
		if err := r.store.PutBytes(ctx, key, data, "video/mp2t", ""); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt+1 < segmentDownloadAttempts {
			wait := segmentRetryBaseWait << attempt
			if !sleepContext(ctx, wait) {
				return ctx.Err()
			}
		}
	}
	return lastErr
}

func (r *LiveRecorder) acquireSourceVariant(ctx context.Context) (*twitch.Variant, time.Time, error) {
	tok, err := r.gql.GetLivePlaybackToken(ctx, r.cfg.TwitchChannelLogin)
	if err != nil {
		if errors.Is(err, twitch.ErrAdFreeAssertionFailed) {
			r.logger.Error("REFUSING CAPTURE: live PlaybackAccessToken failed Turbo ad-free guarantee",
				"channel", r.cfg.TwitchChannelLogin,
				"err", err,
			)
		}
		return nil, time.Time{}, err
	}

	masterURL := twitch.LiveMasterPlaylistURL(r.cfg.TwitchChannelLogin, tok)
	fetchCtx, cancel := context.WithTimeout(ctx, playlistFetchTimeout)
	defer cancel()

	body, statusCode, err := fetchPlaylist(fetchCtx, r.httpClient, masterURL)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("ingest: fetch usher master playlist: %w", err)
	}
	if statusCode != http.StatusOK {
		return nil, time.Time{}, &httpStatusError{
			URL:        masterURL,
			StatusCode: statusCode,
			Status:     http.StatusText(statusCode),
		}
	}

	variants, err := twitch.ParseMasterPlaylist(body)
	if err != nil {
		return nil, time.Time{}, fmt.Errorf("ingest: parse usher master playlist: %w", err)
	}

	minHeight := r.cfg.TwitchMinSourceHeight
	if minHeight < 1080 {
		minHeight = 1080
	}
	variant, err := twitch.SelectSourceVariant(variants, minHeight)
	if err != nil {
		r.logger.Error("REFUSING CAPTURE: no >=1080p chunked source variant available",
			"channel", r.cfg.TwitchChannelLogin,
			"min_height", minHeight,
			"err", err,
		)
		return nil, time.Time{}, err
	}
	if variant.Width < minSourceWidth {
		err := fmt.Errorf("%w: chunked source width %d < %d (%dx%d)",
			twitch.ErrNo1080pSource, variant.Width, minSourceWidth, variant.Width, variant.Height)
		r.logger.Error("REFUSING CAPTURE: source variant width below 1920",
			"channel", r.cfg.TwitchChannelLogin,
			"width", variant.Width,
			"height", variant.Height,
		)
		return nil, time.Time{}, err
	}

	return variant, tok.ExpiresAt(), nil
}

func (r *LiveRecorder) refreshSourceVariant(ctx context.Context) error {
	variant, expiry, err := r.acquireSourceVariant(ctx)
	if err != nil {
		return err
	}
	r.mediaPlaylistURL = variant.URL
	r.tokenExpiry = expiry
	r.deduper.OnPlaylistRefresh()
	r.logger.Info("refreshed live playback token and Usher variant URL",
		"archive_id", r.archive.ID,
		"token_expires", expiry.Format(time.RFC3339),
	)
	return nil
}

func (r *LiveRecorder) needsTokenRefresh(now time.Time) bool {
	if r.tokenExpiry.IsZero() {
		return true
	}
	lead := r.cfg.TokenRefreshLead()
	if lead <= 0 {
		lead = 2 * time.Minute
	}
	return !now.Add(lead).Before(r.tokenExpiry)
}

func (r *LiveRecorder) fetchMediaPlaylist(ctx context.Context) (string, int, error) {
	pollCtx, cancel := context.WithTimeout(ctx, playlistFetchTimeout)
	defer cancel()
	return fetchPlaylist(pollCtx, r.httpClient, r.mediaPlaylistURL)
}

func (r *LiveRecorder) flushLivePlaylistAndIndex() error {
	flushCtx, cancel := context.WithTimeout(context.Background(), gracefulShutdownTimeout)
	defer cancel()

	m3u8 := RenderHLSPlaylist(r.segIdx, false)
	if err := r.store.PutBytes(flushCtx, r.hlsH264Key, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return fmt.Errorf("ingest: upload live playlist %q: %w", r.hlsH264Key, err)
	}
	if err := r.store.PutSegmentIndex(flushCtx, r.segmentIndexKey, r.segIdx); err != nil {
		return fmt.Errorf("ingest: upload live segment index %q: %w", r.segmentIndexKey, err)
	}
	return nil
}

func (r *LiveRecorder) persistProgress(ctx context.Context) {
	chatChunks := 0
	if r.chatChunkCountFn != nil {
		chatChunks = r.chatChunkCountFn()
	}
	dbCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := r.db.UpdateArchiveProgress(dbCtx, r.archive.ID, r.segIdx.TotalDurationMS, r.sourceSizeBytes, chatChunks); err != nil {
		if ctx.Err() == nil {
			r.logger.Warn("failed to update archive progress in DB",
				"archive_id", r.archive.ID,
				"err", err,
			)
		}
	}
}

func (r *LiveRecorder) flagAdWarning(_ context.Context) {
	r.hasAdWarning.Store(true)
	if r.archive == nil {
		return
	}
	r.flagAdWarningForID(r.archive.ID)
}

func (r *LiveRecorder) flagAdWarningForID(archiveID uuid.UUID) {
	r.hasAdWarning.Store(true)
	if archiveID == uuid.Nil {
		return
	}
	dbCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := r.db.SetArchiveAdWarning(dbCtx, archiveID, true); err != nil {
		r.logger.Warn("failed to set archive ad warning in DB",
			"archive_id", archiveID,
			"err", err,
		)
	}
}

func (r *LiveRecorder) finalizeStreamEnd() (LiveRunResult, error) {
	defer r.setState(StateOffline)
	if sess := r.takeLiveLinkSession(); sess != nil {
		sess.Close(true)
	}

	finCtx, cancel := context.WithTimeout(context.Background(), finalizeTimeout)
	defer cancel()

	chatChunks := 0
	if r.stopChatFn != nil {
		chatChunks = r.stopChatFn(finCtx)
	} else if r.chatChunkCountFn != nil {
		chatChunks = r.chatChunkCountFn()
	}

	streamID := derefString(r.archive.TwitchStreamID)
	res := LiveRunResult{
		ArchiveID:  r.archive.ID,
		StreamID:   streamID,
		Title:      r.archive.Title,
		Finalized:  true,
		DurationMS: r.segIdx.TotalDurationMS,
		TotalBytes: r.sourceSizeBytes,
	}

	if len(r.segIdx.Segments) == 0 {
		r.logger.Warn("stream ended before any segments were committed; marking archive failed",
			"archive_id", r.archive.ID,
		)
		if err := r.db.MarkArchiveFailed(finCtx, r.archive.ID, "stream ended before any video segments were captured"); err != nil {
			return res, fmt.Errorf("ingest: mark empty live archive failed: %w", err)
		}
		res.Finalized = false
		return res, nil
	}

	// Write finalized VOD playlist (#EXT-X-ENDLIST) and final segments.json.
	m3u8 := RenderHLSPlaylist(r.segIdx, true)
	if err := r.store.PutBytes(finCtx, r.hlsH264Key, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
		return res, fmt.Errorf("ingest: upload finalized VOD playlist %q: %w", r.hlsH264Key, err)
	}
	if err := r.store.PutSegmentIndex(finCtx, r.segmentIndexKey, r.segIdx); err != nil {
		return res, fmt.Errorf("ingest: upload finalized segment index %q: %w", r.segmentIndexKey, err)
	}

	// Close the last chapter's duration cleanly if one exists.
	r.closeFinalChapter(finCtx, r.segIdx.TotalDurationMS)

	err := r.db.FinalizeRecording(finCtx, db.FinalizeRecordingParams{
		ArchiveID:       r.archive.ID,
		EndedAt:         time.Now().UTC(),
		DurationMS:      r.segIdx.TotalDurationMS,
		SourceSizeBytes: r.sourceSizeBytes,
		HLSH264Key:      r.hlsH264Key,
		SegmentIndexKey: r.segmentIndexKey,
		ChatChunkCount:  chatChunks,
	})
	if err != nil {
		return res, fmt.Errorf("ingest: finalize archive %s in DB: %w", r.archive.ID, err)
	}

	r.logger.Info("finalized live archive recording",
		"archive_id", r.archive.ID,
		"segments", len(r.segIdx.Segments),
		"duration_ms", r.segIdx.TotalDurationMS,
		"source_size_bytes", r.sourceSizeBytes,
		"chat_chunks", chatChunks,
	)

	return res, nil
}

func (r *LiveRecorder) checkpointShutdown() (LiveRunResult, error) {
	defer r.setState(StateOffline)
	if sess := r.takeLiveLinkSession(); sess != nil {
		sess.Close(false)
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), gracefulShutdownTimeout)
	defer cancel()

	// Flush latest EVENT playlist and segments.json so restart can resume seamlessly.
	if r.segIdx != nil && len(r.segIdx.Segments) > 0 {
		m3u8 := RenderHLSPlaylist(r.segIdx, false)
		if err := r.store.PutBytes(shutdownCtx, r.hlsH264Key, []byte(m3u8), "application/vnd.apple.mpegurl", ""); err != nil {
			r.logger.Error("graceful shutdown: failed to flush EVENT playlist",
				"archive_id", r.archive.ID,
				"err", err,
			)
		}
		if err := r.store.PutSegmentIndex(shutdownCtx, r.segmentIndexKey, r.segIdx); err != nil {
			r.logger.Error("graceful shutdown: failed to flush segments.json",
				"archive_id", r.archive.ID,
				"err", err,
			)
		}
	}

	chatChunks := 0
	if r.stopChatFn != nil {
		chatChunks = r.stopChatFn(shutdownCtx)
	} else if r.chatChunkCountFn != nil {
		chatChunks = r.chatChunkCountFn()
	}

	if err := r.db.UpdateArchiveProgress(shutdownCtx, r.archive.ID, r.segIdx.TotalDurationMS, r.sourceSizeBytes, chatChunks); err != nil {
		r.logger.Warn("graceful shutdown: failed to persist checkpoint progress",
			"archive_id", r.archive.ID,
			"err", err,
		)
	}

	r.logger.Info("checkpointed live archive for seamless resume on restart",
		"archive_id", r.archive.ID,
		"segments", len(r.segIdx.Segments),
		"recorded_ms", r.segIdx.TotalDurationMS,
		"source_size_bytes", r.sourceSizeBytes,
	)

	return LiveRunResult{
		ArchiveID:   r.archive.ID,
		StreamID:    derefString(r.archive.TwitchStreamID),
		Title:       r.archive.Title,
		Finalized:   false,
		Interrupted: true,
		DurationMS:  r.segIdx.TotalDurationMS,
		TotalBytes:  r.sourceSizeBytes,
	}, nil
}

func (r *LiveRecorder) closeFinalChapter(ctx context.Context, totalDurationMS int64) {
	chapters, err := r.db.ListChapters(ctx, r.archive.ID)
	if err != nil || len(chapters) == 0 {
		return
	}
	last := chapters[len(chapters)-1]
	if last.DurationMS == 0 && totalDurationMS > last.OffsetMS {
		last.DurationMS = totalDurationMS - last.OffsetMS
		if _, err := r.db.InsertChapterAndClosePrevious(ctx, last); err != nil {
			r.logger.Warn("failed to close final chapter duration",
				"archive_id", r.archive.ID,
				"err", err,
			)
		}
	}
}

func newIngestHTTPClient() *http.Client {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     true,
	}
	return &http.Client{Transport: transport}
}

func fetchPlaylist(ctx context.Context, client *http.Client, targetURL string) (string, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return "", 0, fmt.Errorf("ingest: build playlist request: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.apple.mpegurl, application/x-mpegurl, text/plain, */*")

	resp, err := client.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("ingest: fetch playlist: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", resp.StatusCode, &httpStatusError{
			URL:        targetURL,
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
		}
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPlaylistBytes+1))
	if err != nil {
		return "", resp.StatusCode, fmt.Errorf("ingest: read playlist body: %w", err)
	}
	if len(raw) > maxPlaylistBytes {
		return "", resp.StatusCode, fmt.Errorf("ingest: playlist exceeded %d bytes safety cap", maxPlaylistBytes)
	}
	return string(raw), resp.StatusCode, nil
}

func downloadSegmentWithRetry(ctx context.Context, client *http.Client, segURL string, maxBytes int64, maxAttempts int) ([]byte, error) {
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		data, err := downloadSegmentOnce(ctx, client, segURL, maxBytes)
		if err == nil {
			return data, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var statusErr *httpStatusError
		if errors.As(err, &statusErr) && (statusErr.StatusCode == http.StatusForbidden || statusErr.StatusCode == http.StatusUnauthorized) {
			return nil, err
		}
		if attempt+1 < maxAttempts {
			wait := segmentRetryBaseWait << attempt
			if !sleepContext(ctx, wait) {
				return nil, ctx.Err()
			}
		}
	}
	return nil, lastErr
}

func downloadSegmentOnce(ctx context.Context, client *http.Client, segURL string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, segURL, nil)
	if err != nil {
		return nil, fmt.Errorf("ingest: build segment request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ingest: download segment: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &httpStatusError{
			URL:        segURL,
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
		}
	}
	if resp.ContentLength > maxBytes {
		return nil, fmt.Errorf("ingest: segment Content-Length %d exceeds safety cap %d", resp.ContentLength, maxBytes)
	}

	var buf bytes.Buffer
	if resp.ContentLength > 0 && resp.ContentLength <= maxBytes {
		buf.Grow(int(resp.ContentLength))
	}
	n, err := io.Copy(&buf, io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("ingest: read segment body: %w", err)
	}
	if n > maxBytes {
		return nil, fmt.Errorf("ingest: segment body exceeded safety cap %d bytes", maxBytes)
	}
	if n == 0 {
		return nil, errors.New("ingest: downloaded empty segment")
	}
	return buf.Bytes(), nil
}

// inFlightSegmentContext returns a context that allows normalTimeout while parent is active,
// and if parent is cancelled mid-transfer, grants up to shutdownGrace so the single in-flight
// segment finishes cleanly before shutdown checkpointing.
func inFlightSegmentContext(parent context.Context, normalTimeout, shutdownGrace time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), normalTimeout)
	stop := make(chan struct{})
	go func() {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-parent.Done():
			timer := time.NewTimer(shutdownGrace)
			defer timer.Stop()
			select {
			case <-timer.C:
				cancel()
			case <-stop:
			case <-ctx.Done():
			}
		}
	}()
	return ctx, func() {
		close(stop)
		cancel()
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func h264PlaylistKey(archiveID uuid.UUID) string {
	return fmt.Sprintf("archives/%s/h264/playlist.m3u8", archiveID.String())
}

func h264SegmentIndexKey(archiveID uuid.UUID) string {
	return fmt.Sprintf("archives/%s/h264/segments.json", archiveID.String())
}

func h264SegmentKey(archiveID uuid.UUID, seq int) string {
	return fmt.Sprintf("archives/%s/h264/seg_%06d.ts", archiveID.String(), seq)
}

func sanitizeFPS(fps float64) float64 {
	if fps <= 0 || math.IsNaN(fps) || math.IsInf(fps, 0) || fps >= 1000 {
		return defaultSourceFPS
	}
	return math.Round(fps*1000) / 1000
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

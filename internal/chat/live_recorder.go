package chat

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	// DefaultTwitchIRCWSURL is Twitch's official TLS IRC-over-WebSocket endpoint.
	DefaultTwitchIRCWSURL = "wss://irc-ws.chat.twitch.tv:443"

	defaultTailFlushInterval    = 20 * time.Second
	defaultEmoteRefreshInterval = 30 * time.Minute
	defaultLiveFlushInterval    = 120 * time.Millisecond
	defaultLiveBatchMax         = 25
	ircReadLimitBytes           = 1 << 20 // 1 MiB
	ircWriteTimeout             = 10 * time.Second
	ircDialTimeout              = 15 * time.Second
	ircInitialBackoff           = 1 * time.Second
	ircMaxBackoff               = 30 * time.Second
	ircStableConnThreshold      = 30 * time.Second
	liveFinalizeTimeout         = 30 * time.Second
	liveEmoteMirrorWorkers      = 4
	liveEmoteMirrorQueueSize    = 256
)

// OffsetClock provides the authoritative stream recording offset in milliseconds
// (anchored to the Live HLS Recorder's committed recorded_ms).
type OffsetClock interface {
	CurrentOffsetMS() int64
}

// archiveManifestUpdater abstracts the subset of *db.Store used to persist chat metadata.
type archiveManifestUpdater interface {
	UpdateArchiveEmoteManifest(ctx context.Context, id uuid.UUID, emoteManifestKey string, chatChunkCount int) error
}

// liveChatStore abstracts the subset of *storage.Client used by LiveRecorder
// to resume, verify, and persist chat manifests and chunks.
type liveChatStore interface {
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
	GetBytes(ctx context.Context, key string) ([]byte, error)
	Exists(ctx context.Context, key string) (bool, error)
}

// EventPublisher publishes real-time live chat events onto the server event bus.
type EventPublisher interface {
	Publish(topic string, evt events.Event)
}

// LiveRecorderConfig configures a LiveRecorder instance.
type LiveRecorderConfig struct {
	ArchiveID     uuid.UUID
	ChannelLogin  string
	BroadcasterID string
	Clock         OffsetClock
	IRCURL        string
	BucketMS      int64
	TailFlush     time.Duration
	EmoteRefresh  time.Duration
	LiveFlush     time.Duration
	LiveBatchMax  int
	Events        EventPublisher
	DB            *db.Store
	Store         *storage.Client
	Mirror        *EmoteMirror
	Logger        *slog.Logger
}

type twitchEmoteRef struct {
	id   string
	code string
}

type rolloverChunk struct {
	chunk     Chunk
	synthetic bool // true for empty gap-fill chunks that must never overwrite existing chunks
}

// LiveRecorder connects anonymously to Twitch IRC over WebSocket, anchors all
// incoming chat messages to an OffsetClock, buffers them into 5-minute gzipped
// chunks in MinIO with periodic live tail flushes, and snapshots/refreshes emotes.
type LiveRecorder struct {
	archiveID     uuid.UUID
	channelLogin  string
	broadcasterID string
	clock         OffsetClock
	ircURL        string
	bucketMS      int64
	tailFlush     time.Duration
	emoteRefresh  time.Duration
	liveFlush     time.Duration
	liveBatchMax  int

	events EventPublisher
	db     archiveManifestUpdater
	store  liveChatStore
	mirror *EmoteMirror
	logger *slog.Logger

	mu                 sync.Mutex
	activeChunkIdx     int
	activeMessages     []Message
	activeDirty        bool
	sealedUpTo         int
	chunkCount         int
	manifest           *Manifest
	manifestDirty      bool
	manifestUploaded   bool
	queuedTwitchEmotes map[string]struct{}
	userMsgs           map[string][]Message

	livePublishMu   sync.Mutex
	liveMu          sync.Mutex
	liveQueue       []Message
	liveEmotes      map[string]ManifestEmote
	liveLastPublish time.Time
	liveNotifyCh    chan struct{}

	flushMu    sync.Mutex
	rolloverWG sync.WaitGroup

	stateMu   sync.Mutex
	started   bool
	finalized bool
	stopOnce  sync.Once
	stopCh    chan struct{}
	doneCh    chan struct{}

	emoteCh chan twitchEmoteRef
}

// NewLiveRecorder constructs a LiveRecorder with defaults applied.
func NewLiveRecorder(cfg LiveRecorderConfig) (*LiveRecorder, error) {
	if cfg.ArchiveID == uuid.Nil {
		return nil, errors.New("chat: LiveRecorderConfig.ArchiveID is required")
	}
	channel := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(cfg.ChannelLogin), "#"))
	if channel == "" {
		return nil, errors.New("chat: LiveRecorderConfig.ChannelLogin is required")
	}
	if cfg.Clock == nil {
		return nil, errors.New("chat: LiveRecorderConfig.Clock is required")
	}

	ircURL := strings.TrimSpace(cfg.IRCURL)
	if ircURL == "" {
		ircURL = DefaultTwitchIRCWSURL
	}
	bucketMS := cfg.BucketMS
	if bucketMS <= 0 {
		bucketMS = DefaultBucketMS
	}
	tailFlush := cfg.TailFlush
	if tailFlush <= 0 {
		tailFlush = defaultTailFlushInterval
	}
	emoteRefresh := cfg.EmoteRefresh
	if emoteRefresh <= 0 {
		emoteRefresh = defaultEmoteRefreshInterval
	}
	liveFlush := cfg.LiveFlush
	if liveFlush <= 0 {
		liveFlush = defaultLiveFlushInterval
	}
	liveBatchMax := cfg.LiveBatchMax
	if liveBatchMax <= 0 {
		liveBatchMax = defaultLiveBatchMax
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	r := &LiveRecorder{
		archiveID:          cfg.ArchiveID,
		channelLogin:       channel,
		broadcasterID:      strings.TrimSpace(cfg.BroadcasterID),
		clock:              cfg.Clock,
		ircURL:             ircURL,
		bucketMS:           bucketMS,
		tailFlush:          tailFlush,
		emoteRefresh:       emoteRefresh,
		liveFlush:          liveFlush,
		liveBatchMax:       liveBatchMax,
		events:             cfg.Events,
		mirror:             cfg.Mirror,
		logger:             logger,
		activeChunkIdx:     -1,
		sealedUpTo:         -1,
		manifest:           NewManifest(bucketMS),
		queuedTwitchEmotes: make(map[string]struct{}),
		userMsgs:           make(map[string][]Message),
		liveNotifyCh:       make(chan struct{}, 1),
		stopCh:             make(chan struct{}),
		doneCh:             make(chan struct{}),
		emoteCh:            make(chan twitchEmoteRef, liveEmoteMirrorQueueSize),
	}
	if cfg.DB != nil {
		r.db = cfg.DB
	}
	if cfg.Store != nil {
		r.store = cfg.Store
	}
	return r, nil
}

// NewLiveRecorderFromConfig is a convenience constructor wiring LiveRecorder from application config.Config.
func NewLiveRecorderFromConfig(
	appCfg config.Config,
	archiveID uuid.UUID,
	clock OffsetClock,
	database *db.Store,
	store *storage.Client,
	mirror *EmoteMirror,
	logger *slog.Logger,
) (*LiveRecorder, error) {
	return NewLiveRecorder(LiveRecorderConfig{
		ArchiveID:     archiveID,
		ChannelLogin:  appCfg.TwitchChannelLogin,
		BroadcasterID: appCfg.TwitchBroadcasterID,
		Clock:         clock,
		BucketMS:      appCfg.ChatChunkDurationMS,
		TailFlush:     appCfg.ChatTailFlush(),
		EmoteRefresh:  appCfg.EmoteRefreshInterval(),
		DB:            database,
		Store:         store,
		Mirror:        mirror,
		Logger:        logger,
	})
}

// ChunkCount returns the number of chat chunks committed to storage so far.
func (r *LiveRecorder) ChunkCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.chunkCount
}

// UserMessageCount returns the total number of live-recorded messages authored by
// the given Twitch user ID.
func (r *LiveRecorder) UserMessageCount(userID string) int {
	uid := NormalizeUserID(userID)
	if uid == "" {
		return 0
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.userMsgs[uid])
}

// UserMessages returns a chronological copy of all live-recorded messages authored by
// the given Twitch user ID.
func (r *LiveRecorder) UserMessages(userID string) []Message {
	uid := NormalizeUserID(userID)
	if uid == "" {
		return []Message{}
	}
	r.mu.Lock()
	msgs := r.userMsgs[uid]
	if len(msgs) == 0 {
		r.mu.Unlock()
		return []Message{}
	}
	cp := make([]Message, len(msgs))
	copy(cp, msgs)
	r.mu.Unlock()
	return MergeSortedUserMessages(cp)
}

// Run starts the live chat recorder and blocks until ctx is cancelled or Stop is called.
// Before returning, it seals any active chunk, uploads the final manifest.json, and updates PostgreSQL.
func (r *LiveRecorder) Run(ctx context.Context) error {
	r.stateMu.Lock()
	if r.started {
		r.stateMu.Unlock()
		return errors.New("chat: LiveRecorder already started")
	}
	r.started = true
	r.stateMu.Unlock()
	defer close(r.doneCh)

	runCtx, cancelRun := context.WithCancel(ctx)
	defer cancelRun()

	go func() {
		select {
		case <-r.stopCh:
			cancelRun()
		case <-runCtx.Done():
		}
	}()

	// Restore any previously recorded manifest and active chunk state before
	// refreshing emotes or joining IRC so restarts never clobber prior chunks.
	resumePriorChunks := r.resumeExistingState(runCtx)

	// Initial emote & badge snapshot so live DVR viewers have manifest.json immediately.
	r.refreshEmotes(runCtx, true)

	// Start bounded lazy native Twitch emote mirror workers.
	var emoteWG sync.WaitGroup
	if r.mirror != nil {
		for i := 0; i < liveEmoteMirrorWorkers; i++ {
			emoteWG.Add(1)
			go func() {
				defer emoteWG.Done()
				r.emoteMirrorWorker(runCtx)
			}()
		}
	}

	// Start periodic tail flush, emote refresh, and real-time SSE micro-batch loops.
	var bgWG sync.WaitGroup
	if resumePriorChunks > 0 && r.store != nil {
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			r.backfillResumedUserMsgs(runCtx, resumePriorChunks)
		}()
	}
	bgWG.Add(3)
	go func() {
		defer bgWG.Done()
		r.tailFlushLoop(runCtx)
	}()
	go func() {
		defer bgWG.Done()
		r.emoteRefreshLoop(runCtx)
	}()
	go func() {
		defer bgWG.Done()
		r.livePublishLoop(runCtx)
	}()

	// Connect and consume IRC messages with exponential backoff until runCtx is cancelled.
	r.ircReconnectLoop(runCtx)

	// Stop background loops and wait for them to exit before final seal.
	cancelRun()
	bgWG.Wait()
	emoteWG.Wait()
	r.rolloverWG.Wait()

	// Final seal uses a detached timeout context because ctx/runCtx is already cancelled.
	sealCtx, cancelSeal := context.WithTimeout(context.Background(), liveFinalizeTimeout)
	defer cancelSeal()

	if err := r.finalizeOnce(sealCtx); err != nil {
		r.logger.Error("chat: finalize live recording failed", "archive_id", r.archiveID, "err", err)
		return err
	}
	return nil
}

// Stop signals a running LiveRecorder to disconnect cleanly, waits for finalization,
// and ensures the final chunk and manifest are sealed using ctx.
func (r *LiveRecorder) Stop(ctx context.Context) error {
	r.stopOnce.Do(func() {
		close(r.stopCh)
	})

	r.stateMu.Lock()
	started := r.started
	r.stateMu.Unlock()

	if started {
		select {
		case <-r.doneCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	return r.finalizeOnce(ctx)
}

func (r *LiveRecorder) finalizeOnce(ctx context.Context) error {
	r.stateMu.Lock()
	if r.finalized {
		r.stateMu.Unlock()
		return nil
	}
	r.stateMu.Unlock()

	err := r.sealFinal(ctx)
	if err == nil {
		r.stateMu.Lock()
		r.finalized = true
		r.stateMu.Unlock()
	}
	return err
}

func (r *LiveRecorder) resumeExistingState(ctx context.Context) int {
	if r.store == nil {
		return 0
	}

	var (
		restoredManifestCount int
		restoredEmotes        int
		restoredActiveMsgs    int
	)

	// 1. Restore existing manifest.json (chunk_count, badges, channel & native Twitch emotes).
	manifestKey := ManifestKey(r.archiveID)
	manifestExists, err := r.store.Exists(ctx, manifestKey)
	if err != nil {
		if ctx.Err() == nil {
			r.logger.Warn("chat: check existing manifest on resume failed",
				"archive_id", r.archiveID,
				"key", manifestKey,
				"err", err,
			)
		}
	} else if manifestExists {
		raw, getErr := r.store.GetBytes(ctx, manifestKey)
		if getErr != nil {
			if ctx.Err() == nil {
				r.logger.Warn("chat: download existing manifest on resume failed",
					"archive_id", r.archiveID,
					"key", manifestKey,
					"err", getErr,
				)
			}
		} else {
			var existing Manifest
			if unmarshalErr := json.Unmarshal(raw, &existing); unmarshalErr != nil {
				r.logger.Warn("chat: parse existing manifest on resume failed",
					"archive_id", r.archiveID,
					"key", manifestKey,
					"err", unmarshalErr,
				)
			} else {
				r.mu.Lock()
				r.manifest.Merge(&existing)
				if existing.ChunkCount > r.chunkCount {
					r.chunkCount = existing.ChunkCount
				}
				if r.chunkCount > r.manifest.ChunkCount {
					r.manifest.ChunkCount = r.chunkCount
				}
				for _, em := range existing.Emotes {
					if em.Provider == db.ProviderTwitch {
						if id := twitchEmoteIDFromMediaURL(em.URL); id != "" {
							r.queuedTwitchEmotes[id] = struct{}{}
						}
					}
				}
				restoredManifestCount = r.chunkCount
				restoredEmotes = len(r.manifest.Emotes)
				r.mu.Unlock()
			}
		}
	}

	// 2. Determine the resumed active bucket from the authoritative HLS offset clock.
	resumeChunkIdx := ChunkIndexForOffset(r.clock.CurrentOffsetMS(), r.bucketMS)
	chunkKey := ChunkKey(r.archiveID, resumeChunkIdx)

	chunkExists, chunkErr := r.store.Exists(ctx, chunkKey)
	if chunkErr != nil && ctx.Err() == nil {
		r.logger.Warn("chat: check existing active chunk on resume failed",
			"archive_id", r.archiveID,
			"chunk_index", resumeChunkIdx,
			"key", chunkKey,
			"err", chunkErr,
		)
	}

	if chunkExists {
		var restoredMsgs []Message
		rawChunk, getErr := r.store.GetBytes(ctx, chunkKey)
		if getErr != nil {
			if ctx.Err() == nil {
				r.logger.Warn("chat: download existing active chunk on resume failed",
					"archive_id", r.archiveID,
					"chunk_index", resumeChunkIdx,
					"key", chunkKey,
					"err", getErr,
				)
			}
		} else {
			decoded, decErr := DecodeChunkGzip(rawChunk)
			if decErr != nil {
				r.logger.Warn("chat: decode existing active chunk on resume failed",
					"archive_id", r.archiveID,
					"chunk_index", resumeChunkIdx,
					"key", chunkKey,
					"err", decErr,
				)
			} else {
				restoredMsgs = decoded.Messages
			}
		}

		r.mu.Lock()
		r.sealedUpTo = resumeChunkIdx - 1
		r.activeChunkIdx = resumeChunkIdx
		r.activeMessages = restoredMsgs
		for _, m := range restoredMsgs {
			if uid := NormalizeUserID(m.UserID); uid != "" {
				r.userMsgs[uid] = append(r.userMsgs[uid], m)
			}
		}
		r.activeDirty = false
		if resumeChunkIdx+1 > r.chunkCount {
			r.chunkCount = resumeChunkIdx + 1
		}
		if r.chunkCount > r.manifest.ChunkCount {
			r.manifest.ChunkCount = r.chunkCount
		}
		restoredActiveMsgs = len(restoredMsgs)
		restoredManifestCount = r.chunkCount
		r.mu.Unlock()
	} else if resumeChunkIdx > 0 || restoredManifestCount > 0 {
		r.mu.Lock()
		r.sealedUpTo = resumeChunkIdx - 1
		r.activeChunkIdx = resumeChunkIdx
		r.activeMessages = nil
		r.activeDirty = false
		if resumeChunkIdx > r.chunkCount {
			r.chunkCount = resumeChunkIdx
		}
		if r.chunkCount > r.manifest.ChunkCount {
			r.manifest.ChunkCount = r.chunkCount
		}
		restoredManifestCount = r.chunkCount
		r.mu.Unlock()
	} else {
		return 0
	}

	r.logger.Info("chat: resumed live recording state from storage",
		"archive_id", r.archiveID,
		"resume_chunk_idx", resumeChunkIdx,
		"chunk_count", restoredManifestCount,
		"restored_active_messages", restoredActiveMsgs,
		"restored_emotes", restoredEmotes,
	)
	return resumeChunkIdx
}

func (r *LiveRecorder) backfillResumedUserMsgs(ctx context.Context, priorChunkCount int) {
	if priorChunkCount <= 0 || r.store == nil {
		return
	}

	chunkMsgs := make([][]Message, priorChunkCount)
	workers := 4
	if priorChunkCount < workers {
		workers = priorChunkCount
	}
	jobs := make(chan int, priorChunkCount)
	for i := 0; i < priorChunkCount; i++ {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				key := ChunkKey(r.archiveID, idx)
				raw, err := r.store.GetBytes(ctx, key)
				if err != nil {
					if !storage.IsNotFound(err) && ctx.Err() == nil {
						r.logger.Warn("chat: load prior chunk for live user index failed",
							"archive_id", r.archiveID,
							"chunk_index", idx,
							"err", err,
						)
					}
					continue
				}
				decoded, decErr := DecodeChunkGzip(raw)
				if decErr != nil {
					r.logger.Warn("chat: decode prior chunk for live user index failed",
						"archive_id", r.archiveID,
						"chunk_index", idx,
						"err", decErr,
					)
					continue
				}
				chunkMsgs[idx] = decoded.Messages
			}
		}()
	}
	wg.Wait()

	if ctx.Err() != nil {
		return
	}

	priorByUser := make(map[string][]Message)
	totalRestored := 0
	for _, msgs := range chunkMsgs {
		for _, m := range msgs {
			uid := NormalizeUserID(m.UserID)
			if uid == "" {
				continue
			}
			priorByUser[uid] = append(priorByUser[uid], m)
			totalRestored++
		}
	}
	if totalRestored == 0 {
		return
	}

	r.mu.Lock()
	for userKey, prior := range priorByUser {
		if existing := r.userMsgs[userKey]; len(existing) > 0 {
			r.userMsgs[userKey] = MergeSortedUserMessages(prior, existing)
		} else {
			r.userMsgs[userKey] = prior
		}
	}
	r.mu.Unlock()

	r.logger.Info("chat: backfilled resumed live user message index",
		"archive_id", r.archiveID,
		"prior_chunks", priorChunkCount,
		"users", len(priorByUser),
		"messages", totalRestored,
	)
}

func twitchEmoteIDFromMediaURL(rawURL string) string {
	const prefix = "/media/assets/emotes/twitch/"
	rest, ok := strings.CutPrefix(strings.TrimSpace(rawURL), prefix)
	if !ok || rest == "" {
		return ""
	}
	id, _, _ := strings.Cut(rest, "/")
	return strings.TrimSpace(id)
}

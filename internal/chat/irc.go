package chat

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/coder/websocket"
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

// LiveChatBatch is the JSON payload published on events.TopicChat as events.ChatMessages.
type LiveChatBatch struct {
	ArchiveID string                   `json:"archive_id"`
	Messages  []Message                `json:"messages"`
	Emotes    map[string]ManifestEmote `json:"emotes,omitempty"`
}

// IRCMessage represents a parsed IRCv3 wire message.
type IRCMessage struct {
	Tags     map[string]string
	Prefix   string
	Command  string
	Params   []string
	Trailing string
}

// Nick extracts the sender nickname from the IRC prefix (e.g. "user!user@user.tmi.twitch.tv" -> "user").
func (m *IRCMessage) Nick() string {
	if m == nil || m.Prefix == "" {
		return ""
	}
	if idx := strings.IndexByte(m.Prefix, '!'); idx >= 0 {
		return m.Prefix[:idx]
	}
	return m.Prefix
}

// ParseIRCLine parses a single IRCv3 line of the form:
//
//	[@tags] [:prefix] COMMAND [params...] [:trailing]
//
// Returns nil for empty/whitespace-only lines.
func ParseIRCLine(line string) *IRCMessage {
	line = strings.TrimRight(line, "\r\n")
	if strings.TrimSpace(line) == "" {
		return nil
	}

	msg := &IRCMessage{}
	rest := line

	// 1. Optional IRCv3 tags: @k1=v1;k2=v2
	if strings.HasPrefix(rest, "@") {
		sp := strings.IndexByte(rest, ' ')
		if sp < 0 {
			return nil
		}
		rawTags := rest[1:sp]
		rest = strings.TrimLeft(rest[sp+1:], " ")
		if rawTags != "" {
			pairs := strings.Split(rawTags, ";")
			msg.Tags = make(map[string]string, len(pairs))
			for _, pair := range pairs {
				if pair == "" {
					continue
				}
				if eq := strings.IndexByte(pair, '='); eq >= 0 {
					key := pair[:eq]
					val := unescapeIRCTagValue(pair[eq+1:])
					msg.Tags[key] = val
				} else {
					msg.Tags[pair] = ""
				}
			}
		}
	}

	// 2. Optional prefix: :nick!user@host
	if strings.HasPrefix(rest, ":") {
		sp := strings.IndexByte(rest, ' ')
		if sp < 0 {
			return nil
		}
		msg.Prefix = rest[1:sp]
		rest = strings.TrimLeft(rest[sp+1:], " ")
	}

	if rest == "" {
		return nil
	}

	// 3. Command
	if sp := strings.IndexByte(rest, ' '); sp >= 0 {
		msg.Command = rest[:sp]
		rest = strings.TrimLeft(rest[sp+1:], " ")
	} else {
		msg.Command = rest
		return msg
	}

	// 4. Params and optional :trailing
	for rest != "" {
		if strings.HasPrefix(rest, ":") {
			msg.Trailing = rest[1:]
			break
		}
		if sp := strings.IndexByte(rest, ' '); sp >= 0 {
			msg.Params = append(msg.Params, rest[:sp])
			rest = strings.TrimLeft(rest[sp+1:], " ")
		} else {
			msg.Params = append(msg.Params, rest)
			break
		}
	}

	return msg
}

// unescapeIRCTagValue decodes IRCv3 message tag escape sequences in a single pass.
// Per IRCv3 spec: \: -> ;, \s -> space, \\ -> \, \r -> CR, \n -> LF.
func unescapeIRCTagValue(s string) string {
	if !strings.ContainsRune(s, '\\') {
		return s
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		i++
		if i >= len(s) {
			break // Trailing lone backslash is dropped per IRCv3 spec.
		}
		switch s[i] {
		case ':':
			b.WriteByte(';')
		case 's':
			b.WriteByte(' ')
		case '\\':
			b.WriteByte('\\')
		case 'r':
			b.WriteByte('\r')
		case 'n':
			b.WriteByte('\n')
		default:
			b.WriteByte(s[i])
		}
	}
	return b.String()
}

// ParseBadgesTag parses a Twitch IRC badges tag (e.g. "subscriber/36,moderator/1") into a slice.
func ParseBadgesTag(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

// ParseTwitchEmotesTag parses a Twitch IRC emotes tag such as
// "25:0-4,12-16/1902:6-10" into a sorted slice of TwitchEmotePos.
func ParseTwitchEmotesTag(raw string) []TwitchEmotePos {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	groups := strings.Split(raw, "/")
	out := make([]TwitchEmotePos, 0, len(groups))
	for _, group := range groups {
		colon := strings.IndexByte(group, ':')
		if colon <= 0 || colon >= len(group)-1 {
			continue
		}
		id := strings.TrimSpace(group[:colon])
		if id == "" {
			continue
		}
		ranges := strings.Split(group[colon+1:], ",")
		for _, r := range ranges {
			dash := strings.IndexByte(r, '-')
			if dash <= 0 || dash >= len(r)-1 {
				continue
			}
			start, err1 := strconv.Atoi(r[:dash])
			end, err2 := strconv.Atoi(r[dash+1:])
			if err1 != nil || err2 != nil || start < 0 || end < start {
				continue
			}
			out = append(out, TwitchEmotePos{
				Start: start,
				End:   end,
				ID:    id,
			})
		}
	}
	if len(out) == 0 {
		return nil
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Start != out[j].Start {
			return out[i].Start < out[j].Start
		}
		return out[i].End < out[j].End
	})
	return out
}

// IRCMessageToChatMessage converts a parsed PRIVMSG or USERNOTICE IRCMessage into a
// replay wire Message anchored at offsetMS. Returns (msg, true) for chat messages or
// (zero, false) for non-chat IRC commands.
func IRCMessageToChatMessage(irc *IRCMessage, offsetMS int64) (Message, bool) {
	if irc == nil {
		return Message{}, false
	}
	if offsetMS < 0 {
		offsetMS = 0
	}

	switch irc.Command {
	case "PRIVMSG":
		text := irc.Trailing
		msgType := ""
		if strings.HasPrefix(text, "\x01ACTION ") && strings.HasSuffix(text, "\x01") {
			text = text[len("\x01ACTION ") : len(text)-1]
			msgType = "action"
		}
		user := irc.Tags["display-name"]
		if user == "" {
			user = irc.Nick()
		}
		return Message{
			ID:           irc.Tags["id"],
			OffsetMS:     offsetMS,
			User:         user,
			Color:        irc.Tags["color"],
			Badges:       ParseBadgesTag(irc.Tags["badges"]),
			Text:         text,
			TwitchEmotes: ParseTwitchEmotesTag(irc.Tags["emotes"]),
			Type:         msgType,
		}, true

	case "USERNOTICE":
		user := irc.Tags["display-name"]
		if user == "" {
			user = irc.Tags["login"]
		}
		if user == "" {
			user = irc.Nick()
		}
		msgType := irc.Tags["msg-id"]
		if msgType == "" {
			msgType = "usernotice"
		}
		return Message{
			ID:           irc.Tags["id"],
			OffsetMS:     offsetMS,
			User:         user,
			Color:        irc.Tags["color"],
			Badges:       ParseBadgesTag(irc.Tags["badges"]),
			Text:         irc.Trailing,
			TwitchEmotes: ParseTwitchEmotesTag(irc.Tags["emotes"]),
			Type:         msgType,
			SystemMsg:    irc.Tags["system-msg"],
		}, true

	default:
		return Message{}, false
	}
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
	r.resumeExistingState(runCtx)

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

func (r *LiveRecorder) resumeExistingState(ctx context.Context) {
	if r.store == nil {
		return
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
		return
	}

	r.logger.Info("chat: resumed live recording state from storage",
		"archive_id", r.archiveID,
		"resume_chunk_idx", resumeChunkIdx,
		"chunk_count", restoredManifestCount,
		"restored_active_messages", restoredActiveMsgs,
		"restored_emotes", restoredEmotes,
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

func (r *LiveRecorder) ircReconnectLoop(ctx context.Context) {
	backoff := ircInitialBackoff
	for {
		if ctx.Err() != nil {
			return
		}

		connStart := time.Now()
		err := r.runIRCSession(ctx)
		if ctx.Err() != nil {
			return
		}

		if time.Since(connStart) >= ircStableConnThreshold {
			backoff = ircInitialBackoff
		}

		if errors.Is(err, errIRCReconnectRequested) {
			r.logger.Info("chat: twitch IRC requested RECONNECT, reconnecting immediately",
				"channel", r.channelLogin,
			)
			backoff = ircInitialBackoff
			continue
		}

		wait := jitterDuration(backoff)
		r.logger.Warn("chat: IRC connection closed, scheduling reconnect",
			"channel", r.channelLogin,
			"backoff", wait,
			"err", err,
		)

		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}

		backoff *= 2
		if backoff > ircMaxBackoff {
			backoff = ircMaxBackoff
		}
	}
}

var errIRCReconnectRequested = errors.New("chat: twitch IRC RECONNECT requested")

func (r *LiveRecorder) runIRCSession(ctx context.Context) error {
	dialCtx, cancelDial := context.WithTimeout(ctx, ircDialTimeout)
	conn, _, err := websocket.Dial(dialCtx, r.ircURL, nil)
	cancelDial()
	if err != nil {
		return fmt.Errorf("dial twitch irc %s: %w", r.ircURL, err)
	}
	defer func() {
		_ = conn.Close(websocket.StatusNormalClosure, "closing")
	}()
	conn.SetReadLimit(ircReadLimitBytes)

	nick := randomJustinfanNick()
	handshake := []string{
		"PASS schmoopiie",
		"NICK " + nick,
		"CAP REQ :twitch.tv/tags twitch.tv/commands",
		"JOIN #" + r.channelLogin,
	}
	for _, cmd := range handshake {
		if err := r.writeIRCLine(ctx, conn, cmd); err != nil {
			return fmt.Errorf("irc handshake %q: %w", cmd, err)
		}
	}

	r.logger.Info("chat: connected to Twitch IRC",
		"archive_id", r.archiveID,
		"channel", r.channelLogin,
		"nick", nick,
	)

	for {
		_, data, err := conn.Read(ctx)
		if err != nil {
			return fmt.Errorf("read irc frame: %w", err)
		}

		// Twitch IRC over WebSocket frequently batches multiple \r\n-terminated lines per frame.
		lines := strings.Split(string(data), "\n")
		for _, rawLine := range lines {
			ircMsg := ParseIRCLine(rawLine)
			if ircMsg == nil {
				continue
			}

			switch ircMsg.Command {
			case "PING":
				payload := ircMsg.Trailing
				if payload == "" {
					payload = "tmi.twitch.tv"
				}
				if err := r.writeIRCLine(ctx, conn, "PONG :"+payload); err != nil {
					return fmt.Errorf("send PONG: %w", err)
				}
			case "RECONNECT":
				return errIRCReconnectRequested
			case "PRIVMSG", "USERNOTICE":
				offsetMS := r.clock.CurrentOffsetMS()
				chatMsg, ok := IRCMessageToChatMessage(ircMsg, offsetMS)
				if !ok {
					continue
				}
				if chatMsg.ID == "" {
					chatMsg.ID = uuid.NewString()
				}
				r.recordMessage(ctx, chatMsg)
			}
		}
	}
}

func (r *LiveRecorder) writeIRCLine(ctx context.Context, conn *websocket.Conn, line string) error {
	wCtx, cancel := context.WithTimeout(ctx, ircWriteTimeout)
	defer cancel()
	return conn.Write(wCtx, websocket.MessageText, []byte(line+"\r\n"))
}

// recordMessage appends msg into its 5-minute bucket, triggers rollover sealing when
// advancing to a new bucket, and enqueues any unseen native Twitch emotes for mirroring.
func (r *LiveRecorder) recordMessage(ctx context.Context, msg Message) {
	chunkIdx := ChunkIndexForOffset(msg.OffsetMS, r.bucketMS)

	var (
		rolloverChunks []rolloverChunk
		newChunkCount  int
	)

	r.mu.Lock()
	if r.activeChunkIdx == -1 {
		// Fill any leading empty chunks before the first message if stream started silent.
		for k := 0; k < chunkIdx; k++ {
			rolloverChunks = append(rolloverChunks, rolloverChunk{
				chunk: Chunk{
					ChunkIndex: k,
					StartMS:    int64(k) * r.bucketMS,
					EndMS:      int64(k+1) * r.bucketMS,
					Messages:   []Message{},
				},
				synthetic: true,
			})
		}
		if chunkIdx > 0 {
			r.sealedUpTo = chunkIdx - 1
			if chunkIdx > r.chunkCount {
				r.chunkCount = chunkIdx
				newChunkCount = r.chunkCount
			}
		}
		r.activeChunkIdx = chunkIdx
	} else if chunkIdx > r.activeChunkIdx {
		// Seal completed active chunk and any silent gap chunks before chunkIdx.
		completed := make([]Message, len(r.activeMessages))
		copy(completed, r.activeMessages)
		rolloverChunks = append(rolloverChunks, rolloverChunk{
			chunk: Chunk{
				ChunkIndex: r.activeChunkIdx,
				StartMS:    int64(r.activeChunkIdx) * r.bucketMS,
				EndMS:      int64(r.activeChunkIdx+1) * r.bucketMS,
				Messages:   completed,
			},
			synthetic: false,
		})
		for k := r.activeChunkIdx + 1; k < chunkIdx; k++ {
			rolloverChunks = append(rolloverChunks, rolloverChunk{
				chunk: Chunk{
					ChunkIndex: k,
					StartMS:    int64(k) * r.bucketMS,
					EndMS:      int64(k+1) * r.bucketMS,
					Messages:   []Message{},
				},
				synthetic: true,
			})
		}
		r.sealedUpTo = chunkIdx - 1
		if chunkIdx > r.chunkCount {
			r.chunkCount = chunkIdx
			newChunkCount = r.chunkCount
		}
		r.activeChunkIdx = chunkIdx
		r.activeMessages = nil
	} else if chunkIdx < r.activeChunkIdx {
		// Guard against non-monotonic clock hiccups: never write backwards into a sealed chunk.
		chunkIdx = r.activeChunkIdx
	}

	r.activeMessages = append(r.activeMessages, msg)
	r.activeDirty = true

	// Collect any unseen native Twitch emotes to mirror asynchronously.
	var toMirror []twitchEmoteRef
	if r.mirror != nil && len(msg.TwitchEmotes) > 0 {
		for _, te := range msg.TwitchEmotes {
			if te.ID == "" {
				continue
			}
			if _, seen := r.queuedTwitchEmotes[te.ID]; seen {
				continue
			}
			r.queuedTwitchEmotes[te.ID] = struct{}{}
			toMirror = append(toMirror, twitchEmoteRef{
				id:   te.ID,
				code: ExtractEmoteCode(msg.Text, te.Start, te.End),
			})
		}
	}
	r.mu.Unlock()

	for _, ref := range toMirror {
		select {
		case r.emoteCh <- ref:
		default:
			// Queue saturated during extreme burst; allow re-queueing next time the emote appears.
			r.mu.Lock()
			delete(r.queuedTwitchEmotes, ref.id)
			r.mu.Unlock()
		}
	}

	r.enqueueLiveMessage(msg)

	if len(rolloverChunks) > 0 {
		r.rolloverWG.Add(1)
		go func() {
			defer r.rolloverWG.Done()
			flushCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), liveFinalizeTimeout)
			defer cancel()
			r.flushRolledOverChunks(flushCtx, rolloverChunks, newChunkCount)
		}()
	}
}

func (r *LiveRecorder) enqueueLiveMessage(msg Message) {
	if r.events == nil {
		return
	}

	r.liveMu.Lock()
	r.liveQueue = append(r.liveQueue, msg)
	shouldFlushNow := len(r.liveQueue) >= r.liveBatchMax ||
		r.liveLastPublish.IsZero() ||
		time.Since(r.liveLastPublish) >= r.liveFlush
	r.liveMu.Unlock()

	if shouldFlushNow {
		r.flushLiveStep()
		if r.hasLivePending() {
			r.signalLivePublish()
		}
		return
	}
	r.signalLivePublish()
}

func (r *LiveRecorder) enqueueLiveEmote(code string, emote ManifestEmote) {
	if r.events == nil || code == "" {
		return
	}

	r.liveMu.Lock()
	if r.liveEmotes == nil {
		r.liveEmotes = make(map[string]ManifestEmote)
	}
	r.liveEmotes[code] = emote
	r.liveMu.Unlock()

	r.signalLivePublish()
}

func (r *LiveRecorder) signalLivePublish() {
	select {
	case r.liveNotifyCh <- struct{}{}:
	default:
	}
}

func (r *LiveRecorder) hasLivePending() bool {
	r.liveMu.Lock()
	pending := len(r.liveQueue) > 0 || len(r.liveEmotes) > 0
	r.liveMu.Unlock()
	return pending
}

func (r *LiveRecorder) nextLiveFlushDelay() time.Duration {
	r.liveMu.Lock()
	last := r.liveLastPublish
	r.liveMu.Unlock()

	if last.IsZero() {
		return 0
	}
	remaining := r.liveFlush - time.Since(last)
	if remaining < 0 {
		return 0
	}
	return remaining
}

func (r *LiveRecorder) livePublishLoop(ctx context.Context) {
	if r.events == nil {
		return
	}

	var (
		timer  *time.Timer
		timerC <-chan time.Time
	)
	stopTimer := func() {
		if timer != nil {
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer = nil
			timerC = nil
		}
	}
	defer stopTimer()

	for {
		select {
		case <-ctx.Done():
			r.flushAllLivePending()
			return
		case <-r.liveNotifyCh:
			if timer != nil {
				continue
			}
			delay := r.nextLiveFlushDelay()
			if delay <= 0 {
				r.flushLiveStep()
				if r.hasLivePending() {
					timer = time.NewTimer(r.liveFlush)
					timerC = timer.C
				}
			} else {
				timer = time.NewTimer(delay)
				timerC = timer.C
			}
		case <-timerC:
			timer = nil
			timerC = nil
			r.flushLiveStep()
			if r.hasLivePending() {
				timer = time.NewTimer(r.liveFlush)
				timerC = timer.C
			}
		}
	}
}

func (r *LiveRecorder) flushLiveStep() bool {
	if r.events == nil {
		return false
	}

	r.livePublishMu.Lock()
	defer r.livePublishMu.Unlock()

	r.liveMu.Lock()
	if len(r.liveQueue) == 0 && len(r.liveEmotes) == 0 {
		r.liveMu.Unlock()
		return false
	}

	var batch []Message
	if len(r.liveQueue) > 0 {
		n := len(r.liveQueue)
		if n > r.liveBatchMax {
			n = r.liveBatchMax
		}
		batch = make([]Message, n)
		copy(batch, r.liveQueue[:n])
		if n == len(r.liveQueue) {
			r.liveQueue = nil
		} else {
			remaining := make([]Message, len(r.liveQueue)-n)
			copy(remaining, r.liveQueue[n:])
			r.liveQueue = remaining
		}
	}
	emotes := r.liveEmotes
	r.liveEmotes = nil
	r.liveLastPublish = time.Now()
	r.liveMu.Unlock()

	r.publishLiveBatch(batch, emotes)
	return true
}

func (r *LiveRecorder) flushAllLivePending() {
	for r.flushLiveStep() {
	}
}

func (r *LiveRecorder) publishLiveBatch(msgs []Message, emotes map[string]ManifestEmote) {
	if r.events == nil || (len(msgs) == 0 && len(emotes) == 0) {
		return
	}
	if msgs == nil {
		msgs = []Message{}
	}
	archiveID := r.archiveID.String()
	r.events.Publish(events.TopicChat, events.Event{
		Type:  events.ChatMessages,
		Scope: map[string]string{"archive_id": archiveID},
		Data: LiveChatBatch{
			ArchiveID: archiveID,
			Messages:  msgs,
			Emotes:    emotes,
		},
	})
}

func (r *LiveRecorder) flushRolledOverChunks(ctx context.Context, chunks []rolloverChunk, chunkCount int) {
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	for _, rc := range chunks {
		c := rc.chunk
		if rc.synthetic && r.store != nil {
			key := ChunkKey(r.archiveID, c.ChunkIndex)
			exists, err := r.store.Exists(ctx, key)
			if err != nil {
				if ctx.Err() == nil {
					r.logger.Warn("chat: check existing chunk before synthetic empty fill failed; skipping upload",
						"archive_id", r.archiveID,
						"chunk_index", c.ChunkIndex,
						"err", err,
					)
				}
				continue
			}
			if exists {
				r.logger.Info("chat: preserving existing chunk instead of overwriting with synthetic empty chunk",
					"archive_id", r.archiveID,
					"chunk_index", c.ChunkIndex,
				)
				continue
			}
		}
		if err := r.uploadChunk(ctx, c); err != nil {
			if ctx.Err() == nil {
				r.logger.Warn("chat: upload sealed chunk failed",
					"archive_id", r.archiveID,
					"chunk_index", c.ChunkIndex,
					"err", err,
				)
			}
		}
	}

	if err := r.uploadManifestAndUpdateDB(ctx, chunkCount); err != nil && ctx.Err() == nil {
		r.logger.Warn("chat: update manifest after rollover failed",
			"archive_id", r.archiveID,
			"chunk_count", chunkCount,
			"err", err,
		)
	}
}

func (r *LiveRecorder) tailFlushLoop(ctx context.Context) {
	ticker := time.NewTicker(r.tailFlush)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := r.flushActiveTail(ctx); err != nil && ctx.Err() == nil {
				r.logger.Warn("chat: periodic tail flush failed",
					"archive_id", r.archiveID,
					"err", err,
				)
			}
		}
	}
}

func (r *LiveRecorder) flushActiveTail(ctx context.Context) error {
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	var (
		hasChunk       bool
		chunk          Chunk
		chunkCount     int
		needManifest   bool
		needDBUpdate   bool
		prevChunkCount int
	)

	r.mu.Lock()
	prevChunkCount = r.chunkCount
	if r.activeChunkIdx >= 0 && r.activeDirty {
		msgs := make([]Message, len(r.activeMessages))
		copy(msgs, r.activeMessages)
		chunk = Chunk{
			ChunkIndex: r.activeChunkIdx,
			StartMS:    int64(r.activeChunkIdx) * r.bucketMS,
			EndMS:      int64(r.activeChunkIdx+1) * r.bucketMS,
			Messages:   msgs,
		}
		hasChunk = true
		r.activeDirty = false
		if r.activeChunkIdx+1 > r.chunkCount {
			r.chunkCount = r.activeChunkIdx + 1
		}
	}
	chunkCount = r.chunkCount
	needManifest = hasChunk || r.manifestDirty || !r.manifestUploaded
	needDBUpdate = chunkCount > prevChunkCount || !r.manifestUploaded
	r.mu.Unlock()

	if hasChunk {
		if err := r.uploadChunk(ctx, chunk); err != nil {
			// Restore dirty flag so next tick retries.
			r.mu.Lock()
			r.activeDirty = true
			r.mu.Unlock()
			return err
		}
	}

	if needManifest {
		if needDBUpdate {
			return r.uploadManifestAndUpdateDB(ctx, chunkCount)
		}
		return r.uploadManifestOnly(ctx, chunkCount)
	}
	return nil
}

func (r *LiveRecorder) emoteRefreshLoop(ctx context.Context) {
	if r.mirror == nil {
		return
	}
	ticker := time.NewTicker(r.emoteRefresh)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			r.refreshEmotes(ctx, false)
		}
	}
}

func (r *LiveRecorder) refreshEmotes(ctx context.Context, forceUpload bool) {
	if r.mirror != nil {
		snap, err := r.mirror.SnapshotChannel(ctx, r.broadcasterID)
		if err != nil {
			if ctx.Err() == nil {
				r.logger.Warn("chat: emote snapshot refresh failed",
					"archive_id", r.archiveID,
					"broadcaster_id", r.broadcasterID,
					"err", err,
				)
			}
		} else if snap != nil {
			r.mu.Lock()
			if r.manifest.Merge(snap) {
				r.manifestDirty = true
			}
			r.mu.Unlock()
		}
	}

	if forceUpload {
		r.flushMu.Lock()
		defer r.flushMu.Unlock()
		count := r.ChunkCount()
		if err := r.uploadManifestAndUpdateDB(ctx, count); err != nil && ctx.Err() == nil {
			r.logger.Warn("chat: initial manifest upload failed",
				"archive_id", r.archiveID,
				"err", err,
			)
		}
	}
}

func (r *LiveRecorder) emoteMirrorWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case ref := <-r.emoteCh:
			asset, err := r.mirror.mirrorTwitchEmoteAsset(ctx, ref.id)
			if err != nil {
				if ctx.Err() != nil {
					return
				}
				r.logger.Debug("chat: lazy twitch emote mirror failed",
					"emote_id", ref.id,
					"code", ref.code,
					"err", err,
				)
				continue
			}
			if ref.code == "" {
				continue
			}
			var newlyMirrored *ManifestEmote
			r.mu.Lock()
			if _, exists := r.manifest.Emotes[ref.code]; !exists {
				em := ManifestEmote{
					Provider:  db.ProviderTwitch,
					URL:       MediaURL(asset.StorageKey),
					Width:     asset.Width,
					Height:    asset.Height,
					ZeroWidth: false,
				}
				r.manifest.Emotes[ref.code] = em
				r.manifestDirty = true
				newlyMirrored = &em
			}
			r.mu.Unlock()
			if newlyMirrored != nil {
				r.enqueueLiveEmote(ref.code, *newlyMirrored)
			}
		}
	}
}

func (r *LiveRecorder) sealFinal(ctx context.Context) error {
	r.flushMu.Lock()
	defer r.flushMu.Unlock()

	var (
		hasFinalChunk bool
		finalChunk    Chunk
		chunkCount    int
	)

	r.mu.Lock()
	if r.activeChunkIdx >= 0 {
		msgs := make([]Message, len(r.activeMessages))
		copy(msgs, r.activeMessages)
		finalChunk = Chunk{
			ChunkIndex: r.activeChunkIdx,
			StartMS:    int64(r.activeChunkIdx) * r.bucketMS,
			EndMS:      int64(r.activeChunkIdx+1) * r.bucketMS,
			Messages:   msgs,
		}
		hasFinalChunk = true
		r.activeDirty = false
		if r.activeChunkIdx+1 > r.chunkCount {
			r.chunkCount = r.activeChunkIdx + 1
		}
		if r.activeChunkIdx > r.sealedUpTo {
			r.sealedUpTo = r.activeChunkIdx
		}
	}
	chunkCount = r.chunkCount
	r.mu.Unlock()

	if hasFinalChunk {
		if err := r.uploadChunk(ctx, finalChunk); err != nil {
			return fmt.Errorf("chat: seal final chunk %d: %w", finalChunk.ChunkIndex, err)
		}
	}

	if err := r.uploadManifestAndUpdateDB(ctx, chunkCount); err != nil {
		return fmt.Errorf("chat: seal final manifest: %w", err)
	}
	return nil
}

func (r *LiveRecorder) uploadChunk(ctx context.Context, c Chunk) error {
	if r.store == nil {
		return nil
	}
	gzBytes, err := EncodeChunkGzip(c)
	if err != nil {
		return err
	}
	key := ChunkKey(r.archiveID, c.ChunkIndex)
	return r.store.PutBytes(ctx, key, gzBytes, "application/json", "gzip")
}

func (r *LiveRecorder) uploadManifestOnly(ctx context.Context, chunkCount int) error {
	r.mu.Lock()
	snap := r.manifest.Clone()
	snap.BucketMS = r.bucketMS
	if chunkCount > snap.ChunkCount {
		snap.ChunkCount = chunkCount
	}
	if r.chunkCount > snap.ChunkCount {
		snap.ChunkCount = r.chunkCount
	}
	r.manifestDirty = false
	r.mu.Unlock()

	if r.store != nil {
		raw, err := json.Marshal(snap)
		if err != nil {
			return fmt.Errorf("chat: marshal manifest: %w", err)
		}
		key := ManifestKey(r.archiveID)
		if err := r.store.PutBytes(ctx, key, raw, "application/json", ""); err != nil {
			r.mu.Lock()
			r.manifestDirty = true
			r.mu.Unlock()
			return fmt.Errorf("chat: upload manifest %s: %w", key, err)
		}
	}

	r.mu.Lock()
	r.manifestUploaded = true
	r.mu.Unlock()
	return nil
}

func (r *LiveRecorder) uploadManifestAndUpdateDB(ctx context.Context, chunkCount int) error {
	if cur := r.ChunkCount(); cur > chunkCount {
		chunkCount = cur
	}
	if err := r.uploadManifestOnly(ctx, chunkCount); err != nil {
		return err
	}
	if r.db != nil {
		key := ManifestKey(r.archiveID)
		if err := r.db.UpdateArchiveEmoteManifest(ctx, r.archiveID, key, chunkCount); err != nil {
			return fmt.Errorf("chat: update db archive emote manifest: %w", err)
		}
	}
	return nil
}

func randomJustinfanNick() string {
	n, err := rand.Int(rand.Reader, big.NewInt(900000))
	if err != nil {
		return fmt.Sprintf("justinfan%06d", 100000+(time.Now().UnixNano()%900000))
	}
	return fmt.Sprintf("justinfan%06d", 100000+n.Int64())
}

// jitterDuration applies +/-25% random jitter to d.
func jitterDuration(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	quarter := int64(d / 4)
	if quarter <= 0 {
		return d
	}
	n, err := rand.Int(rand.Reader, big.NewInt(quarter*2+1))
	if err != nil {
		return d
	}
	return time.Duration(int64(d) - quarter + n.Int64())
}

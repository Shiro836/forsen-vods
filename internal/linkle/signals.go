package linkle

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	signalMaxEmotesPerEntity = 30
	signalDirichletPrior     = 10.0
	signalLiftFloor          = 0.002
	signalDistinctiveMinLift = 1.5
	signalWakeBleedRatio     = 0.60
	signalWakeMinUsers       = 3
	signalDefaultBurstWindow = 10_000
	signalMaxBurstMessages   = 24
)

var signalBotUsers = map[string]struct{}{
	"streamelements": {},
	"nightbot":       {},
	"fossabot":       {},
	"supibot":        {},
	"moobot":         {},
}

// Baseline stop-emotes are ubiquitous across nearly every Forsen link and are
// suppressed in distinctive ranking so genuine reaction emotes take top ranks.
var signalStopEmotes = map[string]struct{}{
	"LULE":     {},
	"OMEGALUL": {},
	"forsenE":  {},
	"LOL":      {},
	"LUL":      {},
	"KEKW":     {},
	"Pog":      {},
	"Clap":     {},
}

var chatSpoilerStopwords = map[string]struct{}{
	"this": {}, "that": {}, "with": {}, "from": {}, "have": {}, "just": {}, "like": {},
	"what": {}, "when": {}, "where": {}, "your": {}, "they": {}, "them": {}, "will": {},
	"would": {}, "about": {}, "there": {}, "their": {}, "been": {}, "were": {}, "some": {},
	"into": {}, "more": {}, "very": {}, "only": {}, "also": {}, "then": {}, "than": {},
	"here": {}, "over": {}, "after": {}, "before": {}, "still": {}, "even": {}, "really": {},
	"actually": {}, "because": {}, "should": {}, "could": {}, "dont": {}, "doesnt": {},
	"cant": {}, "wont": {}, "video": {}, "watch": {}, "youtube": {}, "channel": {},
	"part": {}, "full": {}, "best": {}, "official": {}, "clip": {}, "stream": {},
	"forsen": {}, "chat": {}, "link": {}, "links": {}, "react": {}, "reaction": {},
	"music": {}, "song": {}, "game": {}, "gameplay": {}, "play": {}, "playing": {},
	"make": {}, "making": {}, "made": {}, "time": {}, "times": {}, "year": {}, "years": {},
	"good": {}, "great": {}, "real": {}, "true": {}, "ever": {}, "never": {}, "always": {},
	"every": {}, "first": {}, "last": {}, "next": {}, "back": {}, "down": {}, "well": {},
}

var anonymizedBajColors = []string{
	"#60a5fa", "#34d399", "#fbbf24", "#f87171", "#a78bfa",
	"#fb7185", "#38bdf8", "#4ade80", "#facc15", "#c084fc",
	"#2dd4bf", "#fb923c",
}

// ChatObjectStore is the narrow storage interface needed to read archived chat manifests and chunks.
type ChatObjectStore interface {
	GetBytes(ctx context.Context, key string) ([]byte, error)
}

var _ ChatObjectStore = (*storage.Client)(nil)

// SignalComputeSummary reports work done during ComputeArchiveSignals.
type SignalComputeSummary struct {
	ArchiveID        uuid.UUID
	LinksComputed    int
	ChaptersComputed int
	ChunksRead       int
	TotalMessages    int
}

// SignalComputer computes per-link and per-chapter chat signals in a single pass
// over archived chat chunks and persists them atomically to PostgreSQL.
type SignalComputer struct {
	store   LinkleStore
	storage ChatObjectStore
	logger  *slog.Logger
}

// NewSignalComputer constructs a SignalComputer.
func NewSignalComputer(store LinkleStore, storageClient ChatObjectStore, logger *slog.Logger) *SignalComputer {
	if logger == nil {
		logger = slog.Default()
	}
	return &SignalComputer{
		store:   store,
		storage: storageClient,
		logger:  logger,
	}
}

type emoteAccum struct {
	users   map[uint32]struct{}
	msgHits int
}

type entityWindowAcc struct {
	users       map[uint32]struct{}
	msgCount    int
	emotes      map[string]*emoteAccum
	allTimes    []int64
	cleanTimes  []int64
	wakeUsers   map[uint32]struct{}
	wakeEmotes  map[string]map[uint32]struct{}
	cleanStart  int64
	cleanEnd    int64
	wakeStart   int64
	wakeEnd     int64
	hasWake     bool
}

func newEntityWindowAcc(cleanStart, cleanEnd, wakeStart, wakeEnd int64, hasWake bool) *entityWindowAcc {
	acc := &entityWindowAcc{
		users:      make(map[uint32]struct{}),
		emotes:     make(map[string]*emoteAccum),
		cleanStart: cleanStart,
		cleanEnd:   cleanEnd,
		wakeStart:  wakeStart,
		wakeEnd:    wakeEnd,
		hasWake:    hasWake,
	}
	if hasWake {
		acc.wakeUsers = make(map[uint32]struct{})
		acc.wakeEmotes = make(map[string]map[uint32]struct{})
	}
	return acc
}

func (a *entityWindowAcc) addClean(chatterID uint32, offsetMS int64, emoteCodes []string, isCleanBurst bool) {
	a.users[chatterID] = struct{}{}
	a.msgCount++
	a.allTimes = append(a.allTimes, offsetMS)
	if isCleanBurst {
		a.cleanTimes = append(a.cleanTimes, offsetMS)
	}
	for _, code := range emoteCodes {
		ea, ok := a.emotes[code]
		if !ok {
			ea = &emoteAccum{users: make(map[uint32]struct{})}
			a.emotes[code] = ea
		}
		ea.users[chatterID] = struct{}{}
		ea.msgHits++
	}
}

func (a *entityWindowAcc) addWake(chatterID uint32, emoteCodes []string) {
	if !a.hasWake {
		return
	}
	a.wakeUsers[chatterID] = struct{}{}
	for _, code := range emoteCodes {
		u, ok := a.wakeEmotes[code]
		if !ok {
			u = make(map[uint32]struct{})
			a.wakeEmotes[code] = u
		}
		u[chatterID] = struct{}{}
	}
}

// ComputeArchiveSignals runs a single streaming pass over all relevant chat chunks for
// archiveID, computing link_signals, link_emote_stats, chapter_signals, and
// chapter_emote_stats, and persists them atomically via ReplaceArchiveLinkSignals.
func (sc *SignalComputer) ComputeArchiveSignals(ctx context.Context, archiveID uuid.UUID) (*SignalComputeSummary, error) {
	if sc == nil || sc.store == nil || sc.storage == nil {
		return nil, fmt.Errorf("linkle: signal computer dependencies are not initialized")
	}
	if archiveID == uuid.Nil {
		return nil, jobs.NewPermanentError(fmt.Errorf("linkle: archive_id is required"))
	}

	archive, err := sc.store.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			return nil, jobs.NewPermanentError(fmt.Errorf("linkle: archive %s not found: %w", archiveID, err))
		}
		return nil, fmt.Errorf("linkle: get archive %s: %w", archiveID, err)
	}

	links, err := sc.store.ListArchiveLinks(ctx, archiveID)
	if err != nil {
		return nil, fmt.Errorf("linkle: list archive links %s: %w", archiveID, err)
	}
	chapters, err := sc.store.ListChapters(ctx, archiveID)
	if err != nil {
		return nil, fmt.Errorf("linkle: list archive chapters %s: %w", archiveID, err)
	}

	summary := &SignalComputeSummary{ArchiveID: archiveID}
	if len(links) == 0 && len(chapters) == 0 {
		return summary, nil
	}

	sort.Slice(links, func(i, j int) bool {
		if links[i].StartMS != links[j].StartMS {
			return links[i].StartMS < links[j].StartMS
		}
		return links[i].ID.String() < links[j].ID.String()
	})
	sort.Slice(chapters, func(i, j int) bool {
		if chapters[i].OffsetMS != chapters[j].OffsetMS {
			return chapters[i].OffsetMS < chapters[j].OffsetMS
		}
		return chapters[i].ID < chapters[j].ID
	})

	manifest, err := loadChatManifest(ctx, sc.storage, archiveID)
	if err != nil {
		if !storage.IsNotFound(err) {
			return nil, fmt.Errorf("linkle: load chat manifest for %s: %w", archiveID, err)
		}
		if archive.ChatChunkCount > 0 {
			sc.logger.Warn("linkle chat manifest missing despite chat_chunk_count > 0",
				"archive_id", archiveID,
				"chat_chunk_count", archive.ChatChunkCount,
				"err", err,
			)
		}
		manifest = chat.NewManifest(chat.DefaultBucketMS)
	}
	bucketMS := manifest.BucketMS
	if bucketMS <= 0 {
		bucketMS = chat.DefaultBucketMS
	}

	// Build lag-adjusted link windows & wake windows.
	linkAccs := make([]*entityWindowAcc, len(links))
	for i, l := range links {
		watched := l.WatchedMS
		if watched <= 0 && l.EndMS > l.StartMS {
			watched = l.EndMS - l.StartMS
		}
		var cleanStart, cleanEnd int64
		if watched < 18_000 {
			cleanStart = l.StartMS + 3_000
			cleanEnd = l.EndMS + 6_000
		} else {
			cleanStart = l.StartMS + 7_000
			cleanEnd = l.EndMS + 6_000
			if i+1 < len(links) {
				nextBound := links[i+1].StartMS + 4_000
				if nextBound < cleanEnd {
					cleanEnd = nextBound
				}
			}
		}
		if cleanEnd < cleanStart {
			cleanStart = l.StartMS
			cleanEnd = max(l.EndMS, l.StartMS+1)
		}
		wakeStart := max(int64(0), l.StartMS-20_000)
		wakeEnd := l.StartMS + 5_000
		linkAccs[i] = newEntityWindowAcc(cleanStart, cleanEnd, wakeStart, wakeEnd, true)
	}

	// Build chapter windows.
	chapAccs := make([]*entityWindowAcc, len(chapters))
	for i, ch := range chapters {
		dur := ch.DurationMS
		if dur <= 0 && i+1 < len(chapters) && chapters[i+1].OffsetMS > ch.OffsetMS {
			dur = chapters[i+1].OffsetMS - ch.OffsetMS
		}
		if dur <= 0 && archive.DurationMS > ch.OffsetMS {
			dur = archive.DurationMS - ch.OffsetMS
		}
		chEnd := ch.OffsetMS + max(int64(0), dur)
		chapAccs[i] = newEntityWindowAcc(ch.OffsetMS, chEnd, 0, 0, false)
	}

	// Determine unique chunks covering all link & chapter ranges so every chunk is read ONCE.
	maxChunks := max(manifest.ChunkCount, archive.ChatChunkCount)
	neededChunks := collectNeededChunkIndices(linkAccs, chapAccs, bucketMS, maxChunks)

	// Intern chatter identifiers to compact uint32 IDs for low memory overhead.
	chatterIntern := make(map[string]uint32, 2048)
	internChatter := func(msg chat.Message) uint32 {
		key := canonicalChatterKey(msg)
		if id, ok := chatterIntern[key]; ok {
			return id
		}
		id := uint32(len(chatterIntern) + 1)
		chatterIntern[key] = id
		return id
	}

	archiveUsers := make(map[uint32]struct{}, 2048)
	archiveEmoteUsers := make(map[string]map[uint32]struct{}, 512)

	for _, chunkIdx := range neededChunks {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := sc.storage.GetBytes(ctx, chat.ChunkKey(archiveID, chunkIdx))
		if err != nil {
			if storage.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("linkle: read chat chunk %d for archive %s: %w", chunkIdx, archiveID, err)
		}
		chunk, err := chat.DecodeChunkGzip(raw)
		if err != nil {
			sc.logger.Warn("linkle failed to decode chat chunk",
				"archive_id", archiveID,
				"chunk_index", chunkIdx,
				"err", err,
			)
			continue
		}
		summary.ChunksRead++

		for _, msg := range chunk.Messages {
			if isIgnoredChatMessage(msg) {
				continue
			}
			summary.TotalMessages++

			chatterID := internChatter(msg)
			emoteCodes, hasNonURLContent := extractMessageEmotes(msg, manifest)
			if !hasNonURLContent && len(emoteCodes) == 0 {
				continue
			}
			isCleanBurst := isCleanBurstMessage(msg.Text)

			archiveUsers[chatterID] = struct{}{}
			for _, code := range emoteCodes {
				u, ok := archiveEmoteUsers[code]
				if !ok {
					u = make(map[uint32]struct{})
					archiveEmoteUsers[code] = u
				}
				u[chatterID] = struct{}{}
			}

			ts := msg.OffsetMS
			for _, acc := range linkAccs {
				if ts >= acc.wakeStart && ts <= acc.wakeEnd {
					acc.addWake(chatterID, emoteCodes)
				}
				if ts >= acc.cleanStart && ts <= acc.cleanEnd {
					acc.addClean(chatterID, ts, emoteCodes, isCleanBurst)
				}
			}
			for _, acc := range chapAccs {
				if ts >= acc.cleanStart && ts < acc.cleanEnd {
					acc.addClean(chatterID, ts, emoteCodes, isCleanBurst)
				}
			}
		}
	}

	now := time.Now().UTC()
	archiveU := len(archiveUsers)

	// Finalize link signals and emote stats.
	linkSignals := make([]db.LinkSignal, 0, len(links))
	linkEmotes := make(map[uuid.UUID][]db.EmoteStat, len(links))
	for i, l := range links {
		acc := linkAccs[i]
		peak5s, peak10s, peakClean := computePeakWindows(acc.allTimes, acc.cleanTimes, acc.cleanStart, acc.cleanEnd)
		emoteStats, distinctiveCount := finalizeEmoteStats(acc, archiveU, archiveEmoteUsers, manifest)
		effectiveRem, outcome := ClassifyLinkOutcome(l.YTDurationMS, l.YTStartSec, l.WatchedMS, l.StartMS, l.EndMS)
		isMuted := IsRangeMuted(archive.MutedSegments, l.StartMS, l.EndMS)

		linkSignals = append(linkSignals, db.LinkSignal{
			LinkID:                l.ID,
			UniqueChatters:        len(acc.users),
			MsgCount:              acc.msgCount,
			Peak5sOffsetMS:        peak5s,
			Peak10sMsgs:           peak10s,
			PeakCleanMsgs:         peakClean,
			DistinctiveEmoteCount: distinctiveCount,
			EffectiveRemMS:        effectiveRem,
			Outcome:               outcome,
			IsMuted:               isMuted,
			ComputedAt:            now,
		})
		linkEmotes[l.ID] = emoteStats
	}

	// Finalize chapter signals and emote stats.
	chapterSignals := make([]db.ChapterSignal, 0, len(chapters))
	chapterEmotes := make(map[int64][]db.EmoteStat, len(chapters))
	for i, ch := range chapters {
		acc := chapAccs[i]
		peak5s, peak10s, peakClean := computePeakWindows(acc.allTimes, acc.cleanTimes, acc.cleanStart, acc.cleanEnd)
		emoteStats, distinctiveCount := finalizeEmoteStats(acc, archiveU, archiveEmoteUsers, manifest)
		isMuted := IsRangeMuted(archive.MutedSegments, acc.cleanStart, acc.cleanEnd)

		chapterSignals = append(chapterSignals, db.ChapterSignal{
			ChapterID:             ch.ID,
			UniqueChatters:        len(acc.users),
			MsgCount:              acc.msgCount,
			Peak5sOffsetMS:        peak5s,
			Peak10sMsgs:           peak10s,
			PeakCleanMsgs:         peakClean,
			DistinctiveEmoteCount: distinctiveCount,
			IsMuted:               isMuted,
			ComputedAt:            now,
		})
		chapterEmotes[ch.ID] = emoteStats
	}

	if err := sc.store.ReplaceArchiveLinkSignals(ctx, archiveID, linkSignals, linkEmotes, chapterSignals, chapterEmotes); err != nil {
		return nil, fmt.Errorf("linkle: persist signals for archive %s: %w", archiveID, err)
	}

	summary.LinksComputed = len(linkSignals)
	summary.ChaptersComputed = len(chapterSignals)
	return summary, nil
}

func loadChatManifest(ctx context.Context, store ChatObjectStore, archiveID uuid.UUID) (*chat.Manifest, error) {
	raw, err := store.GetBytes(ctx, chat.ManifestKey(archiveID))
	if err != nil {
		return nil, err
	}
	var m chat.Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, fmt.Errorf("linkle: decode chat manifest: %w", err)
	}
	if m.Emotes == nil {
		m.Emotes = make(map[string]chat.ManifestEmote)
	}
	if m.Badges == nil {
		m.Badges = make(map[string]string)
	}
	if m.BucketMS <= 0 {
		m.BucketMS = chat.DefaultBucketMS
	}
	return &m, nil
}

func collectNeededChunkIndices(links, chapters []*entityWindowAcc, bucketMS int64, maxChunks int) []int {
	if maxChunks <= 0 {
		return nil
	}
	seen := make(map[int]struct{})
	addRange := func(loMS, hiMS int64) {
		if hiMS < loMS {
			hiMS = loMS
		}
		loIdx := chat.ChunkIndexForOffset(max(int64(0), loMS), bucketMS)
		hiIdx := chat.ChunkIndexForOffset(max(int64(0), hiMS), bucketMS)
		if hiIdx >= maxChunks {
			hiIdx = maxChunks - 1
		}
		for idx := loIdx; idx <= hiIdx; idx++ {
			if idx >= 0 && idx < maxChunks {
				seen[idx] = struct{}{}
			}
		}
	}
	for _, a := range links {
		lo := a.cleanStart
		if a.hasWake && a.wakeStart < lo {
			lo = a.wakeStart
		}
		hi := a.cleanEnd
		if a.hasWake && a.wakeEnd > hi {
			hi = a.wakeEnd
		}
		addRange(lo, hi)
	}
	for _, a := range chapters {
		addRange(a.cleanStart, a.cleanEnd)
	}
	out := make([]int, 0, len(seen))
	for idx := range seen {
		out = append(out, idx)
	}
	sort.Ints(out)
	return out
}

func canonicalChatterKey(msg chat.Message) string {
	if uid := strings.TrimSpace(msg.UserID); uid != "" {
		return "id:" + uid
	}
	return "u:" + strings.ToLower(strings.TrimSpace(msg.User))
}

func isIgnoredChatMessage(msg chat.Message) bool {
	if msg.Type != "" {
		return true
	}
	user := strings.ToLower(strings.TrimSpace(msg.User))
	if user == "" {
		return true
	}
	if _, bot := signalBotUsers[user]; bot {
		return true
	}
	trimmed := strings.TrimSpace(msg.Text)
	if trimmed == "" || strings.HasPrefix(trimmed, "!") {
		return true
	}
	return false
}

func isURLToken(tok string) bool {
	low := strings.ToLower(strings.Trim(tok, "()[]<>\"'.,;:"))
	return strings.HasPrefix(low, "http://") ||
		strings.HasPrefix(low, "https://") ||
		strings.HasPrefix(low, "www.") ||
		strings.Contains(low, "youtube.com/") ||
		strings.Contains(low, "youtu.be/") ||
		strings.Contains(low, "twitch.tv/")
}

func isCleanBurstMessage(text string) bool {
	fields := strings.Fields(text)
	if len(fields) == 0 {
		return false
	}
	nonURL := 0
	for _, f := range fields {
		if !isURLToken(f) {
			nonURL++
		}
	}
	return nonURL > 0
}

func extractMessageEmotes(msg chat.Message, manifest *chat.Manifest) (uniqueCodes []string, hasNonURLContent bool) {
	seen := make(map[string]struct{}, 4)
	add := func(code string) {
		if code == "" {
			return
		}
		if _, ok := seen[code]; ok {
			return
		}
		seen[code] = struct{}{}
		uniqueCodes = append(uniqueCodes, code)
	}

	for _, te := range msg.TwitchEmotes {
		if code := chat.ExtractEmoteCode(msg.Text, te.Start, te.End); code != "" {
			add(code)
		}
	}

	for _, tok := range strings.Fields(msg.Text) {
		if isURLToken(tok) {
			continue
		}
		hasNonURLContent = true
		if manifest != nil {
			if _, ok := manifest.Emotes[tok]; ok {
				add(tok)
			}
		}
	}
	return uniqueCodes, hasNonURLContent
}

// ClassifyLinkOutcome computes effective remaining video duration (accounting for yt_start_sec)
// and classifies Forsen's watch behavior into one of the canonical db.LinkOutcome* values.
func ClassifyLinkOutcome(ytDurationMS int64, ytStartSec int, watchedMS, startMS, endMS int64) (effectiveRemMS int64, outcome string) {
	if watchedMS <= 0 && endMS > startMS {
		watchedMS = endMS - startMS
	}
	if watchedMS < 0 {
		watchedMS = 0
	}
	if ytDurationMS <= 0 {
		return 0, db.LinkOutcomeUnknown
	}
	startOffsetMS := int64(max(0, ytStartSec)) * 1000
	effectiveRemMS = ytDurationMS - startOffsetMS
	if effectiveRemMS <= 0 {
		return 0, db.LinkOutcomeUnknown
	}

	ratio := float64(watchedMS) / float64(effectiveRemMS)
	switch {
	case watchedMS >= effectiveRemMS+30_000 && ratio >= 1.25:
		return effectiveRemMS, db.LinkOutcomeOvertime
	case ratio >= 0.85 || (effectiveRemMS-watchedMS) <= 8_000:
		return effectiveRemMS, db.LinkOutcomeFinished
	case effectiveRemMS >= 300_000 && watchedMS >= 270_000 && watchedMS <= 660_000:
		return effectiveRemMS, db.LinkOutcomeDonoCap
	case watchedMS < 25_000 || (ratio < 0.25 && watchedMS < 60_000):
		return effectiveRemMS, db.LinkOutcomeEarlySkip
	default:
		return effectiveRemMS, db.LinkOutcomeMidSkip
	}
}

// IsRangeMuted reports whether [startMS, endMS) overlaps any archived MutedSegment (millisecond units).
func IsRangeMuted(muted []db.MutedSegment, startMS, endMS int64) bool {
	if len(muted) == 0 || endMS <= startMS {
		return false
	}
	for _, seg := range muted {
		if seg.DurationMS <= 0 {
			continue
		}
		segEnd := seg.OffsetMS + seg.DurationMS
		if seg.OffsetMS < endMS && segEnd > startMS {
			return true
		}
	}
	return false
}

func computePeakWindows(allTimes, cleanTimes []int64, winStart, winEnd int64) (peak5sOffsetMS int64, peak10sMsgs int, peakCleanMsgs int) {
	if len(allTimes) == 0 {
		if winEnd > winStart {
			return winStart + (winEnd-winStart)/2, 0, 0
		}
		return max(int64(0), winStart), 0, 0
	}
	if !sort.SliceIsSorted(allTimes, func(i, j int) bool { return allTimes[i] < allTimes[j] }) {
		sort.Slice(allTimes, func(i, j int) bool { return allTimes[i] < allTimes[j] })
	}
	if !sort.SliceIsSorted(cleanTimes, func(i, j int) bool { return cleanTimes[i] < cleanTimes[j] }) {
		sort.Slice(cleanTimes, func(i, j int) bool { return cleanTimes[i] < cleanTimes[j] })
	}

	best5Count := 0
	best5Mid := allTimes[0]
	for l, r := 0, 0; r < len(allTimes); r++ {
		for allTimes[r]-allTimes[l] > 5_000 {
			l++
		}
		cnt := r - l + 1
		if cnt > best5Count {
			best5Count = cnt
			best5Mid = allTimes[l] + (allTimes[r]-allTimes[l])/2
		}
	}

	for l, r := 0, 0; r < len(allTimes); r++ {
		for allTimes[r]-allTimes[l] > 10_000 {
			l++
		}
		if cnt := r - l + 1; cnt > peak10sMsgs {
			peak10sMsgs = cnt
		}
	}

	for l, r := 0, 0; r < len(cleanTimes); r++ {
		for cleanTimes[r]-cleanTimes[l] > 10_000 {
			l++
		}
		if cnt := r - l + 1; cnt > peakCleanMsgs {
			peakCleanMsgs = cnt
		}
	}

	if best5Mid < 0 {
		best5Mid = 0
	}
	return best5Mid, peak10sMsgs, peakCleanMsgs
}

func finalizeEmoteStats(
	acc *entityWindowAcc,
	archiveU int,
	archiveEmoteUsers map[string]map[uint32]struct{},
	manifest *chat.Manifest,
) ([]db.EmoteStat, int) {
	U := len(acc.users)
	if U == 0 || len(acc.emotes) == 0 {
		return nil, 0
	}

	type scoredEmote struct {
		stat   db.EmoteStat
		score  float64
		isStop bool
	}

	wakeU := len(acc.wakeUsers)
	scored := make([]scoredEmote, 0, len(acc.emotes))
	distinctiveMinUsers := max(5, int(math.Ceil(0.04*float64(U))))
	distinctiveCount := 0

	for code, ea := range acc.emotes {
		u := len(ea.users)
		if u <= 0 {
			continue
		}
		share := float64(u) / float64(U)

		// Pre-link wake bleed check: drop carryover meta-spam from immediately before the link.
		if acc.hasWake && wakeU >= signalWakeMinUsers {
			if wu := len(acc.wakeEmotes[code]); wu > 0 {
				wakeInc := float64(wu) / float64(wakeU)
				if wakeInc >= signalWakeBleedRatio*share {
					continue
				}
			}
		}

		var p float64
		if archiveU > 0 {
			p = float64(len(archiveEmoteUsers[code])) / float64(archiveU)
		}
		posterior := (float64(u) + signalDirichletPrior*p) / (float64(U) + signalDirichletPrior)
		lift := posterior / (p + signalLiftFloor)
		score := float64(u) * math.Log2(1.0+lift)

		_, isStop := signalStopEmotes[code]
		if !isStop && u >= distinctiveMinUsers && lift >= signalDistinctiveMinLift {
			distinctiveCount++
		}

		asset := ""
		if manifest != nil {
			if me, ok := manifest.Emotes[code]; ok {
				asset = me.URL
			}
		}

		scored = append(scored, scoredEmote{
			stat: db.EmoteStat{
				Code:        code,
				UniqueUsers: u,
				MsgHits:     ea.msgHits,
				Share:       share,
				Lift:        lift,
				Asset:       asset,
			},
			score:  score,
			isStop: isStop,
		})
	}

	// Non-stop distinctive emotes always rank ahead of baseline stop-emotes.
	sort.Slice(scored, func(i, j int) bool {
		if scored[i].isStop != scored[j].isStop {
			return !scored[i].isStop
		}
		if !scored[i].isStop {
			if math.Abs(scored[i].score-scored[j].score) > 1e-9 {
				return scored[i].score > scored[j].score
			}
		}
		if scored[i].stat.UniqueUsers != scored[j].stat.UniqueUsers {
			return scored[i].stat.UniqueUsers > scored[j].stat.UniqueUsers
		}
		return scored[i].stat.Code < scored[j].stat.Code
	})

	limit := min(len(scored), signalMaxEmotesPerEntity)
	out := make([]db.EmoteStat, limit)
	for i := 0; i < limit; i++ {
		st := scored[i].stat
		st.Rank = i + 1
		out[i] = st
	}
	return out, distinctiveCount
}

// LoadCleanChatBurstFromMinIO loads a short sanitized chat replay centered at centerMS,
// resolving both native Twitch `te` spans and 7TV/BTTV/FFZ manifest emotes, anonymizing
// chatters to Baj #1..#N, stripping bots/URLs/years, and whitelisting emotes before
// masking spoiler title/channel words as `[███]`.
func LoadCleanChatBurstFromMinIO(
	ctx context.Context,
	store ChatObjectStore,
	archiveID uuid.UUID,
	centerMS, windowMS int64,
	spoilerHints ...string,
) ([]ChatBurstMsg, error) {
	if store == nil {
		return nil, fmt.Errorf("linkle: chat object store is nil")
	}
	if archiveID == uuid.Nil {
		return []ChatBurstMsg{}, nil
	}
	if windowMS <= 0 {
		windowMS = signalDefaultBurstWindow
	}
	winStart := max(int64(0), centerMS-windowMS/2)
	winEnd := winStart + windowMS

	manifest, err := loadChatManifest(ctx, store, archiveID)
	if err != nil {
		if storage.IsNotFound(err) {
			return []ChatBurstMsg{}, nil
		}
		return nil, fmt.Errorf("linkle: load chat manifest %s: %w", archiveID, err)
	}
	bucketMS := manifest.BucketMS
	if bucketMS <= 0 {
		bucketMS = chat.DefaultBucketMS
	}

	firstChunk := chat.ChunkIndexForOffset(winStart, bucketMS)
	lastChunk := chat.ChunkIndexForOffset(winEnd, bucketMS)
	if manifest.ChunkCount > 0 && lastChunk >= manifest.ChunkCount {
		lastChunk = manifest.ChunkCount - 1
	}

	spoilerWords := buildSpoilerWordSet(spoilerHints)
	var matched []chat.Message

	for chunkIdx := firstChunk; chunkIdx <= lastChunk; chunkIdx++ {
		raw, err := store.GetBytes(ctx, chat.ChunkKey(archiveID, chunkIdx))
		if err != nil {
			if storage.IsNotFound(err) {
				continue
			}
			return nil, fmt.Errorf("linkle: read chat burst chunk %d for %s: %w", chunkIdx, archiveID, err)
		}
		chunk, err := chat.DecodeChunkGzip(raw)
		if err != nil {
			continue
		}
		for _, msg := range chunk.Messages {
			if msg.OffsetMS < winStart || msg.OffsetMS > winEnd {
				continue
			}
			if isIgnoredChatMessage(msg) {
				continue
			}
			matched = append(matched, msg)
		}
	}

	if len(matched) == 0 {
		return []ChatBurstMsg{}, nil
	}
	sort.SliceStable(matched, func(i, j int) bool {
		return matched[i].OffsetMS < matched[j].OffsetMS
	})

	// If more than signalMaxBurstMessages exist, slice centered around centerMS.
	if len(matched) > signalMaxBurstMessages {
		bestIdx := 0
		bestDist := abs64(matched[0].OffsetMS - centerMS)
		for i, m := range matched {
			if d := abs64(m.OffsetMS - centerMS); d < bestDist {
				bestDist = d
				bestIdx = i
			}
		}
		lo := bestIdx - signalMaxBurstMessages/2
		if lo < 0 {
			lo = 0
		}
		if lo+signalMaxBurstMessages > len(matched) {
			lo = len(matched) - signalMaxBurstMessages
		}
		matched = matched[lo : lo+signalMaxBurstMessages]
	}

	bajIDByChatter := make(map[string]int, len(matched))
	out := make([]ChatBurstMsg, 0, len(matched))
	for _, msg := range matched {
		tokens := tokenizeCleanBurstMessage(msg, manifest, spoilerWords)
		if len(tokens) == 0 {
			continue
		}
		key := canonicalChatterKey(msg)
		bajNum, ok := bajIDByChatter[key]
		if !ok {
			bajNum = len(bajIDByChatter) + 1
			bajIDByChatter[key] = bajNum
		}
		color := strings.TrimSpace(msg.Color)
		if color == "" {
			color = anonymizedBajColors[(bajNum-1)%len(anonymizedBajColors)]
		}
		out = append(out, ChatBurstMsg{
			DtMS:   max(int64(0), msg.OffsetMS-winStart),
			BajNum: bajNum,
			Color:  color,
			Tokens: tokens,
		})
	}
	return out, nil
}

func buildSpoilerWordSet(hints []string) map[string]struct{} {
	set := make(map[string]struct{})
	for _, hint := range hints {
		for _, tok := range strings.FieldsFunc(hint, func(r rune) bool {
			return !unicode.IsLetter(r) && !unicode.IsDigit(r)
		}) {
			w := strings.ToLower(tok)
			if len([]rune(w)) < 4 {
				continue
			}
			if _, stop := chatSpoilerStopwords[w]; stop {
				continue
			}
			set[w] = struct{}{}
		}
	}
	return set
}

type byteSpan struct {
	start int
	end   int
	code  string
	url   string
}

func tokenizeCleanBurstMessage(msg chat.Message, manifest *chat.Manifest, spoilerWords map[string]struct{}) []ChatToken {
	// Resolve Twitch `te` inclusive rune ranges into sorted non-overlapping byte spans first.
	spans := resolveTwitchEmoteSpans(msg.Text, msg.TwitchEmotes, manifest)

	var raw []ChatToken
	appendPlainSegment := func(seg string) {
		for _, word := range strings.Fields(seg) {
			if isURLToken(word) {
				continue
			}
			// Whitelist 7TV/BTTV/FFZ manifest emotes BEFORE spoiler/year masking.
			if manifest != nil {
				if me, ok := manifest.Emotes[word]; ok {
					raw = append(raw, ChatToken{
						Emote:    word,
						EmoteURL: FormatEmoteAssetURL(me.URL),
					})
					continue
				}
			}
			if shouldMaskBurstWord(word, spoilerWords) {
				raw = append(raw, ChatToken{Text: "[███]", Masked: true})
				continue
			}
			raw = append(raw, ChatToken{Text: word})
		}
	}

	pos := 0
	for _, sp := range spans {
		if sp.start > pos {
			appendPlainSegment(msg.Text[pos:sp.start])
		}
		raw = append(raw, ChatToken{
			Emote:    sp.code,
			EmoteURL: sp.url,
		})
		pos = sp.end
	}
	if pos < len(msg.Text) {
		appendPlainSegment(msg.Text[pos:])
	}
	if len(raw) == 0 {
		return nil
	}

	// Merge adjacent unmasked plain text tokens with single spaces for clean rendering.
	merged := make([]ChatToken, 0, len(raw))
	for _, tok := range raw {
		if len(merged) > 0 && tok.Emote == "" && !tok.Masked && merged[len(merged)-1].Emote == "" && !merged[len(merged)-1].Masked {
			merged[len(merged)-1].Text += " " + tok.Text
			continue
		}
		merged = append(merged, tok)
	}
	return merged
}

func resolveTwitchEmoteSpans(text string, emotes []chat.TwitchEmotePos, manifest *chat.Manifest) []byteSpan {
	if len(emotes) == 0 || !utf8.ValidString(text) {
		return nil
	}
	runeOffsets := make([]int, 0, utf8.RuneCountInString(text)+1)
	for i := range text {
		runeOffsets = append(runeOffsets, i)
	}
	runeOffsets = append(runeOffsets, len(text))
	totalRunes := len(runeOffsets) - 1

	spans := make([]byteSpan, 0, len(emotes))
	for _, te := range emotes {
		if te.Start < 0 || te.End < te.Start || te.End >= totalRunes {
			continue
		}
		bStart := runeOffsets[te.Start]
		bEnd := runeOffsets[te.End+1]
		code := text[bStart:bEnd]
		assetURL := ""
		if manifest != nil {
			if me, ok := manifest.Emotes[code]; ok {
				assetURL = FormatEmoteAssetURL(me.URL)
			}
		}
		spans = append(spans, byteSpan{
			start: bStart,
			end:   bEnd,
			code:  code,
			url:   assetURL,
		})
	}
	sort.Slice(spans, func(i, j int) bool {
		if spans[i].start != spans[j].start {
			return spans[i].start < spans[j].start
		}
		return spans[i].end > spans[j].end
	})
	deduped := spans[:0]
	lastEnd := 0
	for _, sp := range spans {
		if sp.start < lastEnd {
			continue
		}
		deduped = append(deduped, sp)
		lastEnd = sp.end
	}
	return deduped
}

func shouldMaskBurstWord(word string, spoilerWords map[string]struct{}) bool {
	cleaned := strings.ToLower(strings.TrimFunc(word, func(r rune) bool {
		return !unicode.IsLetter(r) && !unicode.IsDigit(r)
	}))
	if cleaned == "" {
		return false
	}
	// Strip/mask recent years (2024..2027) that spoil VOD era.
	switch cleaned {
	case "2024", "2025", "2026", "2027":
		return true
	}
	if len([]rune(cleaned)) < 4 {
		return false
	}
	if _, hit := spoilerWords[cleaned]; hit {
		return true
	}
	return false
}

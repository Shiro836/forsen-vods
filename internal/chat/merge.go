package chat

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const boundaryDedupWindowMS int64 = 2000

// TimeWindow represents a UTC time interval [Start, End] for fetching missing chat logs.
type TimeWindow struct {
	Start time.Time
	End   time.Time
}

// OffsetShift records an incremental timeline shift inserted at PreStitchOffsetMS.
// Every live message with original OffsetMS >= PreStitchOffsetMS receives +DeltaMS.
type OffsetShift struct {
	PreStitchOffsetMS int64
	DeltaMS           int64
}

// ChatObjectStore abstracts the subset of *storage.Client needed to read, write,
// and remove chat chunks and manifests during gap merging.
type ChatObjectStore interface {
	GetBytes(ctx context.Context, key string) ([]byte, error)
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
	DeleteObject(ctx context.Context, key string) error
	Exists(ctx context.Context, key string) (bool, error)
}

// MergeChatGapsParams configures MergeChatGaps.
type MergeChatGapsParams struct {
	ArchiveID          uuid.UUID
	ChannelLogin       string
	BroadcasterID      string
	NewStartedAt       time.Time
	PrefixShiftMS      int64
	// OffsetShifts specifies all incremental timeline shifts applied to live messages
	// (e.g. prefix gap at 0ms plus any middle gaps at their pre-stitch offsets).
	// When non-empty, OffsetShifts supersedes PrefixShiftMS.
	OffsetShifts       []OffsetShift
	ExistingChunkCount int
	GapWindows         []TimeWindow
	JustLogBaseURL     string
	BucketMS           int64
	Store              ChatObjectStore
	EmoteMirror        *EmoteMirror
	HTTPClient         *http.Client
	Logger             *slog.Logger
}

// MergeChatResult summarizes the outcome of MergeChatGaps.
type MergeChatResult struct {
	TotalMessages    int
	GapMessagesAdded int
	ChunkCount       int
	ManifestKey      string
}

// MergeChatGaps loads existing live chat chunks from MinIO, shifts every live message's
// OffsetMS according to OffsetShifts (or +PrefixShiftMS when OffsetShifts is empty),
// fetches missing chat windows from JustLog anchored to NewStartedAt, merges and
// deduplicates boundary overlaps (preferring live messages), re-mirrors any newly observed
// emotes into manifest.json, and rewrites the 5-minute gzipped chat chunks back to MinIO
// (cleaning up any leftover trailing chunks if the chunk count shrank).
func MergeChatGaps(ctx context.Context, cfg MergeChatGapsParams) (MergeChatResult, error) {
	if cfg.ArchiveID == uuid.Nil {
		return MergeChatResult{}, errors.New("chat: ArchiveID is required")
	}
	if cfg.Store == nil {
		return MergeChatResult{}, errors.New("chat: Store is required")
	}

	bucketMS := cfg.BucketMS
	if bucketMS <= 0 {
		bucketMS = DefaultBucketMS
	}
	logger := cfg.Logger
	if logger == nil {
		logger = slog.Default()
	}

	// Normalize valid gap windows.
	validWindows := make([]epochWindow, 0, len(cfg.GapWindows))
	for _, w := range cfg.GapWindows {
		startUTC := w.Start.UTC()
		endUTC := w.End.UTC()
		if startUTC.IsZero() || endUTC.IsZero() || !endUTC.After(startUTC) {
			continue
		}
		validWindows = append(validWindows, epochWindow{
			startUTC: startUTC,
			endUTC:   endUTC,
			startMS:  startUTC.UnixMilli(),
			endMS:    endUTC.UnixMilli(),
		})
	}

	channel := strings.ToLower(strings.TrimSpace(cfg.ChannelLogin))
	if len(validWindows) > 0 {
		if channel == "" {
			return MergeChatResult{}, errors.New("chat: ChannelLogin is required when GapWindows is non-empty")
		}
		if cfg.NewStartedAt.IsZero() {
			return MergeChatResult{}, errors.New("chat: NewStartedAt is required when GapWindows is non-empty")
		}
	}

	baseURL := strings.TrimRight(strings.TrimSpace(cfg.JustLogBaseURL), "/")
	if baseURL == "" {
		baseURL = DefaultJustLogBaseURL
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil && cfg.EmoteMirror != nil && cfg.EmoteMirror.httpClient != nil {
		httpClient = cfg.EmoteMirror.httpClient
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}

	// 1. Load existing live chat chunks and apply cumulative pre-stitch timeline shifts.
	offsetShifts := normalizeOffsetShifts(cfg.PrefixShiftMS, cfg.OffsetShifts)
	var liveMsgs []Message
	for idx := 0; idx < cfg.ExistingChunkCount; idx++ {
		if err := ctx.Err(); err != nil {
			return MergeChatResult{}, err
		}
		key := ChunkKey(cfg.ArchiveID, idx)
		exists, err := cfg.Store.Exists(ctx, key)
		if err != nil {
			return MergeChatResult{}, fmt.Errorf("chat: check existing chunk %s: %w", key, err)
		}
		if !exists {
			continue
		}
		raw, err := cfg.Store.GetBytes(ctx, key)
		if err != nil {
			return MergeChatResult{}, fmt.Errorf("chat: download existing chunk %s: %w", key, err)
		}
		chunk, err := DecodeChunkGzip(raw)
		if err != nil {
			return MergeChatResult{}, fmt.Errorf("chat: decode existing chunk %s: %w", key, err)
		}
		for _, m := range chunk.Messages {
			m.OffsetMS = applyOffsetShifts(m.OffsetMS, offsetShifts)
			liveMsgs = append(liveMsgs, m)
		}
	}

	// 2. Fetch gap messages from JustLog across unique UTC calendar days covering validWindows.
	seenTwitchEmotes := make(map[string]string)
	var gapMsgs []Message
	if len(validWindows) > 0 {
		newStartEpochMS := cfg.NewStartedAt.UTC().UnixMilli()
		days := uniqueUTCDays(validWindows)
		for _, day := range days {
			if err := ctx.Err(); err != nil {
				return MergeChatResult{}, err
			}
			dayURL := fmt.Sprintf(
				"%s/channel/%s/%04d/%02d/%02d?raw=1",
				baseURL,
				url.PathEscape(channel),
				day.Year(),
				int(day.Month()),
				day.Day(),
			)
			dayMsgs, err := fetchJustLogDayForWindows(ctx, httpClient, dayURL, newStartEpochMS, validWindows, seenTwitchEmotes)
			if err != nil {
				return MergeChatResult{}, fmt.Errorf("chat: fetch justlog gap day %s: %w", dayURL, err)
			}
			gapMsgs = append(gapMsgs, dayMsgs...)
		}
	}

	// 3. Merge, deduplicate (preferring live messages), and sort deterministically.
	merged, gapAdded := mergeAndDeduplicateMessages(liveMsgs, gapMsgs)

	// 4. Re-chunk into 5-minute gzipped buckets and upload to MinIO.
	newChunkCount := 0
	if len(merged) > 0 {
		buckets := make(map[int][]Message)
		maxChunkIdx := -1
		for _, m := range merged {
			idx := ChunkIndexForOffset(m.OffsetMS, bucketMS)
			buckets[idx] = append(buckets[idx], m)
			if idx > maxChunkIdx {
				maxChunkIdx = idx
			}
		}
		newChunkCount = maxChunkIdx + 1
		for idx := 0; idx < newChunkCount; idx++ {
			if err := ctx.Err(); err != nil {
				return MergeChatResult{}, err
			}
			msgs := buckets[idx]
			if msgs == nil {
				msgs = []Message{}
			}
			chunk := Chunk{
				ChunkIndex: idx,
				StartMS:    int64(idx) * bucketMS,
				EndMS:      int64(idx+1) * bucketMS,
				Messages:   msgs,
			}
			gz, err := EncodeChunkGzip(chunk)
			if err != nil {
				return MergeChatResult{}, fmt.Errorf("chat: encode merged chunk %d: %w", idx, err)
			}
			key := ChunkKey(cfg.ArchiveID, idx)
			if err := cfg.Store.PutBytes(ctx, key, gz, "application/json", "gzip"); err != nil {
				return MergeChatResult{}, fmt.Errorf("chat: upload merged chunk %s: %w", key, err)
			}
		}
	}

	// Delete any leftover higher-indexed old chunks if chunk count shrank.
	for idx := newChunkCount; idx < cfg.ExistingChunkCount; idx++ {
		if err := ctx.Err(); err != nil {
			return MergeChatResult{}, err
		}
		key := ChunkKey(cfg.ArchiveID, idx)
		exists, err := cfg.Store.Exists(ctx, key)
		if err != nil {
			logger.Warn("chat: failed checking stale chunk for cleanup", "key", key, "err", err)
			continue
		}
		if exists {
			if delErr := cfg.Store.DeleteObject(ctx, key); delErr != nil {
				logger.Warn("chat: failed deleting stale chunk after merge", "key", key, "err", delErr)
			}
		}
	}

	// 5. Load/update manifest.json and mirror any newly observed emotes.
	manifestKey := ManifestKey(cfg.ArchiveID)
	manifest, manifestExisted, err := loadExistingManifest(ctx, cfg.Store, manifestKey, bucketMS)
	if err != nil {
		logger.Warn("chat: failed loading existing manifest; rebuilding fresh manifest",
			"archive_id", cfg.ArchiveID,
			"key", manifestKey,
			"err", err,
		)
		manifest = NewManifest(bucketMS)
		manifestExisted = false
	}

	if cfg.EmoteMirror != nil {
		if !manifestExisted || (len(manifest.Emotes) == 0 && len(manifest.Badges) == 0) {
			if cfg.BroadcasterID != "" {
				snap, snapErr := cfg.EmoteMirror.SnapshotChannel(ctx, cfg.BroadcasterID)
				if snapErr != nil {
					if ctx.Err() != nil {
						return MergeChatResult{}, ctx.Err()
					}
					logger.Warn("chat: merge channel emote snapshot failed",
						"archive_id", cfg.ArchiveID,
						"broadcaster_id", cfg.BroadcasterID,
						"err", snapErr,
					)
				} else if snap != nil {
					manifest.Merge(snap)
				}
			}
		}
		if len(seenTwitchEmotes) > 0 {
			mirrorMissingTwitchEmotes(ctx, cfg.EmoteMirror, seenTwitchEmotes, manifest, logger)
		}
	}

	if manifestExisted || newChunkCount > 0 || cfg.EmoteMirror != nil {
		manifest.Version = ManifestVersion
		manifest.BucketMS = bucketMS
		manifest.ChunkCount = newChunkCount
		manifestBytes, err := json.Marshal(manifest)
		if err != nil {
			return MergeChatResult{}, fmt.Errorf("chat: marshal merged manifest: %w", err)
		}
		if err := cfg.Store.PutBytes(ctx, manifestKey, manifestBytes, "application/json", ""); err != nil {
			return MergeChatResult{}, fmt.Errorf("chat: upload merged manifest %s: %w", manifestKey, err)
		}
	}

	logger.Info("chat: merged gap chat logs",
		"archive_id", cfg.ArchiveID,
		"live_messages", len(liveMsgs),
		"gap_messages_added", gapAdded,
		"total_messages", len(merged),
		"chunks", newChunkCount,
		"prefix_shift_ms", cfg.PrefixShiftMS,
		"offset_shifts", len(offsetShifts),
	)

	return MergeChatResult{
		TotalMessages:    len(merged),
		GapMessagesAdded: gapAdded,
		ChunkCount:       newChunkCount,
		ManifestKey:      manifestKey,
	}, nil
}

func normalizeOffsetShifts(prefixShiftMS int64, explicit []OffsetShift) []OffsetShift {
	if len(explicit) > 0 {
		out := make([]OffsetShift, 0, len(explicit))
		for _, s := range explicit {
			if s.DeltaMS == 0 {
				continue
			}
			out = append(out, s)
		}
		sort.SliceStable(out, func(i, j int) bool {
			return out[i].PreStitchOffsetMS < out[j].PreStitchOffsetMS
		})
		return out
	}
	if prefixShiftMS != 0 {
		return []OffsetShift{{PreStitchOffsetMS: 0, DeltaMS: prefixShiftMS}}
	}
	return nil
}

func applyOffsetShifts(offsetMS int64, shifts []OffsetShift) int64 {
	shifted := offsetMS
	for _, s := range shifts {
		if offsetMS < s.PreStitchOffsetMS {
			break
		}
		shifted += s.DeltaMS
	}
	if shifted < 0 {
		return 0
	}
	return shifted
}

type epochWindow struct {
	startUTC time.Time
	endUTC   time.Time
	startMS  int64
	endMS    int64
}

func (w epochWindow) contains(tsMS int64) bool {
	return tsMS >= w.startMS && tsMS <= w.endMS
}

func uniqueUTCDays(windows []epochWindow) []time.Time {
	seen := make(map[string]time.Time)
	for _, w := range windows {
		day := time.Date(w.startUTC.Year(), w.startUTC.Month(), w.startUTC.Day(), 0, 0, 0, 0, time.UTC)
		last := time.Date(w.endUTC.Year(), w.endUTC.Month(), w.endUTC.Day(), 0, 0, 0, 0, time.UTC)
		for !day.After(last) {
			k := day.Format("2006-01-02")
			if _, ok := seen[k]; !ok {
				seen[k] = day
			}
			day = day.AddDate(0, 0, 1)
		}
	}
	days := make([]time.Time, 0, len(seen))
	for _, d := range seen {
		days = append(days, d)
	}
	sort.Slice(days, func(i, j int) bool {
		return days[i].Before(days[j])
	})
	return days
}

func fetchJustLogDayForWindows(
	ctx context.Context,
	httpClient *http.Client,
	dayURL string,
	newStartEpochMS int64,
	windows []epochWindow,
	seenTwitchEmotes map[string]string,
) ([]Message, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, dayURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "forsen-vods/1.0")

	resp, err := httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), justLogMaxLineBytes)

	var msgs []Message
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		ircMsg := ParseIRCLine(line)
		if ircMsg == nil {
			continue
		}
		if ircMsg.Command != "PRIVMSG" && ircMsg.Command != "USERNOTICE" {
			continue
		}
		tsRaw := strings.TrimSpace(ircMsg.Tags["tmi-sent-ts"])
		if tsRaw == "" {
			continue
		}
		tsMS, parseErr := strconv.ParseInt(tsRaw, 10, 64)
		if parseErr != nil {
			continue
		}

		matched := false
		for _, w := range windows {
			if w.contains(tsMS) {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}

		offsetMS := tsMS - newStartEpochMS
		if offsetMS < 0 {
			offsetMS = 0
		}
		msg, ok := IRCMessageToChatMessage(ircMsg, offsetMS)
		if !ok {
			continue
		}
		for _, te := range msg.TwitchEmotes {
			if _, exists := seenTwitchEmotes[te.ID]; !exists {
				if code := ExtractEmoteCode(msg.Text, te.Start, te.End); code != "" {
					seenTwitchEmotes[te.ID] = code
				}
			}
		}
		msgs = append(msgs, msg)
	}
	if err := scanner.Err(); err != nil {
		return msgs, fmt.Errorf("scan lines: %w", err)
	}
	return msgs, nil
}

// mergeAndDeduplicateMessages combines shifted live messages with JustLog gap messages,
// preferring live messages over JustLog on both exact non-empty ID matches and
// near-duplicate boundary matches (same author, same body, |offsetA - offsetB| <= 2000ms),
// and sorts deterministically by (OffsetMS ASC, ID ASC).
func mergeAndDeduplicateMessages(liveMsgs, gapMsgs []Message) (merged []Message, gapAdded int) {
	merged = make([]Message, 0, len(liveMsgs)+len(gapMsgs))
	seenIDs := make(map[string]struct{}, len(liveMsgs)+len(gapMsgs))
	liveByAuthor := make(map[string][]Message, len(liveMsgs)/2+1)
	gapNoIDByAuthor := make(map[string][]Message)

	// 1. Accept all live messages first so live always takes precedence over JustLog.
	for _, m := range liveMsgs {
		if m.ID != "" {
			if _, dup := seenIDs[m.ID]; dup {
				continue
			}
			seenIDs[m.ID] = struct{}{}
		}
		authorKey := normalizeAuthorKey(m.User)
		liveByAuthor[authorKey] = append(liveByAuthor[authorKey], m)
		merged = append(merged, m)
	}

	// 2. Accept non-duplicate gap messages.
	for _, g := range gapMsgs {
		if g.ID != "" {
			if _, dup := seenIDs[g.ID]; dup {
				continue
			}
		}

		authorKey := normalizeAuthorKey(g.User)
		if isNearDuplicate(g, liveByAuthor[authorKey]) {
			continue
		}
		if g.ID == "" && isNearDuplicate(g, gapNoIDByAuthor[authorKey]) {
			continue
		}

		if g.ID != "" {
			seenIDs[g.ID] = struct{}{}
		} else {
			gapNoIDByAuthor[authorKey] = append(gapNoIDByAuthor[authorKey], g)
		}
		merged = append(merged, g)
		gapAdded++
	}

	sort.SliceStable(merged, func(i, j int) bool {
		if merged[i].OffsetMS != merged[j].OffsetMS {
			return merged[i].OffsetMS < merged[j].OffsetMS
		}
		return merged[i].ID < merged[j].ID
	})
	return merged, gapAdded
}

func normalizeAuthorKey(user string) string {
	return strings.ToLower(strings.TrimSpace(user))
}

func isNearDuplicate(cand Message, existing []Message) bool {
	for _, ex := range existing {
		if ex.Text != cand.Text {
			continue
		}
		if cand.Text == "" && ex.SystemMsg != cand.SystemMsg {
			continue
		}
		if absInt64(ex.OffsetMS-cand.OffsetMS) <= boundaryDedupWindowMS {
			return true
		}
	}
	return false
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func loadExistingManifest(ctx context.Context, store ChatObjectStore, key string, bucketMS int64) (*Manifest, bool, error) {
	exists, err := store.Exists(ctx, key)
	if err != nil {
		return nil, false, err
	}
	if !exists {
		return NewManifest(bucketMS), false, nil
	}
	raw, err := store.GetBytes(ctx, key)
	if err != nil {
		return nil, false, err
	}
	var m Manifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return nil, false, err
	}
	if m.Version == 0 {
		m.Version = ManifestVersion
	}
	if m.BucketMS <= 0 {
		m.BucketMS = bucketMS
	}
	if m.Badges == nil {
		m.Badges = make(map[string]string)
	}
	if m.Emotes == nil {
		m.Emotes = make(map[string]ManifestEmote)
	}
	return &m, true, nil
}

func mirrorMissingTwitchEmotes(
	ctx context.Context,
	mirror *EmoteMirror,
	seen map[string]string,
	manifest *Manifest,
	logger *slog.Logger,
) {
	refs := make([]twitchEmoteRef, 0, len(seen))
	for id, code := range seen {
		if code == "" {
			continue
		}
		if _, exists := manifest.Emotes[code]; exists {
			continue
		}
		refs = append(refs, twitchEmoteRef{id: id, code: code})
	}
	if len(refs) == 0 {
		return
	}

	workers := vodEmoteMirrorWorkers
	if workers > len(refs) {
		workers = len(refs)
	}
	jobs := make(chan twitchEmoteRef, len(refs))
	for _, ref := range refs {
		jobs <- ref
	}
	close(jobs)

	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ref := range jobs {
				if ctx.Err() != nil {
					return
				}
				asset, err := mirror.mirrorTwitchEmoteAsset(ctx, ref.id)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					logger.Warn("chat: merge twitch emote mirror failed",
						"emote_id", ref.id,
						"code", ref.code,
						"err", err,
					)
					continue
				}
				mu.Lock()
				if _, exists := manifest.Emotes[ref.code]; !exists {
					manifest.Emotes[ref.code] = ManifestEmote{
						Provider:  db.ProviderTwitch,
						URL:       MediaURL(asset.StorageKey),
						Width:     asset.Width,
						Height:    asset.Height,
						ZeroWidth: false,
					}
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

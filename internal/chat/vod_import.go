package chat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const (
	defaultVODPageDelay    = 250 * time.Millisecond
	vodPageMaxRetries      = 3
	vodPageRetryBaseWait   = 500 * time.Millisecond
	vodEmoteMirrorWorkers  = 8
)

// VODImporter backfills historical Twitch VOD chat replay via Twitch GQL into
// the identical 5-minute gzipped chunk & manifest.json format used by LiveRecorder.
type VODImporter struct {
	db        archiveManifestUpdater
	store     objectWriter
	mirror    *EmoteMirror
	bucketMS  int64
	pageDelay time.Duration
	logger    *slog.Logger
}

// NewVODImporter constructs a VODImporter from application config and storage/DB clients.
func NewVODImporter(
	cfg config.Config,
	database *db.Store,
	store *storage.Client,
	mirror *EmoteMirror,
	logger *slog.Logger,
) *VODImporter {
	bucketMS := cfg.ChatChunkDurationMS
	if bucketMS <= 0 {
		bucketMS = DefaultBucketMS
	}
	if logger == nil {
		logger = slog.Default()
	}
	v := &VODImporter{
		mirror:    mirror,
		bucketMS:  bucketMS,
		pageDelay: defaultVODPageDelay,
		logger:    logger,
	}
	if database != nil {
		v.db = database
	}
	if store != nil {
		v.store = store
	}
	return v
}

// ImportVODChat snapshots channel/global emotes & badges, paginates historical VOD chat
// comments via gql.GetVODCommentsPage with polite pacing, writes 5-minute gzipped chunks
// and manifest.json to MinIO, and updates archives.emote_manifest_key and chat_chunk_count.
func (v *VODImporter) ImportVODChat(
	ctx context.Context,
	archiveID uuid.UUID,
	twitchVODID, broadcasterID string,
	gql *twitch.GQLClient,
) (manifestKey string, chunkCount int, err error) {
	if archiveID == uuid.Nil {
		return "", 0, errors.New("chat: archiveID is required")
	}
	twitchVODID = strings.TrimSpace(twitchVODID)
	if twitchVODID == "" {
		return "", 0, errors.New("chat: twitchVODID is required")
	}
	if gql == nil {
		return "", 0, errors.New("chat: gql client is required")
	}

	bucketMS := v.bucketMS
	if bucketMS <= 0 {
		bucketMS = DefaultBucketMS
	}

	// 1. Snapshot channel/global emotes and badges.
	manifest := NewManifest(bucketMS)
	if v.mirror != nil {
		snap, snapErr := v.mirror.SnapshotChannel(ctx, broadcasterID)
		if snapErr != nil {
			if ctx.Err() != nil {
				return "", 0, ctx.Err()
			}
			v.logger.Warn("chat: vod import emote snapshot failed, continuing with empty manifest",
				"archive_id", archiveID,
				"twitch_vod_id", twitchVODID,
				"broadcaster_id", broadcasterID,
				"err", snapErr,
			)
		} else if snap != nil {
			manifest.Merge(snap)
		}
	}

	// 2. Paginate GQL VOD comments and group into 5-minute buckets.
	chunks := make(map[int][]Message)
	seenTwitchEmotes := make(map[string]string) // emoteID -> emote text token
	flushedUpTo := -1
	maxChunkIdx := -1
	totalMessages := 0
	pagesFetched := 0

	zeroOffset := 0
	offsetPtr := &zeroOffset
	cursor := ""

	for {
		if err := ctx.Err(); err != nil {
			return "", 0, err
		}

		page, fetchErr := v.fetchCommentsPageWithRetry(ctx, gql, twitchVODID, offsetPtr, cursor)
		if fetchErr != nil {
			return "", 0, fmt.Errorf("chat: fetch vod %s comments (page %d): %w", twitchVODID, pagesFetched+1, fetchErr)
		}
		pagesFetched++

		for _, c := range page.Comments {
			msg, emoteRefs := ConvertVODComment(c)
			idx := ChunkIndexForOffset(msg.OffsetMS, bucketMS)
			if idx <= flushedUpTo {
				// Defensive clamp if an anomalous late comment falls before an already-flushed bucket.
				idx = flushedUpTo + 1
			}
			chunks[idx] = append(chunks[idx], msg)
			if idx > maxChunkIdx {
				maxChunkIdx = idx
			}
			totalMessages++

			for _, ref := range emoteRefs {
				if ref.id != "" {
					if _, exists := seenTwitchEmotes[ref.id]; !exists {
						seenTwitchEmotes[ref.id] = ref.code
					}
				}
			}
		}

		// Stream-flush chunks strictly behind maxChunkIdx-1 to keep memory bounded on long VODs.
		flushLimit := maxChunkIdx - 2
		for k := flushedUpTo + 1; k <= flushLimit; k++ {
			if err := v.writeChunk(ctx, archiveID, k, bucketMS, chunks[k]); err != nil {
				return "", 0, err
			}
			delete(chunks, k)
			flushedUpTo = k
		}

		if !page.HasNextPage || page.NextCursor == "" || page.NextCursor == cursor {
			break
		}
		cursor = page.NextCursor
		offsetPtr = nil

		if v.pageDelay > 0 {
			timer := time.NewTimer(v.pageDelay)
			select {
			case <-ctx.Done():
				timer.Stop()
				return "", 0, ctx.Err()
			case <-timer.C:
			}
		}
	}

	// 3. Mirror any newly seen native Twitch emotes concurrently and add them to manifest.
	if v.mirror != nil && len(seenTwitchEmotes) > 0 {
		v.mirrorSeenTwitchEmotes(ctx, seenTwitchEmotes, manifest)
	}
	if err := ctx.Err(); err != nil {
		return "", 0, err
	}

	// 4. Flush all remaining chunks in ascending order (including empty gap chunks).
	if maxChunkIdx >= 0 {
		chunkCount = maxChunkIdx + 1
		for k := flushedUpTo + 1; k < chunkCount; k++ {
			msgs := chunks[k]
			// Ensure deterministic chronological ordering within each bucket.
			if len(msgs) > 1 {
				sort.SliceStable(msgs, func(i, j int) bool {
					return msgs[i].OffsetMS < msgs[j].OffsetMS
				})
			}
			if err := v.writeChunk(ctx, archiveID, k, bucketMS, msgs); err != nil {
				return "", 0, err
			}
			delete(chunks, k)
		}
	}

	// 5. Upload final manifest.json.
	manifest.Version = ManifestVersion
	manifest.BucketMS = bucketMS
	manifest.ChunkCount = chunkCount
	manifestKey = ManifestKey(archiveID)

	if v.store != nil {
		raw, err := json.Marshal(manifest)
		if err != nil {
			return "", 0, fmt.Errorf("chat: marshal vod manifest: %w", err)
		}
		if err := v.store.PutBytes(ctx, manifestKey, raw, "application/json", ""); err != nil {
			return "", 0, fmt.Errorf("chat: upload vod manifest %s: %w", manifestKey, err)
		}
	}

	// 6. Persist emote_manifest_key and chat_chunk_count in PostgreSQL.
	if v.db != nil {
		if err := v.db.UpdateArchiveEmoteManifest(ctx, archiveID, manifestKey, chunkCount); err != nil {
			return "", 0, fmt.Errorf("chat: update archive emote manifest: %w", err)
		}
	}

	v.logger.Info("chat: completed VOD chat import",
		"archive_id", archiveID,
		"twitch_vod_id", twitchVODID,
		"pages", pagesFetched,
		"messages", totalMessages,
		"chunks", chunkCount,
		"twitch_emotes", len(seenTwitchEmotes),
	)

	return manifestKey, chunkCount, nil
}

func (v *VODImporter) fetchCommentsPageWithRetry(
	ctx context.Context,
	gql *twitch.GQLClient,
	vodID string,
	offsetSec *int,
	cursor string,
) (*twitch.VODCommentsPage, error) {
	var lastErr error
	for attempt := 0; attempt < vodPageMaxRetries; attempt++ {
		page, err := gql.GetVODCommentsPage(ctx, vodID, offsetSec, cursor)
		if err == nil {
			return page, nil
		}
		lastErr = err
		if ctx.Err() != nil || errors.Is(err, twitch.ErrNotFound) {
			return nil, err
		}

		var apiErr *twitch.APIError
		if errors.As(err, &apiErr) && apiErr.StatusCode >= 400 && apiErr.StatusCode < 500 && apiErr.StatusCode != 429 {
			return nil, err
		}

		if attempt+1 < vodPageMaxRetries {
			wait := vodPageRetryBaseWait << attempt
			v.logger.Warn("chat: vod comments page fetch failed, retrying",
				"vod_id", vodID,
				"attempt", attempt+1,
				"wait", wait,
				"err", err,
			)
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return nil, lastErr
}

func (v *VODImporter) writeChunk(ctx context.Context, archiveID uuid.UUID, idx int, bucketMS int64, msgs []Message) error {
	if v.store == nil {
		return nil
	}
	if msgs == nil {
		msgs = []Message{}
	}
	c := Chunk{
		ChunkIndex: idx,
		StartMS:    int64(idx) * bucketMS,
		EndMS:      int64(idx+1) * bucketMS,
		Messages:   msgs,
	}
	gzBytes, err := EncodeChunkGzip(c)
	if err != nil {
		return err
	}
	key := ChunkKey(archiveID, idx)
	if err := v.store.PutBytes(ctx, key, gzBytes, "application/json", "gzip"); err != nil {
		return fmt.Errorf("chat: upload vod chunk %s: %w", key, err)
	}
	return nil
}

func (v *VODImporter) mirrorSeenTwitchEmotes(ctx context.Context, seen map[string]string, manifest *Manifest) {
	refs := make([]twitchEmoteRef, 0, len(seen))
	for id, code := range seen {
		refs = append(refs, twitchEmoteRef{id: id, code: code})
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
				asset, err := v.mirror.mirrorTwitchEmoteAsset(ctx, ref.id)
				if err != nil {
					if ctx.Err() != nil {
						return
					}
					v.logger.Warn("chat: vod import twitch emote mirror failed",
						"emote_id", ref.id,
						"code", ref.code,
						"err", err,
					)
					continue
				}
				if ref.code == "" {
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

// ConvertVODComment converts a Twitch GQL VODComment into the canonical replay wire Message
// along with any native Twitch emote references encountered in its fragments.
func ConvertVODComment(c twitch.VODComment) (Message, []twitchEmoteRef) {
	offsetMS := c.OffsetMS
	if offsetMS == 0 && c.ContentOffsetSeconds > 0 {
		offsetMS = int64(c.ContentOffsetSeconds) * 1000
	}
	if offsetMS < 0 {
		offsetMS = 0
	}

	user := strings.TrimSpace(c.CommenterDisplayName)
	if user == "" {
		user = strings.TrimSpace(c.CommenterLogin)
	}
	if user == "" {
		user = "deleted_user"
	}

	var badges []string
	if len(c.Badges) > 0 {
		badges = make([]string, 0, len(c.Badges))
		for _, b := range c.Badges {
			setID := strings.TrimSpace(b.SetID)
			if setID == "" {
				continue
			}
			ver := strings.TrimSpace(b.Version)
			if ver == "" {
				ver = "1"
			}
			badges = append(badges, setID+"/"+ver)
		}
		if len(badges) == 0 {
			badges = nil
		}
	}

	var (
		text      string
		emotes    []TwitchEmotePos
		emoteRefs []twitchEmoteRef
	)
	if len(c.Fragments) > 0 {
		var b strings.Builder
		runePos := 0
		for _, frag := range c.Fragments {
			runeLen := utf8.RuneCountInString(frag.Text)
			if frag.EmoteID != "" && runeLen > 0 {
				emotes = append(emotes, TwitchEmotePos{
					Start: runePos,
					End:   runePos + runeLen - 1,
					ID:    frag.EmoteID,
				})
				emoteRefs = append(emoteRefs, twitchEmoteRef{
					id:   frag.EmoteID,
					code: frag.Text,
				})
			}
			b.WriteString(frag.Text)
			runePos += runeLen
		}
		text = b.String()
	} else {
		text = c.Body
	}

	id := c.ID
	if id == "" {
		id = uuid.NewString()
	}

	return Message{
		ID:           id,
		OffsetMS:     offsetMS,
		User:         user,
		Color:        c.UserColor,
		Badges:       badges,
		Text:         text,
		TwitchEmotes: emotes,
	}, emoteRefs
}

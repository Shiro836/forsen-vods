package chat

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

// recordMessage appends msg into its 5-minute bucket, triggers rollover sealing when
// advancing to a new bucket, and enqueues any unseen native Twitch emotes for mirroring.
func (r *LiveRecorder) recordMessage(ctx context.Context, msg Message) {
	metrics.ChatLiveMessagesTotal.Inc()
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
	if uid := NormalizeUserID(msg.UserID); uid != "" {
		r.userMsgs[uid] = append(r.userMsgs[uid], msg)
	}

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
		} else {
			metrics.ChatChunksFlushedTotal.WithLabelValues("live_sealed").Inc()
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
			// Restore dirty flag and roll back chunkCount if we were the ones who advanced it.
			r.mu.Lock()
			r.activeDirty = true
			if r.chunkCount == chunk.ChunkIndex+1 && prevChunkCount < r.chunkCount {
				r.chunkCount = prevChunkCount
			}
			r.mu.Unlock()
			return err
		}
		metrics.ChatChunksFlushedTotal.WithLabelValues("live_tail").Inc()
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
		userMsgsSnap  map[string][]Message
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
	if len(r.userMsgs) > 0 {
		userMsgsSnap = make(map[string][]Message, len(r.userMsgs))
		for k, v := range r.userMsgs {
			cp := make([]Message, len(v))
			copy(cp, v)
			userMsgsSnap[k] = cp
		}
	}
	r.mu.Unlock()

	if hasFinalChunk {
		if err := r.uploadChunk(ctx, finalChunk); err != nil {
			return fmt.Errorf("chat: seal final chunk %d: %w", finalChunk.ChunkIndex, err)
		}
	}

	if r.store != nil && (len(userMsgsSnap) > 0 || chunkCount > 0) {
		if _, _, err := UploadUserIndexFromMap(ctx, r.store, r.archiveID, userMsgsSnap); err != nil {
			return fmt.Errorf("chat: seal final user index: %w", err)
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
	// Guarantee ascending OffsetMS order before encoding (a live daemon restart can briefly
	// append post-restart messages earlier than pre-restart +6s-interpolated tail messages,
	// which would otherwise break chat_core.js binary search).
	if len(c.Messages) > 1 {
		sorted := true
		for i := 1; i < len(c.Messages); i++ {
			if c.Messages[i].OffsetMS < c.Messages[i-1].OffsetMS {
				sorted = false
				break
			}
		}
		if !sorted {
			cp := make([]Message, len(c.Messages))
			copy(cp, c.Messages)
			sort.SliceStable(cp, func(i, j int) bool {
				return cp[i].OffsetMS < cp[j].OffsetMS
			})
			c.Messages = cp
		}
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

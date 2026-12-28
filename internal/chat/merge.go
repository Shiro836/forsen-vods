package chat

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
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
	ArchiveID     uuid.UUID
	ChannelLogin  string
	BroadcasterID string
	NewStartedAt  time.Time
	PrefixShiftMS int64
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

	mirrors := ParseJustLogBaseURLs(cfg.JustLogBaseURL)

	httpClient := cfg.HTTPClient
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

	// 2. Fetch gap messages from JustLog across unique UTC calendar days covering validWindows,
	// failing over across configured mirrors on errors/404s or empty windows.
	seenTwitchEmotes := make(map[string]string)
	var gapMsgs []Message
	if len(validWindows) > 0 {
		newStartEpochMS := cfg.NewStartedAt.UTC().UnixMilli()
		days := uniqueUTCDays(validWindows)
		for _, day := range days {
			if err := ctx.Err(); err != nil {
				return MergeChatResult{}, err
			}
			var (
				dayMsgs     []Message
				dayOK       bool
				allNotFound = true
				lastErr     error
				lastURL     string
			)
			for _, mirror := range mirrors {
				dayURL := justLogDayURL(mirror, channel, day)
				lastURL = dayURL
				msgs, fetchErr := fetchJustLogDayForWindows(ctx, httpClient, dayURL, newStartEpochMS, validWindows, seenTwitchEmotes)
				if fetchErr != nil {
					if errors.Is(fetchErr, errJustLogNotFound) {
						continue
					}
					allNotFound = false
					lastErr = fetchErr
					logger.Warn("chat: justlog gap-merge mirror failed, trying next mirror",
						"archive_id", cfg.ArchiveID,
						"mirror", mirror,
						"err", fetchErr,
					)
					continue
				}
				allNotFound = false
				dayOK = true
				dayMsgs = msgs
				if len(msgs) > 0 {
					break
				}
			}
			if !dayOK && !allNotFound && lastErr != nil {
				return MergeChatResult{}, fmt.Errorf("chat: fetch justlog gap day %s: %w", lastURL, lastErr)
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

	// 4b. Upload packed per-user chat index so user message lookups stay O(1) after stitching.
	if _, _, err := UploadUserIndexFromMessages(ctx, cfg.Store, cfg.ArchiveID, merged); err != nil {
		return MergeChatResult{}, fmt.Errorf("chat: upload merged user index: %w", err)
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
		mirrorTwitchEmotesMap(ctx, cfg.EmoteMirror, seenTwitchEmotes, manifest, logger)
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

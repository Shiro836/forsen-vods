package chat

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const maxJustLogDayCacheEntries = 14

// UserIndexBatchDB is the narrow database contract required by IndexArchiveUsers.
type UserIndexBatchDB interface {
	GetArchiveByID(ctx context.Context, id uuid.UUID) (*db.Archive, error)
	IterateArchives(ctx context.Context, batchSize int, fn func([]db.Archive) error) error
	UpdateArchiveEmoteManifest(ctx context.Context, id uuid.UUID, manifestKey string, chunkCount int) error
}

// UserIndexBatchStore is the narrow storage contract required by IndexArchiveUsers.
type UserIndexBatchStore interface {
	UserIndexChunkStore
	Exists(ctx context.Context, key string) (bool, error)
}

// IndexArchiveUsersParams configures single-archive or full-library user chat indexing.
type IndexArchiveUsersParams struct {
	ArchiveID      uuid.UUID
	Force          bool
	BackfillUIDs   bool
	JustLogBaseURL string
	ChannelLogin   string
	HTTPClient     *http.Client
	Logger         *slog.Logger
}

// IndexArchiveUsersResult summarizes a batch or single-archive user indexing run.
type IndexArchiveUsersResult struct {
	Built        int
	Skipped      int
	Failed       int
	TotalUsers   int
	TotalMsgs    int
	TotalStamped int
	TotalMissing int
}

type boundedDayCache struct {
	maxEntries int
	order      []string
	entries    map[string]*JustLogDayUserIDs
}

func newBoundedDayCache(maxEntries int) *boundedDayCache {
	if maxEntries <= 0 {
		maxEntries = maxJustLogDayCacheEntries
	}
	return &boundedDayCache{
		maxEntries: maxEntries,
		entries:    make(map[string]*JustLogDayUserIDs, maxEntries),
	}
}

func (c *boundedDayCache) get(key string) (*JustLogDayUserIDs, bool) {
	v, ok := c.entries[key]
	return v, ok
}

func (c *boundedDayCache) put(key string, v *JustLogDayUserIDs) {
	if _, exists := c.entries[key]; !exists {
		if len(c.order) >= c.maxEntries {
			evict := c.order[0]
			c.order = c.order[1:]
			delete(c.entries, evict)
		}
		c.order = append(c.order, key)
	}
	c.entries[key] = v
}

// IndexArchiveUsers builds packed user chat indexes (users.idx.gz + users.dat) for
// either a single archive or all eligible archives via keyset iteration, optionally
// backfilling Twitch user-ids from JustLog with a bounded day cache.
func IndexArchiveUsers(
	ctx context.Context,
	storeDB UserIndexBatchDB,
	objStore UserIndexBatchStore,
	params IndexArchiveUsersParams,
) (*IndexArchiveUsersResult, error) {
	logger := params.Logger
	if logger == nil {
		logger = slog.Default()
	}
	httpClient := params.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}

	dayCache := newBoundedDayCache(maxJustLogDayCacheEntries)
	getDayMaps := func(arch *db.Archive) ([]*JustLogDayUserIDs, error) {
		startUTC := arch.StartedAt.UTC().Add(-1 * time.Hour)
		endUTC := arch.StartedAt.UTC().Add(time.Duration(arch.DurationMS)*time.Millisecond + time.Hour)
		if arch.EndedAt != nil && arch.EndedAt.After(arch.StartedAt) {
			endUTC = arch.EndedAt.UTC().Add(1 * time.Hour)
		}
		cur := time.Date(startUTC.Year(), startUTC.Month(), startUTC.Day(), 0, 0, 0, 0, time.UTC)
		last := time.Date(endUTC.Year(), endUTC.Month(), endUTC.Day(), 0, 0, 0, 0, time.UTC)
		var maps []*JustLogDayUserIDs
		for !cur.After(last) {
			dayKey := cur.Format("2006-01-02")
			dm, cached := dayCache.get(dayKey)
			if !cached {
				var fetchErr error
				dm, fetchErr = FetchJustLogDayUserIDs(ctx, httpClient, params.JustLogBaseURL, params.ChannelLogin, cur)
				if fetchErr != nil {
					return nil, fetchErr
				}
				dayCache.put(dayKey, dm)
				logger.Info("fetched justlog user-id map for day", "day", dayKey, "msg_ids", len(dm.ByMsgID), "users", len(dm.ByUser))
			}
			maps = append(maps, dm)
			cur = cur.AddDate(0, 0, 1)
		}
		return maps, nil
	}

	indexOne := func(arch *db.Archive) (indexed bool, users int, msgs int, stamped int, missing int, err error) {
		if arch == nil || arch.Status == db.StatusRecording || arch.Status == db.StatusImporting || arch.ChatChunkCount <= 0 {
			return false, 0, 0, 0, 0, nil
		}
		if !params.Force && !params.BackfillUIDs {
			exists, exErr := objStore.Exists(ctx, UserIndexKey(arch.ID))
			if exErr != nil {
				return false, 0, 0, 0, 0, exErr
			}
			if exists {
				return false, 0, 0, 0, 0, nil
			}
		}
		if params.BackfillUIDs {
			dayMaps, dmErr := getDayMaps(arch)
			if dmErr != nil {
				return false, 0, 0, 0, 0, dmErr
			}
			res, bfErr := BackfillUserIDsAndBuildIndex(ctx, objStore, arch.ID, arch.ChatChunkCount, dayMaps)
			if bfErr != nil {
				return false, 0, 0, 0, 0, bfErr
			}
			if res.ChunksRewritten > 0 {
				if err := storeDB.UpdateArchiveEmoteManifest(ctx, arch.ID, arch.EmoteManifestKey, arch.ChatChunkCount); err != nil {
					logger.Warn("bump archive updated_at after uid backfill failed", "archive_id", arch.ID, "error", err)
				}
			}
			return true, res.IndexedUsers, res.IndexedMessages, res.StampedUIDs, res.MissingUIDs, nil
		}
		u, m, buildErr := BuildUserIndexFromChunks(ctx, objStore, arch.ID, arch.ChatChunkCount)
		if buildErr != nil {
			return false, 0, 0, 0, 0, buildErr
		}
		return true, u, m, 0, 0, nil
	}

	result := &IndexArchiveUsersResult{}
	if params.ArchiveID != uuid.Nil {
		arch, err := storeDB.GetArchiveByID(ctx, params.ArchiveID)
		if err != nil {
			return nil, fmt.Errorf("chat: load archive %s: %w", params.ArchiveID, err)
		}
		indexed, users, msgs, stamped, missing, err := indexOne(arch)
		if err != nil {
			return nil, fmt.Errorf("chat: index archive %s: %w", params.ArchiveID, err)
		}
		if indexed {
			result.Built = 1
			result.TotalUsers = users
			result.TotalMsgs = msgs
			result.TotalStamped = stamped
			result.TotalMissing = missing
		} else {
			result.Skipped = 1
		}
		return result, nil
	}

	err := storeDB.IterateArchives(ctx, 100, func(batch []db.Archive) error {
		for i := range batch {
			arch := &batch[i]
			indexed, users, msgs, stamped, missing, idxErr := indexOne(arch)
			if idxErr != nil {
				result.Failed++
				logger.Error("index-chat-users failed for archive", "archive_id", arch.ID, "error", idxErr)
				continue
			}
			if indexed {
				result.Built++
				result.TotalUsers += users
				result.TotalMsgs += msgs
				result.TotalStamped += stamped
				result.TotalMissing += missing
				logger.Info("indexed archive chat users",
					"archive_id", arch.ID,
					"chunks", arch.ChatChunkCount,
					"users", users,
					"messages", msgs,
					"stamped_uids", stamped,
					"missing_uids", missing,
				)
			} else {
				result.Skipped++
			}
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	return result, nil
}

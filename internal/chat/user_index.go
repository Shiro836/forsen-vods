package chat

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	// UserIndexVersion is the schema version for archives/{id}/chat/users.idx.gz (keyed by Twitch user-id).
	UserIndexVersion = 1

	userIndexChunkWorkers = 8
)

// UserIndexEntry locates a single Twitch user's gzipped JSON []Message slice inside users.dat.
type UserIndexEntry struct {
	Offset int64 `json:"o"`
	Length int64 `json:"l"`
	Count  int   `json:"n"`
}

// UserIndex maps immutable Twitch user IDs to byte ranges inside users.dat.
type UserIndex struct {
	Version int                       `json:"v"`
	Users   map[string]UserIndexEntry `json:"u"`
}

// Lookup returns the index entry for a Twitch user ID.
func (idx *UserIndex) Lookup(userID string) (UserIndexEntry, bool) {
	if idx == nil || len(idx.Users) == 0 {
		return UserIndexEntry{}, false
	}
	uid := NormalizeUserID(userID)
	if uid == "" {
		return UserIndexEntry{}, false
	}
	entry, ok := idx.Users[uid]
	if !ok || entry.Length <= 0 || entry.Count <= 0 {
		return UserIndexEntry{}, false
	}
	return entry, true
}

// LookupCount returns the indexed message count for a Twitch user ID.
func (idx *UserIndex) LookupCount(userID string) int {
	entry, ok := idx.Lookup(userID)
	if !ok {
		return 0
	}
	return entry.Count
}

// NormalizeUserID trims and canonicalizes a Twitch numeric user ID string.
func NormalizeUserID(id string) string {
	return strings.TrimSpace(id)
}

// UserIndexKey returns the MinIO key for an archive's gzipped user-ID chat offset index.
func UserIndexKey(archiveID uuid.UUID) string {
	return fmt.Sprintf("archives/%s/chat/users.idx.gz", archiveID.String())
}

// UserDataKey returns the MinIO key for an archive's packed per-user gzipped JSON message blobs.
func UserDataKey(archiveID uuid.UUID) string {
	return fmt.Sprintf("archives/%s/chat/users.dat", archiveID.String())
}

// BuildUserIndexFromMessages groups messages by Twitch UserID and builds the packed
// users.idx.gz and users.dat payloads.
func BuildUserIndexFromMessages(messages []Message) (idxGzip []byte, datBytes []byte, userCount int, msgCount int, err error) {
	byUser := make(map[string][]Message)
	for _, m := range messages {
		uid := NormalizeUserID(m.UserID)
		if uid == "" {
			continue
		}
		byUser[uid] = append(byUser[uid], m)
	}
	return BuildUserIndexFromMap(byUser)
}

// BuildUserIndexFromMap encodes a userID->messages map into users.idx.gz and users.dat.
// Caller slices are never mutated.
func BuildUserIndexFromMap(userMsgs map[string][]Message) (idxGzip []byte, datBytes []byte, userCount int, msgCount int, err error) {
	normalized := make(map[string][]Message, len(userMsgs))
	for rawUID, msgs := range userMsgs {
		if len(msgs) == 0 {
			continue
		}
		uid := NormalizeUserID(rawUID)
		if uid == "" {
			continue
		}
		normalized[uid] = append(normalized[uid], msgs...)
	}

	keys := make([]string, 0, len(normalized))
	for k := range normalized {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	entries := make(map[string]UserIndexEntry, len(keys))
	var datBuf bytes.Buffer
	var userBuf bytes.Buffer
	gz, err := gzip.NewWriterLevel(&userBuf, gzip.DefaultCompression)
	if err != nil {
		return nil, nil, 0, 0, fmt.Errorf("chat: create user index gzip writer: %w", err)
	}

	for _, uid := range keys {
		msgs := normalized[uid]
		if len(msgs) == 0 {
			continue
		}
		if len(msgs) > 1 && !isMessagesSortedByOffset(msgs) {
			sorted := make([]Message, len(msgs))
			copy(sorted, msgs)
			sort.SliceStable(sorted, func(i, j int) bool {
				return sorted[i].OffsetMS < sorted[j].OffsetMS
			})
			msgs = sorted
		}

		rawJSON, mErr := json.Marshal(msgs)
		if mErr != nil {
			return nil, nil, 0, 0, fmt.Errorf("chat: marshal user %q messages: %w", uid, mErr)
		}

		userBuf.Reset()
		gz.Reset(&userBuf)
		if _, wErr := gz.Write(rawJSON); wErr != nil {
			_ = gz.Close()
			return nil, nil, 0, 0, fmt.Errorf("chat: gzip user %q messages: %w", uid, wErr)
		}
		if cErr := gz.Close(); cErr != nil {
			return nil, nil, 0, 0, fmt.Errorf("chat: close gzip user %q messages: %w", uid, cErr)
		}

		offset := int64(datBuf.Len())
		length := int64(userBuf.Len())
		datBuf.Write(userBuf.Bytes())

		entries[uid] = UserIndexEntry{
			Offset: offset,
			Length: length,
			Count:  len(msgs),
		}
		userCount++
		msgCount += len(msgs)
	}

	indexObj := UserIndex{
		Version: UserIndexVersion,
		Users:   entries,
	}
	idxJSON, err := json.Marshal(indexObj)
	if err != nil {
		return nil, nil, 0, 0, fmt.Errorf("chat: marshal user index: %w", err)
	}

	var idxBuf bytes.Buffer
	gz.Reset(&idxBuf)
	if _, err := gz.Write(idxJSON); err != nil {
		_ = gz.Close()
		return nil, nil, 0, 0, fmt.Errorf("chat: gzip user index: %w", err)
	}
	if err := gz.Close(); err != nil {
		return nil, nil, 0, 0, fmt.Errorf("chat: close gzip user index: %w", err)
	}

	return idxBuf.Bytes(), datBuf.Bytes(), userCount, msgCount, nil
}

// DecodeUserIndexGzip decompresses and unmarshals users.idx.gz.
func DecodeUserIndexGzip(data []byte) (*UserIndex, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("chat: open user index gzip: %w", err)
	}
	defer gz.Close()

	raw, err := io.ReadAll(gz)
	if err != nil {
		return nil, fmt.Errorf("chat: read user index gzip: %w", err)
	}

	var idx UserIndex
	if err := json.Unmarshal(raw, &idx); err != nil {
		return nil, fmt.Errorf("chat: unmarshal user index: %w", err)
	}
	if idx.Users == nil {
		idx.Users = make(map[string]UserIndexEntry)
	}
	return &idx, nil
}

// DecodeUserMessagesGzip decompresses and unmarshals a single user's byte-range slice from users.dat.
func DecodeUserMessagesGzip(data []byte) ([]Message, error) {
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("chat: open user messages gzip: %w", err)
	}
	defer gz.Close()

	raw, err := io.ReadAll(gz)
	if err != nil {
		return nil, fmt.Errorf("chat: read user messages gzip: %w", err)
	}

	var msgs []Message
	if err := json.Unmarshal(raw, &msgs); err != nil {
		return nil, fmt.Errorf("chat: unmarshal user messages: %w", err)
	}
	if msgs == nil {
		msgs = []Message{}
	}
	return msgs, nil
}

// MergeSortedUserMessages merges one or more message slices ascending by OffsetMS,
// deduplicating identical messages by ID (or offset+uid+text fallback).
func MergeSortedUserMessages(lists ...[]Message) []Message {
	total := 0
	nonEmpty := 0
	var single []Message
	for _, list := range lists {
		if len(list) > 0 {
			total += len(list)
			nonEmpty++
			single = list
		}
	}
	if total == 0 {
		return []Message{}
	}
	if nonEmpty == 1 {
		out := make([]Message, len(single))
		copy(out, single)
		if len(out) > 1 && !isMessagesSortedByOffset(out) {
			sort.SliceStable(out, func(i, j int) bool {
				return out[i].OffsetMS < out[j].OffsetMS
			})
		}
		return out
	}

	combined := make([]Message, 0, total)
	seenID := make(map[string]struct{}, total)
	seenFB := make(map[string]struct{})
	for _, list := range lists {
		for _, m := range list {
			if id := strings.TrimSpace(m.ID); id != "" {
				if _, dup := seenID[id]; dup {
					continue
				}
				seenID[id] = struct{}{}
			} else {
				fb := fmt.Sprintf("%d|%s|%s", m.OffsetMS, NormalizeUserID(m.UserID), m.Text)
				if _, dup := seenFB[fb]; dup {
					continue
				}
				seenFB[fb] = struct{}{}
			}
			combined = append(combined, m)
		}
	}
	sort.SliceStable(combined, func(i, j int) bool {
		return combined[i].OffsetMS < combined[j].OffsetMS
	})
	return combined
}

// UploadUserIndexFromMessages builds and uploads users.dat first, then users.idx.gz second,
// guaranteeing atomic consistency for concurrent readers.
func UploadUserIndexFromMessages(ctx context.Context, store objectWriter, archiveID uuid.UUID, messages []Message) (int, int, error) {
	if store == nil || archiveID == uuid.Nil {
		return 0, 0, nil
	}
	idxGzip, datBytes, userCount, msgCount, err := BuildUserIndexFromMessages(messages)
	if err != nil {
		return 0, 0, err
	}
	if err := uploadUserIndexBlobs(ctx, store, archiveID, idxGzip, datBytes); err != nil {
		return 0, 0, err
	}
	return userCount, msgCount, nil
}

// UploadUserIndexFromMap builds and uploads users.dat first, then users.idx.gz second.
func UploadUserIndexFromMap(ctx context.Context, store objectWriter, archiveID uuid.UUID, userMsgs map[string][]Message) (int, int, error) {
	if store == nil || archiveID == uuid.Nil {
		return 0, 0, nil
	}
	idxGzip, datBytes, userCount, msgCount, err := BuildUserIndexFromMap(userMsgs)
	if err != nil {
		return 0, 0, err
	}
	if err := uploadUserIndexBlobs(ctx, store, archiveID, idxGzip, datBytes); err != nil {
		return 0, 0, err
	}
	return userCount, msgCount, nil
}

func uploadUserIndexBlobs(ctx context.Context, store objectWriter, archiveID uuid.UUID, idxGzip, datBytes []byte) error {
	datKey := UserDataKey(archiveID)
	if err := store.PutBytes(ctx, datKey, datBytes, "application/octet-stream", ""); err != nil {
		return fmt.Errorf("chat: upload user data %s: %w", datKey, err)
	}
	idxKey := UserIndexKey(archiveID)
	if err := store.PutBytes(ctx, idxKey, idxGzip, "application/json", "gzip"); err != nil {
		return fmt.Errorf("chat: upload user index %s: %w", idxKey, err)
	}
	return nil
}

// UserIndexChunkStore is the narrow storage interface needed by BuildUserIndexFromChunks.
type UserIndexChunkStore interface {
	GetBytes(ctx context.Context, key string) ([]byte, error)
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
	Exists(ctx context.Context, key string) (bool, error)
}

// BuildUserIndexFromChunks reads existing 5-minute chat chunks concurrently from storage,
// builds the packed users.dat + users.idx.gz index keyed by UserID, and uploads both blobs.
func BuildUserIndexFromChunks(ctx context.Context, store UserIndexChunkStore, archiveID uuid.UUID, chunkCount int) (userCount int, msgCount int, err error) {
	if archiveID == uuid.Nil {
		return 0, 0, errors.New("chat: archiveID is required")
	}
	if store == nil {
		return 0, 0, errors.New("chat: store is required")
	}
	if chunkCount <= 0 {
		return UploadUserIndexFromMap(ctx, store, archiveID, nil)
	}

	chunks, err := loadChunksParallel(ctx, store, archiveID, chunkCount)
	if err != nil {
		return 0, 0, err
	}

	byUser := make(map[string][]Message)
	for _, c := range chunks {
		if c == nil {
			continue
		}
		for _, m := range c.Messages {
			uid := NormalizeUserID(m.UserID)
			if uid == "" {
				continue
			}
			byUser[uid] = append(byUser[uid], m)
		}
	}
	return UploadUserIndexFromMap(ctx, store, archiveID, byUser)
}

// JustLogDayUserIDs caches message-ID -> Twitch user-id (and day-scoped username -> user-id)
// mappings parsed from a single UTC calendar day of raw JustLog IRC logs.
type JustLogDayUserIDs struct {
	ByMsgID map[string]string
	ByUser  map[string]string // lower(display-name or nick) -> user-id
}

// FetchJustLogDayUserIDs downloads a raw UTC calendar day from JustLog and extracts
// message-ID -> user-id and username -> user-id lookup maps.
func FetchJustLogDayUserIDs(ctx context.Context, httpClient *http.Client, baseURL, channel string, day time.Time) (*JustLogDayUserIDs, error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" {
		baseURL = DefaultJustLogBaseURL
	}
	channel = strings.ToLower(strings.TrimSpace(channel))
	if channel == "" {
		return nil, errors.New("chat: channel is required")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 60 * time.Second}
	}

	dayUTC := day.UTC()
	dayURL := fmt.Sprintf(
		"%s/channel/%s/%04d/%02d/%02d?raw=1",
		baseURL,
		url.PathEscape(channel),
		dayUTC.Year(),
		int(dayUTC.Month()),
		dayUTC.Day(),
	)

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

	out := &JustLogDayUserIDs{
		ByMsgID: make(map[string]string),
		ByUser:  make(map[string]string),
	}
	if resp.StatusCode == http.StatusNotFound {
		return out, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("chat: fetch justlog %s HTTP %d: %s", dayURL, resp.StatusCode, strings.TrimSpace(string(body)))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), justLogMaxLineBytes)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		ircMsg := ParseIRCLine(line)
		if ircMsg == nil || (ircMsg.Command != "PRIVMSG" && ircMsg.Command != "USERNOTICE") {
			continue
		}
		uid := NormalizeUserID(ircMsg.Tags["user-id"])
		if uid == "" {
			continue
		}
		if id := strings.TrimSpace(ircMsg.Tags["id"]); id != "" {
			out.ByMsgID[id] = uid
		}
		if dn := strings.ToLower(strings.TrimSpace(ircMsg.Tags["display-name"])); dn != "" {
			out.ByUser[dn] = uid
		}
		if nick := strings.ToLower(strings.TrimSpace(ircMsg.Nick())); nick != "" {
			out.ByUser[nick] = uid
		}
		if login := strings.ToLower(strings.TrimSpace(ircMsg.Tags["login"])); login != "" {
			out.ByUser[login] = uid
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("chat: scan justlog %s: %w", dayURL, err)
	}
	return out, nil
}

// BackfillUserIDsResult summarizes enriching existing chunks with Twitch user IDs
// and building the packed users.dat + users.idx.gz index.
type BackfillUserIDsResult struct {
	ChunksRewritten int
	TotalMessages   int
	StampedUIDs     int
	MissingUIDs     int
	IndexedUsers    int
	IndexedMessages int
}

// BackfillUserIDsAndBuildIndex reads an archive's existing chunks, stamps missing Message.UserID
// values using dayMaps (preserving calibrated offsets, emotes, and badges untouched), re-uploads
// only modified chunks, and writes users.dat + users.idx.gz keyed strictly by UserID.
func BackfillUserIDsAndBuildIndex(
	ctx context.Context,
	store UserIndexChunkStore,
	archiveID uuid.UUID,
	chunkCount int,
	dayMaps []*JustLogDayUserIDs,
) (BackfillUserIDsResult, error) {
	if archiveID == uuid.Nil {
		return BackfillUserIDsResult{}, errors.New("chat: archiveID is required")
	}
	if store == nil {
		return BackfillUserIDsResult{}, errors.New("chat: store is required")
	}

	chunks, err := loadChunksParallel(ctx, store, archiveID, chunkCount)
	if err != nil {
		return BackfillUserIDsResult{}, err
	}

	lookupUID := func(m Message) string {
		if id := strings.TrimSpace(m.ID); id != "" {
			for _, dm := range dayMaps {
				if dm == nil {
					continue
				}
				if uid, ok := dm.ByMsgID[id]; ok && uid != "" {
					return uid
				}
			}
		}
		if u := strings.ToLower(strings.TrimSpace(m.User)); u != "" {
			for _, dm := range dayMaps {
				if dm == nil {
					continue
				}
				if uid, ok := dm.ByUser[u]; ok && uid != "" {
					return uid
				}
			}
		}
		return ""
	}

	var res BackfillUserIDsResult
	byUser := make(map[string][]Message)
	var dirtyChunks []*Chunk

	for _, c := range chunks {
		if c == nil {
			continue
		}
		dirty := false
		for i := range c.Messages {
			res.TotalMessages++
			m := &c.Messages[i]
			if NormalizeUserID(m.UserID) == "" {
				if uid := lookupUID(*m); uid != "" {
					m.UserID = uid
					dirty = true
					res.StampedUIDs++
				} else {
					res.MissingUIDs++
				}
			}
			if uid := NormalizeUserID(m.UserID); uid != "" {
				byUser[uid] = append(byUser[uid], *m)
			}
		}
		if dirty {
			dirtyChunks = append(dirtyChunks, c)
		}
	}

	if len(dirtyChunks) > 0 {
		workers := userIndexChunkWorkers
		if len(dirtyChunks) < workers {
			workers = len(dirtyChunks)
		}
		jobs := make(chan *Chunk, len(dirtyChunks))
		for _, c := range dirtyChunks {
			jobs <- c
		}
		close(jobs)

		var (
			wg       sync.WaitGroup
			errMu    sync.Mutex
			firstErr error
		)
		runCtx, cancel := context.WithCancel(ctx)
		defer cancel()

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for c := range jobs {
					if runCtx.Err() != nil {
						return
					}
					gz, encErr := EncodeChunkGzip(*c)
					if encErr != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = encErr
							cancel()
						}
						errMu.Unlock()
						return
					}
					key := ChunkKey(archiveID, c.ChunkIndex)
					if putErr := store.PutBytes(runCtx, key, gz, "application/json", "gzip"); putErr != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = fmt.Errorf("chat: upload enriched chunk %s: %w", key, putErr)
							cancel()
						}
						errMu.Unlock()
						return
					}
				}
			}()
		}
		wg.Wait()
		if firstErr != nil {
			return res, firstErr
		}
		res.ChunksRewritten = len(dirtyChunks)
	}

	users, msgs, err := UploadUserIndexFromMap(ctx, store, archiveID, byUser)
	if err != nil {
		return res, err
	}
	res.IndexedUsers = users
	res.IndexedMessages = msgs
	return res, nil
}

func loadChunksParallel(ctx context.Context, store UserIndexChunkStore, archiveID uuid.UUID, chunkCount int) ([]*Chunk, error) {
	if chunkCount <= 0 {
		return nil, nil
	}
	chunks := make([]*Chunk, chunkCount)
	workers := userIndexChunkWorkers
	if chunkCount < workers {
		workers = chunkCount
	}

	jobs := make(chan int, chunkCount)
	for i := 0; i < chunkCount; i++ {
		jobs <- i
	}
	close(jobs)

	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if runCtx.Err() != nil {
					return
				}
				key := ChunkKey(archiveID, idx)
				raw, getErr := store.GetBytes(runCtx, key)
				if getErr != nil {
					if storage.IsNotFound(getErr) {
						continue
					}
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("chat: read chunk %s: %w", key, getErr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				c, decErr := DecodeChunkGzip(raw)
				if decErr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = fmt.Errorf("chat: decode chunk %s: %w", key, decErr)
						cancel()
					}
					errMu.Unlock()
					return
				}
				cp := c
				chunks[idx] = &cp
			}
		}()
	}
	wg.Wait()

	if firstErr != nil {
		return nil, firstErr
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return chunks, nil
}

func isMessagesSortedByOffset(msgs []Message) bool {
	for i := 1; i < len(msgs); i++ {
		if msgs[i].OffsetMS < msgs[i-1].OffsetMS {
			return false
		}
	}
	return true
}

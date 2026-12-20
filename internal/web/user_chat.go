package web

import (
	"compress/gzip"
	"container/list"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

const (
	maxUserIndexCacheEntries = 128
	userIndexNotFoundTTL     = 10 * time.Second
	userIndexFetchTimeout    = 15 * time.Second
)

type userIndexCacheKey struct {
	archiveID uuid.UUID
	version   int64
}

type userIndexCacheEntry struct {
	key        userIndexCacheKey
	index      *chat.UserIndex
	notFoundAt time.Time
}

type inflightUserIndex struct {
	done  chan struct{}
	index *chat.UserIndex
	found bool
	err   error
}

// userChatIndexCache is a bounded in-memory LRU cache of decoded per-archive UserIndex maps
// with singleflight deduplication and short-lived negative caching.
type userChatIndexCache struct {
	store ObjectStore
	cap   int

	mu       sync.Mutex
	ll       *list.List
	items    map[userIndexCacheKey]*list.Element
	inflight map[userIndexCacheKey]*inflightUserIndex
}

func newUserChatIndexCache(store ObjectStore, capacity int) *userChatIndexCache {
	if capacity <= 0 {
		capacity = maxUserIndexCacheEntries
	}
	return &userChatIndexCache{
		store:    store,
		cap:      capacity,
		ll:       list.New(),
		items:    make(map[userIndexCacheKey]*list.Element, capacity),
		inflight: make(map[userIndexCacheKey]*inflightUserIndex),
	}
}

func (c *userChatIndexCache) Get(ctx context.Context, archiveID uuid.UUID, version int64) (*chat.UserIndex, bool, error) {
	if c == nil || c.store == nil || archiveID == uuid.Nil {
		return nil, false, nil
	}
	key := userIndexCacheKey{archiveID: archiveID, version: version}

	c.mu.Lock()
	if elem, ok := c.items[key]; ok {
		entry := elem.Value.(*userIndexCacheEntry)
		if entry.index != nil {
			c.ll.MoveToFront(elem)
			idx := entry.index
			c.mu.Unlock()
			metrics.UserChatCacheTotal.WithLabelValues("hit").Inc()
			return idx, true, nil
		}
		if time.Since(entry.notFoundAt) < userIndexNotFoundTTL {
			c.ll.MoveToFront(elem)
			c.mu.Unlock()
			metrics.UserChatCacheTotal.WithLabelValues("negative_hit").Inc()
			return nil, false, nil
		}
		c.ll.Remove(elem)
		delete(c.items, key)
	}

	if call, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		metrics.UserChatCacheTotal.WithLabelValues("singleflight").Inc()
		select {
		case <-call.done:
			return call.index, call.found, call.err
		case <-ctx.Done():
			return nil, false, ctx.Err()
		}
	}

	call := &inflightUserIndex{done: make(chan struct{})}
	c.inflight[key] = call
	c.mu.Unlock()

	// Detach singleflight fetch from caller #1's cancellation so coalesced waiters
	// aren't poisoned when caller #1 disconnects early.
	go func() {
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), userIndexFetchTimeout)
		defer cancel()
		idx, found, err := c.fetch(fetchCtx, archiveID)
		if err != nil {
			metrics.UserChatCacheTotal.WithLabelValues("error").Inc()
		} else {
			metrics.UserChatCacheTotal.WithLabelValues("miss").Inc()
		}

		c.mu.Lock()
		delete(c.inflight, key)
		if err == nil {
			entry := &userIndexCacheEntry{key: key}
			if found {
				entry.index = idx
			} else {
				entry.notFoundAt = time.Now()
			}
			if elem, exists := c.items[key]; exists {
				elem.Value = entry
				c.ll.MoveToFront(elem)
			} else {
				elem := c.ll.PushFront(entry)
				c.items[key] = elem
				for c.ll.Len() > c.cap {
					back := c.ll.Back()
					if back == nil {
						break
					}
					old := back.Value.(*userIndexCacheEntry)
					delete(c.items, old.key)
					c.ll.Remove(back)
				}
			}
			metrics.UserChatCacheEntries.Set(float64(c.ll.Len()))
		}
		call.index = idx
		call.found = found
		call.err = err
		close(call.done)
		c.mu.Unlock()
	}()

	select {
	case <-call.done:
		return call.index, call.found, call.err
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

func (c *userChatIndexCache) fetch(ctx context.Context, archiveID uuid.UUID) (*chat.UserIndex, bool, error) {
	raw, err := c.store.GetBytes(ctx, chat.UserIndexKey(archiveID))
	if err != nil {
		if storage.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("web: load chat user index %s: %w", archiveID, err)
	}
	idx, err := chat.DecodeUserIndexGzip(raw)
	if err != nil {
		return nil, false, fmt.Errorf("web: decode chat user index %s: %w", archiveID, err)
	}
	return idx, true, nil
}

func (s *Server) lookupUserChatSummary(ctx context.Context, archive *db.Archive, user *SessionUser) (count int, indexed bool) {
	if archive == nil || user == nil {
		return 0, false
	}
	if archive.ChatChunkCount <= 0 && archive.Status != db.StatusRecording {
		return 0, false
	}
	uid := chat.NormalizeUserID(user.TwitchID)
	if uid == "" {
		return 0, false
	}

	if archive.Status == db.StatusRecording {
		if c, ok := s.ingest.LiveUserMessageCount(archive.ID, uid); ok {
			return c, true
		}
	}

	if s.userChatCache == nil {
		return 0, false
	}
	idx, ok, err := s.userChatCache.Get(ctx, archive.ID, archive.UpdatedAt.UnixNano())
	if err != nil {
		s.logger.Warn("lookup user chat index failed", "archive_id", archive.ID, "error", err)
		return 0, false
	}
	if !ok {
		return 0, false
	}
	return idx.LookupCount(uid), true
}

func (s *Server) handleVODMyChat(w http.ResponseWriter, r *http.Request) {
	user := s.verifySessionCookie(r)
	if user == nil {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"login required"}`))
		return
	}
	if s.db == nil {
		http.Error(w, "Database unavailable", http.StatusServiceUnavailable)
		return
	}

	archiveID, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		http.Error(w, "Invalid archive ID", http.StatusBadRequest)
		return
	}

	ctx := r.Context()
	archive, err := s.db.GetArchiveByID(ctx, archiveID)
	if err != nil {
		if errors.Is(err, db.ErrNotFound) {
			http.NotFound(w, r)
			return
		}
		s.logger.Error("load archive for user chat failed", "archive_id", archiveID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}

	w.Header().Add("Vary", "Accept-Encoding")
	w.Header().Add("Vary", "Cookie")

	uid := chat.NormalizeUserID(user.TwitchID)
	if uid == "" {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "private, max-age=300")
		_, _ = w.Write([]byte("[]"))
		return
	}

	// 1. Active live recording: serve directly from in-memory LiveRecorder index (< 0.1ms).
	if archive.Status == db.StatusRecording {
		if msgs, ok := s.ingest.LiveUserMessages(archiveID, uid); ok {
			if msgs == nil {
				msgs = []chat.Message{}
			}
			w.Header().Set("Content-Type", "application/json; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			if encErr := json.NewEncoder(w).Encode(msgs); encErr != nil {
				s.logger.Warn("encode live user chat failed", "archive_id", archiveID, "error", encErr)
			}
			return
		}
	}

	if archive.ChatChunkCount <= 0 {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "private, max-age=60")
		_, _ = w.Write([]byte("[]"))
		return
	}

	if s.store == nil || s.userChatCache == nil {
		http.Error(w, "Object storage unavailable", http.StatusServiceUnavailable)
		return
	}

	idx, found, err := s.userChatCache.Get(ctx, archiveID, archive.UpdatedAt.UnixNano())
	if err != nil {
		s.logger.Error("load user chat index failed", "archive_id", archiveID, "error", err)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	if !found {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"chat user index not built"}`))
		return
	}

	entry, hasMessages := idx.Lookup(uid)
	if !hasMessages {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.Header().Set("Cache-Control", "private, max-age=300")
		_, _ = w.Write([]byte("[]"))
		return
	}

	// 2. Single S3 byte-range GET by Twitch user-id with zero-copy gzip passthrough.
	datKey := chat.UserDataKey(archiveID)
	rc, _, rangeErr := s.store.GetStreamRange(ctx, datKey, entry.Offset, entry.Offset+entry.Length-1)
	if rangeErr != nil {
		if storage.IsNotFound(rangeErr) {
			http.NotFound(w, r)
			return
		}
		s.logger.Error("read user chat range failed", "archive_id", archiveID, "offset", entry.Offset, "length", entry.Length, "error", rangeErr)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	defer rc.Close()

	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "private, max-age=300")

	if acceptsGzip(r) {
		w.Header().Set("Content-Encoding", "gzip")
		w.Header().Set("Content-Length", strconv.FormatInt(entry.Length, 10))
		w.WriteHeader(http.StatusOK)
		_, _ = io.Copy(w, rc)
		return
	}

	gz, gzErr := gzip.NewReader(rc)
	if gzErr != nil {
		s.logger.Error("open user chat gzip stream failed", "archive_id", archiveID, "error", gzErr)
		http.Error(w, "Internal Server Error", http.StatusInternalServerError)
		return
	}
	defer gz.Close()

	w.WriteHeader(http.StatusOK)
	_, _ = io.Copy(w, gz)
}

func acceptsGzip(r *http.Request) bool {
	if r == nil {
		return false
	}
	for _, part := range strings.Split(r.Header.Get("Accept-Encoding"), ",") {
		tok := strings.TrimSpace(part)
		name, params, hasParams := strings.Cut(tok, ";")
		if !strings.EqualFold(strings.TrimSpace(name), "gzip") {
			continue
		}
		if hasParams {
			// Respect explicit q=0 rejection.
			for _, p := range strings.Split(params, ";") {
				k, v, ok := strings.Cut(strings.TrimSpace(p), "=")
				if ok && strings.EqualFold(strings.TrimSpace(k), "q") {
					if q, err := strconv.ParseFloat(strings.TrimSpace(v), 64); err == nil && q <= 0 {
						return false
					}
				}
			}
		}
		return true
	}
	return false
}

package web

import (
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
)

func testUserChatConfig() config.Config {
	return config.Config{
		AppEnv:        "test",
		PublicBaseURL: "https://vods.forsen.fun",
		SessionSecret: "test-session-secret-0123456789abcdef",
	}
}

func mustSignedUserCookie(t *testing.T, srv *Server, u SessionUser) *http.Cookie {
	t.Helper()
	tok, err := srv.signSession(u)
	if err != nil {
		t.Fatalf("signSession: %v", err)
	}
	return &http.Cookie{Name: sessionCookieName, Value: tok}
}

func TestHandleVODMyChat_RequiresLogin(t *testing.T) {
	archiveID := uuid.New()
	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archiveID: {
				ID:             archiveID,
				Title:          "Test Stream",
				Status:         db.StatusReady,
				ChatChunkCount: 3,
				StartedAt:      time.Now().UTC(),
				UpdatedAt:      time.Now().UTC(),
			},
		},
	}
	srv := newTestServer(t, testUserChatConfig(), fdb, &fakeStore{objects: map[string][]byte{}}, &fakeQuota{freeGiB: 40, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})

	req := httptest.NewRequest(http.MethodGet, "/vod/"+archiveID.String()+"/chat/mine", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", rec.Code)
	}
}

func TestHandleVODMyChat_MatchesByTwitchIDAcrossRenamesWithZeroCopyGzipAndLRU(t *testing.T) {
	archiveID := uuid.New()
	now := time.Now().UTC().Truncate(time.Second)
	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archiveID: {
				ID:             archiveID,
				Title:          "Test Stream",
				Status:         db.StatusReady,
				ChatChunkCount: 4,
				StartedAt:      now,
				UpdatedAt:      now,
			},
		},
	}

	msgs := []chat.Message{
		{ID: "m1", OffsetMS: 12_000, UserID: "42", User: "OldShiroName", Text: "forsenE"},
		{ID: "m2", OffsetMS: 25_000, UserID: "99", User: "Shiro836", Text: "different user id with same string"},
		{ID: "m3", OffsetMS: 44_000, UserID: "42", User: "日本語", Text: "second msg"},
	}
	idxGzip, datBytes, _, _, err := chat.BuildUserIndexFromMessages(msgs)
	if err != nil {
		t.Fatalf("BuildUserIndexFromMessages: %v", err)
	}

	fstore := &fakeStore{
		objects: map[string][]byte{
			chat.UserIndexKey(archiveID): idxGzip,
			chat.UserDataKey(archiveID):  datBytes,
		},
	}

	srv := newTestServer(t, testUserChatConfig(), fdb, fstore, &fakeQuota{freeGiB: 40, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
	cookie := mustSignedUserCookie(t, srv, SessionUser{
		TwitchID:    "42",
		Login:       "shiro836",
		DisplayName: "Shiro836",
	})

	// 1. Gzip passthrough request matches strictly uid=42 (excludes uid=99 even though username string matches).
	req1 := httptest.NewRequest(http.MethodGet, "/vod/"+archiveID.String()+"/chat/mine", nil)
	req1.Header.Set("Accept-Encoding", "br, gzip")
	req1.AddCookie(cookie)
	rec1 := httptest.NewRecorder()
	srv.ServeHTTP(rec1, req1)

	if rec1.Code != http.StatusOK {
		t.Fatalf("gzip status = %d, want 200; body=%s", rec1.Code, rec1.Body.String())
	}
	if rec1.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", rec1.Header().Get("Content-Encoding"))
	}
	gz, err := gzip.NewReader(rec1.Body)
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	raw, err := io.ReadAll(gz)
	_ = gz.Close()
	if err != nil {
		t.Fatalf("read gzipped body: %v", err)
	}
	var got1 []chat.Message
	if err := json.Unmarshal(raw, &got1); err != nil {
		t.Fatalf("unmarshal gzipped messages: %v", err)
	}
	if len(got1) != 2 || got1[0].ID != "m1" || got1[1].ID != "m3" {
		t.Fatalf("got1 = %+v, want [m1, m3]", got1)
	}

	// 2. Plain JSON request — index must come from LRU cache.
	req2 := httptest.NewRequest(http.MethodGet, "/vod/"+archiveID.String()+"/chat/mine", nil)
	req2.AddCookie(cookie)
	rec2 := httptest.NewRecorder()
	srv.ServeHTTP(rec2, req2)

	if rec2.Code != http.StatusOK {
		t.Fatalf("plain status = %d, want 200", rec2.Code)
	}
	if rec2.Header().Get("Content-Encoding") != "" {
		t.Fatalf("plain Content-Encoding = %q, want empty", rec2.Header().Get("Content-Encoding"))
	}
	var got2 []chat.Message
	if err := json.Unmarshal(rec2.Body.Bytes(), &got2); err != nil {
		t.Fatalf("unmarshal plain messages: %v", err)
	}
	if len(got2) != 2 || got2[0].ID != "m1" || got2[1].ID != "m3" {
		t.Fatalf("got2 = %+v, want [m1, m3]", got2)
	}

	// 3. User with 0 messages -> returns [] with zero users.dat range read.
	lurkerCookie := mustSignedUserCookie(t, srv, SessionUser{
		TwitchID:    "12345",
		Login:       "lurker",
		DisplayName: "Lurker",
	})
	req3 := httptest.NewRequest(http.MethodGet, "/vod/"+archiveID.String()+"/chat/mine", nil)
	req3.AddCookie(lurkerCookie)
	rec3 := httptest.NewRecorder()
	srv.ServeHTTP(rec3, req3)

	if rec3.Code != http.StatusOK || strings.TrimSpace(rec3.Body.String()) != "[]" {
		t.Fatalf("lurker response = %d %q, want 200 []", rec3.Code, rec3.Body.String())
	}

	idxFetches := 0
	datFetches := 0
	fstore.mu.Lock()
	for _, call := range fstore.getStreamCalls {
		if call == chat.UserIndexKey(archiveID) {
			idxFetches++
		}
		if strings.HasPrefix(call, chat.UserDataKey(archiveID)+"[") {
			datFetches++
		}
	}
	fstore.mu.Unlock()
	if idxFetches != 1 {
		t.Fatalf("idxFetches = %d, want 1 (LRU hit)", idxFetches)
	}
	if datFetches != 2 {
		t.Fatalf("datFetches = %d, want 2 (zero data read for lurker)", datFetches)
	}
}

func TestHandleVODMyChat_LiveRecordingUsesInMemoryIndex(t *testing.T) {
	archiveID := uuid.New()
	now := time.Now().UTC().Truncate(time.Second)
	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archiveID: {
				ID:             archiveID,
				Title:          "Live Stream",
				Status:         db.StatusRecording,
				ChatChunkCount: 1,
				StartedAt:      now,
				UpdatedAt:      now,
			},
		},
	}

	fi := &fakeIngest{
		state:         LiveState{State: "recording", ArchiveID: archiveID.String()},
		liveArchiveID: archiveID,
		liveUserMsgs: map[string][]chat.Message{
			"42": {
				{ID: "live1", OffsetMS: 3_000, UserID: "42", User: "Shiro836", Text: "live hello"},
			},
		},
	}

	srv := newTestServer(t, testUserChatConfig(), fdb, &fakeStore{objects: map[string][]byte{}}, &fakeQuota{freeGiB: 40, minGiB: 15}, &fakeCutter{}, fi, &fakeTranscode{})
	cookie := mustSignedUserCookie(t, srv, SessionUser{
		TwitchID:    "42",
		Login:       "shiro836",
		DisplayName: "Shiro836",
	})

	req := httptest.NewRequest(http.MethodGet, "/vod/"+archiveID.String()+"/chat/mine", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("live status = %d, want 200", rec.Code)
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("live Cache-Control = %q, want no-store", rec.Header().Get("Cache-Control"))
	}
	var got []chat.Message
	if err := json.Unmarshal(rec.Body.Bytes(), &got); err != nil {
		t.Fatalf("unmarshal live: %v", err)
	}
	if len(got) != 1 || got[0].ID != "live1" {
		t.Fatalf("live msgs = %+v, want [live1]", got)
	}
}

func TestHandleVODMyChat_MissingIndexReturns404(t *testing.T) {
	archiveID := uuid.New()
	now := time.Now().UTC().Truncate(time.Second)
	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archiveID: {
				ID:             archiveID,
				Title:          "Unindexed Stream",
				Status:         db.StatusReady,
				ChatChunkCount: 10,
				StartedAt:      now,
				UpdatedAt:      now,
			},
		},
	}

	srv := newTestServer(t, testUserChatConfig(), fdb, &fakeStore{objects: map[string][]byte{}}, &fakeQuota{freeGiB: 40, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
	cookie := mustSignedUserCookie(t, srv, SessionUser{
		TwitchID:    "42",
		Login:       "shiro836",
		DisplayName: "Shiro836",
	})

	req := httptest.NewRequest(http.MethodGet, "/vod/"+archiveID.String()+"/chat/mine", nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusNotFound {
		t.Fatalf("missing index status = %d, want 404", rec.Code)
	}
}

func TestHandleVODWatch_RendersMyChatTabCountAndCurrentUserID(t *testing.T) {
	archiveID := uuid.New()
	now := time.Now().UTC().Truncate(time.Second)
	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archiveID: {
				ID:               archiveID,
				Title:            "Indexed Stream",
				Status:           db.StatusReady,
				ActiveCodec:      db.CodecAV1,
				HLSAV1Key:        "archives/" + archiveID.String() + "/av1/playlist.m3u8",
				EmoteManifestKey: "archives/" + archiveID.String() + "/chat/manifest.json",
				ChatChunkCount:   5,
				DurationMS:       1_500_000,
				StartedAt:        now,
				UpdatedAt:        now,
			},
		},
	}

	idxGzip, datBytes, _, _, err := chat.BuildUserIndexFromMessages([]chat.Message{
		{ID: "1", OffsetMS: 1000, UserID: "42", User: "Shiro836", Text: "first"},
		{ID: "2", OffsetMS: 2000, UserID: "42", User: "Shiro836", Text: "second"},
	})
	if err != nil {
		t.Fatalf("BuildUserIndexFromMessages: %v", err)
	}

	fstore := &fakeStore{
		objects: map[string][]byte{
			chat.UserIndexKey(archiveID): idxGzip,
			chat.UserDataKey(archiveID):  datBytes,
		},
	}
	srv := newTestServer(t, testUserChatConfig(), fdb, fstore, &fakeQuota{freeGiB: 40, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})

	// Logged in: SSR shows count 2 and embeds currentUserId="42" in vod-config.
	cookie := mustSignedUserCookie(t, srv, SessionUser{
		TwitchID:    "42",
		Login:       "shiro836",
		DisplayName: "Shiro836",
	})
	req := httptest.NewRequest(http.MethodGet, "/vod/"+archiveID.String(), nil)
	req.AddCookie(cookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("logged-in watch status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, `data-wtab="mychat"`) {
		t.Fatalf("missing mychat tab in watch page")
	}
	if !strings.Contains(body, `<span id="wtab-mychat-count" class="tab-count tabular-nums">2</span>`) {
		t.Fatalf("missing SSR mychat count badge 2 in watch page")
	}
	if !strings.Contains(body, `"currentUserId":"42"`) {
		t.Fatalf("missing currentUserId in vod-config JSON")
	}

	// Logged out: shows My Chat tab with Twitch login CTA and no currentUserId.
	reqOut := httptest.NewRequest(http.MethodGet, "/vod/"+archiveID.String(), nil)
	recOut := httptest.NewRecorder()
	srv.ServeHTTP(recOut, reqOut)

	if recOut.Code != http.StatusOK {
		t.Fatalf("logged-out watch status = %d, want 200", recOut.Code)
	}
	outBody := recOut.Body.String()
	if !strings.Contains(outBody, `data-wtab="mychat"`) {
		t.Fatalf("missing mychat tab for logged-out viewer")
	}
	if strings.Contains(outBody, `"currentUserId"`) {
		t.Fatalf("unexpected currentUserId for logged-out viewer")
	}
}

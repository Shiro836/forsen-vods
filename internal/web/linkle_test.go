package web

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/linkle"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/querydsl"
)

type fakeGameEngine struct {
	mu           sync.Mutex
	games        map[string]linkle.GameCatalogEntry
	order        []string
	sessions     map[uuid.UUID]*linkle.PublicBoardView
	sessionOwner map[uuid.UUID]string
	assetSecret  []byte

	lastStartReq linkle.StartSessionReq
	lastAction   linkle.TurnAction
	submitErr    error
	startErr     error
}

func newFakeGameEngine(secret string) *fakeGameEngine {
	fgSpec := linkle.GameSpec{
		ID:            linkle.GameForsGuesser,
		Name:          "ForsGuesser",
		Tagline:       "Pinpoint the exact stream date from progressive visual and chat clues.",
		Entity:        "both",
		BoardType:     linkle.BoardTypeTimeline,
		DefaultFilter: "ready && !muted && has_signals",
		SupportsDaily: true,
	}
	linkleSpec := linkle.GameSpec{
		ID:            linkle.GameLinkle,
		Name:          "Linkle",
		Tagline:       "Deduce the hidden reacted video from 8 candidates.",
		Entity:        querydsl.EntityLink,
		BoardType:     linkle.BoardTypeCards,
		DefaultFilter: "ready && available && has_signals",
		SupportsDaily: true,
	}
	return &fakeGameEngine{
		games: map[string]linkle.GameCatalogEntry{
			fgSpec.ID: {
				Spec: fgSpec,
				Config: db.LinkleGameConfig{
					GameID:     fgSpec.ID,
					Visibility: db.LinkleVisibilityAdmin,
					SortOrder:  1,
				},
			},
			linkleSpec.ID: {
				Spec: linkleSpec,
				Config: db.LinkleGameConfig{
					GameID:     linkleSpec.ID,
					Visibility: db.LinkleVisibilityAdmin,
					SortOrder:  2,
				},
			},
		},
		order:        []string{fgSpec.ID, linkleSpec.ID},
		sessions:     make(map[uuid.UUID]*linkle.PublicBoardView),
		sessionOwner: make(map[uuid.UUID]string),
		assetSecret:  []byte(secret),
	}
}

func (f *fakeGameEngine) ListGames(_ context.Context, callerRole string) ([]linkle.GameCatalogEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]linkle.GameCatalogEntry, 0, len(f.order))
	for _, id := range f.order {
		e := f.games[id]
		if linkle.CanAccessVisibility(e.Config.Visibility, callerRole) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (f *fakeGameEngine) GetGame(_ context.Context, gameID, callerRole string) (*linkle.GameCatalogEntry, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.games[gameID]
	if !ok {
		return nil, linkle.ErrUnknownGame
	}
	if !linkle.CanAccessVisibility(e.Config.Visibility, callerRole) {
		return nil, linkle.ErrGameForbidden
	}
	cp := e
	return &cp, nil
}

func (f *fakeGameEngine) UpdateGameConfig(_ context.Context, cfg *db.LinkleGameConfig) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	e, ok := f.games[cfg.GameID]
	if !ok {
		return linkle.ErrUnknownGame
	}
	switch cfg.Visibility {
	case db.LinkleVisibilityAdmin, db.LinkleVisibilityMod, db.LinkleVisibilityPublic:
	default:
		return fmt.Errorf("%w: invalid visibility %q", linkle.ErrInvalidAction, cfg.Visibility)
	}
	e.Config = *cfg
	f.games[cfg.GameID] = e
	return nil
}

func (f *fakeGameEngine) PreviewAST(_ context.Context, entity, dsl string, _ int) (*linkle.ASTPreviewResult, error) {
	compiled, err := querydsl.CompileSQL(entity, dsl)
	if err != nil {
		return nil, err
	}
	return &linkle.ASTPreviewResult{
		Entity:     entity,
		Input:      dsl,
		ASTString:  compiled.ASTString,
		SQL:        compiled.PreviewSQL,
		Args:       compiled.PreviewArgs,
		TotalCount: 42,
		Samples: []linkle.ASTPreviewSample{
			{
				ID:        uuid.NewString(),
				ArchiveID: uuid.New(),
				Title:     "Forsen Reacts to Sample Video",
				Subtitle:  "SampleChannel",
				Date:      "2026-01-15",
				Meta:      "85 chatters · Finished",
			},
		},
	}, nil
}

func (f *fakeGameEngine) StartSession(_ context.Context, req linkle.StartSessionReq) (*linkle.PublicBoardView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastStartReq = req
	e, ok := f.games[req.GameID]
	if !ok {
		return nil, linkle.ErrUnknownGame
	}
	if !linkle.CanAccessVisibility(e.Config.Visibility, req.CallerRole) {
		return nil, linkle.ErrGameForbidden
	}
	if f.startErr != nil {
		return nil, f.startErr
	}
	sid := uuid.New()
	view := &linkle.PublicBoardView{
		SessionID:   sid,
		GameID:      e.Spec.ID,
		GameName:    e.Spec.Name,
		BoardType:   e.Spec.BoardType,
		Mode:        req.Mode,
		Status:      db.LinkleStatusActive,
		FilterDSL:   req.FilterDSL,
		RoundIndex:  0,
		RoundCount:  5,
		Score:       0,
		MaxScore:    5000,
		Version:     1,
		PromptTitle: "When did Forsen watch this?",
		Timeline: &linkle.TimelineView{
			MinDate:     "2024-01-01",
			MaxDate:     "2026-12-31",
			MinDay:      0,
			MaxDay:      1095,
			DefaultDay:  547,
			DefaultDate: "2025-07-02",
			EntityKind:  "link",
		},
	}
	f.sessions[sid] = view
	f.sessionOwner[sid] = req.PlayerKey
	cp := *view
	return &cp, nil
}

func (f *fakeGameEngine) GetSessionView(_ context.Context, sessionID uuid.UUID, callerRole, playerKey string) (*linkle.PublicBoardView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	view, ok := f.sessions[sessionID]
	if !ok {
		return nil, db.ErrNotFound
	}
	if callerRole != db.RoleAdmin && f.sessionOwner[sessionID] != playerKey {
		return nil, linkle.ErrGameForbidden
	}
	e := f.games[view.GameID]
	if !linkle.CanAccessVisibility(e.Config.Visibility, callerRole) {
		return nil, linkle.ErrGameForbidden
	}
	cp := *view
	return &cp, nil
}

func (f *fakeGameEngine) SubmitTurn(_ context.Context, sessionID uuid.UUID, callerRole, playerKey string, action linkle.TurnAction) (*linkle.PublicBoardView, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastAction = action
	view, ok := f.sessions[sessionID]
	if !ok {
		return nil, db.ErrNotFound
	}
	if callerRole != db.RoleAdmin && f.sessionOwner[sessionID] != playerKey {
		return nil, linkle.ErrGameForbidden
	}
	if f.submitErr != nil {
		return nil, f.submitErr
	}
	view.Version++
	view.Score += 920
	view.RoundRevealed = true
	view.HasNextRound = true
	view.Reveal = &linkle.RevealSummary{
		Headline:    "Forsen Reacts to Sample Video",
		ActualDate:  "2026-01-15",
		GuessedDate: action.DateISO,
		DaysOff:     3,
		Score:       920,
		MaxScore:    1000,
		WatchURL:    "/vod/550e8400-e29b-41d4-a716-446655440000?t=60",
		WatchLabel:  "Watch exact moment",
	}
	cp := *view
	return &cp, nil
}

func (f *fakeGameEngine) VerifyAssetToken(token string) (string, string, error) {
	return linkle.VerifyAssetToken(f.assetSecret, token, time.Now().UTC())
}

func newLinkleTestServer(t *testing.T) (*Server, *fakeDB, *fakeStore, *fakePipelineController, *fakeGameEngine) {
	t.Helper()
	_, _, fdb := sampleFixtures()
	fdb.users = make(map[string]*db.User)
	fdb.permissions = map[string]map[string]*db.PermissionEntry{
		"admin-1": {
			db.RoleAdmin: {
				TwitchUserID: "admin-1",
				TwitchLogin:  "adminuser",
				Role:         db.RoleAdmin,
				Status:       db.PermissionStatusGranted,
			},
		},
		"mod-1": {
			db.RoleMod: {
				TwitchUserID: "mod-1",
				TwitchLogin:  "moduser",
				Role:         db.RoleMod,
				Status:       db.PermissionStatusGranted,
			},
		},
	}
	fdb.linkSignalsStats = &db.LinkSignalsStats{
		ComputedLinks:          120,
		TotalLinks:             150,
		ComputedChapters:       40,
		TotalChapters:          50,
		ComputedArchives:       18,
		TotalArchivesWithLinks: 20,
		CachedFrameLayouts:     35,
	}

	fstore := &fakeStore{
		objects: map[string][]byte{
			"linkle/clues/ab/abcdef0123456789.jpg": []byte("fake-jpeg-bytes"),
		},
	}
	fpc := &fakePipelineController{
		computeSignalsBatch: &jobs.JobBatch{
			ID:   uuid.MustParse("11111111-2222-3333-4444-555555555555"),
			Name: "Compute signals for 2 VODs",
		},
	}
	cfg := config.Defaults()
	cfg.AppEnv = "production"
	cfg.PublicBaseURL = "https://vods.forsen.fun"
	cfg.SessionSecret = "test-linkle-session-secret-0123456789"
	cfg.NginxAccelCachePrefix = "/_minio_cache"
	cfg.NginxAccelNoCachePrefix = "/_minio_nocache"

	eng := newFakeGameEngine(cfg.SessionSecret)
	srv := newTestServerWithDeps(t, Deps{
		Config:   cfg,
		DB:       fdb,
		Store:    fstore,
		Pipeline: fpc,
		Games:    eng,
	})
	return srv, fdb, fstore, fpc, eng
}

func makeAuthCookie(t *testing.T, srv *Server, twitchID, login string) *http.Cookie {
	t.Helper()
	tok, err := srv.signSession(SessionUser{
		TwitchID:    twitchID,
		Login:       login,
		DisplayName: login,
		ExpiresAt:   time.Now().UTC().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("signSession: %v", err)
	}
	return &http.Cookie{Name: sessionCookieName, Value: tok}
}

func TestLinkleRBACNonAdminDenied(t *testing.T) {
	srv, _, _, _, eng := newLinkleTestServer(t)
	viewerCookie := makeAuthCookie(t, srv, "viewer-99", "regularviewer")
	modCookie := makeAuthCookie(t, srv, "mod-1", "moduser")

	validToken, err := linkle.SignAssetToken(eng.assetSecret, "linkle/clues/ab/abcdef0123456789.jpg", "image/jpeg", time.Hour)
	if err != nil {
		t.Fatalf("SignAssetToken: %v", err)
	}

	// Authenticated non-admin viewer MUST get 403 on all admin & admin-only game routes.
	viewerCases := []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodGet, "/admin/games", ""},
		{http.MethodPost, "/admin/games/ast-preview", "entity=link&dsl=ready"},
		{http.MethodPost, "/admin/games/forsguesser/config", "visibility=public"},
		{http.MethodPost, "/admin/games/signals/backfill", ""},
		{http.MethodGet, "/games", ""},
		{http.MethodGet, "/games/forsguesser", ""},
		{http.MethodPost, "/games/forsguesser/sessions", "mode=practice"},
		{http.MethodGet, "/games/asset/" + validToken, ""},
	}

	for _, tc := range viewerCases {
		t.Run("viewer "+tc.method+" "+tc.path, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
			if tc.method == http.MethodPost {
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
				req.Header.Set("Origin", "https://vods.forsen.fun")
			}
			req.AddCookie(viewerCookie)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusForbidden {
				t.Fatalf("viewer %s %s = %d, want 403 Forbidden (body=%q)", tc.method, tc.path, rec.Code, rec.Body.String())
			}
		})
	}

	// Moderator also cannot access admin-only games or /admin/games while visibility='admin'.
	for _, path := range []string{"/admin/games", "/games", "/games/forsguesser", "/games/asset/" + validToken} {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		req.AddCookie(modCookie)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusForbidden {
			t.Fatalf("mod GET %s = %d, want 403 Forbidden", path, rec.Code)
		}
	}

	// Unauthenticated POST & asset fetches MUST receive 401 Unauthorized.
	unauth401Cases := []struct {
		method string
		path   string
		hx     bool
	}{
		{http.MethodPost, "/admin/games/ast-preview", false},
		{http.MethodPost, "/admin/games/signals/backfill", false},
		{http.MethodGet, "/admin/games", true},
		{http.MethodGet, "/games", true},
		{http.MethodGet, "/games/forsguesser", true},
		{http.MethodPost, "/games/forsguesser/sessions", false},
		{http.MethodGet, "/games/asset/" + validToken, false},
	}
	for _, tc := range unauth401Cases {
		t.Run("unauth401 "+tc.method+" "+tc.path, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.path, nil)
			if tc.method == http.MethodPost {
				req.Header.Set("Origin", "https://vods.forsen.fun")
			}
			if tc.hx {
				req.Header.Set("HX-Request", "true")
			}
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnauthorized {
				t.Fatalf("unauth %s %s (hx=%t) = %d, want 401 Unauthorized", tc.method, tc.path, tc.hx, rec.Code)
			}
		})
	}
}

func TestLinkleAdminEndToEndAndPublicToggle(t *testing.T) {
	srv, _, _, fpc, eng := newLinkleTestServer(t)
	adminCookie := makeAuthCookie(t, srv, "admin-1", "adminuser")
	viewerCookie := makeAuthCookie(t, srv, "viewer-99", "regularviewer")

	// 1. Admin GET /admin/games renders hub with AST playground and stats.
	req := httptest.NewRequest(http.MethodGet, "/admin/games", nil)
	req.AddCookie(adminCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /admin/games = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "Games Admin Lab") || !strings.Contains(rec.Body.String(), "ForsGuesser") {
		t.Fatalf("GET /admin/games missing expected content")
	}

	// 2. Admin POST /admin/games/ast-preview with valid DSL returns SQL + AST + samples.
	form := url.Values{
		"entity": {"link"},
		"dsl":    {`unique_chatters >= 30 && ready`},
	}
	req = httptest.NewRequest(http.MethodPost, "/admin/games/ast-preview", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /admin/games/ast-preview = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "42 matches") || !strings.Contains(body, "Forsen Reacts to Sample Video") {
		t.Fatalf("ast-preview missing match count or sample: %q", body)
	}

	// 3. Invalid DSL in ast-preview renders inline Filter Error (HTTP 200 for HTMX swap).
	badForm := url.Values{"entity": {"link"}, "dsl": {"unknown_field == 1"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/games/ast-preview", strings.NewReader(badForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Filter Error") {
		t.Fatalf("invalid ast-preview = %d body=%q, want 200 with Filter Error", rec.Code, rec.Body.String())
	}

	// 4. Admin POST /admin/games/signals/backfill triggers pipeline and links to /jobs/batch/{id}.
	req = httptest.NewRequest(http.MethodPost, "/admin/games/signals/backfill", strings.NewReader("force=1"))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "/jobs/batch/11111111-2222-3333-4444-555555555555") {
		t.Fatalf("signals backfill = %d body=%q", rec.Code, rec.Body.String())
	}
	if !fpc.lastForceSignals || fpc.lastBy != "adminuser" {
		t.Fatalf("signals backfill args: force=%t by=%q, want true/adminuser", fpc.lastForceSignals, fpc.lastBy)
	}

	// 5. Admin starts a game via POST /games/forsguesser/sessions and gets HX-Redirect with session ID.
	startForm := url.Values{"mode": {"practice"}, "entity": {"link"}}
	req = httptest.NewRequest(http.MethodPost, "/games/forsguesser/sessions", strings.NewReader(startForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /games/forsguesser/sessions = %d, want 200", rec.Code)
	}
	redirectLoc := rec.Header().Get("HX-Redirect")
	if !strings.HasPrefix(redirectLoc, "/games/forsguesser?") {
		t.Fatalf("HX-Redirect = %q, want /games/forsguesser?...", redirectLoc)
	}
	parsedRedirect, err := url.Parse(redirectLoc)
	if err != nil {
		t.Fatalf("parse redirect: %v", err)
	}
	sessionID := parsedRedirect.Query().Get("session")
	if _, err := uuid.Parse(sessionID); err != nil {
		t.Fatalf("redirect session param %q invalid: %v", sessionID, err)
	}

	// 6. Admin submits a turn via HTMX -> 200 game_stage partial with reveal.
	turnForm := url.Values{"kind": {"guess"}, "date_iso": {"2026-01-12"}}
	req = httptest.NewRequest(http.MethodPost, "/games/forsguesser/sessions/"+sessionID+"/turn", strings.NewReader(turnForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST turn = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "920") || !strings.Contains(rec.Body.String(), "2026-01-15") {
		t.Fatalf("turn response missing score/reveal: %q", rec.Body.String())
	}

	// 7. Turn conflict returns HTTP 200 with inline ErrorMsg (board preserved).
	eng.submitErr = linkle.ErrVersionConflict
	req = httptest.NewRequest(http.MethodPost, "/games/forsguesser/sessions/"+sessionID+"/turn", strings.NewReader(turnForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	eng.submitErr = nil
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "id=\"game-stage\"") || !strings.Contains(rec.Body.String(), "is-error") || !strings.Contains(rec.Body.String(), "Another move was submitted") {
		t.Fatalf("version conflict turn = %d body=%q", rec.Code, rec.Body.String())
	}

	// 8. Admin signed asset request succeeds via X-Accel-Redirect; tampered token returns 403.
	validToken, err := linkle.SignAssetToken(eng.assetSecret, "linkle/clues/ab/abcdef0123456789.jpg", "image/jpeg", time.Hour)
	if err != nil {
		t.Fatalf("SignAssetToken: %v", err)
	}
	req = httptest.NewRequest(http.MethodGet, "/games/asset/"+validToken, nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("X-Accel-Redirect"), "/_minio_cache/") {
		t.Fatalf("GET /games/asset valid = %d accel=%q", rec.Code, rec.Header().Get("X-Accel-Redirect"))
	}
	if cc := rec.Header().Get("Cache-Control"); cc != "private, max-age=3600, immutable" {
		t.Fatalf("asset Cache-Control = %q, want private, max-age=3600, immutable", cc)
	}

	req = httptest.NewRequest(http.MethodGet, "/games/asset/"+validToken+"tampered", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("GET /games/asset tampered = %d, want 403", rec.Code)
	}

	// 9. Admin rejects invalid default_filter_dsl on config update.
	badCfgForm := url.Values{
		"visibility":         {"public"},
		"default_filter_dsl": {"nonexistent_field > 10"},
	}
	req = httptest.NewRequest(http.MethodPost, "/admin/games/linkle/config", strings.NewReader(badCfgForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "is-error") {
		t.Fatalf("invalid config DSL = %d body=%q", rec.Code, rec.Body.String())
	}

	// 10. Admin toggles ForsGuesser to public -> anonymous guest & viewer can access /games and /games/forsguesser!
	pubForm := url.Values{
		"visibility":         {"public"},
		"daily_enabled":      {"1"},
		"default_filter_dsl": {"ready && has_signals"},
	}
	req = httptest.NewRequest(http.MethodPost, "/admin/games/forsguesser/config", strings.NewReader(pubForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.Header.Set("HX-Request", "true")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Saved ForsGuesser config") {
		t.Fatalf("toggle public = %d body=%q", rec.Code, rec.Body.String())
	}

	// Anonymous guest can now load /games and /games/forsguesser and receives signed guest cookie.
	req = httptest.NewRequest(http.MethodGet, "/games/forsguesser", nil)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "ForsGuesser") {
		t.Fatalf("guest GET /games/forsguesser after public toggle = %d", rec.Code)
	}
	var gotGuestCookie bool
	for _, c := range rec.Result().Cookies() {
		if c.Name == guestCookieName && c.Value != "" {
			gotGuestCookie = true
		}
	}
	if !gotGuestCookie {
		t.Fatalf("expected %s cookie to be set for anonymous guest", guestCookieName)
	}

	// Viewer can play forsguesser, but still gets 403 on admin-only linkle!
	req = httptest.NewRequest(http.MethodGet, "/games/forsguesser", nil)
	req.AddCookie(viewerCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("viewer GET /games/forsguesser after public toggle = %d, want 200", rec.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/games/linkle", nil)
	req.AddCookie(viewerCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer GET /games/linkle (still admin) = %d, want 403", rec.Code)
	}
}

func TestLinkleNavJobTypeAndMetricsNormalization(t *testing.T) {
	hasPublicGames := func(u *SessionUser) bool {
		for _, item := range navItems(u).Primary {
			if item.Key == "games" && item.Href == "/games" {
				return true
			}
		}
		return false
	}
	hasGamesLab := func(u *SessionUser) bool {
		for _, item := range navItems(u).Staff {
			if item.Key == "admin_games" && item.Href == "/admin/games" {
				return true
			}
		}
		return false
	}

	for _, tc := range []struct {
		name string
		user *SessionUser
	}{
		{"anonymous", nil},
		{"viewer", &SessionUser{TwitchID: "1", Login: "viewer"}},
		{"mod", &SessionUser{TwitchID: "2", Login: "mod", IsMod: true}},
		{"admin", &SessionUser{TwitchID: "3", Login: "admin", IsMod: true, IsAdmin: true}},
	} {
		if !hasPublicGames(tc.user) {
			t.Fatalf("%s nav must include public /games primary link", tc.name)
		}
	}

	if hasGamesLab(nil) {
		t.Fatal("anonymous nav should not include admin_games")
	}
	if hasGamesLab(&SessionUser{TwitchID: "1", Login: "viewer"}) {
		t.Fatal("viewer nav should not include admin_games")
	}
	if hasGamesLab(&SessionUser{TwitchID: "2", Login: "mod", IsMod: true}) {
		t.Fatal("mod nav should not include admin_games")
	}
	if !hasGamesLab(&SessionUser{TwitchID: "3", Login: "admin", IsMod: true, IsAdmin: true}) {
		t.Fatal("admin nav must include admin_games")
	}

	if got := formatJobType(jobs.TypeComputeLinkSignals); got != "Compute Signals" {
		t.Fatalf("formatJobType(TypeComputeLinkSignals) = %q, want %q", got, "Compute Signals")
	}

	normCases := map[string]string{
		"/games":                                     "/games",
		"/games/forsguesser":                         "/games/{slug}",
		"/games/forsguesser/sessions":                "/games/{slug}/sessions",
		"/games/forsguesser/sessions/abc-123/turn":   "/games/{slug}/sessions/{id}/turn",
		"/games/asset/eyJrIjoidGVzdCJ9.sig":          "/games/asset/{token}",
		"/admin/games":                               "/admin/games",
		"/admin/games/ast-preview":                   "/admin/games/ast-preview",
		"/admin/games/forsguesser/config":            "/admin/games/{slug}/config",
		"/admin/games/signals/backfill":              "/admin/games/signals/backfill",
	}
	for raw, want := range normCases {
		if got := metrics.NormalizeRoute(raw); got != want {
			t.Errorf("NormalizeRoute(%q) = %q, want %q", raw, got, want)
		}
	}

	// Ensure ErrNoSignalsCandidates maps cleanly in pipelineUserError.
	if msg := pipelineUserError(errors.Join(ErrNoSignalsCandidates), "fallback"); msg == "fallback" {
		t.Fatalf("pipelineUserError did not map ErrNoSignalsCandidates")
	}
}

func TestLinkleGamesHubPreservesSidebarNav(t *testing.T) {
	srv, _, _, _, _ := newLinkleTestServer(t)
	adminCookie := makeAuthCookie(t, srv, "admin-1", "adminuser")

	// /games hub is a normal entry page and must keep the sidebar nav shell
	// so HTMX #tabs navigation works cleanly to/from it.
	req := httptest.NewRequest(http.MethodGet, "/games", nil)
	req.AddCookie(adminCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /games = %d, want 200", rec.Code)
	}
	hubHTML := rec.Body.String()
	for _, want := range []string{`data-layout="sidebar"`, `id="tabs"`, `class="tab-content"`, `linkle-hub-grid`} {
		if !strings.Contains(hubHTML, want) {
			t.Errorf("GET /games missing %q", want)
		}
	}
	if strings.Contains(hubHTML, `linkle-arena-shell`) {
		t.Errorf("GET /games should not replace sidebar shell with linkle-arena-shell")
	}

	// Individual game play pages stay full-bleed arena so the game board has room.
	req = httptest.NewRequest(http.MethodGet, "/games/forsguesser", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /games/forsguesser = %d, want 200", rec.Code)
	}
	playHTML := rec.Body.String()
	for _, want := range []string{`data-layout="full"`, `linkle-arena-shell`, `id="linkle-state"`, `data-timeline-ticks`} {
		if !strings.Contains(playHTML, want) {
			t.Errorf("GET /games/forsguesser missing %q", want)
		}
	}
}

func TestBuildSSRTimelineTicks(t *testing.T) {
	ticks := buildSSRTimelineTicks("2024-01-01", 0, 1095)
	if len(ticks) != 5 {
		t.Fatalf("len(ticks) = %d, want 5 (%+v)", len(ticks), ticks)
	}
	if ticks[0].DayOffset != 0 || ticks[0].Label != "2024-01" || ticks[0].Pct != 0 {
		t.Fatalf("first tick = %+v, want DayOffset=0 Label=2024-01 Pct=0", ticks[0])
	}
	if ticks[2].Pct != 50 {
		t.Fatalf("middle tick pct = %v, want 50 (%+v)", ticks[2].Pct, ticks[2])
	}
	if ticks[4].DayOffset != 1095 || ticks[4].Label != "2026-12" || ticks[4].Pct != 100 {
		t.Fatalf("last tick = %+v, want DayOffset=1095 Label=2026-12 Pct=100", ticks[4])
	}

	// Zero-day span returns single tick without divide-by-zero.
	single := buildSSRTimelineTicks("2026-03-15", 0, 0)
	if len(single) != 1 || single[0].Label != "2026-03" || single[0].Pct != 0 {
		t.Fatalf("zero-span ticks = %+v", single)
	}

	// Invalid date returns nil safely.
	if bad := buildSSRTimelineTicks("not-a-date", 0, 100); bad != nil {
		t.Fatalf("invalid date ticks = %+v, want nil", bad)
	}
}

func TestLinkleJSONSessionAndTurnAPI(t *testing.T) {
	srv, _, _, _, eng := newLinkleTestServer(t)
	adminCookie := makeAuthCookie(t, srv, "admin-1", "adminuser")
	viewerCookie := makeAuthCookie(t, srv, "viewer-99", "regularviewer")

	// 1. JSON POST /games/forsguesser/sessions -> 200 OK with session_url + view.
	req := httptest.NewRequest(
		http.MethodPost,
		"/games/forsguesser/sessions",
		strings.NewReader(`{"mode":"practice","entity":"link"}`),
	)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.AddCookie(adminCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("JSON POST /sessions = %d, want 200 (body=%q)", rec.Code, rec.Body.String())
	}
	var startResp gameCreateSessionJSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &startResp); err != nil {
		t.Fatalf("decode start JSON: %v (body=%q)", err, rec.Body.String())
	}
	if !startResp.OK || startResp.View == nil || startResp.View.SessionID == uuid.Nil {
		t.Fatalf("unexpected start JSON: %+v", startResp)
	}
	if !strings.HasPrefix(startResp.SessionURL, "/games/forsguesser?") || !strings.Contains(startResp.SessionURL, "entity=link") {
		t.Fatalf("session_url = %q, want /games/forsguesser?...entity=link", startResp.SessionURL)
	}
	sid := startResp.View.SessionID.String()

	// Non-JSON form POST /games/forsguesser/sessions keeps 303 See Other redirect.
	formReq := httptest.NewRequest(http.MethodPost, "/games/forsguesser/sessions", strings.NewReader("mode=practice"))
	formReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	formReq.Header.Set("Origin", "https://vods.forsen.fun")
	formReq.AddCookie(adminCookie)
	formRec := httptest.NewRecorder()
	srv.ServeHTTP(formRec, formReq)
	if formRec.Code != http.StatusSeeOther {
		t.Fatalf("form POST /sessions = %d, want 303", formRec.Code)
	}

	// 2. Valid JSON turn -> 200 OK with view + TurnEffect.
	turnPath := "/games/forsguesser/sessions/" + sid + "/turn"
	req = httptest.NewRequest(http.MethodPost, turnPath, strings.NewReader(`{"kind":"guess","date_iso":"2026-01-12"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("JSON POST /turn = %d, want 200 (body=%q)", rec.Code, rec.Body.String())
	}
	var turnResp gameTurnJSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &turnResp); err != nil {
		t.Fatalf("decode turn JSON: %v", err)
	}
	if !turnResp.OK || turnResp.View == nil || turnResp.Effect == nil {
		t.Fatalf("turn JSON missing ok/view/effect: %+v", turnResp)
	}
	if turnResp.Effect.ActionKind != "guess" || !turnResp.Effect.RoundRevealed || turnResp.Effect.ScoreDelta != 920 {
		t.Fatalf("unexpected TurnEffect: %+v", turnResp.Effect)
	}

	// 3. Invalid action -> 422 Unprocessable Entity preserving current view.
	eng.submitErr = fmt.Errorf("%w: pick a valid date", linkle.ErrInvalidAction)
	req = httptest.NewRequest(http.MethodPost, turnPath, strings.NewReader(`{"kind":"guess","date_iso":"bad"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	eng.submitErr = nil
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("invalid action JSON POST /turn = %d, want 422 (body=%q)", rec.Code, rec.Body.String())
	}
	var errResp gameTurnJSONResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode 422 JSON: %v", err)
	}
	if errResp.OK || errResp.View == nil || errResp.View.SessionID.String() != sid || !strings.Contains(errResp.ErrorMsg, "pick a valid date") {
		t.Fatalf("unexpected 422 JSON payload: %+v", errResp)
	}

	// 4. Version conflict -> 409 Conflict preserving current view.
	eng.submitErr = linkle.ErrVersionConflict
	req = httptest.NewRequest(http.MethodPost, turnPath, strings.NewReader(`{"kind":"guess","date_iso":"2026-01-12"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	eng.submitErr = nil
	if rec.Code != http.StatusConflict {
		t.Fatalf("version conflict JSON POST /turn = %d, want 409", rec.Code)
	}
	errResp = gameTurnJSONResponse{}
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode 409 JSON: %v", err)
	}
	if errResp.OK || errResp.View == nil || errResp.ErrorMsg == "" {
		t.Fatalf("unexpected 409 JSON payload: %+v", errResp)
	}

	// 5. Vision busy -> 503 Service Unavailable.
	eng.submitErr = linkle.ErrVisionBusy
	req = httptest.NewRequest(http.MethodPost, turnPath, strings.NewReader(`{"kind":"unlock_clue"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	eng.submitErr = nil
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("vision busy JSON POST /turn = %d, want 503", rec.Code)
	}

	// 6. Unauthenticated JSON request -> 401 Unauthorized with redirect URL.
	req = httptest.NewRequest(http.MethodPost, turnPath, strings.NewReader(`{"kind":"guess","date_iso":"2026-01-12"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauth JSON POST /turn = %d, want 401 (body=%q)", rec.Code, rec.Body.String())
	}
	errResp = gameTurnJSONResponse{}
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode 401 JSON: %v", err)
	}
	if errResp.OK || !strings.HasPrefix(errResp.Redirect, "/login") || errResp.ErrorMsg != "Sign-in required" {
		t.Fatalf("unexpected 401 JSON payload: %+v", errResp)
	}

	// 7. Authenticated non-admin viewer JSON request -> 403 Forbidden.
	req = httptest.NewRequest(http.MethodPost, turnPath, strings.NewReader(`{"kind":"guess","date_iso":"2026-01-12"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.AddCookie(viewerCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("viewer JSON POST /turn = %d, want 403 (body=%q)", rec.Code, rec.Body.String())
	}
	errResp = gameTurnJSONResponse{}
	if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
		t.Fatalf("decode 403 JSON: %v", err)
	}
	if errResp.OK || errResp.ErrorMsg != "Access denied" {
		t.Fatalf("unexpected 403 JSON payload: %+v", errResp)
	}

	// 8. StartSession pool-too-narrow error on JSON POST /sessions -> 422 JSON.
	eng.startErr = linkle.ErrPoolTooNarrow
	req = httptest.NewRequest(http.MethodPost, "/games/forsguesser/sessions", strings.NewReader(`{"mode":"custom","filter":"views > 999999999"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Origin", "https://vods.forsen.fun")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	eng.startErr = nil
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("pool too narrow JSON POST /sessions = %d, want 422", rec.Code)
	}
}

func TestGamesHubDailyPrimaryAndPracticeSecondary(t *testing.T) {
	srv, _, _, _, eng := newLinkleTestServer(t)

	// Enable Linkle publicly with Daily enabled, and ForsGuesser publicly with Daily disabled.
	linkleEntry := eng.games[linkle.GameLinkle]
	linkleEntry.Config.Visibility = db.LinkleVisibilityPublic
	linkleEntry.Config.DailyEnabled = true
	eng.games[linkle.GameLinkle] = linkleEntry

	fgEntry := eng.games[linkle.GameForsGuesser]
	fgEntry.Config.Visibility = db.LinkleVisibilityPublic
	fgEntry.Config.DailyEnabled = false
	eng.games[linkle.GameForsGuesser] = fgEntry

	req := httptest.NewRequest(http.MethodGet, "/games", nil)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /games = %d, want 200", rec.Code)
	}
	body := rec.Body.String()

	// Linkle (Daily enabled): Daily is the primary CTA (.linkle-play-cta), Practice is secondary.
	dailyPrimary := `<a class="btn btn-sm linkle-play-cta" href="/games/linkle?mode=daily">`
	practiceSecondary := `<a class="btn btn-sm" href="/games/linkle?new=1">Practice</a>`
	idxDaily := strings.Index(body, dailyPrimary)
	idxPractice := strings.Index(body, practiceSecondary)
	if idxDaily < 0 {
		t.Fatalf("expected Linkle Daily primary CTA in /games HTML")
	}
	if idxPractice < 0 {
		t.Fatalf("expected Linkle Practice secondary button in /games HTML")
	}
	if idxDaily > idxPractice {
		t.Fatalf("expected Linkle Daily primary CTA before Practice secondary button")
	}

	// ForsGuesser (Daily disabled for public): Practice is the primary CTA.
	fgPracticePrimary := `<a class="btn btn-sm linkle-play-cta" href="/games/forsguesser?new=1">`
	if !strings.Contains(body, fgPracticePrimary) {
		t.Fatalf("expected ForsGuesser Practice primary CTA when daily is disabled")
	}
}

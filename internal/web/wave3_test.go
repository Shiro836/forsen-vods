package web

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/links"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

func TestPublicViewingAndLoginToClipMatrix(t *testing.T) {
	archID, clipReadyID, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	bus := events.NewBus()
	defer bus.Close()

	srv := newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{state: LiveState{State: "idle"}},
		Transcode: &fakeTranscode{},
		EventBus:  bus,
	})

	// 1. All public viewing pages & partials return 200 OK without login.
	publicPaths := []string{
		"/",
		"/vods",
		"/links",
		"/metrics",
		"/vod/" + archID.String(),
		"/vod/" + archID.String() + "/partials/header",
		"/vod/" + archID.String() + "/partials/chapters",
		"/vod/" + archID.String() + "/partials/links",
		"/vod/" + archID.String() + "/partials/clips",
		"/clips/" + clipReadyID.String(),
		"/clips/" + clipReadyID.String() + "/download",
		"/partials/live-banner",
		"/media/archives/" + archID.String() + "/thumbs/poster.webp",
		"/vod/" + archID.String() + "/chat/0",
	}
	for _, p := range publicPaths {
		fdb.mu.Lock()
		fdb.roleCalls = 0
		fdb.mu.Unlock()

		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, p, nil))
		if rec.Code != http.StatusOK {
			t.Errorf("unauthenticated GET %s = %d, want 200 (body: %s)", p, rec.Code, truncateRunes(rec.Body.String(), 200))
		}
		fdb.mu.Lock()
		rc := fdb.roleCalls
		fdb.mu.Unlock()
		if rc != 0 {
			t.Errorf("unauthenticated GET %s triggered %d DB GetUserRoles calls, want 0", p, rc)
		}
	}

	// 2. Logged-out VOD watch page shows Twitch login CTA in Cut Clip panel & chapters partial.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+archID.String(), nil))
	vodBody := rec.Body.String()
	for _, want := range []string{
		"Login with Twitch to Export Clip",
		`id="vod-chapters-dynamic"`,
		`/vod/` + archID.String() + `/partials/chapters`,
		`/static/js/app.js`,
		`rel="modulepreload"`,
	} {
		if !strings.Contains(vodBody, want) {
			t.Errorf("logged-out GET /vod/{id} missing %q", want)
		}
	}

	// 3. Hot paths never query DB roles even when a valid session cookie IS sent.
	viewerCookie := mustSessionCookie(t, srv, "viewer1")
	hotPaths := []string{
		"/media/archives/" + archID.String() + "/thumbs/poster.webp",
		"/vod/" + archID.String() + "/chat/0",
		"/clips/" + clipReadyID.String() + "/download",
		"/vod/" + archID.String() + "/partials/header",
		"/vod/" + archID.String() + "/partials/chapters",
		"/vod/" + archID.String() + "/partials/clips",
	}
	for _, p := range hotPaths {
		fdb.mu.Lock()
		fdb.roleCalls = 0
		fdb.mu.Unlock()

		req := httptest.NewRequest(http.MethodGet, p, nil)
		req.AddCookie(viewerCookie)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("authed hot GET %s = %d, want 200", p, rec.Code)
		}
		fdb.mu.Lock()
		rc := fdb.roleCalls
		fdb.mu.Unlock()
		if rc != 0 {
			t.Errorf("authed hot GET %s triggered %d DB GetUserRoles calls, want 0", p, rc)
		}
	}

	// 4. Unauthenticated POST /clips -> 401 + HX-Redirect with next=/vod/{id}.
	form := url.Values{
		"archive_id": {archID.String()},
		"start_ms":   {"1000"},
		"end_ms":     {"10000"},
	}
	req := httptest.NewRequest(http.MethodPost, "/clips", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("HX-Request", "true")
	req.Header.Set("HX-Current-URL", "https://vods.forsen.fun/vod/"+archID.String())
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated POST /clips = %d, want 401", rec.Code)
	}
	wantRedirect := "/login?next=" + url.QueryEscape("/vod/"+archID.String())
	if got := rec.Header().Get("HX-Redirect"); got != wantRedirect {
		t.Errorf("HX-Redirect = %q, want %q", got, wantRedirect)
	}
}

func TestOpenGraphMetadataAndLinkExternalURL(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	linkID := uuid.MustParse("aaaa1111-2222-4333-8444-555566667777")
	fdb.links = map[uuid.UUID]*db.ArchiveLink{
		linkID: {
			ID:           linkID,
			ArchiveID:    archID,
			Kind:         db.LinkKindYouTube,
			Source:       db.LinkSourceAuto,
			YouTubeID:    "dQw4w9WgXcQ",
			URL:          "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
			Title:        "React Video Title",
			ChannelName:  "CoolCreator",
			ThumbnailKey: "assets/yt/dQw4w9WgXcQ.jpg",
			StartMS:      125_000,
			EndMS:        245_000,
			WatchedMS:    120_000,
			YTDurationMS: 300_000,
			YTStartSec:   42,
		},
	}
	fdb.linkOrder = []uuid.UUID{linkID}

	cfg := config.Defaults()
	cfg.PublicBaseURL = "https://vods.forsen.fun/"
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})

	// Case A: ?link=<uuid>
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+archID.String()+"?link="+linkID.String(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod?link= status = %d, want 200", rec.Code)
	}
	bodyA := rec.Body.String()
	for _, want := range []string{
		`<meta property="og:title" content="React Video Title">`,
		`CoolCreator`,
		`Watched 02:00 / 05:00`,
		`<meta property="og:url" content="https://vods.forsen.fun/vod/` + archID.String() + `?link=` + linkID.String() + `">`,
		`<meta property="og:image" content="https://vods.forsen.fun/media/assets/yt/dQw4w9WgXcQ.jpg">`,
		`<meta name="twitter:card" content="summary_large_image">`,
		`<link rel="canonical" href="https://vods.forsen.fun/vod/` + archID.String() + `?link=` + linkID.String() + `">`,
		`href="https://www.youtube.com/watch?v=dQw4w9WgXcQ&amp;t=42s"`,
	} {
		if !strings.Contains(bodyA, want) {
			t.Errorf("Case A (?link) missing %q", want)
		}
	}

	// Case B: ?t=1h2m3s
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+archID.String()+"?t=1h2m3s", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod?t= status = %d, want 200", rec.Code)
	}
	bodyB := rec.Body.String()
	for _, want := range []string{
		`@ 1:02:03">`,
		`Jump to 1:02:03`,
		`1080p60 AV1`,
		`<meta property="og:url" content="https://vods.forsen.fun/vod/` + archID.String() + `?t=3723">`,
		`<meta property="og:image" content="https://vods.forsen.fun/media/archives/` + archID.String() + `/thumbs/poster.webp">`,
	} {
		if !strings.Contains(bodyB, want) {
			t.Errorf("Case B (?t) missing %q", want)
		}
	}

	// Case C: default VOD with ThumbsVTTKey -> poster.webp & summary_large_image
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+archID.String(), nil))
	bodyC := rec.Body.String()
	for _, want := range []string{
		`<meta property="og:type" content="video.other">`,
		`1080p60 AV1`,
		`Just Chatting, Minecraft`,
		`<meta property="og:image" content="https://vods.forsen.fun/media/archives/` + archID.String() + `/thumbs/poster.webp">`,
		`<meta name="twitter:card" content="summary_large_image">`,
	} {
		if !strings.Contains(bodyC, want) {
			t.Errorf("Case C (with poster) missing %q", want)
		}
	}

	// Case C fallback: without ThumbsVTTKey -> logo.png & summary
	fdb.archives[archID].ThumbsVTTKey = ""
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+archID.String(), nil))
	bodyFallback := rec.Body.String()
	for _, want := range []string{
		`<meta property="og:image" content="https://vods.forsen.fun/static/img/logo.png">`,
		`<meta name="twitter:card" content="summary">`,
	} {
		if !strings.Contains(bodyFallback, want) {
			t.Errorf("Case C (no poster) missing %q", want)
		}
	}

	// Unit tests for linkExternalURL (both 1-arg and 2-arg call shapes)
	if got := linkExternalURL("https://www.youtube.com/watch?v=abc12345678", 95); got != "https://www.youtube.com/watch?v=abc12345678&t=95s" {
		t.Errorf("linkExternalURL(watch, 95) = %q", got)
	}
	if got := linkExternalURL("https://youtu.be/abc12345678", 30); got != "https://youtu.be/abc12345678?t=30s" {
		t.Errorf("linkExternalURL(youtu.be, 30) = %q", got)
	}
	if got := linkExternalURL("https://www.youtube.com/watch?v=abc12345678&t=10s", 95); got != "https://www.youtube.com/watch?v=abc12345678&t=10s" {
		t.Errorf("linkExternalURL with existing t= should not duplicate: %q", got)
	}
	if got := linkExternalURL("https://example.com/watch", 95); got != "https://example.com/watch" {
		t.Errorf("linkExternalURL non-YT should be unchanged: %q", got)
	}
	if got := linkExternalURL(fdb.links[linkID]); got != "https://www.youtube.com/watch?v=dQw4w9WgXcQ&t=42s" {
		t.Errorf("linkExternalURL(*ArchiveLink) = %q", got)
	}
}

func TestSecurityCSRFCSPHSTSAndErrorPages(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.PublicBaseURL = "https://vods.forsen.fun"
	cfg.GrafanaDashboardURL = "https://grafana.forsen.fun/public-dashboards/abc"
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
	viewerCookie := mustSessionCookie(t, srv, "viewer1")

	// 1. CSP & HSTS headers on HTTPS PublicBaseURL
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	csp := rec.Header().Get("Content-Security-Policy")
	for _, want := range []string{
		"script-src 'self' 'inline-speculation-rules'",
		"frame-src 'self' https://grafana.forsen.fun",
		"frame-ancestors 'none'",
		"form-action 'self' https://id.twitch.tv",
	} {
		if !strings.Contains(csp, want) {
			t.Errorf("CSP missing %q; got: %s", want, csp)
		}
	}
	if strings.Contains(csp, "script-src 'self' 'unsafe-inline'") {
		t.Errorf("CSP must not allow unsafe-inline scripts: %s", csp)
	}
	if hsts := rec.Header().Get("Strict-Transport-Security"); !strings.Contains(hsts, "max-age=31536000") {
		t.Errorf("HSTS missing on HTTPS PublicBaseURL: %q", hsts)
	}

	// Verify app.js is served (no blocking theme_init.js in <head>).
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/static/js/app.js", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "color-scheme") {
		t.Errorf("GET /static/js/app.js failed: status=%d", rec.Code)
	}

	// 2. CSRF middleware cases on POST /clips
	makeClipPost := func(host, secFetch, origin, referer string) *httptest.ResponseRecorder {
		form := url.Values{
			"archive_id": {archID.String()},
			"start_ms":   {"1000"},
			"end_ms":     {"10000"},
		}
		req := httptest.NewRequest(http.MethodPost, "/clips", strings.NewReader(form.Encode()))
		req.Host = host
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		if secFetch != "" {
			req.Header.Set("Sec-Fetch-Site", secFetch)
		}
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		if referer != "" {
			req.Header.Set("Referer", referer)
		}
		req.AddCookie(viewerCookie)
		rr := httptest.NewRecorder()
		srv.ServeHTTP(rr, req)
		return rr
	}

	// Same-origin passes
	if rr := makeClipPost("vods.forsen.fun", "same-origin", "https://vods.forsen.fun", ""); rr.Code != http.StatusOK {
		t.Errorf("same-origin POST /clips = %d, want 200", rr.Code)
	}
	// Same-origin form POST with Origin: null (e.g. privacy extension / cached no-referrer) passes
	if rr := makeClipPost("vods.forsen.fun", "same-origin", "null", ""); rr.Code != http.StatusOK {
		t.Errorf("same-origin Origin:null POST /clips = %d, want 200", rr.Code)
	}
	// Origin: null WITHOUT same-origin Sec-Fetch-Site rejected 403
	if rr := makeClipPost("vods.forsen.fun", "", "null", ""); rr.Code != http.StatusForbidden {
		t.Errorf("unverified Origin:null POST /clips = %d, want 403", rr.Code)
	}
	// Same-site (subdomain) Sec-Fetch-Site rejected 403
	if rr := makeClipPost("vods.forsen.fun", "same-site", "null", ""); rr.Code != http.StatusForbidden {
		t.Errorf("same-site Sec-Fetch-Site POST = %d, want 403", rr.Code)
	}
	// Cross-site Sec-Fetch-Site rejected 403
	if rr := makeClipPost("vods.forsen.fun", "cross-site", "https://vods.forsen.fun", ""); rr.Code != http.StatusForbidden {
		t.Errorf("cross-site Sec-Fetch-Site POST = %d, want 403", rr.Code)
	}
	// Cross-origin rejected 403
	if rr := makeClipPost("vods.forsen.fun", "", "https://evil.example", ""); rr.Code != http.StatusForbidden {
		t.Errorf("cross-origin POST = %d, want 403", rr.Code)
	}
	// Subdomain forgery rejected 403
	if rr := makeClipPost("vods.forsen.fun", "", "https://evil.vods.forsen.fun", ""); rr.Code != http.StatusForbidden {
		t.Errorf("subdomain forgery POST = %d, want 403", rr.Code)
	}
	if rr := makeClipPost("vods.forsen.fun", "", "https://vods.forsen.fun.evil.com", ""); rr.Code != http.StatusForbidden {
		t.Errorf("suffix forgery POST = %d, want 403", rr.Code)
	}
	// Scheme downgrade rejected 403
	if rr := makeClipPost("vods.forsen.fun", "", "http://vods.forsen.fun", ""); rr.Code != http.StatusForbidden {
		t.Errorf("scheme downgrade POST = %d, want 403", rr.Code)
	}
	// Cross-origin Referer when Sec-Fetch-Site and Origin absent -> 403
	if rr := makeClipPost("vods.forsen.fun", "", "", "https://evil.example/page"); rr.Code != http.StatusForbidden {
		t.Errorf("cross-origin Referer POST = %d, want 403", rr.Code)
	}
	// Headerless cookie-authenticated POST rejected 403
	if rr := makeClipPost("vods.forsen.fun", "", "", ""); rr.Code != http.StatusForbidden {
		t.Errorf("headerless cookie POST = %d, want 403", rr.Code)
	}
	// Spoofed non-loopback Host + matching Origin when PublicBaseURL is configured -> 403
	if rr := makeClipPost("evil.example", "", "https://evil.example", ""); rr.Code != http.StatusForbidden {
		t.Errorf("spoofed non-loopback Host POST = %d, want 403", rr.Code)
	}
	// Loopback Host + matching Origin allowed for local dev/testing
	if rr := makeClipPost("127.0.0.1:8080", "", "http://127.0.0.1:8080", ""); rr.Code != http.StatusOK {
		t.Errorf("loopback Host POST = %d, want 200", rr.Code)
	}

	// 3. Styled 404 & 403 HTML pages
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/does-not-exist", nil))
	if rec.Code != http.StatusNotFound || !strings.Contains(rec.Body.String(), "Page Not Found") || !strings.Contains(rec.Body.String(), "<!DOCTYPE html>") {
		t.Errorf("unknown route should render styled 404 HTML page: status=%d", rec.Code)
	}
	forbidReq := httptest.NewRequest(http.MethodGet, "/admin", nil)
	forbidReq.AddCookie(viewerCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, forbidReq)
	if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "Access Denied") || !strings.Contains(rec.Body.String(), "<!DOCTYPE html>") {
		t.Errorf("forbidden GET /admin should render styled 403 HTML page: status=%d", rec.Code)
	}
}

func TestClipRateLimitAndActiveCap(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
	mustGrantRole(t, fdb, "moduser", db.RoleMod)

	viewerCookie := mustSessionCookie(t, srv, "clipper1")
	modCookie := mustSessionCookie(t, srv, "moduser")

	submit := func(cookie *http.Cookie) int {
		form := url.Values{
			"archive_id": {archID.String()},
			"start_ms":   {"1000"},
			"end_ms":     {"10000"},
		}
		req := httptest.NewRequest(http.MethodPost, "/clips", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		req.AddCookie(cookie)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		return rec.Code
	}

	// First 5 clips pass; 6th hits 429 rate limit.
	for i := 0; i < 5; i++ {
		if code := submit(viewerCookie); code != http.StatusOK {
			t.Fatalf("clip %d status = %d, want 200", i+1, code)
		}
	}
	if code := submit(viewerCookie); code != http.StatusTooManyRequests {
		t.Fatalf("6th clip status = %d, want 429", code)
	}

	// Active clip cap: another user with 3 queued/running clips gets 429 immediately.
	busyCookie := mustSessionCookie(t, srv, "busyuser")
	for i := 0; i < 3; i++ {
		id := uuid.New()
		fdb.clips[id] = &db.Clip{
			ID:        id,
			ArchiveID: archID,
			CreatedBy: "busyuser",
			Status:    db.ClipQueued,
		}
	}
	if code := submit(busyCookie); code != http.StatusTooManyRequests {
		t.Fatalf("user with 3 active clips status = %d, want 429", code)
	}

	// Mods are exempt from the 5/min user rate limit.
	for i := 0; i < 6; i++ {
		if code := submit(modCookie); code != http.StatusOK {
			t.Fatalf("mod clip %d status = %d, want 200", i+1, code)
		}
	}
}

func TestHealthCacheAndSanitization(t *testing.T) {
	_, _, fdb := sampleFixtures()
	fstore := &fakeStore{}
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	srv := newTestServer(t, cfg, fdb, fstore, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})
	srv.healthCacheTTL = 5 * time.Second

	// Two rapid calls hit DB Ping only once (cached).
	rec1 := httptest.NewRecorder()
	srv.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	rec2 := httptest.NewRecorder()
	srv.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec1.Code != http.StatusOK || rec2.Code != http.StatusOK {
		t.Fatalf("health statuses = %d, %d; want 200, 200", rec1.Code, rec2.Code)
	}
	if fdb.pingCalls != 1 || fstore.bucketCalls != 1 {
		t.Errorf("expected 1 cached probe, got pingCalls=%d bucketCalls=%d", fdb.pingCalls, fstore.bucketCalls)
	}

	// Uncached failure returns sanitized "unavailable" and NEVER leaks raw error text.
	srv.healthCacheTTL = 0
	fdb.pingErr = errors.New("dial tcp 10.0.0.5:5432: secret-internal-host refused")
	fstore.bucketErr = errors.New("minio-internal-secret-bucket-err")
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("degraded health status = %d, want 503", rec.Code)
	}
	body := rec.Body.String()
	if strings.Contains(body, "secret-internal") || strings.Contains(body, "minio-internal") {
		t.Fatalf("health JSON leaked raw error string: %s", body)
	}
	var resp healthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("decode health JSON: %v", err)
	}
	if resp.DB != "unavailable" || resp.MinIO != "unavailable" {
		t.Errorf("health DB=%q MinIO=%q, want unavailable", resp.DB, resp.MinIO)
	}
}

func TestSSETopicScopeLimiterAndLiveAdminRevocation(t *testing.T) {
	_, _, fdb := sampleFixtures()
	mustGrantRole(t, fdb, "bossadmin", db.RoleAdmin)
	mustGrantRole(t, fdb, "coadmin", db.RoleAdmin)

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	bus := events.NewBus()
	defer bus.Close()

	srv := newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{},
		Transcode: &fakeTranscode{},
		EventBus:  bus,
		TwitchUsers: &fakeTwitchUserResolver{users: map[string]*twitch.User{
			"coadmin": {ID: testTwitchIDFor("coadmin"), Login: "coadmin"},
			"jobsmod": {ID: testTwitchIDFor("jobsmod"), Login: "jobsmod"},
		}},
	})

	// 1. Unit test topic-scoped matchScope: batch_id applies ONLY to jobs, never drops live.*!
	reqScope := map[string]string{"batch_id": "batch-1"}
	if !matchScope(events.TopicLive, reqScope, nil) {
		t.Error("live event must not be dropped when batch_id is in request scope")
	}
	if matchScope(events.TopicJobs, reqScope, map[string]string{"batch_id": "batch-2"}) {
		t.Error("mismatched jobs batch_id must be dropped")
	}
	if !matchScope(events.TopicJobs, reqScope, map[string]string{"batch_id": "batch-1"}) {
		t.Error("matching jobs batch_id must pass")
	}

	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	bossCookie := mustSessionCookie(t, srv, "bossadmin")
	coCookie := mustSessionCookie(t, srv, "coadmin")

	// 2. Multiplexed /sse?topic=live,jobs&batch_id=batch-1 receives live.* AND closes immediately on admin revoke!
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, ts.URL+"/sse?topic=live,jobs&batch_id=batch-1", nil)
	req.AddCookie(coCookie)
	resp, err := ts.Client().Do(req)
	if err != nil {
		t.Fatalf("connect admin SSE: %v", err)
	}
	defer resp.Body.Close()

	reader := bufio.NewReader(resp.Body)
	if line, err := reader.ReadString('\n'); err != nil || strings.TrimSpace(line) != ": connected" {
		t.Fatalf("expected : connected, got %q err=%v", line, err)
	}

	// Publish live event (no batch_id) -> must arrive!
	bus.Publish(events.TopicLive, events.Event{
		Type: events.LiveStateChanged,
		Data: map[string]any{"state": "recording"},
	})
	evtName, evtData := readSSEEvent(t, reader)
	if evtName != events.LiveStateChanged || !strings.Contains(evtData, `"recording"`) {
		t.Fatalf("expected live.state_changed on multiplexed batch_id SSE, got %q %q", evtName, evtData)
	}

	// Now bossadmin revokes coadmin's admin role via POST /admin/permissions/revoke -> coadmin's SSE stream MUST close!
	eofCh := make(chan error, 1)
	go func() {
		_, readErr := io.Copy(io.Discard, reader)
		eofCh <- readErr
	}()

	revokeForm := url.Values{
		"twitch_user_id": {testTwitchIDFor("coadmin")},
		"role":           {db.RoleAdmin},
	}
	revReq := httptest.NewRequest(http.MethodPost, "/admin/permissions/revoke", strings.NewReader(revokeForm.Encode()))
	revReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	revReq.Header.Set("Sec-Fetch-Site", "same-origin")
	revReq.AddCookie(bossCookie)
	revRec := httptest.NewRecorder()
	srv.ServeHTTP(revRec, revReq)
	if revRec.Code != http.StatusOK {
		t.Fatalf("revoke coadmin failed: status=%d body=%s", revRec.Code, revRec.Body.String())
	}

	select {
	case err := <-eofCh:
		if err != nil {
			t.Fatalf("expected clean EOF after admin revoke, got err=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("revoked admin SSE connection did not close promptly")
	}

	// 2b. Mod connected to /sse?topic=live,jobs&batch_id=batch-1 receives events AND closes immediately on mod revoke!
	mustGrantRole(t, fdb, "jobsmod", db.RoleMod)
	modCookie := mustSessionCookie(t, srv, "jobsmod")
	modCtx, modCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer modCancel()
	modReq, _ := http.NewRequestWithContext(modCtx, http.MethodGet, ts.URL+"/sse?topic=live,jobs&batch_id=batch-1", nil)
	modReq.AddCookie(modCookie)
	modResp, err := ts.Client().Do(modReq)
	if err != nil {
		t.Fatalf("connect mod SSE: %v", err)
	}
	defer modResp.Body.Close()
	if modResp.StatusCode != http.StatusOK {
		t.Fatalf("mod SSE status = %d, want 200", modResp.StatusCode)
	}
	modReader := bufio.NewReader(modResp.Body)
	if line, err := modReader.ReadString('\n'); err != nil || strings.TrimSpace(line) != ": connected" {
		t.Fatalf("mod SSE expected : connected, got %q err=%v", line, err)
	}
	modEOFCh := make(chan error, 1)
	go func() {
		_, readErr := io.Copy(io.Discard, modReader)
		modEOFCh <- readErr
	}()

	modRevokeForm := url.Values{
		"twitch_user_id": {testTwitchIDFor("jobsmod")},
		"role":           {db.RoleMod},
	}
	modRevReq := httptest.NewRequest(http.MethodPost, "/admin/permissions/revoke", strings.NewReader(modRevokeForm.Encode()))
	modRevReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	modRevReq.Header.Set("Sec-Fetch-Site", "same-origin")
	modRevReq.AddCookie(bossCookie)
	modRevRec := httptest.NewRecorder()
	srv.ServeHTTP(modRevRec, modRevReq)
	if modRevRec.Code != http.StatusOK {
		t.Fatalf("revoke jobsmod failed: status=%d body=%s", modRevRec.Code, modRevRec.Body.String())
	}
	select {
	case err := <-modEOFCh:
		if err != nil {
			t.Fatalf("expected clean EOF after mod revoke, got err=%v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("revoked mod SSE connection did not close promptly")
	}

	// 3. SSE connection limiter caps per-IP unauthenticated connections with 429 + Retry-After.
	srv.sseLimiter = newSSEConnLimiter(10, 5, 2)
	c1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()
	c2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	r1, _ := http.NewRequestWithContext(c1, http.MethodGet, ts.URL+"/sse?topic=live", nil)
	r1.Header.Set("X-Real-IP", "203.0.113.10")
	resp1, err := ts.Client().Do(r1)
	if err != nil || resp1.StatusCode != http.StatusOK {
		t.Fatalf("sse conn 1 failed: err=%v resp=%v", err, resp1)
	}
	defer resp1.Body.Close()

	r2, _ := http.NewRequestWithContext(c2, http.MethodGet, ts.URL+"/sse?topic=live", nil)
	r2.Header.Set("X-Real-IP", "203.0.113.10")
	resp2, err := ts.Client().Do(r2)
	if err != nil || resp2.StatusCode != http.StatusOK {
		t.Fatalf("sse conn 2 failed: err=%v resp=%v", err, resp2)
	}
	defer resp2.Body.Close()

	// 3rd connection from same IP must get 429 + Retry-After: 5.
	r3, _ := http.NewRequest(http.MethodGet, ts.URL+"/sse?topic=live", nil)
	r3.Header.Set("X-Real-IP", "203.0.113.10")
	resp3, err := ts.Client().Do(r3)
	if err != nil {
		t.Fatalf("sse conn 3 request error: %v", err)
	}
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusTooManyRequests || resp3.Header.Get("Retry-After") != "5" {
		t.Fatalf("3rd SSE conn status=%d Retry-After=%q, want 429 & 5", resp3.StatusCode, resp3.Header.Get("Retry-After"))
	}
}

func TestModEditSegmentDeleteOrphanThumbAndArchiveOptions(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	segID := uuid.New()
	segDeleteID := uuid.New()
	customThumb1 := "archives/" + archID.String() + "/links/custom_" + uuid.New().String() + ".jpg"
	customThumb2 := "archives/" + archID.String() + "/links/custom_" + uuid.New().String() + ".jpg"
	customThumbDelete := "archives/" + archID.String() + "/links/custom_" + uuid.New().String() + ".jpg"
	ytThumb := "assets/yt/xyz98765432.jpg"
	fdb.links = map[uuid.UUID]*db.ArchiveLink{
		segID: {
			ID:           segID,
			ArchiveID:    archID,
			Kind:         db.LinkKindCustom,
			Source:       db.LinkSourceManual,
			Title:        "Original Segment",
			Tag:          "OldTag",
			ThumbnailKey: customThumb1,
			StartMS:      60_000,
			EndMS:        120_000,
			WatchedMS:    60_000,
		},
		segDeleteID: {
			ID:           segDeleteID,
			ArchiveID:    archID,
			Kind:         db.LinkKindCustom,
			Source:       db.LinkSourceManual,
			Title:        "Segment To Delete",
			ThumbnailKey: customThumbDelete,
			StartMS:      150_000,
			EndMS:        180_000,
			WatchedMS:    30_000,
		},
	}
	fdb.linkOrder = []uuid.UUID{segID, segDeleteID}

	fstore := &fakeStore{
		objects: map[string][]byte{
			customThumb1:      []byte("fakejpg1"),
			customThumb2:      []byte("fakejpg2"),
			customThumbDelete: []byte("fakejpgdel"),
			ytThumb:           []byte("fakeytjpg"),
		},
	}
	flh := &fakeLinkHelper{
		resolveMeta: &links.VideoMeta{
			ID:          "xyz98765432",
			Title:       "Updated YT Title",
			ChannelName: "NewChannel",
			ChannelURL:  "https://www.youtube.com/channel/UCNEW",
			DurationMS:  180_000,
		},
		resolveThumb: ytThumb,
		resolveStart: 15,
		captureKey:   customThumb2,
	}

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	srv := newTestServerWithDeps(t, Deps{
		Config:     cfg,
		DB:         fdb,
		Store:      fstore,
		Quota:      &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:     &fakeCutter{},
		Ingest:     &fakeIngest{},
		Transcode:  &fakeTranscode{},
		LinkHelper: flh,
	})
	mustGrantRole(t, fdb, "moduser", db.RoleMod)
	modCookie := mustSessionCookie(t, srv, "moduser")

	// 1. GET /mod/partials/archive-options?q=Failed returns matching archive options
	req := httptest.NewRequest(http.MethodGet, "/mod/partials/archive-options?q=Failed", nil)
	req.AddCookie(modCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Failed Backfill Stream") || strings.Contains(rec.Body.String(), "Games and Shit") {
		t.Fatalf("GET /mod/partials/archive-options?q=Failed unexpected: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 2. Editing a custom segment's start_ms recaptures its frame thumbnail and deletes the replaced custom_*.jpg
	editStartForm := url.Values{
		"title":      {"Moved Segment"},
		"url":        {""},
		"tag":        {"MovedTag"},
		"start_time": {"00:01:30"},
		"end_time":   {"00:02:30"},
	}
	req = httptest.NewRequest(http.MethodPost, "/mod/segments/"+segID.String()+"/edit", strings.NewReader(editStartForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /mod/segments/{id}/edit (start_ms change) failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if fdb.links[segID].ThumbnailKey != customThumb2 {
		t.Errorf("ThumbnailKey after start_ms edit = %q, want %q", fdb.links[segID].ThumbnailKey, customThumb2)
	}
	if len(fstore.deletedKeys) != 1 || fstore.deletedKeys[0] != customThumb1 {
		t.Errorf("expected replaced custom thumb %q deleted on start_ms edit, got %v", customThumb1, fstore.deletedKeys)
	}

	// 3. POST /mod/segments/{id}/edit resolving a YouTube URL updates ThumbnailKey and deletes the replaced custom_*.jpg
	editForm := url.Values{
		"title":      {""},
		"url":        {"https://youtu.be/xyz98765432?t=15"},
		"tag":        {"React"},
		"start_time": {"00:02:00"},
		"end_time":   {"00:04:00"},
	}
	req = httptest.NewRequest(http.MethodPost, "/mod/segments/"+segID.String()+"/edit", strings.NewReader(editForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("HX-Target", "vod-links-dynamic")
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `id="vod-links-dynamic"`) || !strings.Contains(rec.Body.String(), "Updated YT Title") {
		t.Fatalf("POST /mod/segments/{id}/edit failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	updated := fdb.links[segID]
	if updated.Title != "Updated YT Title" || updated.ChannelName != "NewChannel" || updated.StartMS != 120_000 || updated.EndMS != 240_000 || updated.YTStartSec != 15 || updated.ThumbnailKey != ytThumb {
		t.Errorf("unexpected updated segment: %+v", updated)
	}
	if len(fstore.deletedKeys) != 2 || fstore.deletedKeys[1] != customThumb2 {
		t.Errorf("expected replaced custom thumb %q deleted on YT URL edit, got %v", customThumb2, fstore.deletedKeys)
	}

	// 3b. Validation error on VOD page edit retargets inline error container without wiping #vod-links-dynamic
	badEditForm := url.Values{
		"title":      {"Bad Range"},
		"start_time": {"00:05:00"},
		"end_time":   {"00:02:00"},
	}
	req = httptest.NewRequest(http.MethodPost, "/mod/segments/"+segID.String()+"/edit", strings.NewReader(badEditForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.Header.Set("HX-Target", "vod-links-dynamic")
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("bad edit range status = %d, want 400", rec.Code)
	}
	if got := rec.Header().Get("HX-Retarget"); got != "#edit-error-"+segID.String() {
		t.Errorf("bad edit HX-Retarget = %q, want #edit-error-%s", got, segID)
	}
	if got := rec.Header().Get("HX-Reswap"); got != "innerHTML" {
		t.Errorf("bad edit HX-Reswap = %q, want innerHTML", got)
	}

	// 4. Deleting the YT-linked segment does NOT delete shared assets/yt/*.jpg
	req = httptest.NewRequest(http.MethodPost, "/mod/segments/"+segID.String()+"/delete", nil)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /mod/segments/{id}/delete (yt) failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(fstore.deletedKeys) != 2 {
		t.Errorf("expected shared YT thumb NOT to be deleted, got deletedKeys=%v", fstore.deletedKeys)
	}

	// 5. POST /mod/segments/{id}/delete removes orphan custom thumbnail from MinIO
	req = httptest.NewRequest(http.MethodPost, "/mod/segments/"+segDeleteID.String()+"/delete", nil)
	req.Header.Set("Sec-Fetch-Site", "same-origin")
	req.AddCookie(modCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /mod/segments/{id}/delete failed: status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(fstore.deletedKeys) != 3 || fstore.deletedKeys[2] != customThumbDelete {
		t.Errorf("expected orphan custom thumb %q to be deleted, got %v", customThumbDelete, fstore.deletedKeys)
	}
}

func TestAdminArchiveAndClipManagementActions(t *testing.T) {
	archID, clipReadyID, fdb := sampleFixtures()
	liveID := uuid.New()
	fdb.archives[liveID] = &db.Archive{
		ID:        liveID,
		Title:     "Currently Live",
		Status:    db.StatusRecording,
		StartedAt: time.Now().UTC(),
	}

	fstore := &fakeStore{
		objects: map[string][]byte{
			"archives/" + archID.String() + "/av1/playlist.m3u8": []byte("#EXTM3U"),
			fdb.clips[clipReadyID].FilePath:                      []byte("mp4bytes"),
		},
	}
	importBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Import Chat"}
	extractBatch := &jobs.JobBatch{ID: uuid.New(), Name: "Extract Links"}
	fpc := &fakePipelineController{
		importChatBatch:  importBatch,
		extractLinkBatch: extractBatch,
	}

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	srv := newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     fstore,
		Quota:     &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{},
		Transcode: &fakeTranscode{},
		Pipeline:  fpc,
	})
	mustGrantRole(t, fdb, "bossadmin", db.RoleAdmin)
	adminCookie := mustSessionCookie(t, srv, "bossadmin")

	adminPost := func(path string, form url.Values) *httptest.ResponseRecorder {
		var body io.Reader
		if form != nil {
			body = strings.NewReader(form.Encode())
		}
		req := httptest.NewRequest(http.MethodPost, path, body)
		if form != nil {
			req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		}
		req.Header.Set("Sec-Fetch-Site", "same-origin")
		req.AddCookie(adminCookie)
		rr := httptest.NewRecorder()
		srv.ServeHTTP(rr, req)
		return rr
	}

	// 1. Update archive title
	rec := adminPost("/admin/archives/"+archID.String()+"/title", url.Values{"title": {"Clean New Stream Title"}})
	if rec.Code != http.StatusOK || fdb.archives[archID].Title != "Clean New Stream Title" {
		t.Fatalf("POST /admin/archives/{id}/title failed: status=%d title=%q", rec.Code, fdb.archives[archID].Title)
	}

	// 2. Import chat batch
	rec = adminPost("/admin/archives/"+archID.String()+"/import-chat", nil)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), importBatch.ID.String()) {
		t.Fatalf("POST /admin/archives/{id}/import-chat failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 3. Extract links batch
	rec = adminPost("/admin/archives/"+archID.String()+"/extract-links", url.Values{"full_vod": {"1"}})
	if rec.Code != http.StatusOK || !fpc.lastFullVOD || !strings.Contains(rec.Body.String(), extractBatch.ID.String()) {
		t.Fatalf("POST /admin/archives/{id}/extract-links failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 4. Removed orphaned POST /admin/clips/{id}/delete returns 404
	rec = adminPost("/admin/clips/"+clipReadyID.String()+"/delete", nil)
	if rec.Code != http.StatusNotFound {
		t.Fatalf("removed POST /admin/clips/{id}/delete status=%d, want 404", rec.Code)
	}

	// 5. Reject deleting an actively recording archive (409 Conflict)
	rec = adminPost("/admin/archives/"+liveID.String()+"/delete", nil)
	if rec.Code != http.StatusConflict {
		t.Fatalf("delete recording archive status = %d, want 409", rec.Code)
	}
	if _, exists := fdb.archives[liveID]; !exists {
		t.Errorf("recording archive must not be deleted")
	}

	// 6. Delete non-recording archive removes MinIO prefix + DB row
	rec = adminPost("/admin/archives/"+archID.String()+"/delete", nil)
	if rec.Code != http.StatusOK {
		t.Fatalf("delete ready archive status = %d body=%s", rec.Code, rec.Body.String())
	}
	if _, exists := fdb.archives[archID]; exists {
		t.Errorf("archive %s still exists in DB after delete", archID)
	}
	wantPrefix := "archives/" + archID.String() + "/"
	if len(fstore.deletedPrefixes) != 1 || fstore.deletedPrefixes[0] != wantPrefix {
		t.Errorf("expected prefix %q deleted, got %v", wantPrefix, fstore.deletedPrefixes)
	}
}

type blockingThumbHelper struct {
	inFlight atomic.Int32
	maxSeen  atomic.Int32
	gate     chan struct{}
}

func (b *blockingThumbHelper) ResolveYouTubeLink(_ context.Context, _ string) (*links.VideoMeta, string, int, error) {
	return nil, "", 0, nil
}

func (b *blockingThumbHelper) CaptureFrameThumbnail(ctx context.Context, _ uuid.UUID, _ int64) (string, error) {
	cur := b.inFlight.Add(1)
	defer b.inFlight.Add(-1)
	for {
		prev := b.maxSeen.Load()
		if cur <= prev || b.maxSeen.CompareAndSwap(prev, cur) {
			break
		}
	}
	select {
	case <-b.gate:
		return "archives/test/links/custom_ok.jpg", nil
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func TestBoundedThumbnailCaptureSemaphore(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	helper := &blockingThumbHelper{gate: make(chan struct{})}

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	srv := newTestServerWithDeps(t, Deps{
		Config:     cfg,
		DB:         fdb,
		Store:      &fakeStore{},
		Quota:      &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:     &fakeCutter{},
		Ingest:     &fakeIngest{},
		Transcode:  &fakeTranscode{},
		LinkHelper: helper,
	})

	done := make(chan struct{}, 5)
	for i := 0; i < 5; i++ {
		go func() {
			_, _ = srv.captureFrameThumbnailBounded(context.Background(), archID, 10_000)
			done <- struct{}{}
		}()
	}

	time.Sleep(50 * time.Millisecond)
	if got := helper.maxSeen.Load(); got > maxThumbCaptures {
		t.Errorf("concurrent thumbnail captures = %d, exceeded semaphore cap %d", got, maxThumbCaptures)
	}
	close(helper.gate)
	for i := 0; i < 5; i++ {
		<-done
	}
	if got := helper.maxSeen.Load(); got > maxThumbCaptures {
		t.Errorf("final max concurrent captures = %d, want <= %d", got, maxThumbCaptures)
	}
}

func TestAdminManageArchiveHTMXPartials(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	srv := newTestServerWithDeps(t, Deps{
		Config:    cfg,
		DB:        fdb,
		Store:     &fakeStore{},
		Quota:     &fakeQuota{freeGiB: 60, minGiB: 15},
		Cutter:    &fakeCutter{},
		Ingest:    &fakeIngest{},
		Transcode: &fakeTranscode{},
	})
	mustGrantRole(t, fdb, "adminuser", db.RoleAdmin)
	mustGrantRole(t, fdb, "moduser", db.RoleMod)

	adminCookie := mustSessionCookie(t, srv, "adminuser")
	modCookie := mustSessionCookie(t, srv, "moduser")

	// Non-admin (mod) is rejected with 403.
	modReq := httptest.NewRequest(http.MethodGet, "/admin/partials/manage-archive?archive_id="+archID.String(), nil)
	modReq.AddCookie(modCookie)
	modRec := httptest.NewRecorder()
	srv.ServeHTTP(modRec, modReq)
	if modRec.Code != http.StatusForbidden {
		t.Fatalf("mod GET /admin/partials/manage-archive status = %d, want 403", modRec.Code)
	}

	// Empty selection renders disabled controls and hidden Open VOD OOB link.
	emptyReq := httptest.NewRequest(http.MethodGet, "/admin/partials/manage-archive", nil)
	emptyReq.AddCookie(adminCookie)
	emptyRec := httptest.NewRecorder()
	srv.ServeHTTP(emptyRec, emptyReq)
	emptyBody := emptyRec.Body.String()
	if emptyRec.Code != http.StatusOK ||
		!strings.Contains(emptyBody, `id="admin-archive-controls"`) ||
		!strings.Contains(emptyBody, `disabled`) ||
		!strings.Contains(emptyBody, `id="manage-archive-view-link"`) ||
		!strings.Contains(emptyBody, `hx-swap-oob="outerHTML"`) ||
		!strings.Contains(emptyBody, `hidden`) {
		t.Fatalf("empty manage-archive partial unexpected: status=%d body=%s", emptyRec.Code, emptyBody)
	}

	// Selected archive renders real hx-post endpoints, pre-filled title, and visible Open VOD OOB link.
	selReq := httptest.NewRequest(http.MethodGet, "/admin/partials/manage-archive?archive_id="+archID.String(), nil)
	selReq.AddCookie(adminCookie)
	selRec := httptest.NewRecorder()
	srv.ServeHTTP(selRec, selReq)
	selBody := selRec.Body.String()
	for _, want := range []string{
		`id="admin-archive-controls"`,
		`hx-post="/admin/archives/` + archID.String() + `/title"`,
		`hx-post="/admin/archives/` + archID.String() + `/import-chat"`,
		`hx-post="/admin/archives/` + archID.String() + `/extract-links"`,
		`hx-post="/admin/archives/` + archID.String() + `/delete"`,
		`value="Games and Shit &lt;/script&gt;`,
		`href="/vod/` + archID.String() + `"`,
		`hx-swap-oob="outerHTML"`,
	} {
		if !strings.Contains(selBody, want) {
			t.Errorf("selected manage-archive partial missing %q:\n%s", want, selBody)
		}
	}

	// Filtering out the selected archive via /admin/partials/archive-options resets controls via OOB.
	filterReq := httptest.NewRequest(http.MethodGet, "/admin/partials/archive-options?q=NoSuchStreamXYZ&archive_id="+archID.String(), nil)
	filterReq.AddCookie(adminCookie)
	filterRec := httptest.NewRecorder()
	srv.ServeHTTP(filterRec, filterReq)
	filterBody := filterRec.Body.String()
	if filterRec.Code != http.StatusOK ||
		!strings.Contains(filterBody, `Select an archive`) ||
		!strings.Contains(filterBody, `id="admin-archive-controls"`) ||
		!strings.Contains(filterBody, `hx-swap-oob="outerHTML"`) {
		t.Fatalf("filtered-out archive-options partial should OOB-reset controls: status=%d body=%s", filterRec.Code, filterBody)
	}
}

func TestPhaseA3WebHardening(t *testing.T) {
	_, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.PublicBaseURL = "https://vods.forsen.fun"
	cfg.TwitchClientID = "test-client-id"
	cfg.TwitchClientSecret = "test-client-secret"
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})

	// 1. Expired OAuth state cookie is rejected and cleared in response headers.
	rawState, err := json.Marshal(oauthStatePayload{
		State:     "stale-state",
		Next:      "/admin",
		ExpiresAt: time.Now().Add(-1 * time.Minute).Unix(),
	})
	if err != nil {
		t.Fatalf("marshal oauthStatePayload: %v", err)
	}
	expiredState, err := srv.signToken(rawState)
	if err != nil {
		t.Fatalf("signToken: %v", err)
	}
	cbReq := httptest.NewRequest(http.MethodGet, "/auth/twitch/callback?code=abc&state=stale-state", nil)
	cbReq.AddCookie(&http.Cookie{Name: oauthStateCookieName, Value: expiredState})
	cbRec := httptest.NewRecorder()
	srv.ServeHTTP(cbRec, cbReq)
	if cbRec.Code != http.StatusBadRequest {
		t.Fatalf("expired OAuth state status = %d, want 400", cbRec.Code)
	}
	var clearedState bool
	for _, c := range cbRec.Result().Cookies() {
		if c.Name == oauthStateCookieName && c.MaxAge < 0 {
			clearedState = true
		}
	}
	if !clearedState {
		t.Errorf("expected expired %s cookie to be cleared in response headers", oauthStateCookieName)
	}

	// 2. isMutableMediaKey only falls back to DB for recording archives during startupDBCheckWin.
	recID := uuid.New()
	fdb.archives[recID] = &db.Archive{ID: recID, Status: db.StatusRecording, StartedAt: time.Now().UTC()}
	key := "archives/" + recID.String() + "/h264/playlist.m3u8"
	srv.startedAt = time.Now()
	if mut, cc := srv.isMutableMediaKey(context.Background(), key); !mut || cc != "no-store" {
		t.Errorf("during startup window expected mutable=true no-store, got mut=%v cc=%q", mut, cc)
	}
	srv.startedAt = time.Now().Add(-2 * time.Minute)
	if mut, cc := srv.isMutableMediaKey(context.Background(), key); !mut || cc != "no-cache" {
		t.Errorf("after startup window expected h264 fallback no-cache (no DB live check), got mut=%v cc=%q", mut, cc)
	}
	chatKey := "archives/" + recID.String() + "/chat/chunk_0000.json.gz"
	if mut, _ := srv.isMutableMediaKey(context.Background(), chatKey); mut {
		t.Errorf("after startup window expected chat chunk mutable=false, got true")
	}

	// 3. responseETagMiddleware skips buffering Cache-Control: no-store responses.
	h := srv.responseETagMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write([]byte("secret-no-store-body"))
	}))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/test", nil))
	if got := rec.Header().Get("ETag"); got != "" {
		t.Errorf("expected empty ETag for Cache-Control: no-store, got %q", got)
	}
}

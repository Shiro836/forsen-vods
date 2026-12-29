package web

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/andybalholm/brotli"

	"github.com/Shiro836/forsen-vods/internal/config"
)

func TestStaticAssetsPrecompressedBrotliGzipAndETag(t *testing.T) {
	assets := prebuiltStaticAssets()
	h := staticAssetsHandler(assets)

	// Per-file content hash URL
	cssURL := assetURL("/static/css/shell.css")
	if !strings.HasPrefix(cssURL, "/static/css/shell.css?v=") || len(cssURL) != len("/static/css/shell.css?v=")+12 {
		t.Fatalf("unexpected assetURL for shell.css: %q", cssURL)
	}
	hlsURL := assetURL("/static/vendor/hls.min.js")
	if cssURL[len("/static/css/shell.css?v="):] == hlsURL[len("/static/vendor/hls.min.js?v="):] {
		t.Fatal("expected distinct per-file hashes for shell.css and hls.min.js")
	}

	// Brotli preferred when client advertises br
	brReq := httptest.NewRequest(http.MethodGet, cssURL, nil)
	brReq.Header.Set("Accept-Encoding", "gzip, deflate, br")
	brRec := httptest.NewRecorder()
	h.ServeHTTP(brRec, brReq)
	if brRec.Code != http.StatusOK {
		t.Fatalf("br GET status = %d, want 200", brRec.Code)
	}
	if got := brRec.Header().Get("Content-Encoding"); got != "br" {
		t.Fatalf("Content-Encoding = %q, want br", got)
	}
	if got := brRec.Header().Get("Cache-Control"); got != "public, max-age=31536000, immutable" {
		t.Fatalf("Cache-Control = %q, want immutable", got)
	}
	if !strings.Contains(brRec.Header().Get("Vary"), "Accept-Encoding") {
		t.Fatalf("Vary = %q, want Accept-Encoding", brRec.Header().Get("Vary"))
	}
	brETag := brRec.Header().Get("ETag")
	if !strings.HasSuffix(brETag, `-br"`) {
		t.Fatalf("br ETag = %q, want -br suffix", brETag)
	}
	decodedBR, err := io.ReadAll(brotli.NewReader(brRec.Body))
	if err != nil {
		t.Fatalf("brotli decode failed: %v", err)
	}
	if string(decodedBR) != string(assets["/static/css/shell.css"].raw) {
		t.Fatal("brotli decoded body mismatch")
	}

	// If-None-Match returns 304 Not Modified with empty body
	inmReq := httptest.NewRequest(http.MethodGet, cssURL, nil)
	inmReq.Header.Set("Accept-Encoding", "gzip, br")
	inmReq.Header.Set("If-None-Match", brETag)
	inmRec := httptest.NewRecorder()
	h.ServeHTTP(inmRec, inmReq)
	if inmRec.Code != http.StatusNotModified || inmRec.Body.Len() != 0 {
		t.Fatalf("If-None-Match status=%d body=%d, want 304 empty", inmRec.Code, inmRec.Body.Len())
	}

	// Gzip served when br is absent
	gzReq := httptest.NewRequest(http.MethodGet, cssURL, nil)
	gzReq.Header.Set("Accept-Encoding", "gzip")
	gzRec := httptest.NewRecorder()
	h.ServeHTTP(gzRec, gzReq)
	if gzRec.Code != http.StatusOK || gzRec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("gz GET status=%d enc=%q, want 200 gzip", gzRec.Code, gzRec.Header().Get("Content-Encoding"))
	}
	zr, err := gzip.NewReader(gzRec.Body)
	if err != nil {
		t.Fatalf("gzip reader failed: %v", err)
	}
	decodedGZ, err := io.ReadAll(zr)
	_ = zr.Close()
	if err != nil || string(decodedGZ) != string(assets["/static/css/shell.css"].raw) {
		t.Fatalf("gzip decoded body mismatch: err=%v", err)
	}

	// PNG is not compressed
	pngReq := httptest.NewRequest(http.MethodGet, assetURL("/static/img/logo.png"), nil)
	pngReq.Header.Set("Accept-Encoding", "gzip, br")
	pngRec := httptest.NewRecorder()
	h.ServeHTTP(pngRec, pngReq)
	if pngRec.Code != http.StatusOK || pngRec.Header().Get("Content-Encoding") != "" {
		t.Fatalf("png GET status=%d enc=%q, want 200 raw", pngRec.Code, pngRec.Header().Get("Content-Encoding"))
	}

	// HEAD returns headers and zero body
	headReq := httptest.NewRequest(http.MethodHead, cssURL, nil)
	headReq.Header.Set("Accept-Encoding", "br")
	headRec := httptest.NewRecorder()
	h.ServeHTTP(headRec, headReq)
	if headRec.Code != http.StatusOK || headRec.Body.Len() != 0 || headRec.Header().Get("Content-Length") == "" {
		t.Fatalf("HEAD status=%d body=%d cl=%q", headRec.Code, headRec.Body.Len(), headRec.Header().Get("Content-Length"))
	}
}

func TestHTMLResponsivenessETagThemeCookieHTMXTabsAndSpeculationRules(t *testing.T) {
	srv := newTestServer(t, config.Defaults(), &fakeDB{}, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{}, &fakeTranscode{})

	// 1. SSR theme cookie sets <meta name="color-scheme"> directly without blocking head JS.
	req := httptest.NewRequest(http.MethodGet, "/vods", nil)
	req.AddCookie(&http.Cookie{Name: "theme", Value: "dark"})
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vods = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`<meta name="color-scheme" content="dark">`,
		`hx-select="#main-content"`,
		`hx-select-oob="#tabs"`,
		`hx-target="#main-content"`,
		`hx-sync="#tabs:abort"`,
		`<script type="speculationrules">`,
		`fetchpriority="high"`,
		`theme-label-light`,
		`theme-label-dark`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("GET /vods missing %q", want)
		}
	}
	for _, unwanted := range []string{
		`/static/js/sse.js`,
		`data-path=`,
	} {
		if strings.Contains(body, unwanted) {
			t.Errorf("GET /vods should not contain %q", unwanted)
		}
	}
	etag := rec.Header().Get("ETag")
	if etag == "" || !strings.HasPrefix(etag, `"`) {
		t.Fatalf("expected strong ETag on GET /vods, got %q", etag)
	}

	// 2. If-None-Match (both exact and Nginx weak W/ form) returns 304 Not Modified.
	for _, inm := range []string{etag, "W/" + etag} {
		req304 := httptest.NewRequest(http.MethodGet, "/vods", nil)
		req304.AddCookie(&http.Cookie{Name: "theme", Value: "dark"})
		req304.Header.Set("If-None-Match", inm)
		rec304 := httptest.NewRecorder()
		srv.ServeHTTP(rec304, req304)
		if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
			t.Errorf("If-None-Match=%q -> status=%d len=%d, want 304 empty", inm, rec304.Code, rec304.Body.Len())
		}
	}

	// 3. HTMX sidebar tab swaps (HX-Target: main-content) MUST return full #main-content
	//    while grid-targeted requests (HX-Target: vod-grid-partial / links-grid-partial) return inner partials.
	for _, tc := range []struct {
		path      string
		gridID    string
		searchID  string
	}{
		{path: "/vods", gridID: "vod-grid-partial", searchID: "filter-q"},
		{path: "/links", gridID: "links-grid-partial", searchID: "filter-links-q"},
	} {
		tabReq := httptest.NewRequest(http.MethodGet, tc.path, nil)
		tabReq.Header.Set("HX-Request", "true")
		tabReq.Header.Set("HX-Target", "main-content")
		tabRec := httptest.NewRecorder()
		srv.ServeHTTP(tabRec, tabReq)
		tabBody := tabRec.Body.String()
		if tabRec.Code != http.StatusOK || !strings.Contains(tabBody, `id="main-content"`) || !strings.Contains(tabBody, `id="`+tc.searchID+`"`) || !strings.Contains(tabBody, `id="`+tc.gridID+`"`) {
			t.Errorf("HTMX tab GET %s (HX-Target: main-content) missing #main-content or search bar: status=%d", tc.path, tabRec.Code)
		}
		if vary := tabRec.Header().Get("Vary"); !strings.Contains(vary, "HX-Target") {
			t.Errorf("GET %s missing Vary: HX-Target, got %q", tc.path, vary)
		}

		gridReq := httptest.NewRequest(http.MethodGet, tc.path, nil)
		gridReq.Header.Set("HX-Request", "true")
		gridReq.Header.Set("HX-Target", tc.gridID)
		gridRec := httptest.NewRecorder()
		srv.ServeHTTP(gridRec, gridReq)
		gridBody := gridRec.Body.String()
		if gridRec.Code != http.StatusOK || strings.Contains(gridBody, `id="main-content"`) || !strings.Contains(gridBody, `id="`+tc.gridID+`"`) {
			t.Errorf("HTMX grid GET %s (HX-Target: %s) should return partial only: status=%d", tc.path, tc.gridID, gridRec.Code)
		}
	}
}

func TestStaticAssetsRewritesESModuleImportsAndRevalidatesUnversioned(t *testing.T) {
	assets := prebuiltStaticAssets()
	playerBody := string(assets["/static/js/player.js"].raw)
	hlsHash := assets["/static/js/player_hls.js"].hash
	controlsHash := assets["/static/js/player_controls.js"].hash
	if !strings.Contains(playerBody, "'./player_hls.js?v="+hlsHash+"'") {
		t.Fatalf("player.js missing versioned player_hls.js import (want hash %s)", hlsHash)
	}
	if !strings.Contains(playerBody, "'./player_controls.js?v="+controlsHash+"'") {
		t.Fatalf("player.js missing versioned player_controls.js import (want hash %s)", controlsHash)
	}

	linkleBody := string(assets["/static/js/linkle.js"].raw)
	linkleCoreHash := assets["/static/js/linkle_core.js"].hash
	linkleFXHash := assets["/static/js/linkle_fx.js"].hash
	if !strings.Contains(linkleBody, "'./linkle_core.js?v="+linkleCoreHash+"'") {
		t.Fatalf("linkle.js missing versioned linkle_core.js import (want hash %s)", linkleCoreHash)
	}
	if !strings.Contains(linkleBody, "'./linkle_fx.js?v="+linkleFXHash+"'") {
		t.Fatalf("linkle.js missing versioned linkle_fx.js import (want hash %s)", linkleFXHash)
	}

	// Unversioned JS requests must revalidate via ETag instead of max-age=3600.
	h := staticAssetsHandler(assets)
	req := httptest.NewRequest(http.MethodGet, "/static/js/player_hls.js", nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /static/js/player_hls.js status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Cache-Control"); got != "public, no-cache" {
		t.Fatalf("unversioned Cache-Control = %q, want %q", got, "public, no-cache")
	}

	// Updating a leaf module must transitively change the importing module's hash.
	fs1 := fstest.MapFS{
		"static/js/leaf.js": {Data: []byte("export const v = 1;\n")},
		"static/js/main.js": {Data: []byte("import { v } from './leaf.js';\nconsole.log(v);\n")},
	}
	fs2 := fstest.MapFS{
		"static/js/leaf.js": {Data: []byte("export const v = 2;\n")},
		"static/js/main.js": {Data: []byte("import { v } from './leaf.js';\nconsole.log(v);\n")},
	}
	a1 := buildStaticAssets(fs1)
	a2 := buildStaticAssets(fs2)
	if a1["/static/js/leaf.js"].hash == a2["/static/js/leaf.js"].hash {
		t.Fatal("expected leaf.js hash to change")
	}
	if a1["/static/js/main.js"].hash == a2["/static/js/main.js"].hash {
		t.Fatal("expected main.js hash to change transitively when leaf.js changes")
	}
}

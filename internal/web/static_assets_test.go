package web

import (
	"compress/gzip"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/andybalholm/brotli"
)

func TestStaticAssetsPrecompressedBrotliGzipAndETag(t *testing.T) {
	assets := prebuiltStaticAssets()
	h := staticAssetsHandler(assets)

	// Per-file content hash URL
	cssURL := assetURL("/static/style.css")
	if !strings.HasPrefix(cssURL, "/static/style.css?v=") || len(cssURL) != len("/static/style.css?v=")+12 {
		t.Fatalf("unexpected assetURL for style.css: %q", cssURL)
	}
	hlsURL := assetURL("/static/vendor/hls.min.js")
	if cssURL[len("/static/style.css?v="):] == hlsURL[len("/static/vendor/hls.min.js?v="):] {
		t.Fatal("expected distinct per-file hashes for style.css and hls.min.js")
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
	if string(decodedBR) != string(assets["/static/style.css"].raw) {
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
	if err != nil || string(decodedGZ) != string(assets["/static/style.css"].raw) {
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

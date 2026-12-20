package web

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"strings"
)

// responseETagMiddleware buffers non-streaming GET responses (SSR HTML pages,
// HTMX partials, JSON APIs) and adds a strong content-hash ETag, answering
// matching If-None-Match requests (including weak W/ ETags produced by Nginx
// gzip) with 304 Not Modified. Streaming, static, and media routes bypass it.
func (s *Server) responseETagMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || shouldBypassETagBuffer(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		bw := &etagBufferWriter{rw: w, status: http.StatusOK}
		next.ServeHTTP(bw, r)
		bw.finish(r)
	})
}

func shouldBypassETagBuffer(p string) bool {
	return p == "/sse" ||
		p == "/api/health" ||
		strings.HasPrefix(p, "/static/") ||
		strings.HasPrefix(p, "/media/") ||
		strings.HasSuffix(p, "/download") ||
		strings.Contains(p, "/chat/")
}

type etagBufferWriter struct {
	rw          http.ResponseWriter
	buf         bytes.Buffer
	status      int
	passthrough bool
	headerSent  bool
}

func (bw *etagBufferWriter) Header() http.Header {
	return bw.rw.Header()
}

const maxETagBufferBytes = 4 << 20 // 4 MiB safety cap before switching to passthrough

func hasNoStoreCacheControl(h http.Header) bool {
	for _, v := range h.Values("Cache-Control") {
		if strings.Contains(strings.ToLower(v), "no-store") {
			return true
		}
	}
	return false
}

func (bw *etagBufferWriter) switchToPassthrough() {
	if bw.passthrough {
		return
	}
	bw.passthrough = true
	if !bw.headerSent {
		bw.headerSent = true
		bw.rw.WriteHeader(bw.status)
	}
	if bw.buf.Len() > 0 {
		_, _ = bw.rw.Write(bw.buf.Bytes())
		bw.buf.Reset()
	}
}

func (bw *etagBufferWriter) WriteHeader(status int) {
	if bw.passthrough {
		if !bw.headerSent {
			bw.headerSent = true
			bw.rw.WriteHeader(status)
		}
		return
	}
	if bw.rw.Header().Get("X-Accel-Redirect") != "" || hasNoStoreCacheControl(bw.rw.Header()) {
		bw.status = status
		bw.switchToPassthrough()
		return
	}
	bw.status = status
}

func (bw *etagBufferWriter) Write(b []byte) (int, error) {
	if bw.passthrough {
		if !bw.headerSent {
			bw.headerSent = true
			bw.rw.WriteHeader(bw.status)
		}
		return bw.rw.Write(b)
	}
	if hasNoStoreCacheControl(bw.rw.Header()) || bw.buf.Len()+len(b) > maxETagBufferBytes {
		bw.switchToPassthrough()
		return bw.rw.Write(b)
	}
	return bw.buf.Write(b)
}

func (bw *etagBufferWriter) Flush() {
	bw.switchToPassthrough()
	if f, ok := bw.rw.(http.Flusher); ok {
		f.Flush()
	}
}

func (bw *etagBufferWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	h, ok := bw.rw.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("underlying ResponseWriter does not support hijacking")
	}
	bw.passthrough = true
	bw.headerSent = true
	return h.Hijack()
}

func (bw *etagBufferWriter) Unwrap() http.ResponseWriter {
	return bw.rw
}

func (bw *etagBufferWriter) finish(r *http.Request) {
	if bw.passthrough {
		return
	}
	if bw.status != http.StatusOK || bw.buf.Len() == 0 || hasNoStoreCacheControl(bw.rw.Header()) {
		bw.rw.WriteHeader(bw.status)
		if bw.buf.Len() > 0 {
			_, _ = bw.rw.Write(bw.buf.Bytes())
		}
		return
	}

	h := bw.rw.Header()
	if h.Get("ETag") == "" {
		sum := sha256.Sum256(bw.buf.Bytes())
		h.Set("ETag", `"`+hex.EncodeToString(sum[:16])+`"`)
	}
	etag := h.Get("ETag")
	if ifNoneMatchMatches(r.Header.Get("If-None-Match"), etag) {
		bw.rw.WriteHeader(http.StatusNotModified)
		return
	}

	bw.rw.WriteHeader(http.StatusOK)
	_, _ = bw.rw.Write(bw.buf.Bytes())
}

// themeColorScheme reads the optional "theme" cookie ("light"|"dark") so SSR
// emits the exact <meta name="color-scheme"> on byte 1 with zero blocking JS.
func themeColorScheme(r *http.Request) string {
	if r == nil {
		return "light dark"
	}
	c, err := r.Cookie("theme")
	if err != nil {
		return "light dark"
	}
	switch strings.ToLower(strings.TrimSpace(c.Value)) {
	case "light":
		return "light"
	case "dark":
		return "dark"
	default:
		return "light dark"
	}
}

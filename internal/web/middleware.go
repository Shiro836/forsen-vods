package web

import (
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const maxRequestBodyBytes int64 = 1 << 20 // 1 MiB

type errorViewData struct {
	baseViewData
	StatusCode int
	Title      string
	Message    string
}

func (s *Server) buildCSPHeader() string {
	frameSrc := "'self'"
	if g := s.safeGrafanaDashboardURL(); g != "" {
		if u, err := url.Parse(g); err == nil && u.Scheme != "" && u.Host != "" {
			frameSrc += " " + u.Scheme + "://" + u.Host
		}
	}
	return strings.Join([]string{
		"default-src 'self'",
		"script-src 'self' 'inline-speculation-rules'",
		"style-src 'self' 'unsafe-inline'",
		"img-src 'self' data: https:",
		"media-src 'self' blob:",
		"connect-src 'self'",
		"worker-src 'self' blob:",
		"frame-src " + frameSrc,
		"frame-ancestors 'none'",
		"base-uri 'self'",
		"form-action 'self' https://id.twitch.tv",
	}, "; ")
}

func (s *Server) securityHeadersMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "strict-origin-when-cross-origin")
		w.Header().Set("X-Frame-Options", "DENY")
		w.Header().Set("Content-Security-Policy", s.cspHeader)
		if robotsTag := robotsTagForRequest(r); robotsTag != "" {
			w.Header().Set("X-Robots-Tag", robotsTag)
		}
		if s.cookieSecure() {
			w.Header().Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) maxBodyMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodGet, http.MethodHead, http.MethodOptions:
		default:
			if r.Body != nil && !isRemoteBundleUploadPath(r.URL.Path) {
				r.Body = http.MaxBytesReader(w, r.Body, maxRequestBodyBytes)
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) csrfMiddleware(next http.Handler) http.Handler {
	var publicScheme, publicHost string
	if raw := strings.TrimSpace(s.cfg.PublicBaseURL); raw != "" {
		if u, err := url.Parse(raw); err == nil && u.Host != "" {
			publicScheme = strings.ToLower(u.Scheme)
			publicHost = strings.ToLower(u.Host)
		}
	}

	isLoopbackHost := func(hostport string) bool {
		h := strings.TrimSpace(hostport)
		if parsed, _, err := net.SplitHostPort(h); err == nil {
			h = parsed
		}
		h = strings.Trim(strings.ToLower(h), "[]")
		return h == "localhost" || h == "127.0.0.1" || h == "::1"
	}

	originAllowed := func(rawOrigin string, reqHost string) bool {
		u, err := url.Parse(strings.TrimSpace(rawOrigin))
		if err != nil || u.Host == "" {
			return false
		}
		scheme := strings.ToLower(u.Scheme)
		if scheme != "http" && scheme != "https" {
			return false
		}
		host := strings.ToLower(u.Host)
		reqHostLower := strings.ToLower(strings.TrimSpace(reqHost))

		if publicHost != "" {
			if host == publicHost {
				return scheme == publicScheme
			}
			// Allow exact r.Host match only for local loopback dev/test servers.
			if reqHostLower != "" && isLoopbackHost(reqHostLower) && host == reqHostLower {
				return true
			}
			return false
		}
		return reqHostLower != "" && host == reqHostLower
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete:
			secFetchSite := strings.ToLower(strings.TrimSpace(r.Header.Get("Sec-Fetch-Site")))
			if secFetchSite != "" && secFetchSite != "same-origin" && secFetchSite != "none" {
				metrics.HTTPCSRFRejectedTotal.Inc()
				http.Error(w, "Forbidden: cross-site request rejected", http.StatusForbidden)
				return
			}

			origin := strings.TrimSpace(r.Header.Get("Origin"))
			if origin != "" {
				// Privacy extensions or cached no-referrer pages send Origin: null on same-origin
				// HTML form POSTs alongside browser-enforced Sec-Fetch-Site: same-origin.
				if strings.EqualFold(origin, "null") && (secFetchSite == "same-origin" || secFetchSite == "none") {
					break
				}
				if !originAllowed(origin, r.Host) {
					metrics.HTTPCSRFRejectedTotal.Inc()
					http.Error(w, "Forbidden: origin mismatch", http.StatusForbidden)
					return
				}
			} else if secFetchSite == "" {
				if referer := strings.TrimSpace(r.Header.Get("Referer")); referer != "" {
					if !originAllowed(referer, r.Host) {
						metrics.HTTPCSRFRejectedTotal.Inc()
						http.Error(w, "Forbidden: referer mismatch", http.StatusForbidden)
						return
					}
				} else if _, cookieErr := r.Cookie(sessionCookieName); cookieErr == nil {
					metrics.HTTPCSRFRejectedTotal.Inc()
					http.Error(w, "Forbidden: missing origin or fetch metadata", http.StatusForbidden)
					return
				}
			}
		}
		next.ServeHTTP(w, r)
	})
}

type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (sr *statusRecorder) WriteHeader(code int) {
	sr.status = code
	sr.ResponseWriter.WriteHeader(code)
}

func (sr *statusRecorder) Write(p []byte) (int, error) {
	if sr.status == 0 {
		sr.status = http.StatusOK
	}
	n, err := sr.ResponseWriter.Write(p)
	sr.bytes += n
	return n, err
}

func (sr *statusRecorder) Flush() {
	if fl, ok := sr.ResponseWriter.(http.Flusher); ok {
		fl.Flush()
	}
}

func (sr *statusRecorder) Unwrap() http.ResponseWriter {
	return sr.ResponseWriter
}

func (s *Server) loggingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)

		dur := time.Since(start)
		lvl := slog.LevelInfo
		if strings.HasPrefix(r.URL.Path, "/static/") || strings.HasPrefix(r.URL.Path, "/media/") || r.URL.Path == "/api/health" {
			lvl = slog.LevelDebug
		}
		if rec.status >= 500 {
			lvl = slog.LevelError
		} else if rec.status >= 400 {
			lvl = slog.LevelWarn
		}

		s.logger.Log(r.Context(), lvl, "http request",
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"bytes", rec.bytes,
			"duration_ms", dur.Milliseconds(),
			"remote", r.RemoteAddr,
		)
	})
}

func (s *Server) recoverMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				metrics.HTTPPanicsTotal.Inc()
				s.logger.Error("http handler panic recovered",
					"method", r.Method,
					"path", r.URL.Path,
					"panic", rec,
					"stack", string(debug.Stack()),
				)
				s.renderError(w, r, http.StatusInternalServerError, "Internal Server Error", "Something went wrong. Please try again.")
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func (s *Server) renderError(w http.ResponseWriter, r *http.Request, status int, title, msg string) {
	isAPIOrAsset := strings.HasPrefix(r.URL.Path, "/api/") ||
		strings.HasPrefix(r.URL.Path, "/media/") ||
		strings.HasPrefix(r.URL.Path, "/static/") ||
		strings.HasPrefix(r.URL.Path, "/partials/") ||
		strings.Contains(r.URL.Path, "/partials/") ||
		r.Header.Get("HX-Request") == "true"
	if isAPIOrAsset || r.Method != http.MethodGet {
		http.Error(w, msg, status)
		return
	}

	var user *SessionUser
	if cached, ok := r.Context().Value(ctxKeyUser{}).(*SessionUser); ok {
		user = cached
	}

	if title == "" {
		title = http.StatusText(status)
	}
	if msg == "" {
		msg = fmt.Sprintf("HTTP %d %s", status, http.StatusText(status))
	}

	s.renderPage(w, "error", status, errorViewData{
		baseViewData: baseViewData{
			ColorScheme: themeColorScheme(r),
			ActiveNav:   "error",
			Live:         s.ingest.LiveState(),
			User:         user,
		},
		StatusCode: status,
		Title:      title,
		Message:    msg,
	})
}

// slidingWindowLimiter enforces a bounded per-key event rate over a rolling window.
type slidingWindowLimiter struct {
	mu      sync.Mutex
	max     int
	window  time.Duration
	entries map[string][]time.Time
	lastGC  time.Time
}

func newSlidingWindowLimiter(max int, window time.Duration) *slidingWindowLimiter {
	return &slidingWindowLimiter{
		max:     max,
		window:  window,
		entries: make(map[string][]time.Time),
		lastGC:  time.Now(),
	}
}

func (l *slidingWindowLimiter) Allow(key string) bool {
	if l == nil || l.max <= 0 || l.window <= 0 {
		return true
	}
	now := time.Now()
	cutoff := now.Add(-l.window)

	l.mu.Lock()
	defer l.mu.Unlock()

	if now.Sub(l.lastGC) > l.window*2 {
		for k, ts := range l.entries {
			if len(ts) == 0 || ts[len(ts)-1].Before(cutoff) {
				delete(l.entries, k)
			}
		}
		l.lastGC = now
	}

	ts := l.entries[key]
	keep := ts[:0]
	for _, t := range ts {
		if !t.Before(cutoff) {
			keep = append(keep, t)
		}
	}
	if len(keep) >= l.max {
		l.entries[key] = keep
		return false
	}
	l.entries[key] = append(keep, now)
	return true
}

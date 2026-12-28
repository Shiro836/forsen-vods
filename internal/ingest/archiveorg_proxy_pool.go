package ingest

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	archiveOrgDirectRoute         = "direct"
	archiveOrgProxyResponseHeader = 35 * time.Second
)

var errProxyTransferSlow = errors.New("ingest: archive.org proxy transfer too slow compared to healthy routes")

// ParseArchiveOrgProxyURLs parses a comma-separated list of Archive.org egress routes.
// Each non-empty entry must be "direct" (case-insensitive) or a valid http/https/socks5/socks5h URL.
// An empty list resolves to ["direct"]. Duplicate entries are removed while preserving order.
func ParseArchiveOrgProxyURLs(raw string) ([]string, error) {
	var routes []string
	seen := make(map[string]struct{})
	for _, entry := range strings.Split(raw, ",") {
		p := strings.TrimSpace(entry)
		if p == "" {
			continue
		}
		if strings.EqualFold(p, archiveOrgDirectRoute) {
			if _, dup := seen[archiveOrgDirectRoute]; !dup {
				seen[archiveOrgDirectRoute] = struct{}{}
				routes = append(routes, archiveOrgDirectRoute)
			}
			continue
		}
		u, err := url.Parse(p)
		if err != nil || u.Host == "" {
			return nil, fmt.Errorf("ingest: parse ARCHIVE_ORG_PROXY_URLS: invalid proxy URL %q", p)
		}
		switch strings.ToLower(u.Scheme) {
		case "http", "https", "socks5", "socks5h":
		default:
			return nil, fmt.Errorf("ingest: parse ARCHIVE_ORG_PROXY_URLS: unsupported scheme %q", u.Scheme)
		}
		norm := u.String()
		if _, dup := seen[norm]; !dup {
			seen[norm] = struct{}{}
			routes = append(routes, norm)
		}
	}
	if len(routes) == 0 {
		return []string{archiveOrgDirectRoute}, nil
	}
	return routes, nil
}

// FormatArchiveOrgProxySummary returns credential-free route strings safe for structured logs.
func FormatArchiveOrgProxySummary(routes []string) []string {
	out := make([]string, 0, len(routes))
	for _, r := range routes {
		if r == archiveOrgDirectRoute {
			out = append(out, archiveOrgDirectRoute)
			continue
		}
		if u, err := url.Parse(r); err == nil && u.Host != "" {
			out = append(out, u.Scheme+"://"+u.Host)
		} else {
			out = append(out, r)
		}
	}
	return out
}

func newSingleRouteTransport(route string) (*http.Transport, error) {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns = 64
	tr.MaxIdleConnsPerHost = 32
	tr.IdleConnTimeout = 90 * time.Second
	tr.ResponseHeaderTimeout = archiveOrgProxyResponseHeader
	if route == archiveOrgDirectRoute {
		// Explicitly clear ProxyFromEnvironment so "direct" always uses host egress.
		tr.Proxy = nil
		return tr, nil
	}
	u, err := url.Parse(route)
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("ingest: parse ARCHIVE_ORG_PROXY_URLS: invalid proxy URL %q", route)
	}
	tr.Proxy = http.ProxyURL(u)
	return tr, nil
}

type archiveOrgProxyRoute struct {
	key string
	rt  http.RoundTripper
}

// archiveOrgProxyTransport adaptively stripes HTTP requests across multiple independent
// egress routes (direct + HTTP/SOCKS5 proxies) to bypass per-IP throttling on Archive.org.
// Dead or rate-limited routes enter cooldown and transparently fail over to healthy routes.
type archiveOrgProxyTransport struct {
	routes    []*archiveOrgProxyRoute
	routeKeys []string
	byKey     map[string]*archiveOrgProxyRoute
	selector  *mirrorSelector
}

func newArchiveOrgProxyTransport(routes []*archiveOrgProxyRoute, selector *mirrorSelector) *archiveOrgProxyTransport {
	if selector == nil {
		selector = newRouteSelector()
	}
	keys := make([]string, len(routes))
	byKey := make(map[string]*archiveOrgProxyRoute, len(routes))
	for i, r := range routes {
		keys[i] = r.key
		byKey[r.key] = r
	}
	return &archiveOrgProxyTransport{
		routes:    routes,
		routeKeys: keys,
		byKey:     byKey,
		selector:  selector,
	}
}

func (t *archiveOrgProxyTransport) RouteCount() int {
	if t == nil {
		return 1
	}
	return max(1, len(t.routes))
}

func (t *archiveOrgProxyTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if len(t.routes) == 0 {
		return nil, fmt.Errorf("ingest: archive.org proxy pool has no routes")
	}
	if len(t.routes) == 1 {
		return t.routes[0].rt.RoundTrip(req)
	}

	canRetry := req.Body == nil || req.GetBody != nil
	maxTries := 1
	if canRetry {
		maxTries = min(len(t.routes), 4)
	}
	tried := make(map[string]struct{}, maxTries)

	for attempt := 0; attempt < maxTries; attempt++ {
		if err := req.Context().Err(); err != nil {
			return nil, err
		}

		chosenKey, wait, release := t.selector.Select(t.routeKeys, tried)
		if wait > 0 {
			if !sleepContext(req.Context(), wait) {
				release()
				return nil, req.Context().Err()
			}
		}

		route := t.byKey[chosenKey]
		reqClone := req.Clone(req.Context())
		if attempt > 0 && req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				release()
				return nil, err
			}
			reqClone.Body = body
		}

		start := time.Now()
		resp, err := route.rt.RoundTrip(reqClone)
		if err != nil {
			if req.Context().Err() != nil {
				if elapsed := time.Since(start); elapsed >= 3*time.Second {
					t.selector.RecordSlowSample(chosenKey, 1, elapsed)
				}
				release()
				return nil, err
			}
			// Record cooldown BEFORE releasing in-flight count so concurrent callers never
			// immediately re-select the just-failed route in the gap between release and cooldown.
			t.selector.RecordFailure(chosenKey, 0, false)
			release()
			tried[chosenKey] = struct{}{}
			if attempt+1 < maxTries && t.selector.HasHealthyAlternate(t.routeKeys, chosenKey) {
				metrics.ArchiveOrgRouteEventsTotal.WithLabelValues("proxy", "failover").Inc()
				continue
			}
			return nil, err
		}

		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			retryAfter := parseRetryAfter(resp.Header.Get("Retry-After"), time.Now())
			isRL := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable
			t.selector.RecordFailure(chosenKey, retryAfter, isRL)
			tried[chosenKey] = struct{}{}
			if attempt+1 < maxTries && t.selector.HasHealthyAlternate(t.routeKeys, chosenKey) {
				metrics.ArchiveOrgRouteEventsTotal.WithLabelValues("proxy", "failover").Inc()
				_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32*1024))
				_ = resp.Body.Close()
				release()
				continue
			}
			release()
			return resp, nil
		}

		resp.Body = &proxyTrackedBody{
			ReadCloser: resp.Body,
			selector:   t.selector,
			routeKey:   chosenKey,
			routeKeys:  t.routeKeys,
			start:      start,
			lastCheck:  start,
			release:    release,
		}
		return resp, nil
	}

	return nil, fmt.Errorf("ingest: archive.org proxy pool exhausted attempts")
}

type proxyTrackedBody struct {
	io.ReadCloser
	selector  *mirrorSelector
	routeKey  string
	routeKeys []string
	start     time.Time
	lastCheck time.Time
	release   func()
	bytesRead atomic.Int64
	hadErr    atomic.Bool
	aborted   atomic.Bool
	closeOnce sync.Once
}

func (b *proxyTrackedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	var got int64
	if n > 0 {
		got = b.bytesRead.Add(int64(n))
	} else {
		got = b.bytesRead.Load()
	}
	if err != nil && err != io.EOF {
		b.hadErr.Store(true)
		return n, err
	}
	if err == nil && b.selector != nil && len(b.routeKeys) > 1 {
		now := time.Now()
		checkInterval := min(time.Second, max(25*time.Millisecond, b.selector.slowAbortMin/3))
		if now.Sub(b.lastCheck) >= checkInterval {
			b.lastCheck = now
			elapsed := now.Sub(b.start)
			if b.selector.ShouldAbortSlowTransfer(b.routeKey, b.routeKeys, got, elapsed) {
				b.aborted.Store(true)
				b.selector.RecordSlowSample(b.routeKey, got, elapsed)
				_ = b.Close()
				return n, errProxyTransferSlow
			}
		}
	}
	return n, err
}

func (b *proxyTrackedBody) Close() error {
	err := b.ReadCloser.Close()
	b.closeOnce.Do(func() {
		elapsed := time.Since(b.start)
		got := b.bytesRead.Load()
		// Record route health BEFORE releasing in-flight slot so concurrent callers
		// immediately observe updated throughput/cooldown state.
		if !b.aborted.Load() {
			if b.hadErr.Load() {
				if got == 0 {
					b.selector.RecordFailure(b.routeKey, 0, false)
				} else {
					b.selector.RecordSlowSample(b.routeKey, got, elapsed)
				}
			} else if got > 0 {
				b.selector.RecordSuccess(b.routeKey, got, elapsed)
			}
		}
		if b.release != nil {
			b.release()
		}
	})
	return err
}

// NewArchiveOrgHTTPClient constructs an HTTP client for Archive.org metadata and media
// downloads. proxiesRaw accepts an optional comma-separated list of "direct" and/or
// http/https/socks5/socks5h proxy URLs. Client.Timeout stays 0 so streaming segment and
// range-chunk transfers rely on per-request contexts and idle-read/header timeouts.
func NewArchiveOrgHTTPClient(proxiesRaw string) (*http.Client, error) {
	routes, err := ParseArchiveOrgProxyURLs(proxiesRaw)
	if err != nil {
		return nil, err
	}
	if len(routes) == 1 {
		tr, err := newSingleRouteTransport(routes[0])
		if err != nil {
			return nil, err
		}
		return &http.Client{Transport: tr}, nil
	}
	poolRoutes := make([]*archiveOrgProxyRoute, 0, len(routes))
	for _, r := range routes {
		tr, err := newSingleRouteTransport(r)
		if err != nil {
			return nil, err
		}
		poolRoutes = append(poolRoutes, &archiveOrgProxyRoute{
			key: r,
			rt:  tr,
		})
	}
	return &http.Client{
		Transport: newArchiveOrgProxyTransport(poolRoutes, newRouteSelector()),
	}, nil
}

// archiveOrgDownloadConcurrencyForClient scales per-VOD download concurrency with the number
// of configured egress routes (~2 sockets per IP) while keeping single-route behavior at 8.
func archiveOrgDownloadConcurrencyForClient(client *http.Client) int {
	if client != nil {
		if rc, ok := client.Transport.(interface{ RouteCount() int }); ok {
			if n := rc.RouteCount(); n > 1 {
				return min(max(archiveOrgDownloadConcurrency, n*2), archiveOrgMaxDownloadConcurrency)
			}
		}
	}
	return archiveOrgDownloadConcurrency
}

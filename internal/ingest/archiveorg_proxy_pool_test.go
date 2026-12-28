package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseArchiveOrgProxyURLs(t *testing.T) {
	got, err := ParseArchiveOrgProxyURLs("")
	if err != nil {
		t.Fatalf("empty failed: %v", err)
	}
	if !reflect.DeepEqual(got, []string{"direct"}) {
		t.Fatalf("empty = %v, want [direct]", got)
	}

	got, err = ParseArchiveOrgProxyURLs(" DIRECT , socks5://127.0.0.1:1080 , direct , socks5://127.0.0.1:10901 , socks5://127.0.0.1:1080 ")
	if err != nil {
		t.Fatalf("list failed: %v", err)
	}
	want := []string{"direct", "socks5://127.0.0.1:1080", "socks5://127.0.0.1:10901"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	summary := FormatArchiveOrgProxySummary([]string{"direct", "socks5://user:pass@127.0.0.1:1080"})
	wantSummary := []string{"direct", "socks5://127.0.0.1:1080"}
	if !reflect.DeepEqual(summary, wantSummary) {
		t.Fatalf("summary = %v, want %v", summary, wantSummary)
	}

	if _, err := ParseArchiveOrgProxyURLs("direct,ftp://127.0.0.1:21"); err == nil {
		t.Fatal("expected error for unsupported scheme")
	}
	if _, err := ParseArchiveOrgProxyURLs("socks5://"); err == nil {
		t.Fatal("expected error for missing host")
	}
}

func TestNewArchiveOrgHTTPClientMultiRouteScaling(t *testing.T) {
	c1, err := NewArchiveOrgHTTPClient("socks5://127.0.0.1:1080")
	if err != nil {
		t.Fatalf("single route failed: %v", err)
	}
	if got := archiveOrgDownloadConcurrencyForClient(c1); got != archiveOrgDownloadConcurrency {
		t.Fatalf("single-route concurrency = %d, want %d", got, archiveOrgDownloadConcurrency)
	}

	c6, err := NewArchiveOrgHTTPClient("direct,socks5://127.0.0.1:1080,socks5://127.0.0.1:10901,socks5://127.0.0.1:10902,socks5://127.0.0.1:10903,socks5://127.0.0.1:10904")
	if err != nil {
		t.Fatalf("6-route failed: %v", err)
	}
	if got := archiveOrgDownloadConcurrencyForClient(c6); got != 12 {
		t.Fatalf("6-route concurrency = %d, want 12", got)
	}

	var many []string
	many = append(many, "direct")
	for i := 0; i < 25; i++ {
		many = append(many, fmt.Sprintf("socks5://127.0.0.1:%d", 10900+i))
	}
	cMany, err := NewArchiveOrgHTTPClient(stringJoinComma(many))
	if err != nil {
		t.Fatalf("26-route failed: %v", err)
	}
	if got := archiveOrgDownloadConcurrencyForClient(cMany); got != archiveOrgMaxDownloadConcurrency {
		t.Fatalf("26-route concurrency = %d, want cap %d", got, archiveOrgMaxDownloadConcurrency)
	}
}

func stringJoinComma(items []string) string {
	var b bytes.Buffer
	for i, s := range items {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(s)
	}
	return b.String()
}

func TestArchiveOrgProxyTransportStripesAndFailsOverDeadAndRateLimitedRoutes(t *testing.T) {
	var (
		deadHits atomic.Int32
		rlHits   atomic.Int32
		ok1Hits  atomic.Int32
		ok2Hits  atomic.Int32
	)
	payload := bytes.Repeat([]byte("A"), 64*1024)

	routes := []*archiveOrgProxyRoute{
		{
			key: "socks5://127.0.0.1:10901",
			rt: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				deadHits.Add(1)
				return nil, errors.New("dial tcp 127.0.0.1:10901: connect: connection refused")
			}),
		},
		{
			key: "socks5://127.0.0.1:10902",
			rt: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				rlHits.Add(1)
				return &http.Response{
					StatusCode: http.StatusServiceUnavailable,
					Status:     "503 Service Unavailable",
					Header:     http.Header{"Retry-After": []string{"30"}},
					Body:       io.NopCloser(bytes.NewReader([]byte("busy"))),
					Request:    r,
				}, nil
			}),
		},
		{
			key: "socks5://127.0.0.1:10903",
			rt: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				ok1Hits.Add(1)
				time.Sleep(5 * time.Millisecond)
				return &http.Response{
					StatusCode: http.StatusOK,
					Status:     "200 OK",
					Header:     make(http.Header),
					Body:       io.NopCloser(bytes.NewReader(payload)),
					Request:    r,
				}, nil
			}),
		},
		{
			key: "direct",
			rt: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				ok2Hits.Add(1)
				time.Sleep(5 * time.Millisecond)
				return &http.Response{
					StatusCode: http.StatusOK,
					Status:     "200 OK",
					Header:     make(http.Header),
					Body:       io.NopCloser(bytes.NewReader(payload)),
					Request:    r,
				}, nil
			}),
		},
	}

	pool := newArchiveOrgProxyTransport(routes, newRouteSelector())
	client := &http.Client{Transport: pool}

	var wg sync.WaitGroup
	errCh := make(chan error, 16)
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://ia800904.us.archive.org/test.ts", nil)
			if err != nil {
				errCh <- err
				return
			}
			resp, err := client.Do(req)
			if err != nil {
				errCh <- err
				return
			}
			body, rErr := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if rErr != nil {
				errCh <- rErr
				return
			}
			if resp.StatusCode != http.StatusOK || len(body) != len(payload) {
				errCh <- fmt.Errorf("unexpected status=%d len=%d", resp.StatusCode, len(body))
			}
		}()
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent proxy pool request failed: %v", err)
	}

	if ok1Hits.Load() == 0 || ok2Hits.Load() == 0 {
		t.Fatalf("expected traffic striped across both healthy routes, got ok1=%d ok2=%d", ok1Hits.Load(), ok2Hits.Load())
	}
	if deadHits.Load() > 4 {
		t.Fatalf("dead route should enter cooldown quickly, got deadHits=%d", deadHits.Load())
	}
	if rlHits.Load() > 4 {
		t.Fatalf("503 rate-limited route should enter cooldown quickly, got rlHits=%d", rlHits.Load())
	}
}

func TestSingleFileIdleStallAbortsAndRetries(t *testing.T) {
	origIdle := singleFileChunkIdleTimeout
	singleFileChunkIdleTimeout = 120 * time.Millisecond
	t.Cleanup(func() { singleFileChunkIdleTimeout = origIdle })

	payload := bytes.Repeat([]byte("0123456789abcdef"), 4096) // 64 KiB
	var attempts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		var start, end int
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil {
			http.Error(w, "bad range", http.StatusBadRequest)
			return
		}
		chunk := payload[start : end+1]
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, len(payload)))
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(chunk)))
		w.WriteHeader(http.StatusPartialContent)

		// First request stalls mid-body after writing 1024 bytes; retry succeeds immediately.
		if attempts.Add(1) == 1 {
			_, _ = w.Write(chunk[:1024])
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			select {
			case <-r.Context().Done():
			case <-time.After(10 * time.Second):
			}
			return
		}
		_, _ = w.Write(chunk)
	}))
	defer srv.Close()

	dst := filepath.Join(t.TempDir(), "out.ts")
	start := time.Now()
	if err := downloadFileParallelWithSelector(
		context.Background(),
		srv.Client(),
		newMirrorSelector(),
		[]string{srv.URL + "/video.ts"},
		dst,
		2,
		1024,
		32*1024,
		nil,
	); err != nil {
		t.Fatalf("downloadFileParallelWithSelector failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 4*time.Second {
		t.Fatalf("expected fast idle-stall abort and retry (not 10s hang), took %s", elapsed)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("downloaded bytes mismatch: got %d bytes, want %d", len(got), len(payload))
	}
	if attempts.Load() < 3 {
		t.Fatalf("expected stalled first chunk to retry, total GET attempts=%d", attempts.Load())
	}
}

func TestRouteSelector_DeadProxyBacksOffToTenMinutes(t *testing.T) {
	now := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	sel := newRouteSelector()
	sel.nowFn = func() time.Time { return now }

	dead := "socks5://127.0.0.1:10815"
	fast := "socks5://127.0.0.1:10811"
	routes := []string{dead, fast}

	sel.RecordSuccess(fast, 4*1024*1024, 6*time.Second) // ~680 KB/s

	// Simulate 10 consecutive TCP resets on dead proxy -> cooldown must escalate to 10 minutes.
	for i := 0; i < 10; i++ {
		sel.RecordFailure(dead, 0, false)
	}
	sel.mu.Lock()
	cd := sel.hosts[dead].cooldownUntil.Sub(now)
	sel.mu.Unlock()
	if cd != proxyMaxCooldown {
		t.Fatalf("dead proxy cooldown after 10 failures = %s, want %s", cd, proxyMaxCooldown)
	}

	// Advancing 5 minutes must still skip dead proxy (not retry every 16s/60s!).
	now = now.Add(5 * time.Minute)
	chosen, _, release := sel.Select(routes, nil)
	release()
	if chosen != fast {
		t.Fatalf("expected fast route while dead proxy is in 10m cooldown, got %s", chosen)
	}

	// After 10m cooldown expires and dead proxy recovers with a real transfer, errors clear.
	now = now.Add(6 * time.Minute)
	sel.RecordSuccess(dead, 4*1024*1024, 6*time.Second)
	sel.mu.Lock()
	errs := sel.hosts[dead].consecErrors
	sel.mu.Unlock()
	if errs != 0 {
		t.Fatalf("expected consecErrors reset to 0 after recovery, got %d", errs)
	}
}

func TestRouteSelector_DegradedRouteBacksOffFromFinishAndAutoPromotes(t *testing.T) {
	now := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	sel := newRouteSelector()
	sel.nowFn = func() time.Time { return now }

	fast := "socks5://127.0.0.1:10811"
	slow := "socks5://127.0.0.1:10812"
	routes := []string{fast, slow}

	// Fast route: ~680 KB/s; slow route: ~65 KB/s (10x slower, takes 63s for 4 MiB).
	sel.RecordSuccess(fast, 4*1024*1024, 6*time.Second)
	chosen, _, rel := sel.Select(routes, nil)
	if chosen != slow {
		t.Fatalf("cold start expected slow route probe, got %s", chosen)
	}
	// Simulate 63-second slow transfer finishing at t=+63s.
	now = now.Add(63 * time.Second)
	sel.RecordSuccess(slow, 4*1024*1024, 63*time.Second)
	rel()

	// Immediately after finishing (t=+64s), even though lastStart was 64s ago (>60s),
	// lastFinish was only 1s ago so slow MUST NOT be re-probed immediately!
	now = now.Add(1 * time.Second)
	c1, _, r1 := sel.Select(routes, nil)
	r1()
	if c1 != fast {
		t.Fatalf("slow route was immediately re-probed right after finishing: got %s, want %s", c1, fast)
	}

	// After 1st reprobe interval (60s from lastFinish), slow gets probed once; staying slow
	// escalates consecDegraded -> next reprobe interval doubles to 2m.
	now = now.Add(61 * time.Second)
	c2, _, r2 := sel.Select(routes, nil)
	if c2 != slow {
		t.Fatalf("expected 1st degraded reprobe after 60s from finish, got %s", c2)
	}
	now = now.Add(63 * time.Second)
	sel.RecordSuccess(slow, 4*1024*1024, 63*time.Second)
	r2()

	// 90s after 2nd finish (< 2m escalated backoff) -> must stay on fast route!
	now = now.Add(90 * time.Second)
	c3, _, r3 := sel.Select(routes, nil)
	r3()
	if c3 != fast {
		t.Fatalf("expected 2m escalated backoff after 2nd degraded sample, got %s", c3)
	}

	// Tiny metadata JSON response (2 KB) on fast route must NOT poison its throughput EWMA!
	sel.RecordSuccess(fast, 2048, 2*time.Second)
	sel.mu.Lock()
	fastBps := sel.hosts[fast].ewmaBps
	sel.mu.Unlock()
	if fastBps < 500*1024 {
		t.Fatalf("tiny 2KB metadata response poisoned fast EWMA to %.0f B/s", fastBps)
	}

	// If slow route later recovers to 680 KB/s on reprobe, consecDegraded resets and it rejoins fast tier.
	now = now.Add(60 * time.Second) // total 150s > 2m
	c4, _, r4 := sel.Select(routes, nil)
	if c4 != slow {
		t.Fatalf("expected 2nd reprobe after 2m backoff, got %s", c4)
	}
	sel.RecordSuccess(slow, 4*1024*1024, 6*time.Second)
	sel.RecordSuccess(slow, 4*1024*1024, 6*time.Second)
	sel.RecordSuccess(slow, 4*1024*1024, 6*time.Second)
	r4()
	sel.mu.Lock()
	deg := sel.hosts[slow].consecDegraded
	sel.mu.Unlock()
	if deg != 0 {
		t.Fatalf("expected recovered route consecDegraded=0, got %d", deg)
	}
}

func TestArchiveOrgProxyTransport_AbortsSlowProxyMidStream(t *testing.T) {
	sel := newRouteSelector()
	sel.slowAbortMin = 80 * time.Millisecond
	sel.slowAbortMinSamples = 1
	sel.minThroughputBytes = 0

	fastKey := "socks5://127.0.0.1:10811"
	slowKey := "socks5://127.0.0.1:10812"
	// Seed fast route at 10 MB/s.
	sel.RecordSuccess(fastKey, 1024*1024, 100*time.Millisecond)

	// Slow route trickles 1 KB every 30ms (~33 KB/s << 25% of 10 MB/s).
	slowReader := func() io.ReadCloser {
		pr, pw := io.Pipe()
		go func() {
			defer pw.Close()
			buf := bytes.Repeat([]byte("S"), 1024)
			for i := 0; i < 40; i++ {
				if _, err := pw.Write(buf); err != nil {
					return
				}
				time.Sleep(30 * time.Millisecond)
			}
		}()
		return pr
	}

	routes := []*archiveOrgProxyRoute{
		{
			key: fastKey,
			rt: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("F"), 64*1024))),
					Request:    r,
				}, nil
			}),
		},
		{
			key: slowKey,
			rt: roundTripFunc(func(r *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       slowReader(),
					Request:    r,
				}, nil
			}),
		},
	}

	pool := newArchiveOrgProxyTransport(routes, sel)
	client := &http.Client{Transport: pool}

	// Cold-start request hits unmeasured slowKey and must abort mid-stream well before 1.2s!
	start := time.Now()
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://ia801804.us.archive.org/test.ts", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Do failed: %v", err)
	}
	_, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	elapsed := time.Since(start)
	if !errors.Is(readErr, errProxyTransferSlow) {
		t.Fatalf("expected errProxyTransferSlow abort, got err=%v (elapsed=%s)", readErr, elapsed)
	}
	if elapsed > 600*time.Millisecond {
		t.Fatalf("slow proxy abort took too long: %s", elapsed)
	}

	// Next request must immediately avoid slowKey and succeed on fastKey.
	req2, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://ia801804.us.archive.org/test.ts", nil)
	resp2, err := client.Do(req2)
	if err != nil {
		t.Fatalf("second Do failed: %v", err)
	}
	body2, err := io.ReadAll(resp2.Body)
	_ = resp2.Body.Close()
	if err != nil || len(body2) != 64*1024 || body2[0] != 'F' {
		t.Fatalf("expected fast route body after slow abort, got err=%v len=%d", err, len(body2))
	}
}

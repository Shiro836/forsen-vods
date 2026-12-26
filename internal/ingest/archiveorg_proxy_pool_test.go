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

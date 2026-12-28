package twitchtracker

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

type fakeChrome struct {
	mu            sync.Mutex
	pages         map[string]string
	statuses      map[string]int
	currentURL    string
	solved        bool
	navigateCalls int
	solveCalls    int
	evalCalls     int
	closeCalls    int
	navigateErr   error
	solveErr      error
	blockSolve    bool
	solveStarted  chan struct{}
	challengeURL  string
	challenged    map[string]bool
	closed        chan struct{}
	closeOnce     sync.Once
}

func newFakeChrome(pages map[string]string) *fakeChrome {
	return &fakeChrome{
		pages:      pages,
		statuses:   make(map[string]int),
		challenged: make(map[string]bool),
		closed:     make(chan struct{}),
	}
}

func (f *fakeChrome) Navigate(url string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.navigateCalls++
	f.currentURL = url
	f.solved = false
	return f.navigateErr
}

func (f *fakeChrome) SolveProgress(_ time.Duration, _ func(phase string, attempt int)) (string, error) {
	f.mu.Lock()
	f.solveCalls++
	solveErr := f.solveErr
	block := f.blockSolve
	started := f.solveStarted
	f.mu.Unlock()
	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if block {
		select {
		case <-f.closed:
			return "", errors.New("browser closed")
		case <-time.After(5 * time.Second):
			return "", errors.New("solve blocked")
		}
	}
	if solveErr != nil {
		return "", solveErr
	}
	f.mu.Lock()
	f.solved = true
	f.mu.Unlock()
	return "cleared", nil
}

func (f *fakeChrome) encodeFetch(targetURL string) (string, error) {
	if f.challengeURL == targetURL && !f.challenged[targetURL] {
		f.challenged[targetURL] = true
		raw, err := json.Marshal(browserFetchResult{
			Status: 403,
			Body:   "<html><head><script>window._cf_chl_opt = {};</script></head></html>",
		})
		return string(raw), err
	}
	status := f.statuses[targetURL]
	if status == 0 {
		status = 200
	}
	raw, err := json.Marshal(browserFetchResult{
		Status: status,
		Body:   f.pages[targetURL],
	})
	return string(raw), err
}

func (f *fakeChrome) EvalString(js string) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.evalCalls++
	if strings.HasPrefix(js, "fetch(location.href)") {
		return f.encodeFetch(f.currentURL)
	}
	const prefix = `fetch("`
	if strings.HasPrefix(js, prefix) {
		rest := strings.TrimPrefix(js, prefix)
		idx := strings.Index(rest, `")`)
		if idx >= 0 {
			return f.encodeFetch(rest[:idx])
		}
	}
	return "", errors.New("unexpected eval: " + js)
}

func (f *fakeChrome) Close() error {
	f.closeOnce.Do(func() {
		f.mu.Lock()
		f.closeCalls++
		f.mu.Unlock()
		close(f.closed)
	})
	return nil
}

func (f *fakeChrome) counts() (navigate, solve, eval, closed int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.navigateCalls, f.solveCalls, f.evalCalls, f.closeCalls
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestBrowserSourceFetchNavigatesSolvesAndReusesOrigin(t *testing.T) {
	const streamsURL = "https://tracker.test/forsen/streams"
	const streamPageURL = "https://tracker.test/forsen/streams/111"
	fake := newFakeChrome(map[string]string{
		streamsURL:    "<html>streams</html>",
		streamPageURL: "<html>stream</html>",
	})
	var cleanupCalls, launches atomic.Int32
	src := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: time.Second,
		IdleTimeout:  time.Hour,
		Logger:       quietLogger(),
	})
	src.starter = func(context.Context) (chromeBrowser, func() error, error) {
		launches.Add(1)
		return fake, func() error { cleanupCalls.Add(1); return nil }, nil
	}

	body, err := src.Fetch(context.Background(), streamsURL)
	if err != nil || body != "<html>streams</html>" {
		t.Fatalf("first Fetch = (%q, %v)", body, err)
	}
	body, err = src.Fetch(context.Background(), streamPageURL)
	if err != nil || body != "<html>stream</html>" {
		t.Fatalf("second Fetch = (%q, %v)", body, err)
	}
	navigate, solve, eval, closed := fake.counts()
	if launches.Load() != 1 || navigate != 1 || solve != 1 || eval != 2 || closed != 0 {
		t.Errorf("launches=%d navigate=%d solve=%d eval=%d closed=%d", launches.Load(), navigate, solve, eval, closed)
	}
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	navigate, solve, eval, closed = fake.counts()
	if closed != 1 || cleanupCalls.Load() != 1 {
		t.Errorf("after Close: closed=%d cleanup=%d", closed, cleanupCalls.Load())
	}
	if err := src.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	_, _, _, closed = fake.counts()
	if closed != 1 || cleanupCalls.Load() != 1 {
		t.Errorf("second Close should be a no-op: closed=%d cleanup=%d", closed, cleanupCalls.Load())
	}
	if _, err := src.Fetch(context.Background(), streamsURL); err == nil {
		t.Fatal("Fetch after Close should fail")
	}
}

func TestBrowserSourceFetchResolvesChallengeOnSameOrigin(t *testing.T) {
	const streamsURL = "https://tracker.test/forsen/streams"
	const streamPageURL = "https://tracker.test/forsen/streams/111"
	fake := newFakeChrome(map[string]string{
		streamsURL:    "<html>streams</html>",
		streamPageURL: "<html>stream</html>",
	})
	fake.challengeURL = streamPageURL
	src := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: time.Second,
		IdleTimeout:  time.Hour,
		Logger:       quietLogger(),
	})
	src.starter = func(context.Context) (chromeBrowser, func() error, error) {
		return fake, nil, nil
	}
	defer src.Close()

	if _, err := src.Fetch(context.Background(), streamsURL); err != nil {
		t.Fatalf("first Fetch: %v", err)
	}
	body, err := src.Fetch(context.Background(), streamPageURL)
	if err != nil || body != "<html>stream</html>" {
		t.Fatalf("challenged Fetch = (%q, %v)", body, err)
	}
	navigate, solve, _, _ := fake.counts()
	if navigate != 2 || solve != 2 {
		t.Errorf("navigate=%d solve=%d, want 2/2 after re-solve", navigate, solve)
	}
}

func TestBrowserSourceRelaunchesAfterFailure(t *testing.T) {
	const streamsURL = "https://tracker.test/forsen/streams"
	bad := newFakeChrome(map[string]string{streamsURL: "<html>streams</html>"})
	bad.navigateErr = errors.New("chrome crashed")
	good := newFakeChrome(map[string]string{streamsURL: "<html>streams</html>"})
	var launches atomic.Int32
	src := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: time.Second,
		IdleTimeout:  time.Hour,
		Logger:       quietLogger(),
	})
	src.starter = func(context.Context) (chromeBrowser, func() error, error) {
		if launches.Add(1) == 1 {
			return bad, nil, nil
		}
		return good, nil, nil
	}
	defer src.Close()

	body, err := src.Fetch(context.Background(), streamsURL)
	if err != nil || body != "<html>streams</html>" {
		t.Fatalf("Fetch = (%q, %v)", body, err)
	}
	if launches.Load() != 2 {
		t.Errorf("launches = %d, want 2", launches.Load())
	}
	select {
	case <-bad.closed:
	default:
		t.Error("failed browser was not closed before relaunch")
	}
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	select {
	case <-good.closed:
	default:
		t.Error("second browser was not closed")
	}
}

func TestBrowserSourceIdleTimeoutClosesAndRelaunches(t *testing.T) {
	const streamsURL = "https://tracker.test/forsen/streams"
	first := newFakeChrome(map[string]string{streamsURL: "<html>1</html>"})
	second := newFakeChrome(map[string]string{streamsURL: "<html>2</html>"})
	var launches, cleanups atomic.Int32
	src := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: time.Second,
		IdleTimeout:  25 * time.Millisecond,
		Logger:       quietLogger(),
	})
	src.starter = func(context.Context) (chromeBrowser, func() error, error) {
		if launches.Add(1) == 1 {
			return first, func() error { cleanups.Add(1); return nil }, nil
		}
		return second, func() error { cleanups.Add(1); return nil }, nil
	}
	defer src.Close()

	if _, err := src.Fetch(context.Background(), streamsURL); err != nil {
		t.Fatalf("Fetch: %v", err)
	}
	select {
	case <-first.closed:
	case <-time.After(2 * time.Second):
		t.Fatal("idle browser was not closed")
	}
	deadline := time.Now().Add(time.Second)
	for cleanups.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if cleanups.Load() != 1 {
		t.Errorf("cleanups = %d, want 1", cleanups.Load())
	}

	body, err := src.Fetch(context.Background(), streamsURL)
	if err != nil || body != "<html>2</html>" {
		t.Fatalf("second Fetch = (%q, %v)", body, err)
	}
	if launches.Load() != 2 {
		t.Errorf("launches = %d, want 2", launches.Load())
	}
}

func TestBrowserSourceContextCanceledBeforeFetch(t *testing.T) {
	src := NewBrowserSource(BrowserOptions{ProfileDir: t.TempDir(), Logger: quietLogger()})
	var launches atomic.Int32
	src.starter = func(context.Context) (chromeBrowser, func() error, error) {
		launches.Add(1)
		return newFakeChrome(nil), nil, nil
	}
	defer src.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := src.Fetch(ctx, "https://tracker.test/forsen/streams"); !errors.Is(err, context.Canceled) {
		t.Fatalf("Fetch error = %v, want context.Canceled", err)
	}
	if launches.Load() != 0 {
		t.Errorf("launches = %d, want 0", launches.Load())
	}
}

func TestBrowserSourceFetchCancelsBlockedSolve(t *testing.T) {
	const streamsURL = "https://tracker.test/forsen/streams"
	fake := newFakeChrome(map[string]string{streamsURL: "<html>streams</html>"})
	fake.blockSolve = true
	src := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: 30 * time.Second,
		IdleTimeout:  time.Hour,
		Logger:       quietLogger(),
	})
	src.starter = func(context.Context) (chromeBrowser, func() error, error) { return fake, nil, nil }
	defer src.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	started := time.Now()
	if _, err := src.Fetch(ctx, streamsURL); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Fetch error = %v, want context.DeadlineExceeded", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("cancellation took %s, want <2s", elapsed)
	}
	select {
	case <-fake.closed:
	default:
		t.Error("blocked browser was not closed on cancellation")
	}
}

func TestBrowserSourceConcurrentFetchSerialized(t *testing.T) {
	pages := make(map[string]string)
	urls := make([]string, 0, 12)
	for i := 0; i < 12; i++ {
		u := "https://tracker.test/forsen/streams/" + string(rune('a'+i))
		urls = append(urls, u)
		pages[u] = "<html>" + u + "</html>"
	}
	fake := newFakeChrome(pages)
	src := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: time.Second,
		IdleTimeout:  time.Hour,
		Logger:       quietLogger(),
	})
	src.starter = func(context.Context) (chromeBrowser, func() error, error) { return fake, nil, nil }
	defer src.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, len(urls))
	for _, u := range urls {
		wg.Add(1)
		go func(target string) {
			defer wg.Done()
			body, err := src.Fetch(context.Background(), target)
			if err != nil {
				errCh <- err
				return
			}
			if body != "<html>"+target+"</html>" {
				errCh <- errors.New("unexpected body for " + target)
			}
		}(u)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Errorf("concurrent Fetch: %v", err)
	}
	navigate, _, eval, _ := fake.counts()
	if navigate != 1 {
		t.Errorf("navigate calls = %d, want 1 (origin reused)", navigate)
	}
	if eval != len(urls) {
		t.Errorf("eval calls = %d, want %d", eval, len(urls))
	}
}

func TestLooksLikeChallenge(t *testing.T) {
	if !looksLikeChallenge(`<script>window._cf_chl_opt = {cType:'managed'}</script>`) {
		t.Error("expected _cf_chl_opt page to be detected as challenge")
	}
	if !looksLikeChallenge(`<link href="/cdn-cgi/challenge-platform/h/g/orchestrate/chl_page/v1">`) {
		t.Error("expected orchestrate page to be detected as challenge")
	}
	if looksLikeChallenge(`<html><script src="/cdn-cgi/challenge-platform/scripts/jsd/main.js"></script></html>`) {
		t.Error("cleared page with jsd script must not be treated as challenge")
	}
}

func TestWriteChromeWrapper(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "wrapper.sh")
	if err := writeChromeWrapper(path, "/usr/bin/chromium", ":99"); err != nil {
		t.Fatalf("writeChromeWrapper: %v", err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat wrapper: %v", err)
	}
	if info.Mode().Perm()&0o100 == 0 {
		t.Errorf("wrapper mode = %v, want executable", info.Mode().Perm())
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read wrapper: %v", err)
	}
	script := string(data)
	for _, want := range []string{
		"#!/bin/sh\n",
		"export DISPLAY=':99'\n",
		"exec '/usr/bin/chromium'",
		"--disk-cache-size=1",
		`"$@"`,
	} {
		if !strings.Contains(script, want) {
			t.Errorf("wrapper missing %q:\n%s", want, script)
		}
	}
	if err := writeChromeWrapper(path, "/usr/bin/chromium", ""); err != nil {
		t.Fatalf("writeChromeWrapper without display: %v", err)
	}
	data, err = os.ReadFile(path)
	if err != nil {
		t.Fatalf("read wrapper: %v", err)
	}
	if strings.Contains(string(data), "DISPLAY=") {
		t.Errorf("wrapper without display should not export DISPLAY:\n%s", data)
	}
}

func TestResolveChromeBinaryMissingConfiguredPath(t *testing.T) {
	if _, err := resolveChromeBinary(filepath.Join(t.TempDir(), "does-not-exist")); err == nil {
		t.Fatal("expected error for missing configured Chrome binary")
	}
}

func TestStartXvfb(t *testing.T) {
	if _, err := exec.LookPath("Xvfb"); err != nil {
		t.Skip("Xvfb not installed")
	}
	server, err := startXvfb(context.Background())
	if err != nil {
		t.Fatalf("startXvfb: %v", err)
	}
	if !strings.HasPrefix(server.display, ":") {
		t.Errorf("display = %q, want :N", server.display)
	}
	if err := server.close(); err != nil {
		t.Fatalf("xvfb close: %v", err)
	}
}

func TestBrowserSourceHTTPStatusDoesNotRelaunch(t *testing.T) {
	const streamsURL = "https://tracker.test/forsen/streams"
	const missingURL = "https://tracker.test/forsen/streams/404"
	fake := newFakeChrome(map[string]string{
		streamsURL: "<html>streams</html>",
		missingURL: "<html>Not Found</html>",
	})
	fake.statuses[missingURL] = 404
	var launches atomic.Int32
	src := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: time.Second,
		IdleTimeout:  time.Hour,
		Logger:       quietLogger(),
	})
	src.starter = func(context.Context) (chromeBrowser, func() error, error) {
		launches.Add(1)
		return fake, nil, nil
	}
	defer src.Close()

	if _, err := src.Fetch(context.Background(), streamsURL); err != nil {
		t.Fatalf("first Fetch: %v", err)
	}
	_, err := src.Fetch(context.Background(), missingURL)
	if err == nil || !strings.Contains(err.Error(), "http status 404") {
		t.Fatalf("Fetch 404 err = %v, want http status 404", err)
	}
	if launches.Load() != 1 {
		t.Errorf("launches = %d, want 1 (HTTP 404 should not relaunch Chrome)", launches.Load())
	}
}

func TestBrowserSourceCloseUnblocksInFlightFetchAndRemovesProfile(t *testing.T) {
	const streamsURL = "https://tracker.test/forsen/streams"
	profileDir := filepath.Join(t.TempDir(), "proc-test")
	if err := os.MkdirAll(profileDir, 0o700); err != nil {
		t.Fatalf("mkdir profile: %v", err)
	}
	fake := newFakeChrome(map[string]string{streamsURL: "<html>streams</html>"})
	fake.blockSolve = true
	fake.solveStarted = make(chan struct{}, 1)
	src := NewBrowserSource(BrowserOptions{
		ProfileDir:           profileDir,
		RemoveProfileOnClose: true,
		SolveTimeout:         30 * time.Second,
		IdleTimeout:          time.Hour,
		Logger:               quietLogger(),
	})
	src.starter = func(context.Context) (chromeBrowser, func() error, error) {
		return fake, nil, nil
	}

	fetchErrCh := make(chan error, 1)
	go func() {
		_, err := src.Fetch(context.Background(), streamsURL)
		fetchErrCh <- err
	}()

	select {
	case <-fake.solveStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SolveProgress to start")
	}

	started := time.Now()
	if err := src.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 2*time.Second {
		t.Errorf("Close took %s while Fetch was blocked, want <2s", elapsed)
	}
	select {
	case err := <-fetchErrCh:
		if err == nil || !strings.Contains(err.Error(), "closed") {
			t.Errorf("in-flight Fetch err = %v, want closed error", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight Fetch did not exit after Close")
	}
	if _, err := os.Stat(profileDir); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("expected profile dir %q to be removed on Close, stat err=%v", profileDir, err)
	}
}

func counterVal(t *testing.T, c interface{ Write(*dto.Metric) error }) float64 {
	t.Helper()
	var pb dto.Metric
	if err := c.Write(&pb); err != nil {
		t.Fatalf("write counter: %v", err)
	}
	return pb.GetCounter().GetValue()
}

func TestTwitchTrackerMetricsRecorded(t *testing.T) {
	const streamsURL = "https://tracker.test/forsen/streams"
	const streamURL = "https://tracker.test/forsen/streams/12345"

	beforeCFOK := counterVal(t, metrics.TwitchTrackerRequestsTotal.WithLabelValues("cf_solve", "ok"))
	beforeCFErr := counterVal(t, metrics.TwitchTrackerRequestsTotal.WithLabelValues("cf_solve", "error"))
	beforeListOK := counterVal(t, metrics.TwitchTrackerRequestsTotal.WithLabelValues("streams_list", "ok"))
	beforePageErr := counterVal(t, metrics.TwitchTrackerRequestsTotal.WithLabelValues("stream_page", "error"))

	// Browser cf_solve ok
	fakeOK := newFakeChrome(map[string]string{streamsURL: "<html>ok</html>"})
	srcOK := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: time.Second,
		IdleTimeout:  time.Hour,
		Logger:       quietLogger(),
	})
	srcOK.starter = func(context.Context) (chromeBrowser, func() error, error) { return fakeOK, nil, nil }
	if _, err := srcOK.Fetch(context.Background(), streamsURL); err != nil {
		t.Fatalf("Fetch ok: %v", err)
	}
	_ = srcOK.Close()

	// Browser cf_solve error (solveErr causes relaunch, so 2 error attempts)
	fakeErr := newFakeChrome(nil)
	fakeErr.solveErr = errors.New("cf failed")
	srcErr := NewBrowserSource(BrowserOptions{
		ProfileDir:   t.TempDir(),
		SolveTimeout: time.Second,
		IdleTimeout:  time.Hour,
		Logger:       quietLogger(),
	})
	srcErr.starter = func(context.Context) (chromeBrowser, func() error, error) { return fakeErr, nil, nil }
	if _, err := srcErr.Fetch(context.Background(), streamsURL); err == nil {
		t.Fatal("expected error when solveErr is set")
	}
	_ = srcErr.Close()

	if got := counterVal(t, metrics.TwitchTrackerRequestsTotal.WithLabelValues("cf_solve", "ok")); got != beforeCFOK+1 {
		t.Errorf("cf_solve ok = %v, want %v", got, beforeCFOK+1)
	}
	if got := counterVal(t, metrics.TwitchTrackerRequestsTotal.WithLabelValues("cf_solve", "error")); got != beforeCFErr+2 {
		t.Errorf("cf_solve error = %v, want %v", got, beforeCFErr+2)
	}

	// Fetcher streams_list ok + stream_page error
	streamsHTML := buildECSHTML([]string{"heatmap", "complicator"}, map[string]string{
		"heatmap":     `[]`,
		"complicator": `{"2026-01-01 12:00":{"id":"12345","games":[{"id":509658,"name":"Just Chatting"}]}}`,
	})
	page := &metricFakePageSource{
		pages: map[string]string{
			streamsURL: streamsHTML,
		},
		errs: map[string]error{
			streamURL: errors.New("timeout"),
		},
	}
	fetcher := NewFetcher(page, WithBaseURL("https://tracker.test"), WithRequestDelay(0))
	_, _ = fetcher.FetchChaptersForArchive(context.Background(), "forsen", time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC), 3600_000, "test")

	if got := counterVal(t, metrics.TwitchTrackerRequestsTotal.WithLabelValues("streams_list", "ok")); got != beforeListOK+1 {
		t.Errorf("streams_list ok = %v, want %v", got, beforeListOK+1)
	}
	if got := counterVal(t, metrics.TwitchTrackerRequestsTotal.WithLabelValues("stream_page", "error")); got != beforePageErr+1 {
		t.Errorf("stream_page error = %v, want %v", got, beforePageErr+1)
	}
}

type metricFakePageSource struct {
	pages map[string]string
	errs  map[string]error
}

func (f *metricFakePageSource) Fetch(_ context.Context, rawURL string) (string, error) {
	if err, ok := f.errs[rawURL]; ok {
		return "", err
	}
	if body, ok := f.pages[rawURL]; ok {
		return body, nil
	}
	return "", errors.New("not found: " + rawURL)
}

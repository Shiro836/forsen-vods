package twitchtracker

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/SP42K/cfbrowse"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	defaultSolveTimeout  = 90 * time.Second
	defaultIdleTimeout   = 5 * time.Minute
	chromeLaunchAttempts = 2
	chromeWrapperName    = "chrome-wrapper.sh"
)

// chromeBrowser is the minimal cfbrowse surface BrowserSource needs; tests substitute a fake.
type chromeBrowser interface {
	Navigate(url string) error
	SolveProgress(limit time.Duration, onStep func(phase string, attempt int)) (string, error)
	EvalString(js string) (string, error)
	Close() error
}

type browserHandle struct {
	chrome chromeBrowser
	once   sync.Once
	err    error
}

func (h *browserHandle) Close() error {
	if h == nil {
		return nil
	}
	h.once.Do(func() {
		h.err = h.chrome.Close()
	})
	return h.err
}

type browserStarter func(ctx context.Context) (chromeBrowser, func() error, error)

type browserFetchResult struct {
	Status int    `json:"status"`
	Body   string `json:"body"`
}

type httpStatusError struct {
	status int
}

func (e httpStatusError) Error() string {
	return fmt.Sprintf("http status %d", e.status)
}

// BrowserOptions configures a cfbrowse-backed PageSource.
type BrowserOptions struct {
	ChromeBin            string
	ProfileDir           string
	RemoveProfileOnClose bool
	SolveTimeout         time.Duration
	IdleTimeout          time.Duration
	Logger               *slog.Logger
}

// BrowserSource fetches TwitchTracker HTML through a headed Chrome process driven
// by cfbrowse. Cloudflare rejects headless Chrome on TwitchTracker, so on Linux
// hosts without DISPLAY it starts a private Xvfb server (auto-selecting a free
// display via -displayfd) and points Chrome at it. Requests are serialized, a
// dead Chrome is relaunched once per fetch, and idle Chrome/Xvfb instances are
// shut down automatically.
type BrowserSource struct {
	opts        BrowserOptions
	starter     browserStarter
	now         func() time.Time
	logger      *slog.Logger
	closeCtx    context.Context
	closeCancel context.CancelFunc

	mu            sync.Mutex
	handle        *browserHandle
	cleanup       func() error
	currentOrigin string
	closed        bool
	idleTimer     *time.Timer
	idleGen       uint64
	lastUsed      time.Time
}

var _ PageSource = (*BrowserSource)(nil)

// NewBrowserSource constructs a lazy BrowserSource; Chrome starts on the first Fetch.
func NewBrowserSource(opts BrowserOptions) *BrowserSource {
	if strings.TrimSpace(opts.ProfileDir) == "" {
		opts.ProfileDir = filepath.Join(os.TempDir(), "forsen-vods-twitchtracker")
	}
	if opts.SolveTimeout <= 0 {
		opts.SolveTimeout = defaultSolveTimeout
	}
	if opts.IdleTimeout <= 0 {
		opts.IdleTimeout = defaultIdleTimeout
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	s := &BrowserSource{
		opts:        opts,
		now:         time.Now,
		logger:      logger,
		closeCtx:    closeCtx,
		closeCancel: closeCancel,
	}
	s.starter = s.startBrowser
	return s
}

func launchCFBrowse(opts BrowserOptions, execPath string) (chromeBrowser, error) {
	return cfbrowse.Launch(cfbrowse.Options{
		UserDataDir: opts.ProfileDir,
		Headless:    false,
		ExecPath:    execPath,
	})
}

// Fetch loads rawURL past Cloudflare and returns the raw HTML response body.
func (s *BrowserSource) Fetch(ctx context.Context, rawURL string) (string, error) {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return "", fmt.Errorf("twitchtracker: invalid url %q", rawURL)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}

	fetchCtx, cancel := context.WithCancel(ctx)
	stopClose := context.AfterFunc(s.closeCtx, cancel)
	defer func() {
		stopClose()
		cancel()
	}()

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.closeCtx.Err() != nil {
		return "", errors.New("twitchtracker: browser source is closed")
	}

	origin := u.Scheme + "://" + u.Host
	var lastErr error
	for attempt := 0; attempt < chromeLaunchAttempts; attempt++ {
		if err := fetchCtx.Err(); err != nil {
			if s.closeCtx.Err() != nil && ctx.Err() == nil {
				return "", errors.New("twitchtracker: browser source is closed")
			}
			return "", ctx.Err()
		}
		if err := s.ensureBrowserLocked(fetchCtx); err != nil {
			if s.closeCtx.Err() != nil && ctx.Err() == nil {
				return "", errors.New("twitchtracker: browser source is closed")
			}
			return "", err
		}
		handle := s.handle
		stopCancel := context.AfterFunc(fetchCtx, func() {
			_ = handle.Close()
		})
		raw, fetchErr := s.fetchOnceLocked(fetchCtx, rawURL, origin)
		stopCancel()
		if fetchErr == nil && fetchCtx.Err() == nil {
			s.touchIdleLocked()
			return raw, nil
		}
		if fetchErr == nil {
			fetchErr = fetchCtx.Err()
		}
		lastErr = fetchErr
		if fetchCtx.Err() != nil {
			_ = s.closeLocked()
			if s.closeCtx.Err() != nil && ctx.Err() == nil {
				return "", errors.New("twitchtracker: browser source is closed")
			}
			return "", ctx.Err()
		}
		var statusErr httpStatusError
		if errors.As(fetchErr, &statusErr) {
			s.touchIdleLocked()
			return "", fmt.Errorf("twitchtracker: fetch %s: %w", rawURL, fetchErr)
		}
		if attempt+1 < chromeLaunchAttempts {
			s.logger.Warn("twitchtracker: browser fetch failed; relaunching Chrome",
				"url", rawURL,
				"err", fetchErr,
			)
		}
		if closeErr := s.closeLocked(); closeErr != nil {
			s.logger.Warn("twitchtracker: reset browser after failed fetch", "url", rawURL, "err", closeErr)
		}
	}
	return "", fmt.Errorf("twitchtracker: fetch %s: %w", rawURL, lastErr)
}

// Close terminates Chrome and any private Xvfb process, canceling any in-flight
// Fetch immediately so shutdown does not stall behind a long solve timeout.
func (s *BrowserSource) Close() error {
	s.closeCancel()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	err := s.closeLocked()
	if s.opts.RemoveProfileOnClose && strings.TrimSpace(s.opts.ProfileDir) != "" {
		if rmErr := os.RemoveAll(s.opts.ProfileDir); rmErr != nil && err == nil {
			err = fmt.Errorf("twitchtracker: remove chrome profile dir: %w", rmErr)
		}
	}
	return err
}

func (s *BrowserSource) fetchOnceLocked(ctx context.Context, rawURL, origin string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var res browserFetchResult
	var err error
	if s.currentOrigin != origin {
		res, err = s.navigateAndReadLocked(ctx, rawURL, origin)
	} else {
		res, err = s.fetchCurrentOriginLocked(rawURL)
		if err == nil && (looksLikeChallenge(res.Body) || res.Status == 403) {
			s.logger.Debug("twitchtracker: cf_clearance rejected; re-solving challenge", "url", rawURL, "status", res.Status)
			res, err = s.navigateAndReadLocked(ctx, rawURL, origin)
		}
	}
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	switch {
	case looksLikeChallenge(res.Body):
		return "", errors.New("still receiving Cloudflare challenge page")
	case res.Status >= 400:
		return "", httpStatusError{status: res.Status}
	case strings.TrimSpace(res.Body) == "":
		return "", errors.New("empty response body")
	default:
		return res.Body, nil
	}
}

func (s *BrowserSource) ensureBrowserLocked(ctx context.Context) error {
	if s.handle != nil {
		return nil
	}
	browser, cleanup, err := s.starter(ctx)
	if err != nil {
		return err
	}
	s.handle = &browserHandle{chrome: browser}
	s.cleanup = cleanup
	return nil
}

func (s *BrowserSource) startBrowser(ctx context.Context) (chromeBrowser, func() error, error) {
	if err := os.MkdirAll(s.opts.ProfileDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("twitchtracker: create chrome profile dir: %w", err)
	}
	chromePath, err := resolveChromeBinary(s.opts.ChromeBin)
	if err != nil {
		return nil, nil, err
	}
	execPath, cleanup, err := s.prepareChromeExec(ctx, chromePath)
	if err != nil {
		return nil, nil, err
	}
	browser, err := launchCFBrowse(s.opts, execPath)
	if err != nil {
		if cleanup != nil {
			_ = cleanup()
		}
		return nil, nil, fmt.Errorf("twitchtracker: launch Chrome: %w", err)
	}
	s.logger.Debug("twitchtracker: launched Chrome", "exec", chromePath, "profile", s.opts.ProfileDir)
	return browser, cleanup, nil
}

func (s *BrowserSource) prepareChromeExec(ctx context.Context, chromePath string) (string, func() error, error) {
	if runtime.GOOS != "linux" {
		return chromePath, nil, nil
	}

	var display string
	var xvfb *xvfbServer
	if strings.TrimSpace(os.Getenv("DISPLAY")) == "" {
		server, err := startXvfb(ctx)
		if err != nil {
			return "", nil, fmt.Errorf("twitchtracker: start Xvfb for Chrome (headless Chrome is rejected by Cloudflare): %w", err)
		}
		xvfb = server
		display = server.display
	}

	wrapperPath := filepath.Join(s.opts.ProfileDir, chromeWrapperName)
	if err := writeChromeWrapper(wrapperPath, chromePath, display); err != nil {
		if xvfb != nil {
			_ = xvfb.close()
		}
		return "", nil, err
	}
	var cleanup func() error
	if xvfb != nil {
		cleanup = xvfb.close
	}
	return wrapperPath, cleanup, nil
}

func (s *BrowserSource) navigateAndReadLocked(ctx context.Context, rawURL, origin string) (browserFetchResult, error) {
	if err := ctx.Err(); err != nil {
		return browserFetchResult{}, err
	}
	solveStart := time.Now()
	if err := s.handle.chrome.Navigate(rawURL); err != nil {
		metrics.TwitchTrackerRequestDurationSeconds.WithLabelValues("cf_solve").Observe(time.Since(solveStart).Seconds())
		metrics.TwitchTrackerRequestsTotal.WithLabelValues("cf_solve", "error").Inc()
		return browserFetchResult{}, fmt.Errorf("navigate: %w", err)
	}
	if _, err := s.handle.chrome.SolveProgress(s.opts.SolveTimeout, nil); err != nil {
		metrics.TwitchTrackerRequestDurationSeconds.WithLabelValues("cf_solve").Observe(time.Since(solveStart).Seconds())
		metrics.TwitchTrackerRequestsTotal.WithLabelValues("cf_solve", "error").Inc()
		return browserFetchResult{}, fmt.Errorf("solve Cloudflare challenge: %w", err)
	}
	metrics.TwitchTrackerRequestDurationSeconds.WithLabelValues("cf_solve").Observe(time.Since(solveStart).Seconds())
	metrics.TwitchTrackerRequestsTotal.WithLabelValues("cf_solve", "ok").Inc()
	s.currentOrigin = origin
	if err := ctx.Err(); err != nil {
		return browserFetchResult{}, err
	}
	raw, err := s.handle.chrome.EvalString(`fetch(location.href).then(async r=>JSON.stringify({status:r.status,body:await r.text()}))`)
	if err != nil {
		return browserFetchResult{}, fmt.Errorf("read page source: %w", err)
	}
	return decodeFetchEvalResult(raw)
}

func (s *BrowserSource) fetchCurrentOriginLocked(rawURL string) (browserFetchResult, error) {
	target, err := json.Marshal(rawURL)
	if err != nil {
		return browserFetchResult{}, err
	}
	raw, err := s.handle.chrome.EvalString(fmt.Sprintf(`fetch(%s).then(async r=>JSON.stringify({status:r.status,body:await r.text()}))`, target))
	if err != nil {
		return browserFetchResult{}, fmt.Errorf("fetch page source: %w", err)
	}
	return decodeFetchEvalResult(raw)
}

func decodeFetchEvalResult(raw string) (browserFetchResult, error) {
	var res browserFetchResult
	if err := json.Unmarshal([]byte(raw), &res); err != nil {
		return browserFetchResult{}, fmt.Errorf("decode fetch response: %w", err)
	}
	return res, nil
}

func (s *BrowserSource) touchIdleLocked() {
	s.lastUsed = s.now()
	s.idleGen++
	gen := s.idleGen
	if s.idleTimer != nil {
		s.idleTimer.Stop()
	}
	s.idleTimer = time.AfterFunc(s.opts.IdleTimeout, func() {
		s.maybeCloseIdle(gen)
	})
}

func (s *BrowserSource) maybeCloseIdle(gen uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.handle == nil || s.idleGen != gen {
		return
	}
	s.idleTimer = nil
	remaining := s.opts.IdleTimeout - s.now().Sub(s.lastUsed)
	if remaining > 0 {
		s.idleGen++
		nextGen := s.idleGen
		s.idleTimer = time.AfterFunc(remaining, func() {
			s.maybeCloseIdle(nextGen)
		})
		return
	}
	if err := s.closeLocked(); err != nil {
		s.logger.Warn("twitchtracker: close idle browser failed", "err", err)
	}
}

func (s *BrowserSource) closeLocked() error {
	s.idleGen++
	if s.idleTimer != nil {
		s.idleTimer.Stop()
		s.idleTimer = nil
	}
	var firstErr error
	if s.handle != nil {
		if err := s.handle.Close(); err != nil {
			firstErr = fmt.Errorf("twitchtracker: close Chrome: %w", err)
		}
		s.handle = nil
	}
	if s.cleanup != nil {
		if err := s.cleanup(); err != nil && firstErr == nil {
			firstErr = fmt.Errorf("twitchtracker: stop Xvfb: %w", err)
		}
		s.cleanup = nil
	}
	s.currentOrigin = ""
	return firstErr
}

func looksLikeChallenge(rawHTML string) bool {
	return strings.Contains(rawHTML, "window._cf_chl_opt") ||
		strings.Contains(rawHTML, "__cf_chl_tk=") ||
		strings.Contains(rawHTML, "/cdn-cgi/challenge-platform/h/")
}

func resolveChromeBinary(configured string) (string, error) {
	if bin := strings.TrimSpace(configured); bin != "" {
		resolved, err := exec.LookPath(bin)
		if err != nil {
			return "", fmt.Errorf("twitchtracker: configured Chrome binary %q not found: %w", bin, err)
		}
		return resolved, nil
	}
	for _, candidate := range []string{"google-chrome-stable", "google-chrome", "chromium", "chromium-browser"} {
		if resolved, err := exec.LookPath(candidate); err == nil {
			return resolved, nil
		}
	}
	return "", errors.New("twitchtracker: no Chrome/Chromium binary found (set TWITCHTRACKER_CHROME_BIN)")
}

type xvfbServer struct {
	cmd     *exec.Cmd
	display string
}

func startXvfb(ctx context.Context) (*xvfbServer, error) {
	xvfbPath, err := exec.LookPath("Xvfb")
	if err != nil {
		return nil, fmt.Errorf("Xvfb not found in PATH: %w", err)
	}
	readPipe, writePipe, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create displayfd pipe: %w", err)
	}
	var closeReadOnce sync.Once
	closeRead := func() {
		closeReadOnce.Do(func() {
			_ = readPipe.Close()
		})
	}
	defer closeRead()

	cmd := exec.Command(xvfbPath, "-displayfd", "3", "-screen", "0", "1280x800x24", "-nolisten", "tcp")
	setXvfbDeathSignal(cmd)
	cmd.ExtraFiles = []*os.File{writePipe}
	cmd.Stdout = io.Discard
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		_ = writePipe.Close()
		return nil, err
	}
	_ = writePipe.Close()

	displayCh := make(chan string, 1)
	go func() {
		scanner := bufio.NewScanner(readPipe)
		if scanner.Scan() {
			displayCh <- strings.TrimSpace(scanner.Text())
		} else {
			displayCh <- ""
		}
	}()

	var displayNum string
	timer := time.NewTimer(5 * time.Second)
	defer timer.Stop()
	select {
	case displayNum = <-displayCh:
	case <-ctx.Done():
		closeRead()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		<-displayCh
		return nil, ctx.Err()
	case <-timer.C:
		closeRead()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		<-displayCh
		return nil, errors.New("timed out waiting for Xvfb displayfd")
	}
	num, parseErr := strconv.Atoi(displayNum)
	if parseErr != nil || num < 0 {
		closeRead()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, fmt.Errorf("Xvfb reported invalid display %q: %s", displayNum, strings.TrimSpace(stderr.String()))
	}
	return &xvfbServer{cmd: cmd, display: ":" + displayNum}, nil
}

func (x *xvfbServer) close() error {
	if x == nil || x.cmd == nil || x.cmd.Process == nil {
		return nil
	}
	if err := x.cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
		_ = x.cmd.Process.Kill()
	}
	done := make(chan struct{})
	go func() {
		_ = x.cmd.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-time.After(2 * time.Second):
		_ = x.cmd.Process.Kill()
		<-done
		return nil
	}
}

func writeChromeWrapper(path, chromePath, display string) error {
	var b strings.Builder
	b.WriteString("#!/bin/sh\n")
	if strings.TrimSpace(display) != "" {
		fmt.Fprintf(&b, "export DISPLAY=%s\n", shellQuote(display))
	}
	flags := []string{"--disk-cache-size=1", "--media-cache-size=1"}
	if os.Geteuid() == 0 {
		flags = append(flags, "--no-sandbox")
	}
	fmt.Fprintf(&b, "exec %s", shellQuote(chromePath))
	for _, flag := range flags {
		fmt.Fprintf(&b, " %s", flag)
	}
	b.WriteString(" \"$@\"\n")
	if err := os.WriteFile(path, []byte(b.String()), 0o700); err != nil {
		return fmt.Errorf("twitchtracker: write chrome wrapper: %w", err)
	}
	return nil
}

func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

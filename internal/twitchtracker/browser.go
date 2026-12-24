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

type browserStarter func() (chromeBrowser, func() error, error)

// BrowserOptions configures a cfbrowse-backed PageSource.
type BrowserOptions struct {
	ChromeBin    string
	ProfileDir   string
	SolveTimeout time.Duration
	IdleTimeout  time.Duration
	Logger       *slog.Logger
}

// BrowserSource fetches TwitchTracker HTML through a headed Chrome process driven
// by cfbrowse. Cloudflare rejects headless Chrome on TwitchTracker, so on Linux
// hosts without DISPLAY it starts a private Xvfb server (auto-selecting a free
// display via -displayfd) and points Chrome at it. Requests are serialized, a
// dead Chrome is relaunched once per fetch, and idle Chrome/Xvfb instances are
// shut down automatically.
type BrowserSource struct {
	opts    BrowserOptions
	starter browserStarter
	now     func() time.Time
	logger  *slog.Logger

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
	s := &BrowserSource{
		opts:   opts,
		now:    time.Now,
		logger: logger,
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

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return "", errors.New("twitchtracker: browser source is closed")
	}

	origin := u.Scheme + "://" + u.Host
	var lastErr error
	for attempt := 0; attempt < chromeLaunchAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		if err := s.ensureBrowserLocked(); err != nil {
			return "", err
		}
		handle := s.handle
		stopCancel := context.AfterFunc(ctx, func() {
			_ = handle.Close()
		})
		raw, fetchErr := s.fetchOnceLocked(ctx, rawURL, origin)
		stopCancel()
		if fetchErr == nil && ctx.Err() == nil {
			s.touchIdleLocked()
			return raw, nil
		}
		if fetchErr == nil {
			fetchErr = ctx.Err()
		}
		lastErr = fetchErr
		if err := ctx.Err(); err != nil {
			_ = s.closeLocked()
			return "", err
		}
		if attempt+1 < chromeLaunchAttempts {
			s.logger.Warn("twitchtracker: browser fetch failed; relaunching Chrome",
				"url", rawURL,
				"err", fetchErr,
			)
		}
		if closeErr := s.closeLocked(); closeErr != nil {
			s.logger.Warn("twitchtracker: reset browser after failed fetch", "err", closeErr)
		}
	}
	return "", fmt.Errorf("twitchtracker: fetch %s: %w", rawURL, lastErr)
}

// Close terminates Chrome and any private Xvfb process. It is idempotent and
// waits for an in-flight Fetch to finish.
func (s *BrowserSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.closeLocked()
}

func (s *BrowserSource) fetchOnceLocked(ctx context.Context, rawURL, origin string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	var raw string
	var err error
	if s.currentOrigin != origin {
		raw, err = s.navigateAndReadLocked(ctx, rawURL, origin)
	} else {
		raw, err = s.fetchCurrentOriginLocked(rawURL)
		if err == nil && looksLikeChallenge(raw) {
			s.logger.Debug("twitchtracker: cf_clearance rejected; re-solving challenge", "url", rawURL)
			raw, err = s.navigateAndReadLocked(ctx, rawURL, origin)
		}
	}
	if err != nil {
		return "", err
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	switch {
	case looksLikeChallenge(raw):
		return "", errors.New("still receiving Cloudflare challenge page")
	case strings.TrimSpace(raw) == "":
		return "", errors.New("empty response body")
	default:
		return raw, nil
	}
}

func (s *BrowserSource) ensureBrowserLocked() error {
	if s.handle != nil {
		return nil
	}
	browser, cleanup, err := s.starter()
	if err != nil {
		return err
	}
	s.handle = &browserHandle{chrome: browser}
	s.cleanup = cleanup
	return nil
}

func (s *BrowserSource) startBrowser() (chromeBrowser, func() error, error) {
	if err := os.MkdirAll(s.opts.ProfileDir, 0o700); err != nil {
		return nil, nil, fmt.Errorf("twitchtracker: create chrome profile dir: %w", err)
	}
	chromePath, err := resolveChromeBinary(s.opts.ChromeBin)
	if err != nil {
		return nil, nil, err
	}
	execPath, cleanup, err := s.prepareChromeExec(chromePath)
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

func (s *BrowserSource) prepareChromeExec(chromePath string) (string, func() error, error) {
	if runtime.GOOS != "linux" {
		return chromePath, nil, nil
	}

	var display string
	var xvfb *xvfbServer
	if strings.TrimSpace(os.Getenv("DISPLAY")) == "" {
		server, err := startXvfb()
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

func (s *BrowserSource) navigateAndReadLocked(ctx context.Context, rawURL, origin string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := s.handle.chrome.Navigate(rawURL); err != nil {
		return "", fmt.Errorf("navigate: %w", err)
	}
	if _, err := s.handle.chrome.SolveProgress(s.opts.SolveTimeout, nil); err != nil {
		return "", fmt.Errorf("solve Cloudflare challenge: %w", err)
	}
	s.currentOrigin = origin
	if err := ctx.Err(); err != nil {
		return "", err
	}
	raw, err := s.handle.chrome.EvalString(`fetch(location.href).then(r=>r.text())`)
	if err != nil {
		return "", fmt.Errorf("read page source: %w", err)
	}
	return raw, nil
}

func (s *BrowserSource) fetchCurrentOriginLocked(rawURL string) (string, error) {
	target, err := json.Marshal(rawURL)
	if err != nil {
		return "", err
	}
	raw, err := s.handle.chrome.EvalString(fmt.Sprintf(`fetch(%s).then(r=>r.text())`, target))
	if err != nil {
		return "", fmt.Errorf("fetch page source: %w", err)
	}
	return raw, nil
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

func startXvfb() (*xvfbServer, error) {
	xvfbPath, err := exec.LookPath("Xvfb")
	if err != nil {
		return nil, fmt.Errorf("Xvfb not found in PATH: %w", err)
	}
	readPipe, writePipe, err := os.Pipe()
	if err != nil {
		return nil, fmt.Errorf("create displayfd pipe: %w", err)
	}
	defer readPipe.Close()

	cmd := exec.Command(xvfbPath, "-displayfd", "3", "-screen", "0", "1280x800x24", "-nolisten", "tcp")
	cmd.ExtraFiles = []*os.File{writePipe}
	cmd.Stdout = io.Discard
	var stderr strings.Builder
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		writePipe.Close()
		return nil, err
	}
	writePipe.Close()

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
	select {
	case displayNum = <-displayCh:
	case <-time.After(5 * time.Second):
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, errors.New("timed out waiting for Xvfb displayfd")
	}
	num, parseErr := strconv.Atoi(displayNum)
	if parseErr != nil || num < 0 {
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

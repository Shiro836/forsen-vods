package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/ingest"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
	"github.com/Shiro836/forsen-vods/internal/twitchtracker"
)

func newLogger(levelStr string) *slog.Logger {
	var level slog.Level
	switch strings.ToLower(strings.TrimSpace(levelStr)) {
	case "debug":
		level = slog.LevelDebug
	case "warn", "warning":
		level = slog.LevelWarn
	case "error":
		level = slog.LevelError
	default:
		level = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stderr, &slog.HandlerOptions{
		Level: level,
	}))
}

func signalContext() (context.Context, context.CancelFunc) {
	return signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
}

func newTwitchHTTPClient(proxyRaw string) (*http.Client, error) {
	transport := &http.Transport{
		DialContext: (&net.Dialer{
			Timeout:   15 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		ForceAttemptHTTP2:     true,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	if p := strings.TrimSpace(proxyRaw); p != "" {
		u, err := url.Parse(p)
		if err != nil {
			return nil, fmt.Errorf("parse TWITCH_PROXY_URL: %w", err)
		}
		transport.Proxy = http.ProxyURL(u)
	}
	return &http.Client{
		Transport: transport,
		Timeout:   45 * time.Second,
	}, nil
}

func newArchiveOrgHTTPClient(cmdName string, cfg config.Config, logger *slog.Logger) (*http.Client, error) {
	client, err := ingest.NewArchiveOrgHTTPClient(cfg.ArchiveOrgProxyURLs)
	if err != nil {
		return nil, fmt.Errorf("%s: init archive.org http client: %w", cmdName, err)
	}
	if routes, parseErr := ingest.ParseArchiveOrgProxyURLs(cfg.ArchiveOrgProxyURLs); parseErr == nil && logger != nil {
		if len(routes) > 1 || (len(routes) == 1 && routes[0] != "direct") {
			logger.Info("archive.org http client configured routes",
				"route_count", len(routes),
				"routes", ingest.FormatArchiveOrgProxySummary(routes),
			)
		}
	}
	return client, nil
}

func openDBAndStorage(ctx context.Context, cmdName string, cfg config.Config, ensureBucket bool) (*db.Store, *storage.Client, error) {
	store, err := db.Open(ctx, cfg.DatabaseURL, cfg.DBMinConns, cfg.DBMaxConns)
	if err != nil {
		return nil, nil, fmt.Errorf("%s: open database: %w", cmdName, err)
	}

	minioClient, err := storage.New(cfg)
	if err != nil {
		store.Close()
		return nil, nil, fmt.Errorf("%s: init minio: %w", cmdName, err)
	}
	if ensureBucket {
		if err := minioClient.EnsureBucket(ctx); err != nil {
			store.Close()
			return nil, nil, fmt.Errorf("%s: ensure minio bucket: %w", cmdName, err)
		}
	}
	return store, minioClient, nil
}

func newTwitchClients(cmdName string, cfg config.Config, assertTurboAdFree bool) (*http.Client, *twitch.HelixClient, *twitch.GQLClient, error) {
	twitchHTTP, err := newTwitchHTTPClient(cfg.TwitchProxyURL)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%s: init twitch http client: %w", cmdName, err)
	}

	helixClient, err := twitch.NewHelixClient(twitch.HelixConfig{
		ClientID:     cfg.TwitchClientID,
		ClientSecret: cfg.TwitchClientSecret,
		HTTPClient:   twitchHTTP,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%s: init twitch helix client: %w", cmdName, err)
	}

	gqlClient, err := twitch.NewGQLClient(twitch.GQLConfig{
		ClientID:          cfg.TwitchGQLClientID,
		TurboOAuthToken:   cfg.TwitchTurboOAuthToken,
		AssertTurboAdFree: assertTurboAdFree,
		HTTPClient:        twitchHTTP,
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("%s: init twitch gql client: %w", cmdName, err)
	}

	return twitchHTTP, helixClient, gqlClient, nil
}

func newTwitchTrackerFetcher(cfg config.Config, logger *slog.Logger) *twitchtracker.Fetcher {
	if !cfg.TwitchTrackerEnabled {
		return nil
	}
	baseDir := filepath.Join(cfg.TmpDir, "twitchtracker")
	if strings.TrimSpace(cfg.TmpDir) == "" {
		baseDir = filepath.Join(os.TempDir(), "forsen-vods-twitchtracker")
	}
	profileDir := filepath.Join(baseDir, fmt.Sprintf("proc-%d", os.Getpid()))
	if logger == nil {
		logger = slog.Default()
	}
	src := twitchtracker.NewBrowserSource(twitchtracker.BrowserOptions{
		ChromeBin:            cfg.TwitchTrackerChromeBin,
		ProfileDir:           profileDir,
		RemoveProfileOnClose: true,
		SolveTimeout:         cfg.TwitchTrackerConfig.SolveTimeout(),
		Logger:               logger.With("component", "twitchtracker_browser"),
	})
	return twitchtracker.NewFetcher(src)
}

func attachTwitchTracker(cfg config.Config, logger *slog.Logger, deps *ingest.ManagerDeps) (func(), bool) {
	fetcher := newTwitchTrackerFetcher(cfg, logger)
	if fetcher == nil {
		return func() {}, false
	}
	deps.ChapterFetcher = fetcher
	return func() {
		if err := fetcher.Close(); err != nil {
			logger.Warn("twitchtracker: close fetcher failed", "err", err)
		}
	}, true
}

func parseCSVInts(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		n, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("invalid integer %q", p)
		}
		out = append(out, n)
	}
	if len(out) == 0 {
		return nil, errors.New("expected at least one integer")
	}
	return out, nil
}

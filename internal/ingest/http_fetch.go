package ingest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"
)

// httpStatusError represents a non-2xx HTTP response returned when fetching HLS playlists or segments.
type httpStatusError struct {
	URL        string
	StatusCode int
	Status     string
}

func (e *httpStatusError) Error() string {
	return fmt.Sprintf("ingest: http %d (%s) for %s", e.StatusCode, e.Status, e.URL)
}

func newIngestHTTPClient() *http.Client {
	transport := &http.Transport{
		Proxy:                 http.ProxyFromEnvironment,
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   10 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
		ForceAttemptHTTP2:     true,
	}
	return &http.Client{Transport: transport}
}

func fetchPlaylist(ctx context.Context, client *http.Client, targetURL string) (string, int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return "", 0, fmt.Errorf("ingest: build playlist request: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.apple.mpegurl, application/x-mpegurl, text/plain, */*")

	resp, err := client.Do(req)
	if err != nil {
		return "", 0, fmt.Errorf("ingest: fetch playlist: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 32*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", resp.StatusCode, &httpStatusError{
			URL:        targetURL,
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
		}
	}

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxPlaylistBytes+1))
	if err != nil {
		return "", resp.StatusCode, fmt.Errorf("ingest: read playlist body: %w", err)
	}
	if len(raw) > maxPlaylistBytes {
		return "", resp.StatusCode, fmt.Errorf("ingest: playlist exceeded %d bytes safety cap", maxPlaylistBytes)
	}
	return string(raw), resp.StatusCode, nil
}

func downloadSegmentWithRetry(ctx context.Context, client *http.Client, segURL string, maxBytes int64, maxAttempts int) ([]byte, error) {
	return downloadSegmentWithAttemptTimeout(ctx, client, segURL, maxBytes, maxAttempts, 0)
}

func downloadSegmentWithAttemptTimeout(ctx context.Context, client *http.Client, segURL string, maxBytes int64, maxAttempts int, attemptTimeout time.Duration) ([]byte, error) {
	return downloadSegmentFromMirrors(ctx, client, []string{segURL}, maxBytes, maxAttempts, attemptTimeout)
}

func downloadSegmentFromMirrors(ctx context.Context, client *http.Client, urls []string, maxBytes int64, maxAttempts int, attemptTimeout time.Duration) ([]byte, error) {
	var mirrors []string
	for _, u := range urls {
		if u != "" {
			mirrors = append(mirrors, u)
		}
	}
	if len(mirrors) == 0 {
		return nil, errors.New("ingest: empty segment URL list")
	}
	if maxAttempts < 1 {
		maxAttempts = 1
	}
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		targetURL := mirrors[attempt%len(mirrors)]
		attemptCtx := ctx
		var cancel context.CancelFunc
		if attemptTimeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, attemptTimeout)
		}
		data, err := downloadSegmentOnce(attemptCtx, client, targetURL, maxBytes)
		if cancel != nil {
			cancel()
		}
		if err == nil {
			return data, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var statusErr *httpStatusError
		if errors.As(err, &statusErr) && (statusErr.StatusCode == http.StatusForbidden || statusErr.StatusCode == http.StatusUnauthorized) {
			return nil, err
		}
		if attempt+1 < maxAttempts {
			wait := segmentRetryBaseWait << min(attempt, 4)
			if !sleepContext(ctx, wait) {
				return nil, ctx.Err()
			}
		}
	}
	return nil, lastErr
}

func downloadSegmentOnce(ctx context.Context, client *http.Client, segURL string, maxBytes int64) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, segURL, nil)
	if err != nil {
		return nil, fmt.Errorf("ingest: build segment request: %w", err)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("ingest: download segment: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64*1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, &httpStatusError{
			URL:        segURL,
			StatusCode: resp.StatusCode,
			Status:     resp.Status,
		}
	}
	if resp.ContentLength > maxBytes {
		return nil, fmt.Errorf("ingest: segment Content-Length %d exceeds safety cap %d", resp.ContentLength, maxBytes)
	}

	var buf bytes.Buffer
	if resp.ContentLength > 0 && resp.ContentLength <= maxBytes {
		buf.Grow(int(resp.ContentLength))
	}
	n, err := io.Copy(&buf, io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("ingest: read segment body: %w", err)
	}
	if n > maxBytes {
		return nil, fmt.Errorf("ingest: segment body exceeded safety cap %d bytes", maxBytes)
	}
	if n == 0 {
		return nil, errors.New("ingest: downloaded empty segment")
	}
	return buf.Bytes(), nil
}

// inFlightSegmentContext returns a context that allows normalTimeout while parent is active,
// and if parent is cancelled mid-transfer, grants up to shutdownGrace so the single in-flight
// segment finishes cleanly before shutdown checkpointing.
func inFlightSegmentContext(parent context.Context, normalTimeout, shutdownGrace time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(context.Background(), normalTimeout)
	stop := make(chan struct{})
	go func() {
		select {
		case <-stop:
			return
		case <-ctx.Done():
			return
		case <-parent.Done():
			timer := time.NewTimer(shutdownGrace)
			defer timer.Stop()
			select {
			case <-timer.C:
				cancel()
			case <-stop:
			case <-ctx.Done():
			}
		}
	}()
	var stopOnce sync.Once
	return ctx, func() {
		stopOnce.Do(func() {
			close(stop)
			cancel()
		})
	}
}

func sleepContext(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func h264PlaylistKey(archiveID uuid.UUID) string {
	return fmt.Sprintf("archives/%s/h264/playlist.m3u8", archiveID.String())
}

func h264SegmentIndexKey(archiveID uuid.UUID) string {
	return fmt.Sprintf("archives/%s/h264/segments.json", archiveID.String())
}

func h264SegmentKey(archiveID uuid.UUID, seq int) string {
	return fmt.Sprintf("archives/%s/h264/seg_%06d.ts", archiveID.String(), seq)
}

func sanitizeFPS(fps float64) float64 {
	if fps <= 0 || math.IsNaN(fps) || math.IsInf(fps, 0) || fps >= 1000 {
		return defaultSourceFPS
	}
	return math.Round(fps*1000) / 1000
}

func derefString(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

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
	RetryAfter time.Duration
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
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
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
	return downloadSegmentFromMirrorsAdaptive(ctx, client, nil, urls, maxBytes, maxAttempts, attemptTimeout)
}

// downloadSegmentFromMirrorsAdaptive downloads a segment across mirror URLs using an
// adaptive per-host throughput selector, hedged backup requests for slow primaries,
// and Retry-After aware cooldowns so slow/throttled storage nodes don't stall downloads.
func downloadSegmentFromMirrorsAdaptive(
	ctx context.Context,
	client *http.Client,
	selector *mirrorSelector,
	urls []string,
	maxBytes int64,
	maxAttempts int,
	attemptTimeout time.Duration,
) ([]byte, error) {
	mirrors := make([]string, 0, len(urls))
	seen := make(map[string]struct{}, len(urls))
	for _, u := range urls {
		if u == "" {
			continue
		}
		if _, dup := seen[u]; dup {
			continue
		}
		seen[u] = struct{}{}
		mirrors = append(mirrors, u)
	}
	if len(mirrors) == 0 {
		return nil, errors.New("ingest: empty segment URL list")
	}
	if maxAttempts < 1 {
		maxAttempts = 1
	}

	tried := make(map[string]struct{}, len(mirrors))
	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		var (
			targetURL string
			wait      time.Duration
			release   func()
		)
		if selector != nil {
			targetURL, wait, release = selector.Select(mirrors, tried)
		} else {
			targetURL = mirrors[attempt%len(mirrors)]
			release = func() {}
		}

		if wait > 0 {
			if !sleepContext(ctx, wait) {
				release()
				return nil, ctx.Err()
			}
		}

		data, err := fetchSegmentWithOptionalHedge(ctx, client, selector, targetURL, mirrors, maxBytes, attemptTimeout, release)
		if err == nil {
			return data, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		var statusErr *httpStatusError
		if errors.As(err, &statusErr) {
			if statusErr.StatusCode == http.StatusForbidden || statusErr.StatusCode == http.StatusUnauthorized {
				return nil, err
			}
			isRateLimit := statusErr.StatusCode == http.StatusTooManyRequests || statusErr.StatusCode == http.StatusServiceUnavailable
			if selector != nil {
				selector.RecordFailure(targetURL, statusErr.RetryAfter, isRateLimit)
			}
		} else if selector != nil {
			selector.RecordFailure(targetURL, 0, false)
		}

		tried[targetURL] = struct{}{}
		if len(tried) >= len(mirrors) {
			clear(tried)
		}

		if attempt+1 < maxAttempts {
			// If a healthy alternate mirror is available, fail over immediately without sleeping.
			if selector != nil && len(mirrors) > 1 && selector.HasHealthyAlternate(mirrors, targetURL) {
				continue
			}
			backoff := segmentRetryBaseWait << min(attempt, 4)
			if errors.As(err, &statusErr) && statusErr.RetryAfter > backoff {
				backoff = statusErr.RetryAfter
			}
			if !sleepContext(ctx, backoff) {
				return nil, ctx.Err()
			}
		}
	}
	return nil, lastErr
}

func fetchSegmentWithOptionalHedge(
	ctx context.Context,
	client *http.Client,
	selector *mirrorSelector,
	primaryURL string,
	mirrors []string,
	maxBytes int64,
	attemptTimeout time.Duration,
	releasePrimary func(),
) ([]byte, error) {
	hedgeDelay, backupURL, canHedge := time.Duration(0), "", false
	if selector != nil && len(mirrors) > 1 {
		hedgeDelay, backupURL, canHedge = selector.HedgeCandidate(primaryURL, mirrors)
	}

	if !canHedge {
		defer releasePrimary()
		attemptCtx := ctx
		var cancel context.CancelFunc
		if attemptTimeout > 0 {
			attemptCtx, cancel = context.WithTimeout(ctx, attemptTimeout)
			defer cancel()
		}
		start := time.Now()
		data, err := downloadSegmentOnce(attemptCtx, client, primaryURL, maxBytes)
		if err == nil && selector != nil {
			selector.RecordSuccess(primaryURL, int64(len(data)), time.Since(start))
		}
		return data, err
	}

	type fetchRes struct {
		url      string
		data     []byte
		err      error
		dur      time.Duration
		isBackup bool
	}

	baseCtx := ctx
	var cancelBase context.CancelFunc
	if attemptTimeout > 0 {
		baseCtx, cancelBase = context.WithTimeout(ctx, attemptTimeout)
		defer cancelBase()
	}

	pCtx, cancelPrimary := context.WithCancel(baseCtx)
	defer cancelPrimary()

	resCh := make(chan fetchRes, 2)
	go func() {
		defer releasePrimary()
		start := time.Now()
		data, err := downloadSegmentOnce(pCtx, client, primaryURL, maxBytes)
		resCh <- fetchRes{url: primaryURL, data: data, err: err, dur: time.Since(start)}
	}()

	timer := time.NewTimer(hedgeDelay)
	defer timer.Stop()

	select {
	case res := <-resCh:
		if res.err == nil {
			selector.RecordSuccess(res.url, int64(len(res.data)), res.dur)
		}
		return res.data, res.err
	case <-timer.C:
	}

	// Primary exceeded hedgeDelay: race a backup request on the healthy alternate mirror.
	bCtx, cancelBackup := context.WithCancel(baseCtx)
	defer cancelBackup()
	releaseBackup := selector.Acquire(backupURL)
	go func() {
		defer releaseBackup()
		start := time.Now()
		data, err := downloadSegmentOnce(bCtx, client, backupURL, maxBytes)
		resCh <- fetchRes{url: backupURL, data: data, err: err, dur: time.Since(start), isBackup: true}
	}()

	first := <-resCh
	if first.err == nil {
		if first.isBackup {
			cancelPrimary()
			// Record slowness on the primary that lost the hedge race so future traffic avoids it.
			selector.RecordSlowSample(primaryURL, 1, hedgeDelay+first.dur)
		} else {
			cancelBackup()
		}
		selector.RecordSuccess(first.url, int64(len(first.data)), first.dur)
		// Drain the cancelled loser goroutine so connections/contexts close deterministically.
		<-resCh
		return first.data, nil
	}

	// First finisher failed: record its failure if backup, and wait for the sibling.
	if first.isBackup {
		var se *httpStatusError
		if errors.As(first.err, &se) {
			selector.RecordFailure(first.url, se.RetryAfter, se.StatusCode == http.StatusTooManyRequests || se.StatusCode == http.StatusServiceUnavailable)
		} else {
			selector.RecordFailure(first.url, 0, false)
		}
	}

	second := <-resCh
	if second.err == nil {
		selector.RecordSuccess(second.url, int64(len(second.data)), second.dur)
		if second.isBackup {
			selector.RecordSlowSample(primaryURL, 1, hedgeDelay+second.dur)
		}
		return second.data, nil
	}
	if !first.isBackup {
		return nil, first.err
	}
	return nil, second.err
}

var segmentReadIdleTimeout = 30 * time.Second

func downloadSegmentOnce(ctx context.Context, client *http.Client, segURL string, maxBytes int64) ([]byte, error) {
	reqCtx, cancelReq := context.WithCancel(ctx)
	defer cancelReq()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, segURL, nil)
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
			RetryAfter: parseRetryAfter(resp.Header.Get("Retry-After"), time.Now()),
		}
	}
	if resp.ContentLength > maxBytes {
		return nil, fmt.Errorf("ingest: segment Content-Length %d exceeds safety cap %d", resp.ContentLength, maxBytes)
	}

	var buf bytes.Buffer
	if resp.ContentLength > 0 && resp.ContentLength <= maxBytes {
		buf.Grow(int(resp.ContentLength))
	}
	idle := segmentReadIdleTimeout
	var idleTimer *time.Timer
	if idle > 0 {
		idleTimer = time.AfterFunc(idle, cancelReq)
		defer idleTimer.Stop()
	}
	tmp := make([]byte, 64*1024)
	var total int64
	for {
		n, rErr := resp.Body.Read(tmp)
		if n > 0 {
			if idleTimer != nil {
				idleTimer.Reset(idle)
			}
			total += int64(n)
			if total > maxBytes {
				return nil, fmt.Errorf("ingest: segment body exceeded safety cap %d bytes", maxBytes)
			}
			buf.Write(tmp[:n])
		}
		if rErr != nil {
			if rErr == io.EOF {
				break
			}
			return nil, fmt.Errorf("ingest: read segment body: %w", rErr)
		}
	}
	if total == 0 {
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

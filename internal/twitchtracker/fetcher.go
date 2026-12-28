package twitchtracker

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	defaultBaseURL      = "https://twitchtracker.com"
	defaultCacheTTL     = 10 * time.Minute
	defaultRequestDelay = 300 * time.Millisecond

	streamStartSkewTolerance = 2 * time.Minute
	streamLookbackLimit      = 16 * time.Hour
	maxCandidateStreams      = 5
)

// PageSource fetches raw HTML for a TwitchTracker URL, solving Cloudflare challenges.
type PageSource interface {
	Fetch(ctx context.Context, rawURL string) (string, error)
}

// Fetcher resolves game chapters for an archive from TwitchTracker stream pages.
type Fetcher struct {
	baseURL      string
	page         PageSource
	cacheTTL     time.Duration
	requestDelay time.Duration
	now          func() time.Time

	mu             sync.Mutex
	streamsChannel string
	streamsFetched time.Time
	streams        []StreamRef
}

// Option configures a Fetcher.
type Option func(*Fetcher)

// WithBaseURL overrides the TwitchTracker origin (used by tests).
func WithBaseURL(raw string) Option {
	return func(f *Fetcher) {
		if trimmed := strings.TrimRight(strings.TrimSpace(raw), "/"); trimmed != "" {
			f.baseURL = trimmed
		}
	}
}

// WithCacheTTL overrides how long a decoded streams list is reused.
func WithCacheTTL(d time.Duration) Option {
	return func(f *Fetcher) {
		if d > 0 {
			f.cacheTTL = d
		}
	}
}

// WithRequestDelay overrides the polite pause between stream page fetches.
func WithRequestDelay(d time.Duration) Option {
	return func(f *Fetcher) {
		if d >= 0 {
			f.requestDelay = d
		}
	}
}

// WithClock overrides the clock used for cache expiry.
func WithClock(now func() time.Time) Option {
	return func(f *Fetcher) {
		if now != nil {
			f.now = now
		}
	}
}

// NewFetcher constructs a Fetcher backed by page.
func NewFetcher(page PageSource, opts ...Option) *Fetcher {
	f := &Fetcher{
		baseURL:      defaultBaseURL,
		page:         page,
		cacheTTL:     defaultCacheTTL,
		requestDelay: defaultRequestDelay,
		now:          time.Now,
	}
	for _, opt := range opts {
		opt(f)
	}
	return f
}

// FetchChaptersForArchive resolves chapters for an archive starting at archiveStartedAt.
func (f *Fetcher) FetchChaptersForArchive(
	ctx context.Context,
	channelLogin string,
	archiveStartedAt time.Time,
	durationMS int64,
	defaultTitle string,
) ([]Chapter, error) {
	if f == nil || f.page == nil {
		return nil, errors.New("twitchtracker: page source is required")
	}
	channel := strings.ToLower(strings.TrimSpace(channelLogin))
	if channel == "" {
		return nil, errors.New("twitchtracker: channel login is required")
	}
	if archiveStartedAt.IsZero() {
		return nil, errors.New("twitchtracker: archive start time is required")
	}
	if durationMS <= 0 {
		return nil, errors.New("twitchtracker: archive duration must be positive")
	}

	results, err := f.streamsForChannel(ctx, channel)
	if err != nil {
		return nil, err
	}
	candidates := candidateStreams(results, archiveStartedAt)
	if len(candidates) == 0 {
		return nil, fmt.Errorf("twitchtracker: no stream found near %s for %s",
			archiveStartedAt.UTC().Format(time.RFC3339), channel)
	}

	var firstErr error
	for i, ref := range candidates {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if i > 0 {
			if err := sleepContext(ctx, f.requestDelay); err != nil {
				return nil, err
			}
		}
		streamURL := f.baseURL + "/" + url.PathEscape(channel) + "/streams/" + url.PathEscape(ref.ID)
		reqStart := time.Now()
		rawHTML, err := f.page.Fetch(ctx, streamURL)
		metrics.TwitchTrackerRequestDurationSeconds.WithLabelValues("stream_page").Observe(time.Since(reqStart).Seconds())
		if err != nil {
			metrics.TwitchTrackerRequestsTotal.WithLabelValues("stream_page", "error").Inc()
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if firstErr == nil {
				firstErr = fmt.Errorf("stream %s: %w", ref.ID, err)
			}
			continue
		}
		metrics.TwitchTrackerRequestsTotal.WithLabelValues("stream_page", "ok").Inc()
		page, err := ParseStreamPage(rawHTML)
		if err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("stream %s: %w", ref.ID, err)
			}
			continue
		}
		if !archiveWithinStream(page, archiveStartedAt) {
			if firstErr == nil {
				firstErr = fmt.Errorf("twitchtracker: archive start %s is outside stream %s window",
					archiveStartedAt.UTC().Format(time.RFC3339), ref.ID)
			}
			continue
		}
		chapters := BuildChapters(page, archiveStartedAt, durationMS, defaultTitle)
		if len(chapters) == 0 {
			if firstErr == nil {
				firstErr = fmt.Errorf("twitchtracker: stream %s has no game chapters", ref.ID)
			}
			continue
		}
		return chapters, nil
	}
	if firstErr != nil {
		return nil, firstErr
	}
	return nil, fmt.Errorf("twitchtracker: no chapters found for %s", archiveStartedAt.UTC().Format(time.RFC3339))
}

// Close releases the underlying page source when it owns closable resources.
func (f *Fetcher) Close() error {
	if f == nil || f.page == nil {
		return nil
	}
	closer, ok := f.page.(interface{ Close() error })
	if !ok {
		return nil
	}
	return closer.Close()
}

func (f *Fetcher) streamsForChannel(ctx context.Context, channel string) ([]StreamRef, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.streamsChannel == channel && f.streams != nil && f.now().Sub(f.streamsFetched) < f.cacheTTL {
		return f.streams, nil
	}

	rawURL := f.baseURL + "/" + url.PathEscape(channel) + "/streams"
	reqStart := time.Now()
	rawHTML, err := f.page.Fetch(ctx, rawURL)
	metrics.TwitchTrackerRequestDurationSeconds.WithLabelValues("streams_list").Observe(time.Since(reqStart).Seconds())
	if err != nil {
		metrics.TwitchTrackerRequestsTotal.WithLabelValues("streams_list", "error").Inc()
		return nil, fmt.Errorf("fetch streams list for %s: %w", channel, err)
	}
	metrics.TwitchTrackerRequestsTotal.WithLabelValues("streams_list", "ok").Inc()
	streams, err := ParseStreamsList(rawHTML)
	if err != nil {
		return nil, fmt.Errorf("parse streams list for %s: %w", channel, err)
	}
	f.streamsChannel = channel
	f.streams = streams
	f.streamsFetched = f.now()
	return streams, nil
}

func candidateStreams(streams []StreamRef, archiveStartedAt time.Time) []StreamRef {
	archiveStart := archiveStartedAt.UTC()
	cutoff := archiveStart.Add(streamStartSkewTolerance)
	matches := make([]StreamRef, 0, 4)
	for _, stream := range streams {
		if stream.StartedAt.After(cutoff) {
			continue
		}
		if archiveStart.Sub(stream.StartedAt) > streamLookbackLimit {
			continue
		}
		matches = append(matches, stream)
	}
	sort.SliceStable(matches, func(i, j int) bool {
		if matches[i].StartedAt.Equal(matches[j].StartedAt) {
			return matches[i].ID > matches[j].ID
		}
		return matches[i].StartedAt.After(matches[j].StartedAt)
	})
	if len(matches) > maxCandidateStreams {
		matches = matches[:maxCandidateStreams]
	}
	return matches
}

func archiveWithinStream(page *StreamPage, archiveStartedAt time.Time) bool {
	if page == nil {
		return false
	}
	archiveStart := archiveStartedAt.UTC()
	if !page.StartedAt.IsZero() && archiveStart.Before(page.StartedAt.Add(-streamStartSkewTolerance)) {
		return false
	}
	if !page.FinishedAt.IsZero() && archiveStart.After(page.FinishedAt.Add(streamStartSkewTolerance)) {
		return false
	}
	return true
}

func sleepContext(ctx context.Context, d time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if d <= 0 {
		return nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

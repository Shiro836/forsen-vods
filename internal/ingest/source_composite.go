package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	// ArchiveOrgCompositeSourceName is the priority-ordered Archive.org source merging HLS + TS.
	ArchiveOrgCompositeSourceName = "archive_org"
	defaultCompositeDedupWindow   = 90 * time.Minute
)

// CompositeSource merges multiple ordered VODSources under a single registry name.
// Earlier sources have higher priority when two sources hold the same broadcast
// (matched by TwitchVODID or StartedAt within DedupWindow).
type CompositeSource struct {
	name        string
	sources     []VODSource
	dedupWindow time.Duration
}

// NewCompositeSource creates a priority-ordered CompositeSource.
func NewCompositeSource(name string, dedupWindow time.Duration, sources ...VODSource) *CompositeSource {
	if dedupWindow <= 0 {
		dedupWindow = defaultCompositeDedupWindow
	}
	clean := make([]VODSource, 0, len(sources))
	for _, s := range sources {
		if s != nil {
			clean = append(clean, s)
		}
	}
	return &CompositeSource{
		name:        strings.TrimSpace(name),
		sources:     clean,
		dedupWindow: dedupWindow,
	}
}

func (c *CompositeSource) Name() string {
	return c.name
}

func (c *CompositeSource) List(ctx context.Context, q SourceListQuery) ([]VODCandidate, error) {
	if len(c.sources) == 0 {
		return nil, fmt.Errorf("ingest: composite source %q has no child sources", c.name)
	}

	// Single-ID lookup: return the first child that recognizes the ID.
	if strings.TrimSpace(q.ID) != "" {
		var lastErr error
		for _, src := range c.sources {
			items, err := src.List(ctx, q)
			if err == nil && len(items) > 0 {
				return items, nil
			}
			if err != nil && !errors.Is(err, ErrSourceNotFound) {
				lastErr = err
			}
		}
		if lastErr != nil {
			return nil, lastErr
		}
		return nil, fmt.Errorf("%w: %q not found in %s", ErrSourceNotFound, q.ID, c.name)
	}

	// Date-range or catalog scan: fetch from every child in priority order and dedupe
	// broadcasts by TwitchVODID or StartedAt proximity so higher-priority sources win.
	childQuery := q
	childQuery.Limit = 0 // apply limit only after merging & sorting across sources

	var (
		merged     []VODCandidate
		seenVODIDs = make(map[string]struct{})
		seenExtIDs = make(map[string]struct{})
	)
	for _, src := range c.sources {
		items, err := src.List(ctx, childQuery)
		if err != nil {
			return nil, fmt.Errorf("ingest: composite source %q list %q: %w", c.name, src.Name(), err)
		}
		higherPriority := merged
		var acceptedFromChild []VODCandidate
		for _, item := range items {
			if item.SourceName == "" {
				item.SourceName = src.Name()
			}
			if item.TwitchVODID != "" {
				if _, dup := seenVODIDs[item.TwitchVODID]; dup {
					continue
				}
			}
			if key := item.CanonicalExternalID(); key != "" {
				if _, dup := seenExtIDs[key]; dup {
					continue
				}
			}
			if isCoveredByHigherPriority(higherPriority, item, c.dedupWindow) {
				continue
			}
			if item.TwitchVODID != "" {
				seenVODIDs[item.TwitchVODID] = struct{}{}
			}
			if key := item.CanonicalExternalID(); key != "" {
				seenExtIDs[key] = struct{}{}
			}
			acceptedFromChild = append(acceptedFromChild, item)
		}
		merged = append(merged, acceptedFromChild...)
	}

	sortCandidates(merged, q.SortAsc)
	if q.Limit > 0 && len(merged) > q.Limit {
		merged = merged[:q.Limit]
	}
	return merged, nil
}

func (c *CompositeSource) Resolve(ctx context.Context, cand VODCandidate) (*ResolvedVOD, error) {
	for _, src := range c.sources {
		if strings.EqualFold(src.Name(), cand.SourceName) {
			return src.Resolve(ctx, cand)
		}
	}
	// If SourceName wasn't set to a child name, try each child in priority order.
	for _, src := range c.sources {
		resolved, err := src.Resolve(ctx, cand)
		if err == nil {
			return resolved, nil
		}
		if !errors.Is(err, ErrSourceNotFound) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("%w: no child source in %q handled %q", ErrSourceNotFound, c.name, cand.ExternalID)
}

const estimatedTwitchH264BytesPerHour = int64(3100 * 1024 * 1024) // ~6.9 Mbps raw 1080p60 Twitch stream

func isCoveredByHigherPriority(higher []VODCandidate, cand VODCandidate, window time.Duration) bool {
	if cand.StartedAt.IsZero() || window <= 0 {
		return false
	}
	for _, e := range higher {
		if e.StartedAt.IsZero() {
			continue
		}
		diff := cand.StartedAt.Sub(e.StartedAt)
		if diff < 0 {
			diff = -diff
		}
		if diff <= window {
			return true
		}
		// Also suppress mid-stream reconnect splits from lower-priority recorders that begin
		// inside a higher-priority source's broadcast interval.
		if cand.StartedAt.After(e.StartedAt) {
			dur := estimateCandidateDuration(e)
			if dur > 0 && cand.StartedAt.Before(e.StartedAt.Add(dur)) {
				return true
			}
		}
	}
	return false
}

func estimateCandidateDuration(c VODCandidate) time.Duration {
	if c.DurationMS > 0 {
		return time.Duration(c.DurationMS) * time.Millisecond
	}
	if c.SizeBytes > 0 {
		hrs := float64(c.SizeBytes) / float64(estimatedTwitchH264BytesPerHour)
		dur := time.Duration(hrs * float64(time.Hour))
		if dur > 12*time.Hour {
			dur = 12 * time.Hour
		}
		return dur
	}
	return 0
}

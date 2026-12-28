package ingest

import (
	"context"
	"errors"
	"fmt"
	"strings"
)

const (
	// ArchiveOrgCompositeSourceName is the priority-ordered Archive.org source merging HLS + TS.
	ArchiveOrgCompositeSourceName = "archive_org"
)

// CompositeSource merges multiple ordered VODSources under a single registry name.
// Earlier sources have higher priority when two sources hold the same broadcast,
// deduplicated strictly via BroadcastMatcher.
type CompositeSource struct {
	name    string
	sources []VODSource
}

// NewCompositeSource creates a priority-ordered CompositeSource.
func NewCompositeSource(name string, sources ...VODSource) *CompositeSource {
	clean := make([]VODSource, 0, len(sources))
	for _, s := range sources {
		if s != nil {
			clean = append(clean, s)
		}
	}
	return &CompositeSource{
		name:    strings.TrimSpace(name),
		sources: clean,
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

	// Date-range or catalog scan: fetch from every child in priority order and delegate
	// deduplication directly to DefaultBroadcastMatcher.
	childQuery := q
	childQuery.Limit = 0 // apply limit only after merging & sorting across sources

	var (
		all        []VODCandidate
		priorities []int
	)
	for childIdx, src := range c.sources {
		items, err := src.List(ctx, childQuery)
		if err != nil {
			return nil, fmt.Errorf("ingest: composite source %q list %q: %w", c.name, src.Name(), err)
		}
		for _, item := range items {
			if item.SourceName == "" {
				item.SourceName = src.Name()
			}
			all = append(all, item)
			priorities = append(priorities, childIdx+1)
		}
	}

	merged := DefaultBroadcastMatcher.DeduplicateCandidates(all, priorities)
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

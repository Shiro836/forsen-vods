package links

import "errors"

// Typed sentinel errors for link extraction failures so callers and DAG job
// handlers can classify permanent vs transient errors via errors.Is without
// brittle error-string matching.
var (
	ErrMissingDependency   = errors.New("links: missing required dependency")
	ErrEmptySegmentIndex   = errors.New("links: empty segment index")
	ErrNoH264Segments      = errors.New("links: no source segments available")
	ErrArchiveNotFound     = errors.New("links: archive not found")
	ErrVisionNotConfigured = errors.New("links: vision extractor is nil")
)

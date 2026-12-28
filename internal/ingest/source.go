package ingest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
)

// Sentinel errors returned by modular VODSource implementations.
var (
	ErrSourceNotFound     = errors.New("ingest: vod not found in source")
	ErrUnknownSource      = errors.New("ingest: unknown vod source")
	ErrUnsupportedMedia   = errors.New("ingest: unsupported resolved media kind")
	ErrResolutionTooSmall = errors.New("ingest: resolved video resolution below minimum archival invariant")
)

// MediaKind identifies how a VODSource delivers raw media for ingestion.
type MediaKind string

const (
	// MediaKindHLS delivers pre-segmented MPEG-TS segments via an HLS media playlist.
	MediaKindHLS MediaKind = "hls"
	// MediaKindSingleFile delivers a single HTTP media file (.ts or .mp4) that is
	// probed and losslessly segmented into HLS .ts segments in scratch storage.
	MediaKindSingleFile MediaKind = "single_file"
)

// SourceListQuery filters candidates returned by VODSource.List.
type SourceListQuery struct {
	ID      string    // Optional source-specific ID (e.g. Twitch VOD ID or Archive.org identifier)
	From    time.Time // Optional inclusive lower bound on broadcast StartedAt (UTC)
	To      time.Time // Optional exclusive upper bound on broadcast StartedAt (UTC)
	Limit   int       // Maximum number of candidates to return (<=0 means source default / unbounded within window)
	SortAsc bool      // When true, sort oldest-first; otherwise newest-first
}

// MatchesTimeWindow reports whether t falls within [q.From, q.To) when those bounds are set.
func (q SourceListQuery) MatchesTimeWindow(t time.Time) bool {
	if t.IsZero() {
		return q.From.IsZero() && q.To.IsZero()
	}
	tu := t.UTC()
	if !q.From.IsZero() && tu.Before(q.From.UTC()) {
		return false
	}
	if !q.To.IsZero() && !tu.Before(q.To.UTC()) {
		return false
	}
	return true
}

// VODCandidate is a provider-agnostic VOD entry discovered by a VODSource.
type VODCandidate struct {
	SourceName    string    `json:"source_name"`
	ArchiveSource string    `json:"archive_source,omitempty"` // db.SourceVODBackfill or db.SourceExternalImport
	ExternalID    string    `json:"external_id"`
	TwitchVODID   string    `json:"twitch_vod_id,omitempty"`
	StreamID      string    `json:"stream_id,omitempty"`
	Title         string    `json:"title,omitempty"`
	StartedAt     time.Time `json:"started_at"`
	DurationMS    int64     `json:"duration_ms,omitempty"`
	SizeBytes     int64     `json:"size_bytes,omitempty"`
	SourceURL     string    `json:"source_url,omitempty"`
}

// CanonicalExternalID returns a namespaced unique external_id suitable for archives.external_id.
// Native Twitch backfill candidates return "" because they are keyed by twitch_vod_id.
func (c VODCandidate) CanonicalExternalID() string {
	id := strings.TrimSpace(c.ExternalID)
	src := strings.TrimSpace(c.SourceName)
	if id == "" || src == "" || src == "twitch" {
		return ""
	}
	return src + ":" + id
}

// MediaSegment is a single downloadable MPEG-TS segment in a MediaKindHLS stream.
type MediaSegment struct {
	URL           string
	FallbackURL   string   // Optional secondary storage mirror URL used on retry failover
	MirrorURLs    []string // Optional full set of direct storage mirror URLs (d1, d2, workable_servers)
	DurationMS    int64
	Discontinuity bool
	Muted         bool
	ProgramDate   time.Time
}

func (s MediaSegment) allURLs() []string {
	if len(s.MirrorURLs) > 0 {
		return s.MirrorURLs
	}
	if s.FallbackURL != "" {
		return []string{s.URL, s.FallbackURL}
	}
	return []string{s.URL}
}

// ChapterSpec is a provider-agnostic stream chapter descriptor.
type ChapterSpec struct {
	OffsetMS   int64
	DurationMS int64
	GameID     string
	GameName   string
	Title      string
	BoxArtURL  string
}

// ResolvedVOD describes the downloadable media and metadata resolved for one VODCandidate.
type ResolvedVOD struct {
	Kind          MediaKind
	Width         int
	Height        int
	FPS           float64
	StartedAt     time.Time
	DurationMS    int64
	Title         string
	TwitchVODID   string
	Segments            []MediaSegment
	FileURL             string
	FileFallbackURLs    []string // Optional secondary storage mirror URLs for parallel/failover single-file fetch
	FileExt             string
	HTTPClient          *http.Client
	DownloadConcurrency int           // Optional per-source segment download concurrency override (<=0 uses config default)
	SegmentTimeout      time.Duration // Optional per-attempt segment download timeout (<=0 uses default)
	MutedSegments       []db.MutedSegment
	Chapters            []ChapterSpec
}

// EnrichedMetadata holds optional metadata (title, Twitch VOD ID, game chapters)
// hydrated by a MetadataEnricher for raw video sources that lack native chapter data.
type EnrichedMetadata struct {
	TwitchVODID  string
	Title        string
	StartedAt    time.Time
	VODStartedAt time.Time // Authoritative broadcast origin timestamp for Chapters offsets
	DurationMS   int64
	Chapters     []ChapterSpec
}

// VODSource discovers and resolves VODs from a single external or native provider
// (e.g. Twitch, Archive.org chunked HLS, Archive.org monolithic .ts).
type VODSource interface {
	Name() string
	List(ctx context.Context, q SourceListQuery) ([]VODCandidate, error)
	Resolve(ctx context.Context, c VODCandidate) (*ResolvedVOD, error)
}

// MetadataEnricher optionally hydrates stream title, Twitch VOD ID, and game chapters
// for a VODCandidate discovered by a raw video source.
type MetadataEnricher interface {
	Name() string
	Enrich(ctx context.Context, c VODCandidate) (*EnrichedMetadata, error)
}

// SourceRegistry maps canonical source names to pluggable VODSource implementations.
type SourceRegistry struct {
	sources map[string]VODSource
}

// NewSourceRegistry creates an empty SourceRegistry.
func NewSourceRegistry() *SourceRegistry {
	return &SourceRegistry{
		sources: make(map[string]VODSource),
	}
}

// Register binds src under its normalized Name().
func (r *SourceRegistry) Register(src VODSource) {
	if r == nil || src == nil {
		return
	}
	name := strings.ToLower(strings.TrimSpace(src.Name()))
	if name == "" {
		return
	}
	r.sources[name] = src
}

// Get returns the registered VODSource for name.
func (r *SourceRegistry) Get(name string) (VODSource, bool) {
	if r == nil {
		return nil, false
	}
	src, ok := r.sources[strings.ToLower(strings.TrimSpace(name))]
	return src, ok
}

// Names returns all registered source names in sorted order.
func (r *SourceRegistry) Names() []string {
	if r == nil {
		return nil
	}
	out := make([]string, 0, len(r.sources))
	for k := range r.sources {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

func sortCandidates(cands []VODCandidate, sortAsc bool) {
	sort.SliceStable(cands, func(i, j int) bool {
		ti, tj := cands[i].StartedAt.UTC(), cands[j].StartedAt.UTC()
		if !ti.Equal(tj) {
			if sortAsc {
				return ti.Before(tj)
			}
			return ti.After(tj)
		}
		return cands[i].ExternalID < cands[j].ExternalID
	})
}

func validateArchivalResolution(sourceLabel string, width, height, minHeight int) error {
	if minHeight < 1080 {
		minHeight = 1080
	}
	if width < minSourceWidth || height < minHeight {
		return fmt.Errorf("%w: %s resolution %dx%d < %dx%d",
			ErrResolutionTooSmall, sourceLabel, width, height, minSourceWidth, minHeight)
	}
	return nil
}

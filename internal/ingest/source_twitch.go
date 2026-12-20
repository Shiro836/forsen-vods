package ingest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// TwitchSourceName is the canonical registry name for native Twitch Helix+GQL VOD backfill.
const TwitchSourceName = "twitch"

type twitchArchiveLister interface {
	GetVideoByID(ctx context.Context, vodID string) (*twitch.Video, error)
	GetArchiveVideos(ctx context.Context, broadcasterID string, limit int) ([]twitch.Video, error)
}

type twitchVODResolver interface {
	vodTokenFetcher
	GetVODChapters(ctx context.Context, vodID string) ([]twitch.VODChapter, error)
}

// TwitchSourceConfig configures a TwitchSource.
type TwitchSourceConfig struct {
	BroadcasterID   func(ctx context.Context) (string, error)
	Helix           twitchArchiveLister
	GQL             twitchVODResolver
	HTTPClient      *http.Client
	MinSourceHeight int
}

// TwitchSource implements VODSource for native Twitch past-broadcast archives.
type TwitchSource struct {
	resolveBroadcaster func(ctx context.Context) (string, error)
	helix              twitchArchiveLister
	gql                twitchVODResolver
	httpClient         *http.Client
	minSourceHeight    int

	// videosByID caches full Helix Video payloads returned by List so Resolve avoids
	// a redundant Helix lookup during the same backfill run.
	videosMu   sync.RWMutex
	videosByID map[string]twitch.Video
}

const maxCachedTwitchVideos = 512

// NewTwitchSource constructs a TwitchSource using explicit dependencies.
func NewTwitchSource(cfg TwitchSourceConfig) *TwitchSource {
	minH := cfg.MinSourceHeight
	if minH < 1080 {
		minH = 1080
	}
	return &TwitchSource{
		resolveBroadcaster: cfg.BroadcasterID,
		helix:              cfg.Helix,
		gql:                cfg.GQL,
		httpClient:         cfg.HTTPClient,
		minSourceHeight:    minH,
		videosByID:         make(map[string]twitch.Video),
	}
}

func (s *TwitchSource) Name() string { return TwitchSourceName }

func (s *TwitchSource) List(ctx context.Context, q SourceListQuery) ([]VODCandidate, error) {
	if s.helix == nil || s.gql == nil {
		return nil, errors.New("ingest: twitch source requires non-nil helix and gql clients")
	}

	var videos []twitch.Video
	if vodID := strings.TrimSpace(q.ID); vodID != "" {
		v, err := s.helix.GetVideoByID(ctx, vodID)
		if err != nil {
			if errors.Is(err, twitch.ErrNotFound) {
				return nil, fmt.Errorf("%w: twitch video %q: %w", ErrSourceNotFound, vodID, err)
			}
			return nil, fmt.Errorf("ingest: fetch twitch video %q: %w", vodID, err)
		}
		videos = []twitch.Video{*v}
	} else {
		if s.resolveBroadcaster == nil {
			return nil, errors.New("ingest: twitch source requires broadcaster ID resolver")
		}
		broadcasterID, err := s.resolveBroadcaster(ctx)
		if err != nil {
			return nil, err
		}
		fetchLimit := 100
		if q.Limit > 0 && q.Limit*2 > fetchLimit {
			fetchLimit = q.Limit * 2
		}
		fetched, err := s.helix.GetArchiveVideos(ctx, broadcasterID, fetchLimit)
		if err != nil {
			return nil, fmt.Errorf("ingest: list twitch archive videos: %w", err)
		}
		videos = fetched
	}

	out := make([]VODCandidate, 0, len(videos))
	s.videosMu.Lock()
	if len(s.videosByID)+len(videos) > maxCachedTwitchVideos {
		s.videosByID = make(map[string]twitch.Video, min(len(videos), maxCachedTwitchVideos))
	}
	for _, v := range videos {
		startedAt := v.CreatedAt.UTC()
		if !q.MatchesTimeWindow(startedAt) {
			continue
		}
		if len(s.videosByID) < maxCachedTwitchVideos {
			s.videosByID[v.ID] = v
		}
		out = append(out, VODCandidate{
			SourceName:    TwitchSourceName,
			ArchiveSource: db.SourceVODBackfill,
			ExternalID:    v.ID,
			TwitchVODID:   v.ID,
			StreamID:      strings.TrimSpace(v.StreamID),
			Title:         v.Title,
			StartedAt:     startedAt,
			DurationMS:    v.DurationMS,
			SourceURL:     strings.TrimSpace(v.URL),
		})
	}
	s.videosMu.Unlock()

	if q.SortAsc {
		sortCandidates(out, true)
	}
	return out, nil
}

func (s *TwitchSource) Resolve(ctx context.Context, c VODCandidate) (*ResolvedVOD, error) {
	if s.helix == nil || s.gql == nil {
		return nil, errors.New("ingest: twitch source requires non-nil helix and gql clients")
	}

	vodID := strings.TrimSpace(c.TwitchVODID)
	if vodID == "" {
		vodID = strings.TrimSpace(c.ExternalID)
	}
	if vodID == "" {
		return nil, fmt.Errorf("%w: empty twitch vod id", ErrSourceNotFound)
	}

	s.videosMu.RLock()
	video, ok := s.videosByID[vodID]
	s.videosMu.RUnlock()
	if !ok {
		v, err := s.helix.GetVideoByID(ctx, vodID)
		if err != nil {
			if errors.Is(err, twitch.ErrNotFound) {
				return nil, fmt.Errorf("%w: twitch video %q: %w", ErrSourceNotFound, vodID, err)
			}
			return nil, fmt.Errorf("ingest: fetch twitch video %q: %w", vodID, err)
		}
		video = *v
	}

	vodSrc, err := fetchVOD1080pSegments(ctx, s.gql, s.httpClient, s.minSourceHeight, &video)
	if err != nil {
		return nil, err
	}

	mergedMuted := mergeMutedSegments(video.MutedSegments, vodSrc.Segments)
	segs := make([]MediaSegment, len(vodSrc.Segments))
	var totalMS int64
	for i, seg := range vodSrc.Segments {
		durMS := max(int64(0), seg.DurationMS)
		segs[i] = MediaSegment{
			URL:           seg.URL,
			DurationMS:    durMS,
			Discontinuity: seg.Discontinuity,
			Muted:         seg.Muted,
			ProgramDate:   seg.ProgramDate,
		}
		totalMS += durMS
	}

	var chapters []ChapterSpec
	if vodChapters, chErr := s.gql.GetVODChapters(ctx, video.ID); chErr == nil && len(vodChapters) > 0 {
		chapters = make([]ChapterSpec, 0, len(vodChapters))
		for _, ch := range vodChapters {
			chapters = append(chapters, ChapterSpec{
				OffsetMS:   ch.OffsetMS,
				DurationMS: ch.DurationMS,
				GameID:     strings.TrimSpace(ch.GameID),
				GameName:   strings.TrimSpace(ch.GameName),
				Title:      strings.TrimSpace(ch.Description),
				BoxArtURL:  strings.TrimSpace(ch.BoxArtURL),
			})
		}
	}

	return &ResolvedVOD{
		Kind:          MediaKindHLS,
		Width:         vodSrc.Variant.Width,
		Height:        vodSrc.Variant.Height,
		FPS:           sanitizeFPS(vodSrc.Variant.FrameRate),
		StartedAt:     video.CreatedAt.UTC(),
		DurationMS:    totalMS,
		Title:         video.Title,
		TwitchVODID:   video.ID,
		Segments:      segs,
		HTTPClient:    s.httpClient,
		MutedSegments: mergedMuted,
		Chapters:      chapters,
	}, nil
}

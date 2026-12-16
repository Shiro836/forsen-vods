package ingest

import (
	"context"
	"fmt"
	"net/http"
	"sort"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

type vodTokenFetcher interface {
	GetVODPlaybackToken(ctx context.Context, vodID string) (*twitch.PlaybackToken, error)
}

type bytesPutter interface {
	PutBytes(ctx context.Context, key string, data []byte, contentType, contentEncoding string) error
}

type vodSourcePlaylist struct {
	Variant  *twitch.Variant
	Segments []twitch.Segment
}

// fetchVOD1080pSegments fetches a Twitch VOD's >=1080p chunked source variant and media
// playlist segments, enforcing the 1920x1080 archival invariant and the <80% anti-bot
// slate duration guard. Shared by both VOD backfill and live-archive gap stitching.
func fetchVOD1080pSegments(
	ctx context.Context,
	gql vodTokenFetcher,
	httpClient *http.Client,
	minSourceHeight int,
	video *twitch.Video,
) (*vodSourcePlaylist, error) {
	tok, err := gql.GetVODPlaybackToken(ctx, video.ID)
	if err != nil {
		return nil, fmt.Errorf("ingest: get VOD playback token for %s: %w", video.ID, err)
	}

	masterURL := twitch.VODMasterPlaylistURL(video.ID, tok)
	masterCtx, cancelMaster := context.WithTimeout(ctx, playlistFetchTimeout)
	masterBody, statusCode, err := fetchPlaylist(masterCtx, httpClient, masterURL)
	cancelMaster()
	if err != nil {
		return nil, fmt.Errorf("ingest: fetch VOD master playlist for %s: %w", video.ID, err)
	}
	if statusCode != http.StatusOK {
		return nil, &httpStatusError{URL: masterURL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	variants, err := twitch.ParseMasterPlaylist(masterBody)
	if err != nil {
		return nil, fmt.Errorf("ingest: parse VOD master playlist for %s: %w", video.ID, err)
	}

	minHeight := minSourceHeight
	if minHeight < 1080 {
		minHeight = 1080
	}
	variant, err := twitch.SelectSourceVariant(variants, minHeight)
	if err != nil {
		return nil, err
	}
	if variant.Width < minSourceWidth {
		return nil, fmt.Errorf("%w: VOD %s chunked source width %d < %d (%dx%d)",
			twitch.ErrNo1080pSource, video.ID, variant.Width, minSourceWidth, variant.Width, variant.Height)
	}

	mediaCtx, cancelMedia := context.WithTimeout(ctx, playlistFetchTimeout)
	mediaBody, statusCode, err := fetchPlaylist(mediaCtx, httpClient, variant.URL)
	cancelMedia()
	if err != nil {
		return nil, fmt.Errorf("ingest: fetch VOD media playlist for %s: %w", video.ID, err)
	}
	if statusCode != http.StatusOK {
		return nil, &httpStatusError{URL: variant.URL, StatusCode: statusCode, Status: http.StatusText(statusCode)}
	}

	pl, err := twitch.ParseMediaPlaylist(mediaBody, variant.URL)
	if err != nil {
		return nil, fmt.Errorf("ingest: parse VOD media playlist for %s: %w", video.ID, err)
	}

	segments := make([]twitch.Segment, 0, len(pl.Segments))
	var playlistDurMS int64
	for _, seg := range pl.Segments {
		if seg.IsAd {
			continue
		}
		segments = append(segments, seg)
		playlistDurMS += seg.DurationMS
	}
	if len(segments) == 0 {
		return nil, fmt.Errorf("ingest: VOD %s media playlist has 0 playable segments", video.ID)
	}

	// Hard guard against Twitch 30-second anti-bot/slate playlists: never silently import or stitch a truncated VOD.
	if video.DurationMS >= 60_000 && playlistDurMS < (video.DurationMS*80)/100 {
		return nil, fmt.Errorf(
			"ingest: REFUSING truncated/slate VOD playlist for %s: playlist duration %dms < 80%% of Helix duration %dms (segments=%d)",
			video.ID, playlistDurMS, video.DurationMS, len(segments),
		)
	}

	return &vodSourcePlaylist{
		Variant:  variant,
		Segments: segments,
	}, nil
}

func putBytesWithRetry(ctx context.Context, store bytesPutter, key string, data []byte, contentType string) error {
	var lastErr error
	for attempt := 0; attempt < segmentDownloadAttempts; attempt++ {
		if err := store.PutBytes(ctx, key, data, contentType, ""); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if attempt+1 < segmentDownloadAttempts {
			if !sleepContext(ctx, segmentRetryBaseWait<<attempt) {
				return ctx.Err()
			}
		}
	}
	return lastErr
}

type timeInterval struct {
	start int64
	end   int64
}

// mergeMutedSegments combines Helix API MutedRange intervals with muted segments
// detected in the HLS media playlist (-muted.ts / -muted.m4s), sorting and coalescing
// any overlapping or adjacent ranges into canonical db.MutedSegment entries.
func mergeMutedSegments(helixMuted []twitch.MutedRange, segments []twitch.Segment) []db.MutedSegment {
	var intervals []timeInterval

	for _, r := range helixMuted {
		if r.DurationMS <= 0 {
			continue
		}
		start := r.OffsetMS
		if start < 0 {
			start = 0
		}
		intervals = append(intervals, timeInterval{
			start: start,
			end:   start + r.DurationMS,
		})
	}

	var cursorMS int64
	for _, seg := range segments {
		durMS := seg.DurationMS
		if durMS < 0 {
			durMS = 0
		}
		if seg.Muted && durMS > 0 {
			intervals = append(intervals, timeInterval{
				start: cursorMS,
				end:   cursorMS + durMS,
			})
		}
		cursorMS += durMS
	}

	if len(intervals) == 0 {
		return []db.MutedSegment{}
	}

	sort.Slice(intervals, func(i, j int) bool {
		if intervals[i].start != intervals[j].start {
			return intervals[i].start < intervals[j].start
		}
		return intervals[i].end < intervals[j].end
	})

	merged := make([]timeInterval, 0, len(intervals))
	cur := intervals[0]
	for _, next := range intervals[1:] {
		if next.start <= cur.end {
			if next.end > cur.end {
				cur.end = next.end
			}
			continue
		}
		merged = append(merged, cur)
		cur = next
	}
	merged = append(merged, cur)

	out := make([]db.MutedSegment, len(merged))
	for i, iv := range merged {
		out[i] = db.MutedSegment{
			OffsetMS:   iv.start,
			DurationMS: iv.end - iv.start,
		}
	}
	return out
}

func overlapsMutedRange(startMS, endMS int64, muted []db.MutedSegment) bool {
	if endMS <= startMS {
		return false
	}
	for _, m := range muted {
		mEnd := m.OffsetMS + m.DurationMS
		if m.OffsetMS < endMS && mEnd > startMS {
			return true
		}
	}
	return false
}

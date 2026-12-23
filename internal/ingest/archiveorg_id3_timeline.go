package ingest

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

const (
	id3ProbeRangeBytes      = 64 * 1024
	id3GapSplitThresholdMS  = 4000
	id3MaxSplitDepth        = 16
	id3ProbeRequestTimeout  = 20 * time.Second
)

// ResolveArchiveOrgHLSTimeline inspects an Archive.org HLS item's .ts segments using tiny
// 64 KiB HTTP Range requests on Twitch's embedded in-band ID3v2.4 TDEN timestamps, recursively
// binary-searching any interval where wall-clock time diverges from cumulative video duration
// by >= 4s. This yields an exact piecewise chat.Timeline without downloading the full VOD.
func (s *ArchiveOrgHLSSource) ResolveArchiveOrgHLSTimeline(
	ctx context.Context,
	identifier string,
	hintStartedAt time.Time,
) (*chat.Timeline, error) {
	plan, err := s.ResolvePlan(ctx, identifier, hintStartedAt)
	if err != nil {
		return nil, err
	}
	return resolveID3TimelineFromSegments(ctx, plan.Segments, func(ctx context.Context, seg ArchiveOrgHLSSegment) (time.Time, bool, error) {
		return probeRemoteSegmentID3WallTime(ctx, s.httpClient, seg.URL, seg.FallbackURL)
	})
}

type segWallTimeProbeFn func(ctx context.Context, seg ArchiveOrgHLSSegment) (time.Time, bool, error)

func resolveID3TimelineFromSegments(
	ctx context.Context,
	segs []ArchiveOrgHLSSegment,
	probe segWallTimeProbeFn,
) (*chat.Timeline, error) {
	if len(segs) == 0 {
		return nil, fmt.Errorf("ingest: cannot build ID3 timeline from empty segment list")
	}

	cache := make(map[int]time.Time, 32)
	getWall := func(idx int) (time.Time, error) {
		if ts, ok := cache[idx]; ok {
			return ts, nil
		}
		wt, ok, err := probe(ctx, segs[idx])
		if err != nil {
			return time.Time{}, fmt.Errorf("ingest: probe ID3 TDEN on segment %d: %w", idx, err)
		}
		if !ok || wt.IsZero() {
			return time.Time{}, fmt.Errorf("ingest: segment %d missing non-ad ID3 TDEN", idx)
		}
		cache[idx] = wt.UTC()
		return wt.UTC(), nil
	}

	firstUTC, err := getWall(0)
	if err != nil {
		return nil, err
	}
	if len(segs) == 1 {
		s0 := segs[0]
		return &chat.Timeline{
			Spans: []chat.TimelineSpan{{
				MediaStartMS: s0.StartMS,
				MediaEndMS:   s0.StartMS + s0.DurationMS,
				UTCStartMS:   firstUTC.UnixMilli(),
				UTCEndMS:     firstUTC.UnixMilli() + s0.DurationMS,
			}},
		}, nil
	}

	lastIdx := len(segs) - 1
	lastUTC, err := getWall(lastIdx)
	if err != nil {
		return nil, err
	}

	// Recursively locate exact segment indices where (wallDelta - mediaDelta) >= threshold.
	var splitIndices []int
	var findSplits func(lo, hi int, loUTC, hiUTC time.Time, depth int) error
	findSplits = func(lo, hi int, loUTC, hiUTC time.Time, depth int) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		mediaDeltaMS := segs[hi].StartMS - segs[lo].StartMS
		wallDeltaMS := hiUTC.UnixMilli() - loUTC.UnixMilli()
		driftMS := wallDeltaMS - mediaDeltaMS
		if driftMS < id3GapSplitThresholdMS && driftMS > -id3GapSplitThresholdMS {
			return nil
		}
		if hi-lo <= 1 || depth >= id3MaxSplitDepth {
			splitIndices = append(splitIndices, hi)
			return nil
		}
		mid := lo + (hi-lo)/2
		midUTC, mErr := getWall(mid)
		if mErr != nil {
			return mErr
		}
		if err := findSplits(lo, mid, loUTC, midUTC, depth+1); err != nil {
			return err
		}
		return findSplits(mid, hi, midUTC, hiUTC, depth+1)
	}

	if err := findSplits(0, lastIdx, firstUTC, lastUTC, 0); err != nil {
		return nil, err
	}

	// Build contiguous spans bounded by [0, splitIndices..., len(segs)].
	boundaries := make([]int, 0, len(splitIndices)+2)
	boundaries = append(boundaries, 0)
	for _, idx := range splitIndices {
		if idx > boundaries[len(boundaries)-1] && idx < len(segs) {
			boundaries = append(boundaries, idx)
		}
	}
	boundaries = append(boundaries, len(segs))

	spans := make([]chat.TimelineSpan, 0, len(boundaries)-1)
	for b := 0; b+1 < len(boundaries); b++ {
		startIdx := boundaries[b]
		endIdx := boundaries[b+1] - 1
		startUTC, sErr := getWall(startIdx)
		if sErr != nil {
			return nil, sErr
		}
		mediaStart := segs[startIdx].StartMS
		mediaEnd := segs[endIdx].StartMS + segs[endIdx].DurationMS
		utcStart := startUTC.UnixMilli()
		utcEnd := utcStart + (mediaEnd - mediaStart)
		spans = append(spans, chat.TimelineSpan{
			MediaStartMS: mediaStart,
			MediaEndMS:   mediaEnd,
			UTCStartMS:   utcStart,
			UTCEndMS:     utcEnd,
		})
	}
	return &chat.Timeline{Spans: spans}, nil
}

func probeRemoteSegmentID3WallTime(ctx context.Context, client *http.Client, primaryURL, fallbackURL string) (time.Time, bool, error) {
	if client == nil {
		client = newDirectExternalHTTPClient()
	}
	urls := []string{primaryURL}
	if fallbackURL != "" {
		urls = append(urls, fallbackURL)
	}

	var lastErr error
	for _, targetURL := range urls {
		reqCtx, cancel := context.WithTimeout(ctx, id3ProbeRequestTimeout)
		req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, targetURL, nil)
		if err != nil {
			cancel()
			return time.Time{}, false, err
		}
		req.Header.Set("User-Agent", archiveOrgUserAgent)
		req.Header.Set("Range", fmt.Sprintf("bytes=0-%d", id3ProbeRangeBytes-1))

		resp, err := client.Do(req)
		if err != nil {
			cancel()
			lastErr = err
			continue
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, id3ProbeRangeBytes))
		_ = resp.Body.Close()
		cancel()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if resp.StatusCode != http.StatusPartialContent && resp.StatusCode != http.StatusOK {
			lastErr = &httpStatusError{URL: targetURL, StatusCode: resp.StatusCode, Status: resp.Status}
			continue
		}
		tag, ok := mediautil.ExtractFirstTwitchID3(data)
		if ok && !tag.IsAd && !tag.WallTime().IsZero() {
			return tag.WallTime(), true, nil
		}
		return time.Time{}, false, nil
	}
	return time.Time{}, false, lastErr
}

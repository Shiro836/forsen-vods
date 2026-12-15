package links

import (
	"sort"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/db"
)

const defaultSampleStepMS int64 = 2000

// Observation represents a single sampled keyframe observation of the browser URL bar.
// An empty YouTubeID indicates that no YouTube URL was visible on screen at OffsetMS
// (e.g. hidden on monitor 2, fullscreen video, black screen, or non-YouTube page).
type Observation struct {
	OffsetMS     int64
	YouTubeID    string
	YTStartSec   int
	TabTitleHint string
}

// RawSegment is a time-coalesced viewing span of a single detected YouTube video ID
// prior to API verification.
type RawSegment struct {
	YouTubeID    string
	StartMS      int64
	EndMS        int64
	WatchedMS    int64
	YTStartSec   int
	TabTitleHint string
}

// CoalesceObservations walks time-sorted keyframe observations and coalesces them
// into clean viewing spans:
//   - If the same YouTubeID disappears (empty observations) and reappears within
//     hideMergeWindowMS with no different YouTubeID in between, both appearances
//     coalesce seamlessly into ONE span [first_seen .. last_seen + step].
//   - If a different YouTubeID appears, the previous span is closed cleanly and
//     a new span begins.
//   - Each finalized span extends EndMS by one sample step (2000ms) from its last
//     visible observation (clamped so it never overlaps the next video's StartMS),
//     and spans with WatchedMS < minPresenceMS are filtered out.
func CoalesceObservations(obs []Observation, minPresenceMS, hideMergeWindowMS int64) []RawSegment {
	if len(obs) == 0 {
		return nil
	}
	if minPresenceMS <= 0 {
		minPresenceMS = 4000
	}
	if hideMergeWindowMS < 0 {
		hideMergeWindowMS = 0
	}

	sorted := make([]Observation, len(obs))
	copy(sorted, obs)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].OffsetMS < sorted[j].OffsetMS
	})

	type activeSpan struct {
		youtubeID     string
		startMS       int64
		lastVisibleMS int64
		ytStartSec    int
		tabTitleHint  string
	}

	var (
		cur *activeSpan
		out []RawSegment
	)

	flush := func(nextVideoStartMS int64) {
		if cur == nil {
			return
		}
		endMS := cur.lastVisibleMS + defaultSampleStepMS
		if nextVideoStartMS >= 0 && endMS > nextVideoStartMS {
			endMS = nextVideoStartMS
		}
		if endMS < cur.startMS {
			endMS = cur.startMS
		}
		watchedMS := endMS - cur.startMS
		if watchedMS >= minPresenceMS {
			out = append(out, RawSegment{
				YouTubeID:    cur.youtubeID,
				StartMS:      cur.startMS,
				EndMS:        endMS,
				WatchedMS:    watchedMS,
				YTStartSec:   cur.ytStartSec,
				TabTitleHint: cur.tabTitleHint,
			})
		}
		cur = nil
	}

	for _, o := range sorted {
		id := strings.TrimSpace(o.YouTubeID)
		if id == "" {
			// Hidden / fullscreen / non-YouTube frame; keep cur open in case the same video returns.
			continue
		}

		if cur == nil {
			cur = &activeSpan{
				youtubeID:     id,
				startMS:       o.OffsetMS,
				lastVisibleMS: o.OffsetMS,
				ytStartSec:    o.YTStartSec,
				tabTitleHint:  strings.TrimSpace(o.TabTitleHint),
			}
			continue
		}

		if id == cur.youtubeID {
			curEndMS := cur.lastVisibleMS + defaultSampleStepMS
			gapMS := o.OffsetMS - curEndMS
			if gapMS <= hideMergeWindowMS {
				// Same video stayed visible or returned from hide/fullscreen within merge window.
				if o.OffsetMS > cur.lastVisibleMS {
					cur.lastVisibleMS = o.OffsetMS
				}
				if hint := strings.TrimSpace(o.TabTitleHint); len(hint) > len(cur.tabTitleHint) {
					cur.tabTitleHint = hint
				}
				if cur.ytStartSec == 0 && o.YTStartSec > 0 {
					cur.ytStartSec = o.YTStartSec
				}
				continue
			}
			// Gap exceeded hideMergeWindowMS: finalize previous span and start a fresh one.
			flush(o.OffsetMS)
			cur = &activeSpan{
				youtubeID:     id,
				startMS:       o.OffsetMS,
				lastVisibleMS: o.OffsetMS,
				ytStartSec:    o.YTStartSec,
				tabTitleHint:  strings.TrimSpace(o.TabTitleHint),
			}
			continue
		}

		// Different video ID appeared: close previous span cleanly and open new span.
		flush(o.OffsetMS)
		cur = &activeSpan{
			youtubeID:     id,
			startMS:       o.OffsetMS,
			lastVisibleMS: o.OffsetMS,
			ytStartSec:    o.YTStartSec,
			tabTitleHint:  strings.TrimSpace(o.TabTitleHint),
		}
	}

	flush(-1)
	return out
}

// MergeAdjacentResolvedLinks deduplicates adjacent resolved YouTube links that map
// to the same verified YouTubeID within hideMergeWindowMS (e.g., when OCR flipped
// an I/l homoglyph upon returning from fullscreen/hide).
func MergeAdjacentResolvedLinks(links []db.ArchiveLink, hideMergeWindowMS int64) []db.ArchiveLink {
	if len(links) <= 1 {
		return links
	}
	if hideMergeWindowMS < 0 {
		hideMergeWindowMS = 0
	}

	out := make([]db.ArchiveLink, 0, len(links))
	for _, l := range links {
		if len(out) > 0 {
			prev := &out[len(out)-1]
			if prev.Kind == db.LinkKindYouTube &&
				l.Kind == db.LinkKindYouTube &&
				prev.YouTubeID != "" &&
				prev.YouTubeID == l.YouTubeID &&
				l.StartMS-prev.EndMS <= hideMergeWindowMS {
				if l.EndMS > prev.EndMS {
					prev.EndMS = l.EndMS
				}
				prev.WatchedMS = prev.EndMS - prev.StartMS
				if prev.YTStartSec == 0 && l.YTStartSec > 0 {
					prev.YTStartSec = l.YTStartSec
				}
				continue
			}
		}
		out = append(out, l)
	}
	return out
}

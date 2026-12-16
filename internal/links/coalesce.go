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
	Observations int
}

type activeSpan struct {
	youtubeID     string
	startMS       int64
	lastVisibleMS int64
	ytStartSec    int
	tabTitleHint  string
	observations  int
}

// SpanCoalescer is a streaming state machine that coalesces time-ordered keyframe
// Observations into finalized RawSegments. It is shared by both offline VOD scanning
// (CoalesceObservations) and live stream link tracking (LiveSession).
//
// Finalization rules (preventing premature duplicates when a video is temporarily hidden
// and reopened):
//   - While the same YouTubeID stays visible or reappears within hideMergeWindowMS
//     with no different YouTubeID in between, the span remains open and extends.
//   - When a different YouTubeID appears, the previous span is finalized and emitted
//     immediately, and a new span opens.
//   - When empty observations advance past hideMergeWindowMS since the last visible
//     frame of the open span, the open span is finalized and emitted.
//   - Flush finalizes and emits any remaining open span (e.g. leaving Just Chatting
//     or stream end).
type SpanCoalescer struct {
	minPresenceMS     int64
	hideMergeWindowMS int64
	cur               *activeSpan
}

// NewSpanCoalescer constructs a streaming SpanCoalescer with the given debounce
// minimum presence duration and hide/return merge window.
func NewSpanCoalescer(minPresenceMS, hideMergeWindowMS int64) *SpanCoalescer {
	if minPresenceMS <= 0 {
		minPresenceMS = 4000
	}
	if hideMergeWindowMS < 0 {
		hideMergeWindowMS = 0
	}
	return &SpanCoalescer{
		minPresenceMS:     minPresenceMS,
		hideMergeWindowMS: hideMergeWindowMS,
	}
}

func (c *SpanCoalescer) closeCurrent(nextVideoStartMS int64) *RawSegment {
	if c.cur == nil {
		return nil
	}
	cur := c.cur
	c.cur = nil

	endMS := cur.lastVisibleMS + defaultSampleStepMS
	if nextVideoStartMS >= 0 && endMS > nextVideoStartMS {
		endMS = nextVideoStartMS
	}
	if endMS < cur.startMS {
		endMS = cur.startMS
	}
	watchedMS := endMS - cur.startMS
	if watchedMS < c.minPresenceMS {
		return nil
	}
	return &RawSegment{
		YouTubeID:    cur.youtubeID,
		StartMS:      cur.startMS,
		EndMS:        endMS,
		WatchedMS:    watchedMS,
		YTStartSec:   cur.ytStartSec,
		TabTitleHint: cur.tabTitleHint,
		Observations: cur.observations,
	}
}

// Push feeds a single chronologically-ordered Observation into the coalescer and
// returns a finalized RawSegment if this observation closed the previous span.
func (c *SpanCoalescer) Push(o Observation) *RawSegment {
	id := strings.TrimSpace(o.YouTubeID)
	if id == "" {
		// Hidden / fullscreen / non-YouTube frame; keep cur open while within
		// hideMergeWindowMS so returning to the same video merges seamlessly.
		if c.cur != nil {
			curEndMS := c.cur.lastVisibleMS + defaultSampleStepMS
			if o.OffsetMS-curEndMS > c.hideMergeWindowMS {
				return c.closeCurrent(-1)
			}
		}
		return nil
	}

	if c.cur == nil {
		c.cur = &activeSpan{
			youtubeID:     id,
			startMS:       o.OffsetMS,
			lastVisibleMS: o.OffsetMS,
			ytStartSec:    o.YTStartSec,
			tabTitleHint:  strings.TrimSpace(o.TabTitleHint),
			observations:  1,
		}
		return nil
	}

	if id == c.cur.youtubeID {
		curEndMS := c.cur.lastVisibleMS + defaultSampleStepMS
		gapMS := o.OffsetMS - curEndMS
		if gapMS <= c.hideMergeWindowMS {
			// Same video stayed visible or returned from hide/fullscreen within merge window.
			if o.OffsetMS > c.cur.lastVisibleMS {
				c.cur.lastVisibleMS = o.OffsetMS
			}
			c.cur.observations++
			if hint := strings.TrimSpace(o.TabTitleHint); len(hint) >= 4 || len(hint) > len(c.cur.tabTitleHint) {
				// Prefer the latest non-trivial tab title because YouTube playlist
				// auto-advance updates the URL 1-2s before the tab title updates.
				c.cur.tabTitleHint = hint
			}
			if c.cur.ytStartSec == 0 && o.YTStartSec > 0 {
				c.cur.ytStartSec = o.YTStartSec
			}
			return nil
		}
		// Gap exceeded hideMergeWindowMS: finalize previous span and start a fresh one.
		emitted := c.closeCurrent(o.OffsetMS)
		c.cur = &activeSpan{
			youtubeID:     id,
			startMS:       o.OffsetMS,
			lastVisibleMS: o.OffsetMS,
			ytStartSec:    o.YTStartSec,
			tabTitleHint:  strings.TrimSpace(o.TabTitleHint),
			observations:  1,
		}
		return emitted
	}

	// Different video ID appeared: close previous span cleanly and open new span.
	emitted := c.closeCurrent(o.OffsetMS)
	c.cur = &activeSpan{
		youtubeID:     id,
		startMS:       o.OffsetMS,
		lastVisibleMS: o.OffsetMS,
		ytStartSec:    o.YTStartSec,
		tabTitleHint:  strings.TrimSpace(o.TabTitleHint),
		observations:  1,
	}
	return emitted
}

// Flush finalizes and returns any open span (or nil if none meets minPresenceMS).
func (c *SpanCoalescer) Flush() *RawSegment {
	return c.closeCurrent(-1)
}

// CoalesceObservations walks time-sorted keyframe observations and coalesces them
// into clean viewing spans using SpanCoalescer.
func CoalesceObservations(obs []Observation, minPresenceMS, hideMergeWindowMS int64) []RawSegment {
	if len(obs) == 0 {
		return nil
	}
	sorted := make([]Observation, len(obs))
	copy(sorted, obs)
	sort.SliceStable(sorted, func(i, j int) bool {
		return sorted[i].OffsetMS < sorted[j].OffsetMS
	})

	c := NewSpanCoalescer(minPresenceMS, hideMergeWindowMS)
	var out []RawSegment
	for _, o := range sorted {
		if seg := c.Push(o); seg != nil {
			out = append(out, *seg)
		}
	}
	if seg := c.Flush(); seg != nil {
		out = append(out, *seg)
	}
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

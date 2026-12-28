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

// maxAdjacentIDEditDistance caps post-resolution Levenshtein merging of adjacent YouTube
// spans when at least one side failed YouTube resolution. Two distinct 11-char Base64URL
// YouTube IDs share edit distance <= 2 with probability ~10^-15.
const maxAdjacentIDEditDistance = 2

type adjacentMergeKind int

const (
	adjacentMergeNone adjacentMergeKind = iota
	adjacentMergeExtend
	adjacentMergeUpgrade
)

func isVerifiedYouTubeLink(l db.ArchiveLink) bool {
	return strings.TrimSpace(l.ChannelURL) != "" || l.YTDurationMS > 0
}

func isPlaceholderYouTubeTitle(title string) bool {
	return strings.HasPrefix(strings.TrimSpace(title), "YouTube Video (")
}

// levenshteinDistance returns the byte-level Levenshtein edit distance between ASCII strings a and b.
func levenshteinDistance(a, b string) int {
	if a == b {
		return 0
	}
	if len(a) == 0 {
		return len(b)
	}
	if len(b) == 0 {
		return len(a)
	}
	if len(b) > len(a) {
		a, b = b, a
	}

	var stackPrev, stackCur [32]int
	var prev, cur []int
	if len(b)+1 <= len(stackPrev) {
		prev = stackPrev[:len(b)+1]
		cur = stackCur[:len(b)+1]
	} else {
		prev = make([]int, len(b)+1)
		cur = make([]int, len(b)+1)
	}

	for j := range prev {
		prev[j] = j
	}
	for i := 1; i <= len(a); i++ {
		cur[0] = i
		ca := a[i-1]
		for j := 1; j <= len(b); j++ {
			cost := 0
			if ca != b[j-1] {
				cost = 1
			}
			del := prev[j] + 1
			ins := cur[j-1] + 1
			sub := prev[j-1] + cost
			cur[j] = min(del, min(ins, sub))
		}
		prev, cur = cur, prev
	}
	return prev[len(b)]
}

func normalizeHomoglyphID(id string) string {
	if id == "" {
		return ""
	}
	b := []byte(id)
	for i, c := range b {
		switch c {
		case 'l', '1':
			b[i] = 'I'
		case '0':
			b[i] = 'O'
		}
	}
	return string(b)
}

func classifyAdjacentMerge(prev, cur db.ArchiveLink, hideMergeWindowMS int64) adjacentMergeKind {
	if prev.Kind != db.LinkKindYouTube || cur.Kind != db.LinkKindYouTube {
		return adjacentMergeNone
	}
	if prev.YouTubeID == "" || cur.YouTubeID == "" {
		return adjacentMergeNone
	}
	if cur.StartMS-prev.EndMS > hideMergeWindowMS {
		return adjacentMergeNone
	}

	prevVerified := isVerifiedYouTubeLink(prev)
	curVerified := isVerifiedYouTubeLink(cur)

	if prev.YouTubeID == cur.YouTubeID {
		if !prevVerified && curVerified {
			return adjacentMergeUpgrade
		}
		return adjacentMergeExtend
	}

	if levenshteinDistance(normalizeHomoglyphID(prev.YouTubeID), normalizeHomoglyphID(cur.YouTubeID)) > maxAdjacentIDEditDistance {
		return adjacentMergeNone
	}
	// Never merge two distinct verified YouTube videos.
	if prevVerified && curVerified {
		return adjacentMergeNone
	}
	if !prevVerified && curVerified {
		return adjacentMergeUpgrade
	}
	if prevVerified && !curVerified {
		return adjacentMergeExtend
	}
	// Both sides are unresolved (e.g. deleted video with OCR jitter): keep whichever carries
	// a thumbnail or a real title instead of the generic placeholder.
	if prev.ThumbnailKey == "" && cur.ThumbnailKey != "" {
		return adjacentMergeUpgrade
	}
	if isPlaceholderYouTubeTitle(prev.Title) && !isPlaceholderYouTubeTitle(cur.Title) && strings.TrimSpace(cur.Title) != "" {
		return adjacentMergeUpgrade
	}
	return adjacentMergeExtend
}

func mergeUpgradedLink(prev, cur db.ArchiveLink) db.ArchiveLink {
	out := cur
	out.ID = prev.ID
	out.StartMS = min(prev.StartMS, cur.StartMS)
	out.EndMS = max(prev.EndMS, cur.EndMS)
	out.WatchedMS = max(int64(0), out.EndMS-out.StartMS)
	if prev.YTStartSec > 0 {
		out.YTStartSec = prev.YTStartSec
	}
	if out.ThumbnailKey == "" {
		out.ThumbnailKey = prev.ThumbnailKey
	}
	if strings.TrimSpace(out.ChannelName) == "" {
		out.ChannelName = prev.ChannelName
	}
	if strings.TrimSpace(out.ChannelAvatarKey) == "" {
		out.ChannelAvatarKey = prev.ChannelAvatarKey
	}
	if strings.TrimSpace(out.Title) == "" {
		out.Title = prev.Title
	}
	if out.YTViewCount == nil {
		out.YTViewCount = prev.YTViewCount
	}
	return out
}

// MergeAdjacentResolvedLinks deduplicates adjacent resolved YouTube links within
// hideMergeWindowMS when they share the same verified YouTubeID or are within
// maxAdjacentIDEditDistance with at least one unresolved side (always preferring
// the verified link's ID and metadata).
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
			switch classifyAdjacentMerge(*prev, l, hideMergeWindowMS) {
			case adjacentMergeExtend:
				if l.EndMS > prev.EndMS {
					prev.EndMS = l.EndMS
				}
				prev.WatchedMS = max(int64(0), prev.EndMS-prev.StartMS)
				if prev.YTStartSec == 0 && l.YTStartSec > 0 {
					prev.YTStartSec = l.YTStartSec
				}
				continue
			case adjacentMergeUpgrade:
				*prev = mergeUpgradedLink(*prev, l)
				continue
			}
		}
		out = append(out, l)
	}
	return out
}

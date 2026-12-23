package chat

import (
	"sort"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

const timelineGapThresholdMS int64 = 4000

// TimelineSpan maps one contiguous slice of VOD video [MediaStartMS, MediaEndMS]
// to its authoritative UTC wall-clock interval [UTCStartMS, UTCEndMS].
type TimelineSpan struct {
	MediaStartMS int64
	MediaEndMS   int64
	UTCStartMS   int64
	UTCEndMS     int64
}

// Timeline maps real UTC chat timestamps (e.g. JustLog tmi-sent-ts) onto exact
// VOD playback offsets in milliseconds, accounting for mid-stream disconnect gaps
// and pre-roll ad slates where wall-clock time diverges from linear media duration.
type Timeline struct {
	Spans []TimelineSpan
}

// NewLinearTimeline constructs a single-span linear timeline covering [startedAt, endedAt].
func NewLinearTimeline(startedAt, endedAt time.Time) *Timeline {
	startUTC := startedAt.UTC()
	endUTC := endedAt.UTC()
	if startUTC.IsZero() || endUTC.IsZero() || !endUTC.After(startUTC) {
		return nil
	}
	startMS := startUTC.UnixMilli()
	endMS := endUTC.UnixMilli()
	return &Timeline{
		Spans: []TimelineSpan{{
			MediaStartMS: 0,
			MediaEndMS:   endMS - startMS,
			UTCStartMS:   startMS,
			UTCEndMS:     endMS,
		}},
	}
}

// BuildTimelineFromSegments derives a piecewise Timeline from segment entries carrying
// authoritative per-segment PDT timestamps (such as Twitch in-band ID3v2.4 TDEN values).
// Whenever wall-clock PDT jumps relative to cumulative media duration by >= 4 seconds,
// a new span starts so post-gap chat stays locked to the exact video timeline.
// Returns nil if no segments contain a valid PDT.
func BuildTimelineFromSegments(segs []mediautil.SegmentEntry) *Timeline {
	if len(segs) == 0 {
		return nil
	}

	var spans []TimelineSpan
	var cur *TimelineSpan

	for _, seg := range segs {
		rawPDT := strings.TrimSpace(seg.PDT)
		if rawPDT == "" {
			continue
		}
		pdt, err := time.Parse(time.RFC3339Nano, rawPDT)
		if err != nil {
			continue
		}
		pdtMS := pdt.UTC().UnixMilli()
		durMS := max(int64(0), seg.DurationMS)
		segEndMS := seg.StartMS + durMS

		if cur == nil {
			spans = append(spans, TimelineSpan{
				MediaStartMS: seg.StartMS,
				MediaEndMS:   segEndMS,
				UTCStartMS:   pdtMS,
				UTCEndMS:     pdtMS + durMS,
			})
			cur = &spans[len(spans)-1]
			continue
		}

		expectedUTC := cur.UTCStartMS + (seg.StartMS - cur.MediaStartMS)
		drift := pdtMS - expectedUTC
		if drift >= timelineGapThresholdMS || drift <= -timelineGapThresholdMS {
			// Close previous span cleanly before the jump and open a new span anchored at pdtMS.
			if seg.StartMS > cur.MediaEndMS {
				cur.MediaEndMS = seg.StartMS
			}
			cur.UTCEndMS = cur.UTCStartMS + (cur.MediaEndMS - cur.MediaStartMS)
			if pdtMS > cur.UTCStartMS && cur.UTCEndMS > pdtMS {
				cur.UTCEndMS = pdtMS
			}
			spans = append(spans, TimelineSpan{
				MediaStartMS: seg.StartMS,
				MediaEndMS:   segEndMS,
				UTCStartMS:   pdtMS,
				UTCEndMS:     pdtMS + durMS,
			})
			cur = &spans[len(spans)-1]
			continue
		}

		if segEndMS > cur.MediaEndMS {
			cur.MediaEndMS = segEndMS
		}
		cur.UTCEndMS = cur.UTCStartMS + (cur.MediaEndMS - cur.MediaStartMS)
	}

	if len(spans) == 0 {
		return nil
	}

	// Ensure the final span extends through the full trailing segment duration even if
	// the last few segments lacked PDT tags.
	lastSegEnd := segs[len(segs)-1].EndMS()
	last := &spans[len(spans)-1]
	if lastSegEnd > last.MediaEndMS {
		last.MediaEndMS = lastSegEnd
		last.UTCEndMS = last.UTCStartMS + (last.MediaEndMS - last.MediaStartMS)
	}

	return &Timeline{Spans: spans}
}

// Valid reports whether the timeline has at least one non-empty UTC span.
func (t *Timeline) Valid() bool {
	if t == nil || len(t.Spans) == 0 {
		return false
	}
	return t.Spans[len(t.Spans)-1].UTCEndMS > t.Spans[0].UTCStartMS
}

// StartUTC returns the earliest UTC timestamp covered by the timeline.
func (t *Timeline) StartUTC() time.Time {
	if !t.Valid() {
		return time.Time{}
	}
	return time.UnixMilli(t.Spans[0].UTCStartMS).UTC()
}

// EndUTC returns the latest UTC timestamp covered by the timeline.
func (t *Timeline) EndUTC() time.Time {
	if !t.Valid() {
		return time.Time{}
	}
	return time.UnixMilli(t.Spans[len(t.Spans)-1].UTCEndMS).UTC()
}

// OffsetForUTC maps a UTC Unix millisecond timestamp onto its exact VOD playback offset
// in milliseconds. Returns (0, false) if tsMS falls outside the broadcast or strictly
// inside a mid-stream outage gap where no video exists.
func (t *Timeline) OffsetForUTC(tsMS int64) (int64, bool) {
	if t == nil || len(t.Spans) == 0 {
		return 0, false
	}
	if tsMS < t.Spans[0].UTCStartMS || tsMS > t.Spans[len(t.Spans)-1].UTCEndMS {
		return 0, false
	}

	// Find first span whose UTCEndMS >= tsMS.
	idx := sort.Search(len(t.Spans), func(i int) bool {
		return t.Spans[i].UTCEndMS >= tsMS
	})
	if idx >= len(t.Spans) {
		return 0, false
	}
	sp := t.Spans[idx]
	if tsMS < sp.UTCStartMS {
		return 0, false
	}
	off := sp.MediaStartMS + (tsMS - sp.UTCStartMS)
	if off < 0 {
		off = 0
	}
	return off, true
}

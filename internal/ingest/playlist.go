package ingest

import (
	"fmt"
	"math"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

const defaultDeduperRingSize = 64

// RenderHLSPlaylist renders an RFC 8216 HLS MPEG-TS playlist from a SegmentIndex.
// When finalized is false, it emits #EXT-X-PLAYLIST-TYPE:EVENT without #EXT-X-ENDLIST.
// When finalized is true, it emits #EXT-X-PLAYLIST-TYPE:VOD with a trailing #EXT-X-ENDLIST.
func RenderHLSPlaylist(idx *mediautil.SegmentIndex, finalized bool) string {
	var segments []mediautil.SegmentEntry
	if idx != nil {
		segments = idx.Segments
	}

	maxDurSec := 0.0
	for _, seg := range segments {
		if seg.DurationMS > 0 {
			durSec := float64(seg.DurationMS) / 1000.0
			if durSec > maxDurSec {
				maxDurSec = durSec
			}
		}
	}
	targetDuration := int(math.Ceil(maxDurSec))
	if targetDuration < 1 {
		targetDuration = 1
	}

	var b strings.Builder
	b.Grow(160 + len(segments)*96)

	b.WriteString("#EXTM3U\n")
	b.WriteString("#EXT-X-VERSION:3\n")
	fmt.Fprintf(&b, "#EXT-X-TARGETDURATION:%d\n", targetDuration)
	b.WriteString("#EXT-X-MEDIA-SEQUENCE:0\n")
	if finalized {
		b.WriteString("#EXT-X-PLAYLIST-TYPE:VOD\n")
	} else {
		b.WriteString("#EXT-X-PLAYLIST-TYPE:EVENT\n")
	}

	for _, seg := range segments {
		if seg.Discontinuity {
			b.WriteString("#EXT-X-DISCONTINUITY\n")
		}
		if pdt := strings.TrimSpace(seg.PDT); pdt != "" {
			fmt.Fprintf(&b, "#EXT-X-PROGRAM-DATE-TIME:%s\n", pdt)
		}
		durSec := float64(seg.DurationMS) / 1000.0
		if durSec < 0 {
			durSec = 0
		}
		fmt.Fprintf(&b, "#EXTINF:%.3f,\n", durSec)

		name := fmt.Sprintf("seg_%06d.ts", seg.Seq)
		if seg.Key != "" {
			if base := path.Base(seg.Key); base != "" && base != "." && base != "/" {
				name = base
			}
		}
		b.WriteString(name)
		b.WriteByte('\n')
	}

	if finalized {
		b.WriteString("#EXT-X-ENDLIST\n")
	}

	return b.String()
}

// SegmentDeduper deduplicates overlapping HLS segments across consecutive polls
// and proactive token/edge refreshes using:
//  1. EXT-X-PROGRAM-DATE-TIME (primary, tracks max seen UTC timestamp),
//  2. EXT-X-MEDIA-SEQUENCE (within the same playlist session),
//  3. A fixed-size seen-URI ring buffer (default 64 entries) keyed by normalized segment path/filename.
type SegmentDeduper struct {
	hasMaxPDT bool
	maxPDT    time.Time

	hasMaxSeq bool
	maxSeq    int64

	ring     []string
	ringPos  int
	seenURIs map[string]struct{}
}

// NewSegmentDeduper constructs a SegmentDeduper with a ring buffer of capacity entries
// (defaulting to 64 when capacity <= 0).
func NewSegmentDeduper(capacity int) *SegmentDeduper {
	if capacity <= 0 {
		capacity = defaultDeduperRingSize
	}
	return &SegmentDeduper{
		ring:     make([]string, capacity),
		seenURIs: make(map[string]struct{}, capacity),
	}
}

// Seed initializes the deduper with historical state (e.g., when resuming an archive from segments.json).
func (d *SegmentDeduper) Seed(maxPDT time.Time, recentURIs []string) {
	if !maxPDT.IsZero() {
		utc := maxPDT.UTC()
		if !d.hasMaxPDT || utc.After(d.maxPDT) {
			d.maxPDT = utc
			d.hasMaxPDT = true
		}
	}
	for _, raw := range recentURIs {
		if key := normalizeSegmentURIKey(raw); key != "" {
			d.addURIKey(key)
		}
	}
}

// OnPlaylistRefresh resets session-scoped media sequence tracking when switching to a
// newly fetched Usher variant playlist URL, while retaining PDT and URI history.
func (d *SegmentDeduper) OnPlaylistRefresh() {
	d.hasMaxSeq = false
	d.maxSeq = 0
}

// IsDuplicate reports whether seg has already been seen/committed.
func (d *SegmentDeduper) IsDuplicate(seg twitch.Segment) bool {
	if key := segmentURIKey(seg); key != "" {
		if _, ok := d.seenURIs[key]; ok {
			return true
		}
	}

	if !seg.ProgramDate.IsZero() && d.hasMaxPDT {
		if !seg.ProgramDate.UTC().After(d.maxPDT) {
			return true
		}
	}

	if d.hasMaxSeq && seg.Seq <= d.maxSeq {
		return true
	}

	return false
}

// MarkSeen records seg as committed in PDT, sequence, and ring-buffer state.
func (d *SegmentDeduper) MarkSeen(seg twitch.Segment) {
	if !seg.ProgramDate.IsZero() {
		utc := seg.ProgramDate.UTC()
		if !d.hasMaxPDT || utc.After(d.maxPDT) {
			d.maxPDT = utc
			d.hasMaxPDT = true
		}
	}

	if !d.hasMaxSeq || seg.Seq > d.maxSeq {
		d.maxSeq = seg.Seq
		d.hasMaxSeq = true
	}

	if key := segmentURIKey(seg); key != "" {
		d.addURIKey(key)
	}
}

func (d *SegmentDeduper) addURIKey(key string) {
	if _, exists := d.seenURIs[key]; exists {
		return
	}
	if old := d.ring[d.ringPos]; old != "" {
		delete(d.seenURIs, old)
	}
	d.ring[d.ringPos] = key
	d.ringPos = (d.ringPos + 1) % len(d.ring)
	d.seenURIs[key] = struct{}{}
}

func segmentURIKey(seg twitch.Segment) string {
	raw := seg.URI
	if raw == "" {
		raw = seg.URL
	}
	return normalizeSegmentURIKey(raw)
}

func normalizeSegmentURIKey(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	p := raw
	if u, err := url.Parse(raw); err == nil && u.Path != "" {
		p = u.Path
	} else if idx := strings.IndexAny(raw, "?#"); idx >= 0 {
		p = raw[:idx]
	}
	p = strings.TrimLeft(p, "/")
	if p == "" {
		return raw
	}
	return p
}

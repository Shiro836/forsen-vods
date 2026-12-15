package twitch

import (
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	DefaultUsherBaseURL = "https://usher.ttvnw.net"

	defaultMinSourceHeight = 1080
)

// ErrNo1080pSource is returned when a Twitch master playlist does not contain
// a VIDEO="chunked" (source) variant meeting the minimum height requirement (1080p).
var ErrNo1080pSource = errors.New("twitch: no >=1080p chunked source variant available")

// LiveMasterPlaylistURL constructs the Twitch Usher master HLS playlist URL for a live channel.
func LiveMasterPlaylistURL(channelLogin string, tok *PlaybackToken) string {
	channel := strings.ToLower(strings.TrimSpace(channelLogin))
	var sig, val string
	if tok != nil {
		sig = tok.Signature
		val = tok.Value
	}

	q := url.Values{}
	q.Set("allow_audio_only", "true")
	q.Set("allow_source", "true")
	q.Set("fast_bread", "true")
	q.Set("p", strconv.Itoa(1000000+rand.IntN(9000000)))
	q.Set("platform", "web")
	q.Set("player_backend", "mediaplayer")
	q.Set("playlist_include_framerate", "true")
	q.Set("sig", sig)
	q.Set("supported_codecs", "avc1")
	q.Set("token", val)

	return fmt.Sprintf("%s/api/channel/hls/%s.m3u8?%s", DefaultUsherBaseURL, url.PathEscape(channel), q.Encode())
}

// VODMasterPlaylistURL constructs the Twitch Usher master HLS playlist URL for a VOD.
func VODMasterPlaylistURL(vodID string, tok *PlaybackToken) string {
	id := strings.TrimSpace(vodID)
	var sig, val string
	if tok != nil {
		sig = tok.Signature
		val = tok.Value
	}

	q := url.Values{}
	q.Set("allow_audio_only", "true")
	q.Set("allow_source", "true")
	q.Set("p", strconv.Itoa(1000000+rand.IntN(9000000)))
	q.Set("platform", "web")
	q.Set("player_backend", "mediaplayer")
	q.Set("playlist_include_framerate", "true")
	q.Set("sig", sig)
	q.Set("supported_codecs", "avc1")
	q.Set("token", val)

	return fmt.Sprintf("%s/vod/%s.m3u8?%s", DefaultUsherBaseURL, url.PathEscape(id), q.Encode())
}

// Variant represents a stream variant parsed from an HLS master playlist (#EXT-X-STREAM-INF).
type Variant struct {
	Bandwidth int64
	Width     int
	Height    int
	FrameRate float64
	Codecs    string
	Video     string
	Name      string
	URL       string
}

// ParseMasterPlaylist parses an HLS master playlist (#EXT-X-MEDIA and #EXT-X-STREAM-INF).
func ParseMasterPlaylist(body string) ([]Variant, error) {
	lines := splitPlaylistLines(body)
	if !hasEXTM3UHeader(lines) {
		return nil, errors.New("twitch: invalid master playlist: missing #EXTM3U header")
	}

	mediaNames := make(map[string]string)
	var variants []Variant
	var pending *Variant

	for _, line := range lines {
		if line == "" {
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-MEDIA:") {
			attrs := parseHLSAttributes(line[len("#EXT-X-MEDIA:"):])
			if groupID := attrs["GROUP-ID"]; groupID != "" {
				if name := attrs["NAME"]; name != "" {
					mediaNames[groupID] = name
				}
			}
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-STREAM-INF:") {
			attrs := parseHLSAttributes(line[len("#EXT-X-STREAM-INF:"):])
			v := Variant{
				Codecs: attrs["CODECS"],
				Video:  attrs["VIDEO"],
			}
			if bwStr := attrs["BANDWIDTH"]; bwStr != "" {
				if bw, err := strconv.ParseInt(bwStr, 10, 64); err == nil {
					v.Bandwidth = bw
				}
			}
			if resStr := attrs["RESOLUTION"]; resStr != "" {
				if w, h, ok := parseResolution(resStr); ok {
					v.Width = w
					v.Height = h
				}
			}
			if fpsStr := attrs["FRAME-RATE"]; fpsStr != "" {
				if fps, err := strconv.ParseFloat(fpsStr, 64); err == nil {
					v.FrameRate = fps
				}
			}
			pending = &v
			continue
		}

		if strings.HasPrefix(line, "#") {
			continue
		}

		if pending != nil {
			pending.URL = line
			if pending.Video != "" && pending.Name == "" {
				pending.Name = mediaNames[pending.Video]
			}
			variants = append(variants, *pending)
			pending = nil
		}
	}

	// Second pass in case #EXT-X-MEDIA appeared after #EXT-X-STREAM-INF.
	for i := range variants {
		if variants[i].Name == "" && variants[i].Video != "" {
			variants[i].Name = mediaNames[variants[i].Video]
		}
	}

	return variants, nil
}

// SelectSourceVariant enforces the strict source resolution invariant:
// it explicitly locates the VIDEO="chunked" (source) variant and hard-asserts
// variant.Height >= minHeight (defaulting minHeight to 1080 if <= 0).
// It NEVER falls back to 720p, 480p, or audio_only variants.
func SelectSourceVariant(variants []Variant, minHeight int) (*Variant, error) {
	if minHeight <= 0 {
		minHeight = defaultMinSourceHeight
	}

	var best *Variant
	for i := range variants {
		v := variants[i]
		if !strings.EqualFold(v.Video, "chunked") {
			continue
		}
		if best == nil || v.Height > best.Height || (v.Height == best.Height && v.Bandwidth > best.Bandwidth) {
			candidate := v
			best = &candidate
		}
	}

	if best == nil {
		return nil, fmt.Errorf(
			"%w: VIDEO=\"chunked\" source variant missing (available: %s)",
			ErrNo1080pSource,
			formatVariantsSummary(variants),
		)
	}

	if best.Height < minHeight {
		return nil, fmt.Errorf(
			"%w: chunked source variant is %dx%d (required height >= %d; available: %s)",
			ErrNo1080pSource,
			best.Width,
			best.Height,
			minHeight,
			formatVariantsSummary(variants),
		)
	}

	return best, nil
}

func formatVariantsSummary(variants []Variant) string {
	if len(variants) == 0 {
		return "none"
	}
	parts := make([]string, len(variants))
	for i, v := range variants {
		label := v.Video
		if label == "" {
			label = v.Name
		}
		if label == "" {
			label = "unknown"
		}
		if v.Width > 0 && v.Height > 0 {
			parts[i] = fmt.Sprintf("%s(%dx%d@%.2ffps)", label, v.Width, v.Height, v.FrameRate)
		} else {
			parts[i] = fmt.Sprintf("%s(bw=%d)", label, v.Bandwidth)
		}
	}
	return strings.Join(parts, ", ")
}

// Segment represents one committed media segment in an HLS media playlist.
type Segment struct {
	Seq           int64
	URI           string
	URL           string
	Duration      float64
	DurationMS    int64
	Title         string
	Discontinuity bool
	ProgramDate   time.Time
	IsAd          bool
	Muted         bool
}

// MediaPlaylist represents a parsed HLS media playlist.
type MediaPlaylist struct {
	TargetDuration float64
	MediaSequence  int64
	EndList        bool
	MapURI         string
	MapURL         string
	HasAdMarker    bool
	AdMarkerReason string
	Segments       []Segment
}

type adTimeWindow struct {
	start time.Time
	end   time.Time
}

// ParseMediaPlaylist parses an HLS media playlist, resolving relative segment URLs against baseURL.
// It explicitly skips #EXT-X-TWITCH-PREFETCH entries, detects stitched ad markers (setting HasAdMarker
// and marking affected segments IsAd=true), preserves #EXT-X-DISCONTINUITY and #EXT-X-PROGRAM-DATE-TIME,
// and detects muted VOD segments (-muted.ts / -muted.m4s).
func ParseMediaPlaylist(body string, baseURL string) (*MediaPlaylist, error) {
	lines := splitPlaylistLines(body)
	if !hasEXTM3UHeader(lines) {
		return nil, errors.New("twitch: invalid media playlist: missing #EXTM3U header")
	}

	var parsedBase *url.URL
	if strings.TrimSpace(baseURL) != "" {
		var err error
		parsedBase, err = url.Parse(strings.TrimSpace(baseURL))
		if err != nil {
			return nil, fmt.Errorf("twitch: parse media playlist baseURL %q: %w", baseURL, err)
		}
	}

	pl := &MediaPlaylist{}
	var nextSeq int64
	var pendingDiscontinuity bool
	var pendingPDT time.Time
	var effectivePDT time.Time
	var hasPendingEXTINF bool
	var pendingDur float64
	var pendingTitle string

	var adWindows []adTimeWindow
	var inAdBlock bool
	var adRemainingSec float64 // < 0 means unbounded until cue-in/scte35-in/discontinuity

	for _, line := range lines {
		if line == "" {
			continue
		}

		// Explicitly skip Twitch speculative prefetch lines; never emit as committed segments.
		if strings.HasPrefix(line, "#EXT-X-TWITCH-PREFETCH:") {
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-TARGETDURATION:") {
			raw := strings.TrimSpace(line[len("#EXT-X-TARGETDURATION:"):])
			if v, err := strconv.ParseFloat(raw, 64); err == nil {
				pl.TargetDuration = v
			}
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-MEDIA-SEQUENCE:") {
			raw := strings.TrimSpace(line[len("#EXT-X-MEDIA-SEQUENCE:"):])
			if v, err := strconv.ParseInt(raw, 10, 64); err == nil {
				pl.MediaSequence = v
				nextSeq = v
			}
			continue
		}

		if line == "#EXT-X-ENDLIST" {
			pl.EndList = true
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-MAP:") {
			attrs := parseHLSAttributes(line[len("#EXT-X-MAP:"):])
			if uri := attrs["URI"]; uri != "" {
				pl.MapURI = uri
				pl.MapURL = resolvePlaylistURL(parsedBase, uri)
			}
			continue
		}

		if line == "#EXT-X-DISCONTINUITY" {
			pendingDiscontinuity = true
			effectivePDT = time.Time{}
			if inAdBlock && adRemainingSec < 0 {
				inAdBlock = false
			}
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-PROGRAM-DATE-TIME:") {
			raw := strings.TrimSpace(line[len("#EXT-X-PROGRAM-DATE-TIME:"):])
			if ts, ok := parseHLSTimestamp(raw); ok {
				pendingPDT = ts
				effectivePDT = ts
			}
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-DATERANGE:") {
			attrs := parseHLSAttributes(line[len("#EXT-X-DATERANGE:"):])
			if attrs["SCTE35-IN"] != "" {
				inAdBlock = false
				adRemainingSec = 0
			}
			if isAd, reason := isAdDateRange(attrs); isAd {
				pl.HasAdMarker = true
				if pl.AdMarkerReason == "" {
					pl.AdMarkerReason = reason
				}
				win, hasWin := parseDateRangeWindow(attrs)
				if hasWin {
					adWindows = append(adWindows, win)
				}
				durSec := parseDateRangeDuration(attrs)
				if durSec > 0 {
					inAdBlock = true
					adRemainingSec = durSec
				} else if !hasWin {
					inAdBlock = true
					adRemainingSec = -1
				}
			}
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-CUE-OUT") || strings.HasPrefix(line, "#EXT-X-SCTE35-OUT") {
			pl.HasAdMarker = true
			if pl.AdMarkerReason == "" {
				pl.AdMarkerReason = line
			}
			inAdBlock = true
			adRemainingSec = -1
			if idx := strings.IndexByte(line, ':'); idx >= 0 {
				val := strings.TrimSpace(line[idx+1:])
				if strings.HasPrefix(val, "DURATION=") {
					val = strings.TrimPrefix(val, "DURATION=")
				}
				if d, err := strconv.ParseFloat(val, 64); err == nil && d > 0 {
					adRemainingSec = d
				}
			}
			continue
		}

		if strings.HasPrefix(line, "#EXT-X-CUE-IN") || strings.HasPrefix(line, "#EXT-X-SCTE35-IN") {
			inAdBlock = false
			adRemainingSec = 0
			continue
		}

		if strings.HasPrefix(line, "#EXTINF:") {
			raw := line[len("#EXTINF:"):]
			durPart := raw
			titlePart := ""
			if comma := strings.IndexByte(raw, ','); comma >= 0 {
				durPart = raw[:comma]
				titlePart = strings.TrimSpace(raw[comma+1:])
			}
			dur, err := strconv.ParseFloat(strings.TrimSpace(durPart), 64)
			if err != nil {
				return nil, fmt.Errorf("twitch: parse #EXTINF duration %q: %w", raw, err)
			}
			hasPendingEXTINF = true
			pendingDur = dur
			pendingTitle = titlePart
			continue
		}

		if strings.HasPrefix(line, "#") {
			continue
		}

		if !hasPendingEXTINF {
			continue
		}

		resolvedURL := resolvePlaylistURL(parsedBase, line)
		segIsAd := false

		if strings.Contains(strings.ToLower(pendingTitle), "stitched-ad") {
			pl.HasAdMarker = true
			if pl.AdMarkerReason == "" {
				pl.AdMarkerReason = "EXTINF stitched-ad"
			}
			segIsAd = true
		}

		if !effectivePDT.IsZero() && len(adWindows) > 0 {
			for _, w := range adWindows {
				if !effectivePDT.Before(w.start) && effectivePDT.Before(w.end) {
					segIsAd = true
					break
				}
			}
		}

		if inAdBlock {
			// If we have PDT-anchored windows and an effective PDT, let the time window
			// be authoritative when adRemainingSec was derived from the same bounded window;
			// otherwise (no PDT on segments or unbounded SCTE35-OUT) mark inline segments as ads.
			if effectivePDT.IsZero() || len(adWindows) == 0 || adRemainingSec < 0 {
				segIsAd = true
			}
			if adRemainingSec > 0 {
				adRemainingSec -= pendingDur
				if adRemainingSec <= 0.001 {
					inAdBlock = false
					adRemainingSec = 0
				}
			}
		}

		seg := Segment{
			Seq:           nextSeq,
			URI:           line,
			URL:           resolvedURL,
			Duration:      pendingDur,
			DurationMS:    int64(math.Round(pendingDur * 1000)),
			Title:         pendingTitle,
			Discontinuity: pendingDiscontinuity,
			ProgramDate:   pendingPDT,
			IsAd:          segIsAd,
			Muted:         isMutedSegmentURI(line),
		}
		pl.Segments = append(pl.Segments, seg)

		nextSeq++
		if !effectivePDT.IsZero() {
			effectivePDT = effectivePDT.Add(time.Duration(math.Round(pendingDur * float64(time.Second))))
		}

		hasPendingEXTINF = false
		pendingDur = 0
		pendingTitle = ""
		pendingDiscontinuity = false
		pendingPDT = time.Time{}
	}

	return pl, nil
}

func isAdDateRange(attrs map[string]string) (bool, string) {
	class := attrs["CLASS"]
	if strings.EqualFold(class, "twitch-stitched-ad") {
		return true, fmt.Sprintf("CLASS=%q", class)
	}
	id := attrs["ID"]
	if strings.HasPrefix(strings.ToLower(id), "stitched-ad") {
		return true, fmt.Sprintf("ID=%q", id)
	}
	if attrs["SCTE35-OUT"] != "" {
		return true, "SCTE35-OUT"
	}
	if attrs["X-TV-TWITCH-AD-URL"] != "" || attrs["X-TV-TWITCH-AD-COMMERCIAL-ID"] != "" {
		return true, "X-TV-TWITCH-AD"
	}
	return false, ""
}

func parseDateRangeDuration(attrs map[string]string) float64 {
	for _, key := range []string{"DURATION", "PLANNED-DURATION"} {
		if raw := attrs[key]; raw != "" {
			if d, err := strconv.ParseFloat(raw, 64); err == nil && d > 0 {
				return d
			}
		}
	}
	return 0
}

func parseDateRangeWindow(attrs map[string]string) (adTimeWindow, bool) {
	startRaw := attrs["START-DATE"]
	if startRaw == "" {
		return adTimeWindow{}, false
	}
	start, ok := parseHLSTimestamp(startRaw)
	if !ok {
		return adTimeWindow{}, false
	}

	if endRaw := attrs["END-DATE"]; endRaw != "" {
		if end, ok := parseHLSTimestamp(endRaw); ok && end.After(start) {
			return adTimeWindow{start: start, end: end}, true
		}
	}

	if durSec := parseDateRangeDuration(attrs); durSec > 0 {
		end := start.Add(time.Duration(math.Round(durSec * float64(time.Second))))
		return adTimeWindow{start: start, end: end}, true
	}

	return adTimeWindow{}, false
}

func isMutedSegmentURI(uri string) bool {
	path := uri
	if u, err := url.Parse(uri); err == nil && u.Path != "" {
		path = u.Path
	} else if idx := strings.IndexAny(uri, "?#"); idx >= 0 {
		path = uri[:idx]
	}
	lower := strings.ToLower(path)
	return strings.HasSuffix(lower, "-muted.ts") || strings.HasSuffix(lower, "-muted.m4s")
}

func resolvePlaylistURL(base *url.URL, rawURI string) string {
	if base == nil {
		return rawURI
	}
	ref, err := url.Parse(rawURI)
	if err != nil {
		return rawURI
	}
	return base.ResolveReference(ref).String()
}

func splitPlaylistLines(body string) []string {
	body = strings.TrimPrefix(body, "\ufeff")
	body = strings.ReplaceAll(body, "\r\n", "\n")
	body = strings.ReplaceAll(body, "\r", "\n")
	rawLines := strings.Split(body, "\n")
	lines := make([]string, len(rawLines))
	for i, l := range rawLines {
		lines[i] = strings.TrimSpace(l)
	}
	return lines
}

func hasEXTM3UHeader(lines []string) bool {
	for _, l := range lines {
		if l == "" {
			continue
		}
		return l == "#EXTM3U"
	}
	return false
}

func parseResolution(res string) (int, int, bool) {
	sep := strings.IndexAny(res, "xX")
	if sep <= 0 || sep >= len(res)-1 {
		return 0, 0, false
	}
	w, err1 := strconv.Atoi(res[:sep])
	h, err2 := strconv.Atoi(res[sep+1:])
	if err1 != nil || err2 != nil || w <= 0 || h <= 0 {
		return 0, 0, false
	}
	return w, h, true
}

func parseHLSTimestamp(raw string) (time.Time, bool) {
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t.UTC(), true
	}
	if t, err := time.Parse(time.RFC3339, raw); err == nil {
		return t.UTC(), true
	}
	return time.Time{}, false
}

// parseHLSAttributes parses RFC 8216 attribute-list syntax (KEY=VALUE,KEY="QUOTED,VALUE").
func parseHLSAttributes(s string) map[string]string {
	attrs := make(map[string]string)
	n := len(s)
	i := 0

	for i < n {
		for i < n && (s[i] == ',' || s[i] == ' ' || s[i] == '\t') {
			i++
		}
		if i >= n {
			break
		}

		keyStart := i
		for i < n && s[i] != '=' && s[i] != ',' {
			i++
		}
		key := strings.TrimSpace(s[keyStart:i])
		if i >= n || s[i] != '=' {
			continue
		}
		i++ // skip '='

		var val string
		if i < n && s[i] == '"' {
			i++ // skip opening quote
			var b strings.Builder
			for i < n {
				if s[i] == '\\' && i+1 < n {
					b.WriteByte(s[i+1])
					i += 2
					continue
				}
				if s[i] == '"' {
					i++ // skip closing quote
					break
				}
				b.WriteByte(s[i])
				i++
			}
			val = b.String()
		} else {
			valStart := i
			for i < n && s[i] != ',' {
				i++
			}
			val = strings.TrimSpace(s[valStart:i])
		}

		if key != "" {
			attrs[key] = val
		}
	}

	return attrs
}

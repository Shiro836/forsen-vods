package links

import (
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"unicode"
)

var (
	reWatchURL           = regexp.MustCompile(`(?i)(?:https?://)?(?:(?:www|m|music)\.)?youtube\.com/watch\?([^\s"'<>#]+)`)
	reShortBe            = regexp.MustCompile(`(?i)(?:https?://)?(?:www\.)?youtu\.be/([A-Za-z0-9_-]+)(?:\?([^\s"'<>#]+))?`)
	reShortsURL          = regexp.MustCompile(`(?i)(?:https?://)?(?:(?:www|m)\.)?youtube\.com/shorts/([A-Za-z0-9_-]+)(?:\?([^\s"'<>#]+))?`)
	reISODur             = regexp.MustCompile(`(?i)^P(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$`)
	reYTTimestamp        = regexp.MustCompile(`(?i)^(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s?)?$`)
	reTrailingYouTubeTab = regexp.MustCompile(`(?i)\s*[-–—]\s*(?:y(?:o(?:u(?:t(?:u(?:b(?:e)?)?)?)?)?)?)?(?:\.{1,3}|…)?\s*$`)
)

// IsValidYouTubeID reports whether id is a valid 11-character Base64URL YouTube video ID.
func IsValidYouTubeID(id string) bool {
	if len(id) != 11 {
		return false
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		if !((c >= 'A' && c <= 'Z') ||
			(c >= 'a' && c <= 'z') ||
			(c >= '0' && c <= '9') ||
			c == '_' || c == '-') {
			return false
		}
	}
	return true
}

// ParseYouTubeURL extracts a validated 11-character YouTube video ID and optional
// start timestamp (in seconds) from a YouTube URL or OCR-extracted address bar string.
// Supports youtube.com/watch?v=..., youtu.be/..., and youtube.com/shorts/... forms.
func ParseYouTubeURL(raw string) (videoID string, ytStartSec int, ok bool) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", 0, false
	}

	if m := reWatchURL.FindStringSubmatch(raw); len(m) >= 2 {
		params := parseQueryLenient(m[1])
		id, valid := normalizeYouTubeCandidateID(params["v"])
		if !valid {
			return "", 0, false
		}
		startSec := parseYouTubeTimestamp(params["t"])
		if startSec == 0 {
			startSec = parseYouTubeTimestamp(params["start"])
		}
		return id, startSec, true
	}

	if m := reShortBe.FindStringSubmatch(raw); len(m) >= 2 {
		id, valid := normalizeYouTubeCandidateID(m[1])
		if !valid {
			return "", 0, false
		}
		var startSec int
		if len(m) >= 3 && m[2] != "" {
			params := parseQueryLenient(m[2])
			startSec = parseYouTubeTimestamp(params["t"])
			if startSec == 0 {
				startSec = parseYouTubeTimestamp(params["start"])
			}
		}
		return id, startSec, true
	}

	if m := reShortsURL.FindStringSubmatch(raw); len(m) >= 2 {
		id, valid := normalizeYouTubeCandidateID(m[1])
		if !valid {
			return "", 0, false
		}
		var startSec int
		if len(m) >= 3 && m[2] != "" {
			params := parseQueryLenient(m[2])
			startSec = parseYouTubeTimestamp(params["t"])
			if startSec == 0 {
				startSec = parseYouTubeTimestamp(params["start"])
			}
		}
		return id, startSec, true
	}

	return "", 0, false
}

// normalizeYouTubeCandidateID validates an 11-char YouTube ID, strips stray internal
// whitespace inserted by Vision LLM / OCR (e.g. "O7STvvqdv dA"), and recovers common
// 1-char -> 2-char OCR glyph splits ("m" -> "rn", "w" -> "vv", "W" -> "VV")
// when OCR stretches an 11-char ID into 12 characters.
func normalizeYouTubeCandidateID(id string) (string, bool) {
	if IsValidYouTubeID(id) {
		return id, true
	}
	if strings.IndexFunc(id, unicode.IsSpace) >= 0 {
		var b strings.Builder
		b.Grow(len(id))
		for _, r := range id {
			if !unicode.IsSpace(r) {
				b.WriteRune(r)
			}
		}
		id = b.String()
		if IsValidYouTubeID(id) {
			return id, true
		}
	}
	if len(id) == 12 {
		for _, pair := range [][2]string{
			{"rn", "m"},
			{"vv", "w"},
			{"VV", "W"},
		} {
			if strings.Contains(id, pair[0]) {
				collapsed := strings.Replace(id, pair[0], pair[1], 1)
				if IsValidYouTubeID(collapsed) {
					return collapsed, true
				}
			}
		}
	}
	return "", false
}

func parseQueryLenient(q string) map[string]string {
	out := make(map[string]string)
	if vals, err := url.ParseQuery(q); err == nil {
		for k, v := range vals {
			if len(v) > 0 {
				out[strings.ToLower(k)] = v[0]
			}
		}
		return out
	}
	for _, part := range strings.Split(q, "&") {
		if part == "" {
			continue
		}
		k, v, found := strings.Cut(part, "=")
		if !found {
			continue
		}
		out[strings.ToLower(strings.TrimSpace(k))] = strings.TrimSpace(v)
	}
	return out
}

func parseYouTubeTimestamp(raw string) int {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	if n, err := strconv.Atoi(raw); err == nil {
		if n > 0 {
			return n
		}
		return 0
	}
	m := reYTTimestamp.FindStringSubmatch(raw)
	if len(m) != 4 || (m[1] == "" && m[2] == "" && m[3] == "") {
		return 0
	}
	var total int
	if m[1] != "" {
		if h, err := strconv.Atoi(m[1]); err == nil && h > 0 {
			total += h * 3600
		}
	}
	if m[2] != "" {
		if mins, err := strconv.Atoi(m[2]); err == nil && mins > 0 {
			total += mins * 60
		}
	}
	if m[3] != "" {
		if secs, err := strconv.Atoi(m[3]); err == nil && secs > 0 {
			total += secs
		}
	}
	return total
}

// ParseISO8601Duration parses a YouTube ISO-8601 duration string (e.g. "PT1H2M3S", "PT12M", "PT45S")
// and returns its duration in milliseconds. Returns 0 for invalid or empty inputs.
func ParseISO8601Duration(raw string) int64 {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	m := reISODur.FindStringSubmatch(raw)
	if len(m) != 5 {
		return 0
	}
	if m[1] == "" && m[2] == "" && m[3] == "" && m[4] == "" {
		return 0
	}

	var totalSec int64
	if m[1] != "" {
		if d, err := strconv.ParseInt(m[1], 10, 64); err == nil {
			totalSec += d * 86400
		}
	}
	if m[2] != "" {
		if h, err := strconv.ParseInt(m[2], 10, 64); err == nil {
			totalSec += h * 3600
		}
	}
	if m[3] != "" {
		if mins, err := strconv.ParseInt(m[3], 10, 64); err == nil {
			totalSec += mins * 60
		}
	}
	if m[4] != "" {
		if secs, err := strconv.ParseInt(m[4], 10, 64); err == nil {
			totalSec += secs
		}
	}
	if totalSec < 0 {
		return 0
	}
	return totalSec * 1000
}

func normalizeAlphaNum(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := true
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
			lastSpace = false
		} else if !lastSpace {
			b.WriteByte(' ')
			lastSpace = true
		}
	}
	return strings.TrimSpace(b.String())
}

// cleanTabTitleHint strips Chrome's trailing " - YouTube" / " - You..." suffix and
// normalizes whitespace from an extracted browser tab title. Returns "" when
// no meaningful video title text remains.
func cleanTabTitleHint(raw string) string {
	s := strings.Join(strings.Fields(strings.TrimSpace(raw)), " ")
	if s == "" {
		return ""
	}
	s = strings.TrimSpace(reTrailingYouTubeTab.ReplaceAllString(s, ""))
	if s == "" || strings.EqualFold(s, "youtube") || normalizeAlphaNum(s) == "" {
		return ""
	}
	return s
}

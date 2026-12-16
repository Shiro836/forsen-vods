package links

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const (
	defaultYouTubeAPIBase    = "https://www.googleapis.com/youtube/v3"
	defaultYouTubeOEmbedBase = "https://www.youtube.com/oembed"
	maxYouTubeBatchSize      = 50
	defaultMaxCandidates     = 50
)

// VideoMeta holds verified YouTube video metadata resolved via YouTube Data API v3 or oEmbed.
type VideoMeta struct {
	ID           string `json:"id"`
	Title        string `json:"title"`
	ChannelName  string `json:"channel_name"`
	ChannelURL   string `json:"channel_url"`
	ThumbnailURL string `json:"thumbnail_url"`
	DurationMS   int64  `json:"duration_ms"`
	Verified     bool   `json:"verified"`
}

var (
	reWatchURL  = regexp.MustCompile(`(?i)(?:https?://)?(?:(?:www|m|music)\.)?youtube\.com/watch\?([^\s"'<>#]+)`)
	reShortBe   = regexp.MustCompile(`(?i)(?:https?://)?(?:www\.)?youtu\.be/([A-Za-z0-9_-]+)(?:\?([^\s"'<>#]+))?`)
	reShortsURL = regexp.MustCompile(`(?i)(?:https?://)?(?:(?:www|m)\.)?youtube\.com/shorts/([A-Za-z0-9_-]+)(?:\?([^\s"'<>#]+))?`)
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

// normalizeYouTubeCandidateID validates an 11-char YouTube ID and recovers common
// 1-char -> 2-char OCR glyph splits ("m" -> "rn", "w" -> "vv", "W" -> "VV")
// when OCR stretches an 11-char ID into 12 characters.
func normalizeYouTubeCandidateID(id string) (string, bool) {
	if IsValidYouTubeID(id) {
		return id, true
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

// ExpandHomoglyphs generates OCR homoglyph candidate variants for rawID in
// Hamming-distance order (original rawID always at index 0, then 1-char flips,
// then 2-char flips, etc.), capped at maxCandidates (default 50).
// Confusable groups: {'I','l','1'} and {'0','O','Q','o'}.
func ExpandHomoglyphs(rawID string, maxCandidates int) []string {
	if rawID == "" {
		return nil
	}
	if maxCandidates <= 0 {
		maxCandidates = defaultMaxCandidates
	}

	out := make([]string, 0, min(maxCandidates, 16))
	out = append(out, rawID)
	if maxCandidates == 1 {
		return out
	}

	type confPos struct {
		idx  int
		alts []byte
	}
	var positions []confPos
	for i := 0; i < len(rawID); i++ {
		if alts := homoglyphAlternatives(rawID[i]); len(alts) > 0 {
			positions = append(positions, confPos{idx: i, alts: alts})
		}
	}
	if len(positions) == 0 {
		return out
	}

	buf := []byte(rawID)
	var emit func(startPos, remaining int)
	emit = func(startPos, remaining int) {
		if len(out) >= maxCandidates {
			return
		}
		if remaining == 0 {
			out = append(out, string(buf))
			return
		}
		limit := len(positions) - remaining
		for p := startPos; p <= limit; p++ {
			cp := positions[p]
			orig := buf[cp.idx]
			for _, alt := range cp.alts {
				buf[cp.idx] = alt
				emit(p+1, remaining-1)
				if len(out) >= maxCandidates {
					buf[cp.idx] = orig
					return
				}
			}
			buf[cp.idx] = orig
		}
	}

	for dist := 1; dist <= len(positions) && len(out) < maxCandidates; dist++ {
		emit(0, dist)
	}
	return out
}

func homoglyphAlternatives(c byte) []byte {
	switch c {
	case 'I':
		return []byte{'l', '1'}
	case 'l':
		return []byte{'I', '1'}
	case '1':
		return []byte{'I', 'l'}
	case '0':
		return []byte{'O', 'Q', 'o'}
	case 'O':
		return []byte{'0', 'Q', 'o'}
	case 'Q':
		return []byte{'0', 'O', 'o'}
	case 'o':
		return []byte{'0', 'O', 'Q'}
	default:
		return nil
	}
}

// ExpandSecondaryOCRVariants generates second-stage OCR recovery candidates for rawID
// using single-position same-shape case/glyph flips (and, if batch capacity remains,
// 1-primary + 1-secondary pairs), capped at maxCandidates (default 50).
// Intended strictly for batched YouTube Data API v3 calls (<=50 IDs in 1 API unit)
// when primary homoglyph resolution returns 0 matches.
func ExpandSecondaryOCRVariants(rawID string, maxCandidates int) []string {
	if rawID == "" {
		return nil
	}
	if maxCandidates <= 0 {
		maxCandidates = defaultMaxCandidates
	}

	seen := map[string]struct{}{rawID: {}}
	out := make([]string, 0, min(maxCandidates, 32))
	buf := []byte(rawID)

	// Stage 2A: single-position same-shape case/glyph flips (Hamming distance 1).
	for i := 0; i < len(rawID) && len(out) < maxCandidates; i++ {
		alts := secondaryOCRAlternatives(rawID[i])
		if len(alts) == 0 {
			continue
		}
		orig := buf[i]
		for _, alt := range alts {
			buf[i] = alt
			cand := string(buf)
			if _, dup := seen[cand]; !dup {
				seen[cand] = struct{}{}
				out = append(out, cand)
				if len(out) >= maxCandidates {
					break
				}
			}
		}
		buf[i] = orig
	}

	// Stage 2B: if batch slots remain, pair 1 primary homoglyph flip with 1 secondary flip
	// at a distinct position so simultaneous OCR errors (e.g. 'U'->'u' + '0'->'Q') resolve
	// within the same single 50-ID API v3 request.
	for i := 0; i < len(rawID) && len(out) < maxCandidates; i++ {
		pAlts := homoglyphAlternatives(rawID[i])
		if len(pAlts) == 0 {
			continue
		}
		origI := buf[i]
		for _, pAlt := range pAlts {
			buf[i] = pAlt
			for j := 0; j < len(rawID) && len(out) < maxCandidates; j++ {
				if j == i {
					continue
				}
				sAlts := secondaryOCRAlternatives(rawID[j])
				if len(sAlts) == 0 {
					continue
				}
				origJ := buf[j]
				for _, sAlt := range sAlts {
					buf[j] = sAlt
					cand := string(buf)
					if _, dup := seen[cand]; !dup {
						seen[cand] = struct{}{}
						out = append(out, cand)
						if len(out) >= maxCandidates {
							break
						}
					}
				}
				buf[j] = origJ
			}
		}
		buf[i] = origI
	}

	return out
}

func secondaryOCRAlternatives(c byte) []byte {
	switch c {
	case 'c':
		return []byte{'C'}
	case 'C':
		return []byte{'c'}
	case 'u':
		return []byte{'U'}
	case 'U':
		return []byte{'u'}
	case 'p':
		return []byte{'P'}
	case 'P':
		return []byte{'p'}
	case 'v':
		return []byte{'V'}
	case 'V':
		return []byte{'v'}
	case 'w':
		return []byte{'W'}
	case 'W':
		return []byte{'w'}
	case 's':
		return []byte{'S', '5'}
	case 'S':
		return []byte{'s', '5'}
	case '5':
		return []byte{'S', 's'}
	case 'x':
		return []byte{'X'}
	case 'X':
		return []byte{'x'}
	case 'z':
		return []byte{'Z', '2'}
	case 'Z':
		return []byte{'z', '2'}
	case '2':
		return []byte{'Z', 'z'}
	case 'k':
		return []byte{'K'}
	case 'K':
		return []byte{'k'}
	case 'j':
		return []byte{'J'}
	case 'J':
		return []byte{'j'}
	case 'i':
		return []byte{'l', 'I', '1'}
	case 'l', 'I', '1':
		return []byte{'i'}
	case '8':
		return []byte{'B'}
	case 'B':
		return []byte{'8'}
	case '6':
		return []byte{'G'}
	case 'G':
		return []byte{'6'}
	case 'n':
		return []byte{'h'}
	case 'h':
		return []byte{'n'}
	default:
		return nil
	}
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

// YouTubeResolver verifies and resolves YouTube video metadata via YouTube Data API v3
// (batched up to 50 IDs per request) with a keyless YouTube oEmbed fallback.
type YouTubeResolver struct {
	apiKey        string
	httpClient    *http.Client
	apiBaseURL    string
	oembedBaseURL string
}

// NewYouTubeResolver constructs a YouTubeResolver. When apiKey is empty, resolution
// automatically falls back to YouTube's keyless oEmbed endpoint.
func NewYouTubeResolver(apiKey string, httpClient *http.Client) *YouTubeResolver {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &YouTubeResolver{
		apiKey:        strings.TrimSpace(apiKey),
		httpClient:    httpClient,
		apiBaseURL:    defaultYouTubeAPIBase,
		oembedBaseURL: defaultYouTubeOEmbedBase,
	}
}

// ResolveBatch resolves a slice of candidate YouTube video IDs and returns a map of
// verified video ID -> VideoMeta for all IDs that exist on YouTube.
func (r *YouTubeResolver) ResolveBatch(ctx context.Context, candidateIDs []string) (map[string]VideoMeta, error) {
	seen := make(map[string]struct{}, len(candidateIDs))
	unique := make([]string, 0, len(candidateIDs))
	for _, id := range candidateIDs {
		id = strings.TrimSpace(id)
		if !IsValidYouTubeID(id) {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}

	results := make(map[string]VideoMeta)
	if len(unique) == 0 {
		return results, nil
	}

	if r.apiKey != "" {
		for start := 0; start < len(unique); start += maxYouTubeBatchSize {
			end := start + maxYouTubeBatchSize
			if end > len(unique) {
				end = len(unique)
			}
			chunkMeta, err := r.fetchDataAPIBatch(ctx, unique[start:end])
			if err != nil {
				return nil, err
			}
			for id, meta := range chunkMeta {
				results[id] = meta
			}
		}
		return results, nil
	}

	var firstErr error
	for _, id := range unique {
		meta, err := r.fetchOEmbed(ctx, id)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if meta != nil {
			results[meta.ID] = *meta
		}
	}
	if len(results) == 0 && firstErr != nil {
		return nil, firstErr
	}
	return results, nil
}

// ResolveCandidateGroup expands OCR homoglyphs for rawID (up to 50 candidates) and resolves
// the matching YouTube video. When apiKey is configured and primary homoglyphs return 0 matches,
// a single batched second-stage probe tests single-position same-shape case/glyph flips (<=50 IDs).
// When multiple candidates exist, tabTitleHint is used to pick the best title match.
// Returns (nil, nil) if no candidate matches an existing video.
func (r *YouTubeResolver) ResolveCandidateGroup(ctx context.Context, rawID string, tabTitleHint string) (*VideoMeta, error) {
	rawID = strings.TrimSpace(rawID)
	candidates := ExpandHomoglyphs(rawID, defaultMaxCandidates)
	if len(candidates) == 0 {
		return nil, nil
	}

	// Fast path for keyless oEmbed: probe primary homoglyphs in Hamming-distance order
	// and stop at the first valid match (never spam oEmbed with secondary variants).
	if r.apiKey == "" {
		var firstErr error
		for _, id := range candidates {
			if !IsValidYouTubeID(id) {
				continue
			}
			meta, err := r.fetchOEmbed(ctx, id)
			if err != nil {
				if firstErr == nil {
					firstErr = err
				}
				continue
			}
			if meta != nil {
				return meta, nil
			}
		}
		if firstErr != nil {
			return nil, firstErr
		}
		return nil, nil
	}

	// Stage 1: Batched YouTube Data API v3 path resolves all <=50 primary candidates in 1 API call.
	matched, err := r.ResolveBatch(ctx, candidates)
	if err != nil {
		return nil, err
	}
	if len(matched) > 0 {
		return pickBestCandidateMatch(candidates, matched, tabTitleHint), nil
	}

	// Stage 2 (API v3 only): single-edit same-shape case/glyph flips in 1 extra batched call (<=50 IDs).
	seen := make(map[string]struct{}, len(candidates))
	for _, id := range candidates {
		seen[id] = struct{}{}
	}
	rawSecondary := ExpandSecondaryOCRVariants(rawID, defaultMaxCandidates)
	secondary := make([]string, 0, len(rawSecondary))
	for _, id := range rawSecondary {
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		secondary = append(secondary, id)
		if len(secondary) >= defaultMaxCandidates {
			break
		}
	}
	if len(secondary) == 0 {
		return nil, nil
	}

	matched, err = r.ResolveBatch(ctx, secondary)
	if err != nil {
		return nil, err
	}
	if len(matched) == 0 {
		return nil, nil
	}
	return pickBestCandidateMatch(secondary, matched, tabTitleHint), nil
}

func pickBestCandidateMatch(candidates []string, matched map[string]VideoMeta, tabTitleHint string) *VideoMeta {
	if len(matched) == 0 {
		return nil
	}
	if len(matched) == 1 {
		for _, meta := range matched {
			cp := meta
			return &cp
		}
	}

	// Multiple candidates exist on YouTube; score against tabTitleHint,
	// breaking ties by candidate order (smallest Hamming distance from rawID).
	var (
		bestMeta  VideoMeta
		bestScore = -1.0
		hasBest   bool
	)
	for _, id := range candidates {
		meta, ok := matched[id]
		if !ok {
			continue
		}
		score := scoreTitleHint(meta.Title, tabTitleHint)
		if !hasBest || score > bestScore {
			bestMeta = meta
			bestScore = score
			hasBest = true
		}
	}
	if !hasBest {
		return nil
	}
	return &bestMeta
}

type ytVideosResponse struct {
	Items []struct {
		ID      string `json:"id"`
		Snippet struct {
			Title        string `json:"title"`
			ChannelID    string `json:"channelId"`
			ChannelTitle string `json:"channelTitle"`
			Thumbnails   struct {
				High     *ytThumb `json:"high"`
				Medium   *ytThumb `json:"medium"`
				Standard *ytThumb `json:"standard"`
				Default  *ytThumb `json:"default"`
				Maxres   *ytThumb `json:"maxres"`
			} `json:"thumbnails"`
		} `json:"snippet"`
		ContentDetails struct {
			Duration string `json:"duration"`
		} `json:"contentDetails"`
	} `json:"items"`
}

type ytThumb struct {
	URL string `json:"url"`
}

func (r *YouTubeResolver) fetchDataAPIBatch(ctx context.Context, ids []string) (map[string]VideoMeta, error) {
	base := strings.TrimRight(r.apiBaseURL, "/")
	q := url.Values{}
	q.Set("part", "snippet,contentDetails")
	q.Set("id", strings.Join(ids, ","))
	q.Set("key", r.apiKey)

	endpoint := base + "/videos?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("links: build youtube api request: %w", err)
	}

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("links: youtube api request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, fmt.Errorf("links: read youtube api response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("links: youtube api returned status %d", resp.StatusCode)
	}

	var decoded ytVideosResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("links: decode youtube api response: %w", err)
	}

	out := make(map[string]VideoMeta, len(decoded.Items))
	for _, item := range decoded.Items {
		if item.ID == "" {
			continue
		}
		thumbURL := pickThumbnailURL(
			item.ID,
			item.Snippet.Thumbnails.High,
			item.Snippet.Thumbnails.Medium,
			item.Snippet.Thumbnails.Standard,
			item.Snippet.Thumbnails.Default,
			item.Snippet.Thumbnails.Maxres,
		)
		var channelURL string
		if item.Snippet.ChannelID != "" {
			channelURL = "https://www.youtube.com/channel/" + item.Snippet.ChannelID
		}
		out[item.ID] = VideoMeta{
			ID:           item.ID,
			Title:        strings.TrimSpace(item.Snippet.Title),
			ChannelName:  strings.TrimSpace(item.Snippet.ChannelTitle),
			ChannelURL:   channelURL,
			ThumbnailURL: thumbURL,
			DurationMS:   ParseISO8601Duration(item.ContentDetails.Duration),
			Verified:     true,
		}
	}
	return out, nil
}

func pickThumbnailURL(videoID string, thumbs ...*ytThumb) string {
	for _, t := range thumbs {
		if t != nil && strings.TrimSpace(t.URL) != "" {
			return strings.TrimSpace(t.URL)
		}
	}
	return fmt.Sprintf("https://i.ytimg.com/vi/%s/hqdefault.jpg", videoID)
}

type ytOEmbedResponse struct {
	Title        string `json:"title"`
	AuthorName   string `json:"author_name"`
	AuthorURL    string `json:"author_url"`
	ThumbnailURL string `json:"thumbnail_url"`
}

func (r *YouTubeResolver) fetchOEmbed(ctx context.Context, videoID string) (*VideoMeta, error) {
	q := url.Values{}
	q.Set("url", "https://www.youtube.com/watch?v="+videoID)
	q.Set("format", "json")

	endpoint := r.oembedBaseURL + "?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("links: build youtube oembed request: %w", err)
	}

	resp, err := r.httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("links: youtube oembed request failed: %w", err)
	}
	defer resp.Body.Close()

	// 400/401/403/404 from oEmbed mean the video does not exist or is private/unavailable.
	if resp.StatusCode == http.StatusBadRequest ||
		resp.StatusCode == http.StatusUnauthorized ||
		resp.StatusCode == http.StatusForbidden ||
		resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, nil
	}

	body, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return nil, fmt.Errorf("links: read youtube oembed response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("links: youtube oembed returned status %d", resp.StatusCode)
	}

	var decoded ytOEmbedResponse
	if err := json.Unmarshal(body, &decoded); err != nil {
		return nil, fmt.Errorf("links: decode youtube oembed response: %w", err)
	}
	thumbURL := strings.TrimSpace(decoded.ThumbnailURL)
	if thumbURL == "" {
		thumbURL = fmt.Sprintf("https://i.ytimg.com/vi/%s/hqdefault.jpg", videoID)
	}

	return &VideoMeta{
		ID:           videoID,
		Title:        strings.TrimSpace(decoded.Title),
		ChannelName:  strings.TrimSpace(decoded.AuthorName),
		ChannelURL:   strings.TrimSpace(decoded.AuthorURL),
		ThumbnailURL: thumbURL,
		DurationMS:   0,
		Verified:     true,
	}, nil
}

func scoreTitleHint(title, hint string) float64 {
	normTitle := normalizeAlphaNum(title)
	normHint := normalizeAlphaNum(hint)
	if normTitle == "" || normHint == "" {
		return 0
	}

	// Browser tab titles are truncated prefixes of the video title (plus optional " - YouTube").
	normHint = strings.TrimSuffix(normHint, " youtube")
	normHint = strings.TrimSpace(normHint)
	if normHint == "" {
		return 0
	}

	var score float64

	// 1. Prefix character overlap (strong signal for truncated browser tab titles).
	maxPrefix := min(len(normTitle), len(normHint))
	matchedPrefix := 0
	for matchedPrefix < maxPrefix && normTitle[matchedPrefix] == normHint[matchedPrefix] {
		matchedPrefix++
	}
	if len(normHint) > 0 {
		score += 2.0 * (float64(matchedPrefix) / float64(len(normHint)))
	}

	// 2. Token overlap (handles noisy leading/trailing characters in OCR tab text).
	hintTokens := strings.Fields(normHint)
	titleTokens := strings.Fields(normTitle)
	if len(hintTokens) > 0 && len(titleTokens) > 0 {
		titleSet := make(map[string]struct{}, len(titleTokens))
		for _, t := range titleTokens {
			titleSet[t] = struct{}{}
		}
		hits := 0
		for _, ht := range hintTokens {
			if _, ok := titleSet[ht]; ok {
				hits++
				continue
			}
			// Partial prefix match for truncated final token on the tab.
			if len(ht) >= 3 {
				for _, tt := range titleTokens {
					if strings.HasPrefix(tt, ht) {
						hits++
						break
					}
				}
			}
		}
		score += float64(hits) / float64(len(hintTokens))
	}

	return score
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
// normalizes whitespace from an OCR-extracted browser tab title. Returns "" when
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

func compactAlphaNum(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range strings.ToLower(s) {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		}
	}
	return b.String()
}

// matchFullTitleFromSparseOCR searches multiline sparse OCR text (tesseract --psm 11)
// from the lower browser page body for the full untruncated video title matching Chrome's
// truncated tabTitleHint. Falls back cleanly to the cleaned tabHint if no longer match exists.
func matchFullTitleFromSparseOCR(tabHint string, sparseOCR string) string {
	cleanHint := cleanTabTitleHint(tabHint)
	if cleanHint == "" {
		return ""
	}

	baseHint := strings.TrimRight(cleanHint, ".… ")
	baseHintRuneLen := len([]rune(baseHint))
	if baseHintRuneLen < 8 {
		return cleanHint
	}

	hintRunes := []rune(compactAlphaNum(baseHint))
	if len(hintRunes) < 8 {
		return cleanHint
	}

	var (
		bestLine     string
		bestAligned  int
		bestPrefix   int
		bestCleanLen int
	)

	for _, rawLine := range strings.Split(sparseOCR, "\n") {
		cleanLine := strings.Join(strings.Fields(strings.TrimSpace(rawLine)), " ")
		if cleanLine == "" {
			continue
		}
		lineRuneLen := len([]rune(cleanLine))
		if lineRuneLen <= baseHintRuneLen || lineRuneLen > 120 {
			continue
		}

		lineRunes := []rune(compactAlphaNum(cleanLine))
		if len(lineRunes) < len(hintRunes)-2 {
			continue
		}

		compareLen := min(len(hintRunes), len(lineRunes))
		prefixLen := 0
		for prefixLen < compareLen && hintRunes[prefixLen] == lineRunes[prefixLen] {
			prefixLen++
		}

		alignedHits := 0
		for i := 0; i < compareLen; i++ {
			if hintRunes[i] == lineRunes[i] {
				alignedHits++
			}
		}

		prefixRatio := float64(prefixLen) / float64(len(hintRunes))
		alignedRatio := float64(alignedHits) / float64(len(hintRunes))

		// Accept either a strong contiguous prefix (>=8 alnum chars and >=70% of tabHint,
		// tolerating Chrome's right-edge fade-out glitches on the last 1-2 chars) or high
		// positional agreement (>=85% over >=12 alnum chars) for a single mid-string OCR glitch.
		matched := (prefixLen >= 8 && prefixRatio >= 0.70) ||
			(len(hintRunes) >= 12 && prefixLen >= 4 && alignedRatio >= 0.85)
		if !matched {
			continue
		}

		if bestLine == "" ||
			alignedHits > bestAligned ||
			(alignedHits == bestAligned && prefixLen > bestPrefix) ||
			(alignedHits == bestAligned && prefixLen == bestPrefix && lineRuneLen > bestCleanLen) {
			bestLine = cleanLine
			bestAligned = alignedHits
			bestPrefix = prefixLen
			bestCleanLen = lineRuneLen
		}
	}

	if bestLine != "" {
		return bestLine
	}
	return cleanHint
}

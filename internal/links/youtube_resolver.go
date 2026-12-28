package links

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	defaultYouTubeAPIBase = "https://www.googleapis.com/youtube/v3"
	maxYouTubeBatchSize   = 50
)

var errYouTubeAPIKeyRequired = errors.New("links: YOUTUBE_API_KEY is required")

// VideoMeta holds verified YouTube video metadata resolved via YouTube Data API v3.
type VideoMeta struct {
	ID               string `json:"id"`
	Title            string `json:"title"`
	ChannelID        string `json:"channel_id,omitempty"`
	ChannelName      string `json:"channel_name"`
	ChannelURL       string `json:"channel_url"`
	ChannelAvatarKey string `json:"channel_avatar_key,omitempty"`
	ThumbnailURL     string `json:"thumbnail_url"`
	DurationMS      int64  `json:"duration_ms"`
	ViewCount       *int64 `json:"view_count,omitempty"`
	Verified        bool   `json:"verified"`
	ResolutionStage string `json:"resolution_stage,omitempty"`
}

// LinkResolver verifies and resolves YouTube video metadata from raw or candidate IDs.
// Defined as a narrow consumer-side interface so tests can inject fakes or caching wrappers.
type LinkResolver interface {
	ResolveBatch(ctx context.Context, candidateIDs []string) (map[string]VideoMeta, error)
	ResolveCandidateGroup(ctx context.Context, rawID string, tabTitleHint string) (*VideoMeta, error)
}

var _ LinkResolver = (*YouTubeResolver)(nil)

// YouTubeResolver verifies and resolves YouTube video metadata via YouTube Data API v3
// (batched up to 50 IDs per request).
type YouTubeResolver struct {
	apiKey     string
	httpClient *http.Client
	apiBaseURL string
}

// NewYouTubeResolver constructs a YouTubeResolver backed by YouTube Data API v3.
func NewYouTubeResolver(apiKey string, httpClient *http.Client) *YouTubeResolver {
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 15 * time.Second}
	}
	return &YouTubeResolver{
		apiKey:     strings.TrimSpace(apiKey),
		httpClient: httpClient,
		apiBaseURL: defaultYouTubeAPIBase,
	}
}

// ResolveBatch resolves a slice of candidate YouTube video IDs and returns a map of
// verified video ID -> VideoMeta for all IDs that exist on YouTube.
func (r *YouTubeResolver) ResolveBatch(ctx context.Context, candidateIDs []string) (map[string]VideoMeta, error) {
	if r.apiKey == "" {
		return nil, errYouTubeAPIKeyRequired
	}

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

// ResolveCandidateGroup expands OCR homoglyphs for rawID (up to 100 primary candidates
// in at most 2 batched 50-ID API calls) and resolves the matching YouTube video.
// When primary homoglyphs return 0 matches, a single batched second-stage probe tests
// single-position visually similar flips and collapsed double-underscore/dash recovery
// (<=50 IDs). When multiple candidates exist, tabTitleHint picks the best title match.
// Returns (nil, nil) if no candidate matches an existing video.
func (r *YouTubeResolver) ResolveCandidateGroup(ctx context.Context, rawID string, tabTitleHint string) (*VideoMeta, error) {
	if r.apiKey == "" {
		return nil, errYouTubeAPIKeyRequired
	}

	rawID = strings.TrimSpace(rawID)
	candidates := ExpandHomoglyphs(rawID, maxPrimaryCandidates)
	if len(candidates) == 0 {
		return nil, nil
	}

	// Stage 1: Batched YouTube Data API v3 path resolves up to 100 primary candidates
	// in chunks of 50, stopping after the first chunk with a match to save API quota.
	for start := 0; start < len(candidates); start += maxYouTubeBatchSize {
		end := min(start+maxYouTubeBatchSize, len(candidates))
		chunk := candidates[start:end]
		matched, err := r.ResolveBatch(ctx, chunk)
		if err != nil {
			return nil, err
		}
		if len(matched) > 0 {
			best := pickBestCandidateMatch(chunk, matched, tabTitleHint)
			if best != nil {
				best.ResolutionStage = "api_primary"
			}
			return best, nil
		}
	}

	// Stage 2: single-edit visually similar flips + collapsed "__"/"--" recovery in 1 batched call (<=50 IDs).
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

	matched, err := r.ResolveBatch(ctx, secondary)
	if err != nil {
		return nil, err
	}
	if len(matched) == 0 {
		return nil, nil
	}
	best := pickBestCandidateMatch(secondary, matched, tabTitleHint)
	if best != nil {
		best.ResolutionStage = "api_secondary"
	}
	return best, nil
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
		Statistics struct {
			ViewCount string `json:"viewCount"`
		} `json:"statistics"`
	} `json:"items"`
}

type ytThumb struct {
	URL string `json:"url"`
}

func (r *YouTubeResolver) fetchDataAPIBatch(ctx context.Context, ids []string) (map[string]VideoMeta, error) {
	base := strings.TrimRight(r.apiBaseURL, "/")
	q := url.Values{}
	q.Set("part", "snippet,contentDetails,statistics")
	q.Set("id", strings.Join(ids, ","))
	q.Set("key", r.apiKey)

	endpoint := base + "/videos?" + q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, fmt.Errorf("links: build youtube api request: %w", err)
	}

	reqStart := time.Now()
	resp, err := r.httpClient.Do(req)
	metrics.YouTubeAPIDurationSeconds.WithLabelValues("videos").Observe(time.Since(reqStart).Seconds())
	if err != nil {
		metrics.YouTubeAPIRequestsTotal.WithLabelValues("videos", "error").Inc()
		return nil, fmt.Errorf("links: youtube api request failed: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		metrics.YouTubeAPIRequestsTotal.WithLabelValues("videos", "error").Inc()
		return nil, fmt.Errorf("links: read youtube api response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		metrics.YouTubeAPIRequestsTotal.WithLabelValues("videos", "error").Inc()
		return nil, fmt.Errorf("links: youtube api returned status %d", resp.StatusCode)
	}
	metrics.YouTubeAPIRequestsTotal.WithLabelValues("videos", "ok").Inc()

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
		var viewCount *int64
		if rawViews := strings.TrimSpace(item.Statistics.ViewCount); rawViews != "" {
			if parsed, err := strconv.ParseInt(rawViews, 10, 64); err == nil && parsed >= 0 {
				viewCount = &parsed
			}
		}
		out[item.ID] = VideoMeta{
			ID:           item.ID,
			Title:        strings.TrimSpace(item.Snippet.Title),
			ChannelID:    strings.TrimSpace(item.Snippet.ChannelID),
			ChannelName:  strings.TrimSpace(item.Snippet.ChannelTitle),
			ChannelURL:   channelURL,
			ThumbnailURL: thumbURL,
			DurationMS:   ParseISO8601Duration(item.ContentDetails.Duration),
			ViewCount:    viewCount,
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

// ExtractYouTubeChannelID returns the YouTube UC... channel ID from a canonical channel URL,
// or "" if the URL is not a /channel/<id> URL.
func ExtractYouTubeChannelID(rawURL string) string {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return ""
	}
	host := strings.TrimPrefix(strings.ToLower(u.Hostname()), "www.")
	host = strings.TrimPrefix(host, "m.")
	if host != "youtube.com" && host != "youtube-nocookie.com" {
		return ""
	}
	parts := strings.Split(strings.Trim(u.Path, "/"), "/")
	if len(parts) < 2 || parts[0] != "channel" {
		return ""
	}
	cid := strings.TrimSpace(parts[1])
	if len(cid) < 4 || len(cid) > 64 {
		return ""
	}
	for i := 0; i < len(cid); i++ {
		c := cid[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
			return ""
		}
	}
	return cid
}

type ytChannelsResponse struct {
	Items []struct {
		ID      string `json:"id"`
		Snippet struct {
			Thumbnails struct {
				Default *ytThumb `json:"default"`
				Medium  *ytThumb `json:"medium"`
				High    *ytThumb `json:"high"`
			} `json:"thumbnails"`
		} `json:"snippet"`
	} `json:"items"`
}

// FetchChannelAvatars fetches profile avatar URLs (preferring 88x88 default) for YouTube channel IDs
// via YouTube Data API v3 in batches of 50. Returns an empty map when apiKey is empty.
func (r *YouTubeResolver) FetchChannelAvatars(ctx context.Context, channelIDs []string) (map[string]string, error) {
	out := make(map[string]string)
	if r.apiKey == "" || len(channelIDs) == 0 {
		return out, nil
	}
	seen := make(map[string]struct{}, len(channelIDs))
	unique := make([]string, 0, len(channelIDs))
	for _, id := range channelIDs {
		id = strings.TrimSpace(id)
		if id == "" {
			continue
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	base := strings.TrimRight(r.apiBaseURL, "/")
	for start := 0; start < len(unique); start += maxYouTubeBatchSize {
		end := min(start+maxYouTubeBatchSize, len(unique))
		q := url.Values{}
		q.Set("part", "snippet")
		q.Set("id", strings.Join(unique[start:end], ","))
		q.Set("key", r.apiKey)

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/channels?"+q.Encode(), nil)
		if err != nil {
			return nil, fmt.Errorf("links: build youtube channels request: %w", err)
		}
		reqStart := time.Now()
		resp, err := r.httpClient.Do(req)
		metrics.YouTubeAPIDurationSeconds.WithLabelValues("channels").Observe(time.Since(reqStart).Seconds())
		if err != nil {
			metrics.YouTubeAPIRequestsTotal.WithLabelValues("channels", "error").Inc()
			return nil, fmt.Errorf("links: youtube channels request failed: %w", err)
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
		resp.Body.Close()
		if readErr != nil {
			metrics.YouTubeAPIRequestsTotal.WithLabelValues("channels", "error").Inc()
			return nil, fmt.Errorf("links: read youtube channels response: %w", readErr)
		}
		if resp.StatusCode != http.StatusOK {
			metrics.YouTubeAPIRequestsTotal.WithLabelValues("channels", "error").Inc()
			return nil, fmt.Errorf("links: youtube channels returned status %d", resp.StatusCode)
		}
		metrics.YouTubeAPIRequestsTotal.WithLabelValues("channels", "ok").Inc()
		var decoded ytChannelsResponse
		if err := json.Unmarshal(body, &decoded); err != nil {
			return nil, fmt.Errorf("links: decode youtube channels response: %w", err)
		}
		for _, item := range decoded.Items {
			if item.ID == "" {
				continue
			}
			for _, t := range []*ytThumb{item.Snippet.Thumbnails.Default, item.Snippet.Thumbnails.Medium, item.Snippet.Thumbnails.High} {
				if t != nil && strings.TrimSpace(t.URL) != "" {
					out[item.ID] = strings.TrimSpace(t.URL)
					break
				}
			}
		}
	}
	return out, nil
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

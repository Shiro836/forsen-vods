package twitch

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
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	DefaultHelixTokenURL = "https://id.twitch.tv/oauth2/token"
	DefaultHelixBaseURL  = "https://api.twitch.tv/helix"

	helixTokenRefreshMargin = 5 * time.Minute
	helixMaxRateLimitRetry  = 3
	helixMaxRateLimitWait   = 60 * time.Second
	helixMinRateLimitWait   = 250 * time.Millisecond
	helixMaxBatchSize       = 100
	helixMaxErrBodyBytes    = 4096
)

// ErrNotFound is returned when a requested Twitch resource does not exist.
var ErrNotFound = errors.New("twitch: resource not found")

// APIError represents a non-2xx HTTP error response from a Twitch endpoint.
type APIError struct {
	StatusCode int
	Status     string
	Message    string
	Body       string
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("twitch api error (status %d): %s", e.StatusCode, e.Message)
	}
	if e.Body != "" {
		return fmt.Sprintf("twitch api error (status %d): %s", e.StatusCode, e.Body)
	}
	return fmt.Sprintf("twitch api error (status %d: %s)", e.StatusCode, e.Status)
}

// HelixConfig configures a HelixClient.
type HelixConfig struct {
	ClientID     string
	ClientSecret string
	HTTPClient   *http.Client
	TokenURL     string
	BaseURL      string
}

// HelixClient is a thread-safe client for the official Twitch Helix API
// authenticated with an automatically refreshed App Access Token.
type HelixClient struct {
	clientID     string
	clientSecret string
	httpClient   *http.Client
	tokenURL     string
	baseURL      string

	now func() time.Time

	tokenMu     sync.Mutex
	accessToken string
	tokenExpiry time.Time
}

// NewHelixClient creates a new HelixClient with defaults applied.
func NewHelixClient(cfg HelixConfig) (*HelixClient, error) {
	clientID := strings.TrimSpace(cfg.ClientID)
	clientSecret := strings.TrimSpace(cfg.ClientSecret)
	if clientID == "" {
		return nil, errors.New("twitch: HelixConfig.ClientID is required")
	}
	if clientSecret == "" {
		return nil, errors.New("twitch: HelixConfig.ClientSecret is required")
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}

	tokenURL := strings.TrimSpace(cfg.TokenURL)
	if tokenURL == "" {
		tokenURL = DefaultHelixTokenURL
	}

	baseURL := strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if baseURL == "" {
		baseURL = DefaultHelixBaseURL
	}

	return &HelixClient{
		clientID:     clientID,
		clientSecret: clientSecret,
		httpClient:   httpClient,
		tokenURL:     tokenURL,
		baseURL:      baseURL,
		now:          time.Now,
	}, nil
}

type oauthTokenResponse struct {
	AccessToken string `json:"access_token"`
	ExpiresIn   int64  `json:"expires_in"`
	TokenType   string `json:"token_type"`
}

func (c *HelixClient) getToken(ctx context.Context) (string, error) {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()

	if c.accessToken != "" && c.now().Add(helixTokenRefreshMargin).Before(c.tokenExpiry) {
		return c.accessToken, nil
	}

	form := url.Values{
		"client_id":     {c.clientID},
		"client_secret": {c.clientSecret},
		"grant_type":    {"client_credentials"},
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.tokenURL, strings.NewReader(form.Encode()))
	if err != nil {
		return "", fmt.Errorf("twitch: build oauth token request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("twitch: request app access token: %w", err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", parseAPIError(resp)
	}

	var tok oauthTokenResponse
	if err := json.NewDecoder(resp.Body).Decode(&tok); err != nil {
		return "", fmt.Errorf("twitch: decode app access token response: %w", err)
	}
	if tok.AccessToken == "" {
		return "", errors.New("twitch: oauth token response returned empty access_token")
	}

	c.accessToken = tok.AccessToken
	c.tokenExpiry = c.now().Add(time.Duration(tok.ExpiresIn) * time.Second)
	return c.accessToken, nil
}

func (c *HelixClient) invalidateToken(failedToken string) {
	c.tokenMu.Lock()
	defer c.tokenMu.Unlock()
	if c.accessToken == failedToken {
		c.accessToken = ""
		c.tokenExpiry = time.Time{}
	}
}

func (c *HelixClient) doGetJSON(ctx context.Context, path string, query url.Values, out any) error {
	endpoint := c.baseURL + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}

	retriedAuth := false
	rateLimitAttempts := 0

	for {
		token, err := c.getToken(ctx)
		if err != nil {
			return err
		}

		req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
		if err != nil {
			return fmt.Errorf("twitch: build helix request %s: %w", path, err)
		}
		req.Header.Set("Client-Id", c.clientID)
		req.Header.Set("Authorization", "Bearer "+token)

		reqStart := time.Now()
		resp, err := c.httpClient.Do(req)
		metrics.TwitchAPIDurationSeconds.WithLabelValues("helix", path).Observe(time.Since(reqStart).Seconds())
		if err != nil {
			metrics.TwitchAPIRequestsTotal.WithLabelValues("helix", path, "error").Inc()
			return fmt.Errorf("twitch: execute helix request %s: %w", path, err)
		}

		if resp.StatusCode == http.StatusUnauthorized && !retriedAuth {
			drainAndClose(resp.Body)
			c.invalidateToken(token)
			retriedAuth = true
			continue
		}

		if resp.StatusCode == http.StatusTooManyRequests && rateLimitAttempts < helixMaxRateLimitRetry {
			metrics.TwitchAPIRequestsTotal.WithLabelValues("helix", path, "rate_limited").Inc()
			waitDur := c.rateLimitDelay(resp.Header.Get("Ratelimit-Reset"), rateLimitAttempts)
			drainAndClose(resp.Body)
			rateLimitAttempts++

			if err := sleepWithContext(ctx, waitDur); err != nil {
				return fmt.Errorf("twitch: helix rate-limit wait interrupted: %w", err)
			}
			continue
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			if resp.StatusCode == http.StatusTooManyRequests {
				metrics.TwitchAPIRequestsTotal.WithLabelValues("helix", path, "rate_limited").Inc()
			} else {
				metrics.TwitchAPIRequestsTotal.WithLabelValues("helix", path, "error").Inc()
			}
			apiErr := parseAPIError(resp)
			drainAndClose(resp.Body)
			return apiErr
		}

		decErr := json.NewDecoder(resp.Body).Decode(out)
		drainAndClose(resp.Body)
		if decErr != nil {
			metrics.TwitchAPIRequestsTotal.WithLabelValues("helix", path, "error").Inc()
			return fmt.Errorf("twitch: decode helix response for %s: %w", path, decErr)
		}
		metrics.TwitchAPIRequestsTotal.WithLabelValues("helix", path, "ok").Inc()
		return nil
	}
}

func (c *HelixClient) rateLimitDelay(resetHeader string, attempt int) time.Duration {
	if resetHeader != "" {
		if unixSec, err := strconv.ParseInt(strings.TrimSpace(resetHeader), 10, 64); err == nil {
			wait := time.Unix(unixSec, 0).Sub(c.now()) + 100*time.Millisecond
			if wait >= helixMinRateLimitWait {
				if wait > helixMaxRateLimitWait {
					return helixMaxRateLimitWait
				}
				return wait
			}
		}
	}
	backoff := 500 * time.Millisecond << attempt
	if backoff > 10*time.Second {
		backoff = 10 * time.Second
	}
	return backoff
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func drainAndClose(r io.ReadCloser) {
	if r == nil {
		return
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(r, 64*1024))
	_ = r.Close()
}

func parseAPIError(resp *http.Response) *APIError {
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, helixMaxErrBodyBytes))
	body := strings.TrimSpace(string(raw))
	apiErr := &APIError{
		StatusCode: resp.StatusCode,
		Status:     resp.Status,
		Body:       body,
	}
	var errPayload struct {
		Message string `json:"message"`
		Error   string `json:"error"`
	}
	if json.Unmarshal(raw, &errPayload) == nil {
		if errPayload.Message != "" {
			apiErr.Message = errPayload.Message
		} else if errPayload.Error != "" {
			apiErr.Message = errPayload.Error
		}
	}
	return apiErr
}

// User represents a Twitch user returned by GET /helix/users.
type User struct {
	ID              string    `json:"id"`
	Login           string    `json:"login"`
	DisplayName     string    `json:"display_name"`
	Type            string    `json:"type"`
	BroadcasterType string    `json:"broadcaster_type"`
	Description     string    `json:"description"`
	ProfileImageURL string    `json:"profile_image_url"`
	OfflineImageURL string    `json:"offline_image_url"`
	CreatedAt       time.Time `json:"created_at"`
}

// GetUserByLogin fetches a Twitch user by login name.
func (c *HelixClient) GetUserByLogin(ctx context.Context, login string) (*User, error) {
	login = strings.ToLower(strings.TrimSpace(login))
	if login == "" {
		return nil, errors.New("twitch: login is required")
	}

	var resp struct {
		Data []User `json:"data"`
	}
	q := url.Values{"login": {login}}
	if err := c.doGetJSON(ctx, "/users", q, &resp); err != nil {
		return nil, err
	}
	if len(resp.Data) == 0 {
		return nil, fmt.Errorf("%w: user login %q", ErrNotFound, login)
	}
	u := resp.Data[0]
	return &u, nil
}

// Stream represents a live Twitch stream returned by GET /helix/streams.
type Stream struct {
	ID           string    `json:"id"`
	UserID       string    `json:"user_id"`
	UserLogin    string    `json:"user_login"`
	UserName     string    `json:"user_name"`
	GameID       string    `json:"game_id"`
	GameName     string    `json:"game_name"`
	Type         string    `json:"type"`
	Title        string    `json:"title"`
	Tags         []string  `json:"tags"`
	ViewerCount  int       `json:"viewer_count"`
	StartedAt    time.Time `json:"started_at"`
	Language     string    `json:"language"`
	ThumbnailURL string    `json:"thumbnail_url"`
	IsMature     bool      `json:"is_mature"`
}

// GetLiveStream returns the active live stream for userID, or (nil, nil) when offline.
func (c *HelixClient) GetLiveStream(ctx context.Context, userID string) (*Stream, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, errors.New("twitch: userID is required")
	}

	var resp struct {
		Data []Stream `json:"data"`
	}
	q := url.Values{"user_id": {userID}}
	if err := c.doGetJSON(ctx, "/streams", q, &resp); err != nil {
		return nil, err
	}
	if len(resp.Data) == 0 {
		return nil, nil
	}
	s := resp.Data[0]
	return &s, nil
}

// GetLiveStreamByLogin returns the active live stream for a channel login, or (nil, nil) when offline.
func (c *HelixClient) GetLiveStreamByLogin(ctx context.Context, login string) (*Stream, error) {
	login = strings.ToLower(strings.TrimSpace(login))
	if login == "" {
		return nil, errors.New("twitch: login is required")
	}

	var resp struct {
		Data []Stream `json:"data"`
	}
	q := url.Values{"user_login": {login}}
	if err := c.doGetJSON(ctx, "/streams", q, &resp); err != nil {
		return nil, err
	}
	if len(resp.Data) == 0 {
		return nil, nil
	}
	s := resp.Data[0]
	return &s, nil
}

// Game represents Twitch game/category metadata returned by GET /helix/games.
type Game struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	BoxArtURL string `json:"box_art_url"`
	IGDBID    string `json:"igdb_id"`
}

// GetGames fetches metadata for gameIDs, automatically deduplicating and chunking in batches of 100.
func (c *HelixClient) GetGames(ctx context.Context, gameIDs []string) ([]Game, error) {
	seen := make(map[string]struct{}, len(gameIDs))
	unique := make([]string, 0, len(gameIDs))
	for _, raw := range gameIDs {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}
	if len(unique) == 0 {
		return nil, nil
	}

	games := make([]Game, 0, len(unique))
	for start := 0; start < len(unique); start += helixMaxBatchSize {
		end := start + helixMaxBatchSize
		if end > len(unique) {
			end = len(unique)
		}
		q := url.Values{"id": unique[start:end]}
		var resp struct {
			Data []Game `json:"data"`
		}
		if err := c.doGetJSON(ctx, "/games", q, &resp); err != nil {
			return nil, err
		}
		games = append(games, resp.Data...)
	}
	return games, nil
}

// MutedRange represents a muted audio interval in milliseconds.
type MutedRange struct {
	OffsetMS   int64 `json:"offset_ms"`
	DurationMS int64 `json:"duration_ms"`
}

// Video represents a Twitch archived VOD returned by GET /helix/videos.
type Video struct {
	ID            string       `json:"id"`
	StreamID      string       `json:"stream_id"`
	UserID        string       `json:"user_id"`
	UserLogin     string       `json:"user_login"`
	UserName      string       `json:"user_name"`
	Title         string       `json:"title"`
	Description   string       `json:"description"`
	CreatedAt     time.Time    `json:"created_at"`
	PublishedAt   time.Time    `json:"published_at"`
	URL           string       `json:"url"`
	ThumbnailURL  string       `json:"thumbnail_url"`
	Viewable      string       `json:"viewable"`
	ViewCount     int          `json:"view_count"`
	Language      string       `json:"language"`
	Type          string       `json:"type"`
	Duration      string       `json:"duration"`
	DurationMS    int64        `json:"duration_ms"`
	MutedSegments []MutedRange `json:"muted_segments"`
}

type helixMutedSegment struct {
	Duration int64 `json:"duration"`
	Offset   int64 `json:"offset"`
}

type helixVideoWire struct {
	ID            string              `json:"id"`
	StreamID      string              `json:"stream_id"`
	UserID        string              `json:"user_id"`
	UserLogin     string              `json:"user_login"`
	UserName      string              `json:"user_name"`
	Title         string              `json:"title"`
	Description   string              `json:"description"`
	CreatedAt     time.Time           `json:"created_at"`
	PublishedAt   time.Time           `json:"published_at"`
	URL           string              `json:"url"`
	ThumbnailURL  string              `json:"thumbnail_url"`
	Viewable      string              `json:"viewable"`
	ViewCount     int                 `json:"view_count"`
	Language      string              `json:"language"`
	Type          string              `json:"type"`
	Duration      string              `json:"duration"`
	MutedSegments []helixMutedSegment `json:"muted_segments"`
}

func (w helixVideoWire) toVideo() (Video, error) {
	durMS, err := ParseTwitchDuration(w.Duration)
	if err != nil {
		return Video{}, fmt.Errorf("twitch: parse duration %q for video %s: %w", w.Duration, w.ID, err)
	}

	var muted []MutedRange
	if len(w.MutedSegments) > 0 {
		muted = make([]MutedRange, len(w.MutedSegments))
		for i, ms := range w.MutedSegments {
			muted[i] = MutedRange{
				OffsetMS:   ms.Offset * 1000,
				DurationMS: ms.Duration * 1000,
			}
		}
	}

	return Video{
		ID:            w.ID,
		StreamID:      w.StreamID,
		UserID:        w.UserID,
		UserLogin:     w.UserLogin,
		UserName:      w.UserName,
		Title:         w.Title,
		Description:   w.Description,
		CreatedAt:     w.CreatedAt,
		PublishedAt:   w.PublishedAt,
		URL:           w.URL,
		ThumbnailURL:  w.ThumbnailURL,
		Viewable:      w.Viewable,
		ViewCount:     w.ViewCount,
		Language:      w.Language,
		Type:          w.Type,
		Duration:      w.Duration,
		DurationMS:    durMS,
		MutedSegments: muted,
	}, nil
}

// GetArchiveVideos paginates GET /helix/videos?user_id=...&type=archive up to limit videos.
// If limit <= 0, all available archive pages are fetched.
func (c *HelixClient) GetArchiveVideos(ctx context.Context, userID string, limit int) ([]Video, error) {
	userID = strings.TrimSpace(userID)
	if userID == "" {
		return nil, errors.New("twitch: userID is required")
	}

	var videos []Video
	cursor := ""

	for {
		batchSize := helixMaxBatchSize
		if limit > 0 {
			remaining := limit - len(videos)
			if remaining <= 0 {
				break
			}
			if remaining < batchSize {
				batchSize = remaining
			}
		}

		q := url.Values{
			"user_id": {userID},
			"type":    {"archive"},
			"first":   {strconv.Itoa(batchSize)},
		}
		if cursor != "" {
			q.Set("after", cursor)
		}

		var resp struct {
			Data       []helixVideoWire `json:"data"`
			Pagination struct {
				Cursor string `json:"cursor"`
			} `json:"pagination"`
		}
		if err := c.doGetJSON(ctx, "/videos", q, &resp); err != nil {
			return nil, err
		}

		if len(resp.Data) == 0 {
			break
		}

		for _, w := range resp.Data {
			v, err := w.toVideo()
			if err != nil {
				return nil, err
			}
			videos = append(videos, v)
			if limit > 0 && len(videos) >= limit {
				return videos, nil
			}
		}

		if resp.Pagination.Cursor == "" || resp.Pagination.Cursor == cursor {
			break
		}
		cursor = resp.Pagination.Cursor
	}

	return videos, nil
}

// GetVideoByID fetches a single Twitch video by ID.
func (c *HelixClient) GetVideoByID(ctx context.Context, vodID string) (*Video, error) {
	vodID = strings.TrimSpace(vodID)
	if vodID == "" {
		return nil, errors.New("twitch: vodID is required")
	}

	var resp struct {
		Data []helixVideoWire `json:"data"`
	}
	q := url.Values{"id": {vodID}}
	if err := c.doGetJSON(ctx, "/videos", q, &resp); err != nil {
		return nil, err
	}
	if len(resp.Data) == 0 {
		return nil, fmt.Errorf("%w: video %q", ErrNotFound, vodID)
	}
	v, err := resp.Data[0].toVideo()
	if err != nil {
		return nil, err
	}
	return &v, nil
}

// ParseTwitchDuration parses a Twitch Helix duration string (e.g. "5h12m30s", "45m12s", "30s", "1d2h3m4s")
// into milliseconds.
func ParseTwitchDuration(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("twitch: empty duration string")
	}

	var totalMS int64
	i := 0
	n := len(s)
	parsedAny := false

	for i < n {
		start := i
		for i < n && s[i] >= '0' && s[i] <= '9' {
			i++
		}
		if i == start || i >= n {
			return 0, fmt.Errorf("twitch: invalid duration %q", s)
		}

		val, err := strconv.ParseInt(s[start:i], 10, 64)
		if err != nil || val < 0 {
			return 0, fmt.Errorf("twitch: invalid duration value in %q", s)
		}

		unit := s[i]
		i++

		var mult int64
		switch unit {
		case 'd':
			mult = 24 * 60 * 60 * 1000
		case 'h':
			mult = 60 * 60 * 1000
		case 'm':
			mult = 60 * 1000
		case 's':
			mult = 1000
		default:
			return 0, fmt.Errorf("twitch: unsupported duration unit %q in %q", string(unit), s)
		}

		totalMS += val * mult
		parsedAny = true
	}

	if !parsedAny {
		return 0, fmt.Errorf("twitch: invalid duration %q", s)
	}
	return totalMS, nil
}

// BadgeVersion represents a single version within a Twitch chat badge set.
type BadgeVersion struct {
	ID          string `json:"id"`
	ImageURL1x  string `json:"image_url_1x"`
	ImageURL2x  string `json:"image_url_2x"`
	ImageURL4x  string `json:"image_url_4x"`
	Title       string `json:"title"`
	Description string `json:"description"`
	ClickAction string `json:"click_action"`
	ClickURL    string `json:"click_url"`
}

// BadgeSet represents a group of Twitch chat badge versions (e.g. "subscriber", "moderator").
type BadgeSet struct {
	SetID    string         `json:"set_id"`
	Versions []BadgeVersion `json:"versions"`
}

// GetGlobalChatBadges fetches Twitch's global chat badge sets.
func (c *HelixClient) GetGlobalChatBadges(ctx context.Context) ([]BadgeSet, error) {
	var resp struct {
		Data []BadgeSet `json:"data"`
	}
	if err := c.doGetJSON(ctx, "/chat/badges/global", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Data, nil
}

// GetChannelChatBadges fetches channel-specific chat badge sets for broadcasterID.
func (c *HelixClient) GetChannelChatBadges(ctx context.Context, broadcasterID string) ([]BadgeSet, error) {
	broadcasterID = strings.TrimSpace(broadcasterID)
	if broadcasterID == "" {
		return nil, errors.New("twitch: broadcasterID is required")
	}

	var resp struct {
		Data []BadgeSet `json:"data"`
	}
	q := url.Values{"broadcaster_id": {broadcasterID}}
	if err := c.doGetJSON(ctx, "/chat/badges", q, &resp); err != nil {
		return nil, err
	}
	return resp.Data, nil
}

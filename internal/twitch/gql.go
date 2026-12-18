package twitch

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/Shiro836/forsen-vods/internal/metrics"
)

const (
	DefaultGQLClientID = "kimne78kx3ncx6brgo4mv6wki5h1ko"
	DefaultGQLEndpoint = "https://gql.twitch.tv/gql"

	// Persisted query hashes for Twitch GQL VOD metadata & chat replay.
	VODChaptersQueryHash = "71835d5ef425e154bf282453a926d99b328cdc5e32f36d3a209d0f4778b41203"
	VODCommentsQueryHash = "b70a3591ff0f4e0313d126c6a1502d79a1c02baebb288227c582044aa76adf6a"

	deviceIDLength   = 32
	deviceIDAlphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
)

const playbackAccessTokenInlineQuery = `query PlaybackAccessToken_Template($login: String!, $isLive: Boolean!, $vodID: ID!, $isVod: Boolean!, $playerType: String!) {
  streamPlaybackAccessToken(channelName: $login, params: {platform: "web", playerBackend: "mediaplayer", playerType: $playerType}) @include(if: $isLive) {
    value
    signature
    authorization {
      isForbidden
      forbiddenReasonCode
    }
    __typename
  }
  videoPlaybackAccessToken(id: $vodID, params: {platform: "web", playerBackend: "mediaplayer", playerType: $playerType}) @include(if: $isVod) {
    value
    signature
    __typename
  }
}`

const currentUserTurboQuery = `query CurrentUserTurbo {
  currentUser {
    id
    login
    hasTurbo
  }
}`

const turboVerifyCacheTTL = 10 * time.Minute

var (
	// ErrTurboNotActive indicates that the acquired Twitch PlaybackAccessToken does not have Turbo active.
	ErrTurboNotActive = errors.New("twitch: turbo subscription is not active on playback token")

	// ErrAdFreeAssertionFailed indicates that the acquired live PlaybackAccessToken failed the strict
	// ad-free guarantee (turbo == true && hide_ads == true).
	ErrAdFreeAssertionFailed = errors.New("twitch: ad-free playback assertion failed")
)

// GQLConfig configures a Twitch GQLClient.
type GQLConfig struct {
	ClientID          string
	TurboOAuthToken   string
	AssertTurboAdFree bool
	Endpoint          string
	HTTPClient        *http.Client
}

// DefaultGQLConfig returns a GQLConfig populated with Twitch web defaults
// and AssertTurboAdFree enabled.
func DefaultGQLConfig() GQLConfig {
	return GQLConfig{
		ClientID:          DefaultGQLClientID,
		AssertTurboAdFree: true,
		Endpoint:          DefaultGQLEndpoint,
	}
}

// GQLClient interacts with Twitch's GraphQL API for playback tokens, VOD chapters, and VOD chat replay.
type GQLClient struct {
	clientID          string
	turboOAuthToken   string
	assertTurboAdFree bool
	endpoint          string
	deviceID          string
	httpClient        *http.Client

	turboMu        sync.Mutex
	turboCheckedAt time.Time
	turboVerified  bool
}

// NewGQLClient constructs a new GQLClient with a stable random 32-character X-Device-Id.
func NewGQLClient(cfg GQLConfig) (*GQLClient, error) {
	clientID := strings.TrimSpace(cfg.ClientID)
	if clientID == "" {
		clientID = DefaultGQLClientID
	}

	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		endpoint = DefaultGQLEndpoint
	}

	token := strings.TrimSpace(cfg.TurboOAuthToken)
	if len(token) >= 6 && strings.EqualFold(token[:6], "oauth ") {
		token = strings.TrimSpace(token[6:])
	}

	httpClient := cfg.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}

	deviceID, err := generateDeviceID(deviceIDLength)
	if err != nil {
		return nil, fmt.Errorf("twitch: generate x-device-id: %w", err)
	}

	return &GQLClient{
		clientID:          clientID,
		turboOAuthToken:   token,
		assertTurboAdFree: cfg.AssertTurboAdFree,
		endpoint:          endpoint,
		deviceID:          deviceID,
		httpClient:        httpClient,
	}, nil
}

// DeviceID returns the stable X-Device-Id generated for this GQLClient instance.
func (c *GQLClient) DeviceID() string {
	return c.deviceID
}

func generateDeviceID(length int) (string, error) {
	var b strings.Builder
	b.Grow(length)
	maxIdx := big.NewInt(int64(len(deviceIDAlphabet)))
	for i := 0; i < length; i++ {
		n, err := rand.Int(rand.Reader, maxIdx)
		if err != nil {
			return "", err
		}
		b.WriteByte(deviceIDAlphabet[n.Int64()])
	}
	return b.String(), nil
}

type gqlRequest struct {
	OperationName string         `json:"operationName"`
	Query         string         `json:"query,omitempty"`
	Variables     map[string]any `json:"variables"`
	Extensions    map[string]any `json:"extensions,omitempty"`
}

type gqlError struct {
	Message string `json:"message"`
}

type gqlEnvelope struct {
	Data   json.RawMessage `json:"data"`
	Errors []gqlError      `json:"errors"`
}

func (c *GQLClient) doGQL(ctx context.Context, payload gqlRequest, out any) error {
	return c.doGQLWithOptions(ctx, payload, out, true)
}

func (c *GQLClient) doGQLWithOptions(ctx context.Context, payload gqlRequest, out any, sendDeviceID bool) error {
	bodyBytes, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("twitch: marshal gql request %s: %w", payload.OperationName, err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, bytes.NewReader(bodyBytes))
	if err != nil {
		return fmt.Errorf("twitch: build gql request %s: %w", payload.OperationName, err)
	}
	req.Header.Set("Client-ID", c.clientID)
	req.Header.Set("Content-Type", "application/json")
	if sendDeviceID && c.deviceID != "" {
		req.Header.Set("X-Device-Id", c.deviceID)
	}
	if c.turboOAuthToken != "" {
		req.Header.Set("Authorization", "OAuth "+c.turboOAuthToken)
	}

	op := payload.OperationName
	if op == "" {
		op = "query"
	}
	reqStart := time.Now()
	resp, err := c.httpClient.Do(req)
	metrics.TwitchAPIDurationSeconds.WithLabelValues("gql", op).Observe(time.Since(reqStart).Seconds())
	if err != nil {
		metrics.TwitchAPIRequestsTotal.WithLabelValues("gql", op, "error").Inc()
		return fmt.Errorf("twitch: execute gql request %s: %w", payload.OperationName, err)
	}
	defer drainAndClose(resp.Body)

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		if resp.StatusCode == http.StatusTooManyRequests {
			metrics.TwitchAPIRequestsTotal.WithLabelValues("gql", op, "rate_limited").Inc()
		} else {
			metrics.TwitchAPIRequestsTotal.WithLabelValues("gql", op, "error").Inc()
		}
		return parseAPIError(resp)
	}

	var env gqlEnvelope
	if err := json.NewDecoder(resp.Body).Decode(&env); err != nil {
		metrics.TwitchAPIRequestsTotal.WithLabelValues("gql", op, "error").Inc()
		return fmt.Errorf("twitch: decode gql envelope for %s: %w", payload.OperationName, err)
	}

	if len(env.Errors) > 0 {
		metrics.TwitchAPIRequestsTotal.WithLabelValues("gql", op, "error").Inc()
		msgs := make([]string, len(env.Errors))
		for i, e := range env.Errors {
			msgs[i] = e.Message
		}
		return fmt.Errorf("twitch: gql %s returned errors: %s", payload.OperationName, strings.Join(msgs, "; "))
	}

	if len(env.Data) == 0 || string(env.Data) == "null" {
		metrics.TwitchAPIRequestsTotal.WithLabelValues("gql", op, "error").Inc()
		return fmt.Errorf("twitch: gql %s returned empty data", payload.OperationName)
	}

	if err := json.Unmarshal(env.Data, out); err != nil {
		metrics.TwitchAPIRequestsTotal.WithLabelValues("gql", op, "error").Inc()
		return fmt.Errorf("twitch: decode gql %s data: %w", payload.OperationName, err)
	}
	metrics.TwitchAPIRequestsTotal.WithLabelValues("gql", op, "ok").Inc()
	return nil
}

// TokenAuthorization holds the authorization block embedded inside a Twitch playback token value.
type TokenAuthorization struct {
	Forbidden bool   `json:"forbidden"`
	Reason    string `json:"reason"`
}

// TokenPayload represents the structured JSON embedded in PlaybackToken.Value.
type TokenPayload struct {
	Adblock       bool               `json:"adblock"`
	Authorization TokenAuthorization `json:"authorization"`
	Channel       string             `json:"channel,omitempty"`
	Expires       int64              `json:"expires"`
	HideAds       bool               `json:"hide_ads"`
	Privileged    bool               `json:"privileged"`
	ServerAds     bool               `json:"server_ads"`
	ShowAds       bool               `json:"show_ads"`
	Turbo         bool               `json:"turbo"`
	UserID        int64              `json:"user_id"`
}

// PlaybackToken holds the raw Usher token/signature pair and its parsed JSON payload.
type PlaybackToken struct {
	Value     string
	Signature string
	Payload   TokenPayload
}

// ExpiresAt returns the token expiry time in UTC.
func (t *PlaybackToken) ExpiresAt() time.Time {
	if t == nil || t.Payload.Expires <= 0 {
		return time.Time{}
	}
	return time.Unix(t.Payload.Expires, 0).UTC()
}

type playbackAccessTokenData struct {
	StreamPlaybackAccessToken *struct {
		Value         string `json:"value"`
		Signature     string `json:"signature"`
		Authorization *struct {
			IsForbidden         bool   `json:"isForbidden"`
			ForbiddenReasonCode string `json:"forbiddenReasonCode"`
		} `json:"authorization"`
	} `json:"streamPlaybackAccessToken"`
	VideoPlaybackAccessToken *struct {
		Value     string `json:"value"`
		Signature string `json:"signature"`
	} `json:"videoPlaybackAccessToken"`
}

// GetLivePlaybackToken requests a live stream PlaybackAccessToken via inline GraphQL.
// When AssertTurboAdFree is enabled, it hard-asserts payload.Turbo && payload.HideAds
// and returns an error wrapping ErrAdFreeAssertionFailed if violated.
func (c *GQLClient) GetLivePlaybackToken(ctx context.Context, channelLogin string) (*PlaybackToken, error) {
	channelLogin = strings.ToLower(strings.TrimSpace(channelLogin))
	if channelLogin == "" {
		return nil, errors.New("twitch: channelLogin is required")
	}

	req := gqlRequest{
		OperationName: "PlaybackAccessToken_Template",
		Query:         playbackAccessTokenInlineQuery,
		Variables: map[string]any{
			"isLive":     true,
			"login":      channelLogin,
			"isVod":      false,
			"vodID":      "",
			"playerType": "site",
		},
	}

	var data playbackAccessTokenData
	if err := c.doGQL(ctx, req, &data); err != nil {
		return nil, err
	}

	tok := data.StreamPlaybackAccessToken
	if tok == nil || tok.Value == "" || tok.Signature == "" {
		return nil, fmt.Errorf("%w: live playback token unavailable for channel %q", ErrNotFound, channelLogin)
	}
	if tok.Authorization != nil && tok.Authorization.IsForbidden {
		return nil, fmt.Errorf("twitch: live playback forbidden for channel %q (reason=%q)", channelLogin, tok.Authorization.ForbiddenReasonCode)
	}

	var payload TokenPayload
	if err := json.Unmarshal([]byte(tok.Value), &payload); err != nil {
		return nil, fmt.Errorf("twitch: parse live playback token JSON payload: %w", err)
	}
	if payload.Authorization.Forbidden {
		return nil, fmt.Errorf("twitch: live playback token forbidden for channel %q (reason=%q)", channelLogin, payload.Authorization.Reason)
	}

	if c.assertTurboAdFree {
		// Twitch legacy/v2 tokens set turbo=true && hide_ads=true directly in the token JSON.
		// Twitch v3 tokens (2026+) leave legacy turbo/hide_ads false even for active Turbo accounts,
		// while populating authenticated user_id > 0; in that case we strictly verify BOTH
		// user_id > 0 AND currentUser.hasTurbo == true via GQL.
		if !payload.Turbo || !payload.HideAds {
			if payload.UserID <= 0 {
				if !payload.Turbo {
					return nil, fmt.Errorf(
						"REFUSING CAPTURE: %w (%w): channel=%q unauthenticated token (user_id=%d turbo=%v hide_ads=%v)",
						ErrAdFreeAssertionFailed,
						ErrTurboNotActive,
						channelLogin,
						payload.UserID,
						payload.Turbo,
						payload.HideAds,
					)
				}
				return nil, fmt.Errorf(
					"REFUSING CAPTURE: %w: channel=%q unauthenticated token (user_id=%d turbo=%v hide_ads=%v)",
					ErrAdFreeAssertionFailed,
					channelLogin,
					payload.UserID,
					payload.Turbo,
					payload.HideAds,
				)
			}
			if err := c.VerifyTurboAccount(ctx); err != nil {
				return nil, fmt.Errorf(
					"REFUSING CAPTURE: %w: channel=%q user_id=%d: %w",
					ErrAdFreeAssertionFailed,
					channelLogin,
					payload.UserID,
					err,
				)
			}
		}
	}

	return &PlaybackToken{
		Value:     tok.Value,
		Signature: tok.Signature,
		Payload:   payload,
	}, nil
}

// VerifyTurboAccount confirms via Twitch GQL that the configured OAuth token belongs
// to an authenticated account with active Twitch Turbo (cached for 10 minutes).
func (c *GQLClient) VerifyTurboAccount(ctx context.Context) error {
	if c.turboOAuthToken == "" {
		return fmt.Errorf("%w: no OAuth token configured", ErrTurboNotActive)
	}

	c.turboMu.Lock()
	if c.turboVerified && time.Since(c.turboCheckedAt) < turboVerifyCacheTTL {
		c.turboMu.Unlock()
		return nil
	}
	c.turboMu.Unlock()

	var data struct {
		CurrentUser *struct {
			ID       string `json:"id"`
			Login    string `json:"login"`
			HasTurbo bool   `json:"hasTurbo"`
		} `json:"currentUser"`
	}
	err := c.doGQL(ctx, gqlRequest{
		OperationName: "CurrentUserTurbo",
		Query:         currentUserTurboQuery,
		Variables:     map[string]any{},
	}, &data)
	if err != nil {
		return fmt.Errorf("%w: query currentUser: %v", ErrTurboNotActive, err)
	}
	if data.CurrentUser == nil {
		return fmt.Errorf("%w: OAuth token did not resolve to an authenticated Twitch user", ErrTurboNotActive)
	}
	if !data.CurrentUser.HasTurbo {
		return fmt.Errorf("%w: account %q (id=%s) does not have active Twitch Turbo", ErrTurboNotActive, data.CurrentUser.Login, data.CurrentUser.ID)
	}

	c.turboMu.Lock()
	c.turboVerified = true
	c.turboCheckedAt = time.Now()
	c.turboMu.Unlock()
	return nil
}

// GetVODPlaybackToken requests a VOD PlaybackAccessToken via inline GraphQL.
func (c *GQLClient) GetVODPlaybackToken(ctx context.Context, vodID string) (*PlaybackToken, error) {
	vodID = strings.TrimSpace(vodID)
	if vodID == "" {
		return nil, errors.New("twitch: vodID is required")
	}

	req := gqlRequest{
		OperationName: "PlaybackAccessToken_Template",
		Query:         playbackAccessTokenInlineQuery,
		Variables: map[string]any{
			"isLive":     false,
			"login":      "",
			"isVod":      true,
			"vodID":      vodID,
			"playerType": "site",
		},
	}

	// Omit synthetic X-Device-Id on VOD token requests: Twitch's v1/vod router serves a
	// 30-second anti-bot slate when a random X-Device-Id is sent without Client-Integrity,
	// whereas omitting X-Device-Id returns the full CloudFront VOD playlist.
	var data playbackAccessTokenData
	if err := c.doGQLWithOptions(ctx, req, &data, false); err != nil {
		return nil, err
	}

	tok := data.VideoPlaybackAccessToken
	if tok == nil || tok.Value == "" || tok.Signature == "" {
		return nil, fmt.Errorf("%w: vod playback token unavailable for vod %q", ErrNotFound, vodID)
	}

	var payload TokenPayload
	if err := json.Unmarshal([]byte(tok.Value), &payload); err != nil {
		return nil, fmt.Errorf("twitch: parse vod playback token JSON payload: %w", err)
	}
	if payload.Authorization.Forbidden {
		return nil, fmt.Errorf("twitch: vod playback token forbidden for vod %q (reason=%q)", vodID, payload.Authorization.Reason)
	}

	return &PlaybackToken{
		Value:     tok.Value,
		Signature: tok.Signature,
		Payload:   payload,
	}, nil
}

// VODChapter represents a game/category chapter marker on a Twitch VOD.
type VODChapter struct {
	OffsetMS    int64  `json:"offset_ms"`
	DurationMS  int64  `json:"duration_ms"`
	GameID      string `json:"game_id"`
	GameName    string `json:"game_name"`
	BoxArtURL   string `json:"box_art_url"`
	Description string `json:"description"`
}

type vodChaptersData struct {
	Video *struct {
		ID      string `json:"id"`
		Moments *struct {
			Edges []struct {
				Node struct {
					DurationMilliseconds int64  `json:"durationMilliseconds"`
					PositionMilliseconds int64  `json:"positionMilliseconds"`
					Description          string `json:"description"`
					Details              *struct {
						Game *struct {
							ID          string `json:"id"`
							DisplayName string `json:"displayName"`
							BoxArtURL   string `json:"boxArtURL"`
						} `json:"game"`
					} `json:"details"`
				} `json:"node"`
			} `json:"edges"`
		} `json:"moments"`
	} `json:"video"`
}

// GetVODChapters fetches VOD chapters using persisted query VideoPlayer_ChapterSelectButtonVideo.
func (c *GQLClient) GetVODChapters(ctx context.Context, vodID string) ([]VODChapter, error) {
	vodID = strings.TrimSpace(vodID)
	if vodID == "" {
		return nil, errors.New("twitch: vodID is required")
	}

	req := gqlRequest{
		OperationName: "VideoPlayer_ChapterSelectButtonVideo",
		Variables: map[string]any{
			"includePrivate": false,
			"videoID":        vodID,
		},
		Extensions: map[string]any{
			"persistedQuery": map[string]any{
				"version":    1,
				"sha256Hash": VODChaptersQueryHash,
			},
		},
	}

	var data vodChaptersData
	if err := c.doGQL(ctx, req, &data); err != nil {
		return nil, err
	}
	if data.Video == nil {
		return nil, fmt.Errorf("%w: vod %q", ErrNotFound, vodID)
	}
	if data.Video.Moments == nil || len(data.Video.Moments.Edges) == 0 {
		return nil, nil
	}

	chapters := make([]VODChapter, 0, len(data.Video.Moments.Edges))
	for _, edge := range data.Video.Moments.Edges {
		n := edge.Node
		ch := VODChapter{
			OffsetMS:    n.PositionMilliseconds,
			DurationMS:  n.DurationMilliseconds,
			Description: n.Description,
		}
		if n.Details != nil && n.Details.Game != nil {
			ch.GameID = n.Details.Game.ID
			ch.GameName = n.Details.Game.DisplayName
			ch.BoxArtURL = n.Details.Game.BoxArtURL
		}
		if ch.GameName == "" {
			ch.GameName = n.Description
		}
		chapters = append(chapters, ch)
	}
	return chapters, nil
}

// VODCommentBadge represents a badge attached to a VOD chat message.
type VODCommentBadge struct {
	SetID   string `json:"set_id"`
	Version string `json:"version"`
}

// VODCommentFragment represents a text or native Twitch emote fragment inside a VOD chat message.
type VODCommentFragment struct {
	Text    string `json:"text"`
	EmoteID string `json:"emote_id,omitempty"`
	From    int    `json:"from,omitempty"`
}

// VODComment represents a single VOD chat replay message.
type VODComment struct {
	ID                   string               `json:"id"`
	CommenterID          string               `json:"commenter_id"`
	CommenterLogin       string               `json:"commenter_login"`
	CommenterDisplayName string               `json:"commenter_display_name"`
	ContentOffsetSeconds int                  `json:"content_offset_seconds"`
	OffsetMS             int64                `json:"offset_ms"`
	CreatedAt            time.Time            `json:"created_at"`
	UserColor            string               `json:"user_color"`
	Badges               []VODCommentBadge    `json:"badges,omitempty"`
	Fragments            []VODCommentFragment `json:"fragments,omitempty"`
	Body                 string               `json:"body"`
}

// VODCommentsPage represents one paginated slice of VOD chat comments.
type VODCommentsPage struct {
	Comments    []VODComment `json:"comments"`
	HasNextPage bool         `json:"has_next_page"`
	NextCursor  string       `json:"next_cursor"`
}

type vodCommentsData struct {
	Video *struct {
		ID       string `json:"id"`
		Comments *struct {
			Edges []struct {
				Cursor string `json:"cursor"`
				Node   struct {
					ID        string `json:"id"`
					Commenter *struct {
						ID          string `json:"id"`
						Login       string `json:"login"`
						DisplayName string `json:"displayName"`
					} `json:"commenter"`
					ContentOffsetSeconds int       `json:"contentOffsetSeconds"`
					CreatedAt            time.Time `json:"createdAt"`
					Message              struct {
						Fragments []struct {
							Text  string `json:"text"`
							Emote *struct {
								EmoteID string `json:"emoteID"`
								From    int    `json:"from"`
							} `json:"emote"`
						} `json:"fragments"`
						UserBadges []struct {
							SetID   string `json:"setID"`
							Version string `json:"version"`
						} `json:"userBadges"`
						UserColor string `json:"userColor"`
					} `json:"message"`
				} `json:"node"`
			} `json:"edges"`
			PageInfo struct {
				HasNextPage     bool `json:"hasNextPage"`
				HasPreviousPage bool `json:"hasPreviousPage"`
			} `json:"pageInfo"`
		} `json:"comments"`
	} `json:"video"`
}

// GetVODCommentsPage fetches a page of VOD chat comments using persisted query
// VideoCommentsByOffsetOrCursor. If cursor is non-empty, pagination resumes from cursor;
// otherwise offsetSec (defaulting to 0 when nil) is used.
func (c *GQLClient) GetVODCommentsPage(ctx context.Context, vodID string, offsetSec *int, cursor string) (*VODCommentsPage, error) {
	vodID = strings.TrimSpace(vodID)
	if vodID == "" {
		return nil, errors.New("twitch: vodID is required")
	}

	vars := map[string]any{
		"videoID": vodID,
	}
	if cursor != "" {
		vars["cursor"] = cursor
	} else if offsetSec != nil {
		vars["contentOffsetSeconds"] = *offsetSec
	} else {
		vars["contentOffsetSeconds"] = 0
	}

	req := gqlRequest{
		OperationName: "VideoCommentsByOffsetOrCursor",
		Variables:     vars,
		Extensions: map[string]any{
			"persistedQuery": map[string]any{
				"version":    1,
				"sha256Hash": VODCommentsQueryHash,
			},
		},
	}

	var data vodCommentsData
	if err := c.doGQL(ctx, req, &data); err != nil {
		return nil, err
	}
	if data.Video == nil {
		return nil, fmt.Errorf("%w: vod %q", ErrNotFound, vodID)
	}

	page := &VODCommentsPage{}
	if data.Video.Comments == nil {
		return page, nil
	}

	edges := data.Video.Comments.Edges
	page.Comments = make([]VODComment, 0, len(edges))
	page.HasNextPage = data.Video.Comments.PageInfo.HasNextPage

	for _, edge := range edges {
		n := edge.Node
		cm := VODComment{
			ID:                   n.ID,
			ContentOffsetSeconds: n.ContentOffsetSeconds,
			OffsetMS:             int64(n.ContentOffsetSeconds) * 1000,
			CreatedAt:            n.CreatedAt,
			UserColor:            n.Message.UserColor,
		}
		if n.Commenter != nil {
			cm.CommenterID = n.Commenter.ID
			cm.CommenterLogin = n.Commenter.Login
			cm.CommenterDisplayName = n.Commenter.DisplayName
		}

		if len(n.Message.UserBadges) > 0 {
			cm.Badges = make([]VODCommentBadge, len(n.Message.UserBadges))
			for i, b := range n.Message.UserBadges {
				cm.Badges[i] = VODCommentBadge{
					SetID:   b.SetID,
					Version: b.Version,
				}
			}
		}

		if len(n.Message.Fragments) > 0 {
			cm.Fragments = make([]VODCommentFragment, len(n.Message.Fragments))
			var body strings.Builder
			for i, f := range n.Message.Fragments {
				frag := VODCommentFragment{Text: f.Text}
				if f.Emote != nil {
					frag.EmoteID = f.Emote.EmoteID
					frag.From = f.Emote.From
				}
				cm.Fragments[i] = frag
				body.WriteString(f.Text)
			}
			cm.Body = body.String()
		}

		page.Comments = append(page.Comments, cm)
	}

	if page.HasNextPage && len(edges) > 0 {
		page.NextCursor = edges[len(edges)-1].Cursor
	}

	return page, nil
}

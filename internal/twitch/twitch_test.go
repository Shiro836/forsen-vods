package twitch

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHelixTokenLifecycleAnd401Refresh(t *testing.T) {
	var tokenCalls atomic.Int32
	var streamCalls atomic.Int32
	var forceExpired atomic.Bool

	mux := http.NewServeMux()
	mux.HandleFunc("/oauth2/token", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("expected POST for token, got %s", r.Method)
		}
		if err := r.ParseForm(); err != nil {
			t.Fatalf("parse form: %v", err)
		}
		if got := r.FormValue("grant_type"); got != "client_credentials" {
			t.Errorf("grant_type = %q, want client_credentials", got)
		}
		if got := r.FormValue("client_id"); got != "test-client-id" {
			t.Errorf("client_id = %q, want test-client-id", got)
		}
		if got := r.FormValue("client_secret"); got != "test-client-secret" {
			t.Errorf("client_secret = %q, want test-client-secret", got)
		}

		n := tokenCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": fmt.Sprintf("app-token-%d", n),
			"expires_in":   3600,
			"token_type":   "bearer",
		})
	})

	mux.HandleFunc("/helix/streams", func(w http.ResponseWriter, r *http.Request) {
		call := streamCalls.Add(1)
		if got := r.Header.Get("Client-Id"); got != "test-client-id" {
			t.Errorf("Client-Id = %q, want test-client-id", got)
		}
		auth := r.Header.Get("Authorization")
		if forceExpired.Load() && auth == "Bearer app-token-1" {
			w.WriteHeader(http.StatusUnauthorized)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"status":  401,
				"message": "Invalid OAuth token",
			})
			return
		}
		if call == 1 && auth != "Bearer app-token-1" {
			t.Errorf("call 1 auth = %q, want Bearer app-token-1", auth)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{
					"id":           "stream-100",
					"user_id":      "22484632",
					"user_login":   "forsen",
					"user_name":    "forsen",
					"game_id":      "509658",
					"game_name":    "Just Chatting",
					"type":         "live",
					"title":        "Games and shit",
					"viewer_count": 15234,
					"started_at":   "2026-12-15T17:00:00Z",
				},
			},
		})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	now := time.Date(2026, 12, 15, 17, 0, 0, 0, time.UTC)
	client, err := NewHelixClient(HelixConfig{
		ClientID:     "test-client-id",
		ClientSecret: "test-client-secret",
		TokenURL:     srv.URL + "/oauth2/token",
		BaseURL:      srv.URL + "/helix",
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHelixClient: %v", err)
	}
	client.now = func() time.Time { return now }

	// 1. First call fetches token.
	s1, err := client.GetLiveStream(context.Background(), "22484632")
	if err != nil {
		t.Fatalf("GetLiveStream #1: %v", err)
	}
	if s1 == nil || s1.ID != "stream-100" || s1.ViewerCount != 15234 {
		t.Fatalf("unexpected stream: %+v", s1)
	}
	if got := tokenCalls.Load(); got != 1 {
		t.Fatalf("tokenCalls = %d, want 1", got)
	}

	// 2. Second call uses cached token.
	if _, err := client.GetLiveStream(context.Background(), "22484632"); err != nil {
		t.Fatalf("GetLiveStream #2: %v", err)
	}
	if got := tokenCalls.Load(); got != 1 {
		t.Fatalf("tokenCalls after cached request = %d, want 1", got)
	}

	// 3. Forced 401 invalidates token and retries once transparently.
	forceExpired.Store(true)
	if _, err := client.GetLiveStream(context.Background(), "22484632"); err != nil {
		t.Fatalf("GetLiveStream after 401: %v", err)
	}
	if got := tokenCalls.Load(); got != 2 {
		t.Fatalf("tokenCalls after 401 refresh = %d, want 2", got)
	}

	// 4. Advance clock within 5 minutes of expiry -> proactive refresh.
	now = now.Add(56 * time.Minute)
	if _, err := client.GetLiveStream(context.Background(), "22484632"); err != nil {
		t.Fatalf("GetLiveStream proactive refresh: %v", err)
	}
	if got := tokenCalls.Load(); got != 3 {
		t.Fatalf("tokenCalls after proactive refresh = %d, want 3", got)
	}
}

func TestHelixGetLiveStreamOfflineAndUserAndBadgesAndGames(t *testing.T) {
	var gameBatches atomic.Int32

	mux := http.NewServeMux()
	mux.HandleFunc("/oauth2/token", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "tok",
			"expires_in":   3600,
		})
	})
	mux.HandleFunc("/helix/streams", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
	})
	mux.HandleFunc("/helix/users", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("login") == "forsen" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{"id": "22484632", "login": "forsen", "display_name": "forsen"},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
	})
	mux.HandleFunc("/helix/games", func(w http.ResponseWriter, r *http.Request) {
		gameBatches.Add(1)
		ids := r.URL.Query()["id"]
		if len(ids) > 100 {
			t.Errorf("batch size %d exceeds 100", len(ids))
		}
		data := make([]map[string]any, 0, len(ids))
		for _, id := range ids {
			data = append(data, map[string]any{
				"id":          id,
				"name":        "Game " + id,
				"box_art_url": "https://img/" + id + ".jpg",
			})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": data})
	})
	mux.HandleFunc("/helix/chat/badges/global", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{
					"set_id": "moderator",
					"versions": []map[string]any{
						{"id": "1", "image_url_2x": "https://badges/mod/2x.png"},
					},
				},
			},
		})
	})
	mux.HandleFunc("/helix/chat/badges", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("broadcaster_id") != "22484632" {
			t.Errorf("unexpected broadcaster_id %q", r.URL.Query().Get("broadcaster_id"))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{
					"set_id": "subscriber",
					"versions": []map[string]any{
						{"id": "36", "image_url_2x": "https://badges/sub/36/2x.png"},
					},
				},
			},
		})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	client, err := NewHelixClient(HelixConfig{
		ClientID:     "cid",
		ClientSecret: "csec",
		TokenURL:     srv.URL + "/oauth2/token",
		BaseURL:      srv.URL + "/helix",
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHelixClient: %v", err)
	}

	ctx := context.Background()

	// Offline stream must return (nil, nil).
	stream, err := client.GetLiveStream(ctx, "22484632")
	if err != nil {
		t.Fatalf("GetLiveStream offline err: %v", err)
	}
	if stream != nil {
		t.Fatalf("expected nil stream when offline, got %+v", stream)
	}

	// User found & not found.
	user, err := client.GetUserByLogin(ctx, "Forsen")
	if err != nil || user.ID != "22484632" {
		t.Fatalf("GetUserByLogin(forsen) = %+v, %v", user, err)
	}
	if _, err := client.GetUserByLogin(ctx, "nobody"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for unknown user, got %v", err)
	}

	// GetGames batching: 125 unique IDs (+ duplicates) -> 2 requests.
	ids := make([]string, 0, 130)
	for i := 1; i <= 125; i++ {
		ids = append(ids, strconv.Itoa(i))
	}
	ids = append(ids, "1", "2", "", "125")
	games, err := client.GetGames(ctx, ids)
	if err != nil {
		t.Fatalf("GetGames: %v", err)
	}
	if len(games) != 125 {
		t.Fatalf("len(games) = %d, want 125", len(games))
	}
	if got := gameBatches.Load(); got != 2 {
		t.Fatalf("gameBatches = %d, want 2", got)
	}

	// Badges.
	globalBadges, err := client.GetGlobalChatBadges(ctx)
	if err != nil || len(globalBadges) != 1 || globalBadges[0].SetID != "moderator" {
		t.Fatalf("GetGlobalChatBadges = %+v, %v", globalBadges, err)
	}
	chanBadges, err := client.GetChannelChatBadges(ctx, "22484632")
	if err != nil || len(chanBadges) != 1 || chanBadges[0].SetID != "subscriber" {
		t.Fatalf("GetChannelChatBadges = %+v, %v", chanBadges, err)
	}
}

func TestHelixGetArchiveVideosWithMutedSegmentsAndPagination(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("/oauth2/token", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"access_token": "tok",
			"expires_in":   3600,
		})
	})
	mux.HandleFunc("/helix/videos", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("type") != "archive" {
			t.Errorf("expected type=archive, got %q", r.URL.Query().Get("type"))
		}
		after := r.URL.Query().Get("after")
		if after == "" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": []map[string]any{
					{
						"id":         "vod-1",
						"stream_id":  "stream-1",
						"user_id":    "22484632",
						"title":      "VOD One",
						"duration":   "5h12m30s",
						"created_at": "2026-12-14T17:00:00Z",
						"muted_segments": []map[string]any{
							{"offset": 120, "duration": 30},
							{"offset": 3600, "duration": 180},
						},
					},
					{
						"id":             "vod-2",
						"stream_id":      "stream-2",
						"user_id":        "22484632",
						"title":          "VOD Two",
						"duration":       "45m5s",
						"created_at":     "2026-12-13T17:00:00Z",
						"muted_segments": nil,
					},
				},
				"pagination": map[string]any{"cursor": "page2"},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{
				{
					"id":         "vod-3",
					"stream_id":  "stream-3",
					"user_id":    "22484632",
					"title":      "VOD Three",
					"duration":   "1h0m0s",
					"created_at": "2026-12-12T17:00:00Z",
				},
			},
			"pagination": map[string]any{},
		})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	client, err := NewHelixClient(HelixConfig{
		ClientID:     "cid",
		ClientSecret: "csec",
		TokenURL:     srv.URL + "/oauth2/token",
		BaseURL:      srv.URL + "/helix",
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHelixClient: %v", err)
	}

	videos, err := client.GetArchiveVideos(context.Background(), "22484632", 3)
	if err != nil {
		t.Fatalf("GetArchiveVideos: %v", err)
	}
	if len(videos) != 3 {
		t.Fatalf("len(videos) = %d, want 3", len(videos))
	}

	wantDur1 := int64((5*3600 + 12*60 + 30) * 1000)
	if videos[0].DurationMS != wantDur1 {
		t.Errorf("vod-1 DurationMS = %d, want %d", videos[0].DurationMS, wantDur1)
	}
	if len(videos[0].MutedSegments) != 2 {
		t.Fatalf("vod-1 muted count = %d, want 2", len(videos[0].MutedSegments))
	}
	if videos[0].MutedSegments[0] != (MutedRange{OffsetMS: 120000, DurationMS: 30000}) {
		t.Errorf("vod-1 muted[0] = %+v", videos[0].MutedSegments[0])
	}
	if videos[0].MutedSegments[1] != (MutedRange{OffsetMS: 3600000, DurationMS: 180000}) {
		t.Errorf("vod-1 muted[1] = %+v", videos[0].MutedSegments[1])
	}
	if videos[1].DurationMS != (45*60+5)*1000 {
		t.Errorf("vod-2 DurationMS = %d, want %d", videos[1].DurationMS, (45*60+5)*1000)
	}
	if videos[1].MutedSegments != nil {
		t.Errorf("vod-2 expected nil MutedSegments, got %+v", videos[1].MutedSegments)
	}
	if videos[2].ID != "vod-3" || videos[2].DurationMS != 3600*1000 {
		t.Errorf("vod-3 unexpected: %+v", videos[2])
	}
}

func TestHelixRateLimit429RespectsContext(t *testing.T) {
	var attempts atomic.Int32

	mux := http.NewServeMux()
	mux.HandleFunc("/oauth2/token", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "tok", "expires_in": 3600})
	})
	mux.HandleFunc("/helix/streams", func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			w.Header().Set("Ratelimit-Reset", strconv.FormatInt(time.Now().Add(30*time.Second).Unix(), 10))
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": []any{}})
	})

	srv := httptest.NewServer(mux)
	defer srv.Close()

	client, err := NewHelixClient(HelixConfig{
		ClientID:     "cid",
		ClientSecret: "csec",
		TokenURL:     srv.URL + "/oauth2/token",
		BaseURL:      srv.URL + "/helix",
		HTTPClient:   srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewHelixClient: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_, err = client.GetLiveStream(ctx, "22484632")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded during 429 wait, got %v", err)
	}
}

func TestParseTwitchDuration(t *testing.T) {
	tests := []struct {
		in      string
		wantMS  int64
		wantErr bool
	}{
		{"5h12m30s", (5*3600 + 12*60 + 30) * 1000, false},
		{"45m12s", (45*60 + 12) * 1000, false},
		{"30s", 30 * 1000, false},
		{"2h", 2 * 3600 * 1000, false},
		{"1d2h3m4s", (24*3600 + 2*3600 + 3*60 + 4) * 1000, false},
		{"0s", 0, false},
		{"", 0, true},
		{"5x", 0, true},
		{"123", 0, true},
		{"h10m", 0, true},
	}

	for _, tc := range tests {
		got, err := ParseTwitchDuration(tc.in)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseTwitchDuration(%q) expected error, got %d", tc.in, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseTwitchDuration(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.wantMS {
			t.Errorf("ParseTwitchDuration(%q) = %d, want %d", tc.in, got, tc.wantMS)
		}
	}
}

func TestGQLGetLivePlaybackTokenTurboAssertions(t *testing.T) {
	var seenDeviceIDs []string

	makeServer := func(t *testing.T, payloadJSON string, wantAuth string) *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Client-ID") != DefaultGQLClientID {
				t.Errorf("Client-ID = %q, want %q", r.Header.Get("Client-ID"), DefaultGQLClientID)
			}
			if r.Header.Get("Authorization") != wantAuth {
				t.Errorf("Authorization = %q, want %q", r.Header.Get("Authorization"), wantAuth)
			}
			devID := r.Header.Get("X-Device-Id")
			if len(devID) != 32 {
				t.Errorf("X-Device-Id length = %d, want 32", len(devID))
			}
			seenDeviceIDs = append(seenDeviceIDs, devID)

			var req gqlRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Fatalf("decode gql request: %v", err)
			}
			if req.OperationName != "PlaybackAccessToken_Template" {
				t.Errorf("operationName = %q", req.OperationName)
			}
			if !strings.Contains(req.Query, "streamPlaybackAccessToken") {
				t.Errorf("expected raw inline GraphQL query, got %q", req.Query)
			}
			if req.Extensions != nil {
				t.Errorf("expected no persistedQuery extensions on PlaybackAccessToken, got %+v", req.Extensions)
			}

			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"streamPlaybackAccessToken": map[string]any{
						"value":     payloadJSON,
						"signature": "sig-abc123",
					},
				},
			})
		}))
	}

	// Case 1: Turbo active + hide_ads true -> PASS.
	t.Run("turbo_ad_free_pass", func(t *testing.T) {
		seenDeviceIDs = nil
		tokenVal := `{"expires":1765820000,"turbo":true,"hide_ads":true,"show_ads":false,"server_ads":false,"privileged":false,"authorization":{"forbidden":false,"reason":""}}`
		srv := makeServer(t, tokenVal, "OAuth secret-turbo-token")
		defer srv.Close()

		cfg := DefaultGQLConfig()
		cfg.Endpoint = srv.URL
		cfg.TurboOAuthToken = "OAuth secret-turbo-token" // also verifies duplicate OAuth prefix stripping
		cfg.HTTPClient = srv.Client()

		client, err := NewGQLClient(cfg)
		if err != nil {
			t.Fatalf("NewGQLClient: %v", err)
		}

		tok, err := client.GetLivePlaybackToken(context.Background(), "forsen")
		if err != nil {
			t.Fatalf("GetLivePlaybackToken failed: %v", err)
		}
		if tok.Signature != "sig-abc123" || tok.Value != tokenVal {
			t.Fatalf("unexpected token wrapper: %+v", tok)
		}
		if !tok.Payload.Turbo || !tok.Payload.HideAds || tok.Payload.Expires != 1765820000 {
			t.Fatalf("unexpected token payload: %+v", tok.Payload)
		}

		// Second request must reuse the exact same X-Device-Id.
		if _, err := client.GetLivePlaybackToken(context.Background(), "forsen"); err != nil {
			t.Fatalf("GetLivePlaybackToken #2: %v", err)
		}
		if len(seenDeviceIDs) != 2 || seenDeviceIDs[0] != seenDeviceIDs[1] {
			t.Fatalf("X-Device-Id not stable across requests: %v", seenDeviceIDs)
		}
	})

	// Case 2: turbo=false, hide_ads=false -> MUST FAIL with ErrAdFreeAssertionFailed + ErrTurboNotActive.
	t.Run("turbo_false_fails", func(t *testing.T) {
		tokenVal := `{"expires":1765820000,"turbo":false,"hide_ads":false,"show_ads":true,"server_ads":true,"privileged":false}`
		srv := makeServer(t, tokenVal, "OAuth expired-token")
		defer srv.Close()

		client, err := NewGQLClient(GQLConfig{
			Endpoint:          srv.URL,
			TurboOAuthToken:   "expired-token",
			AssertTurboAdFree: true,
			HTTPClient:        srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewGQLClient: %v", err)
		}

		_, err = client.GetLivePlaybackToken(context.Background(), "forsen")
		if !errors.Is(err, ErrAdFreeAssertionFailed) {
			t.Fatalf("expected ErrAdFreeAssertionFailed, got %v", err)
		}
		if !errors.Is(err, ErrTurboNotActive) {
			t.Fatalf("expected ErrTurboNotActive when turbo=false, got %v", err)
		}
	})

	// Case 3: turbo=true, hide_ads=false -> MUST FAIL with ErrAdFreeAssertionFailed.
	t.Run("hide_ads_false_fails", func(t *testing.T) {
		tokenVal := `{"expires":1765820000,"turbo":true,"hide_ads":false,"show_ads":true,"server_ads":true}`
		srv := makeServer(t, tokenVal, "OAuth turbo-token")
		defer srv.Close()

		client, err := NewGQLClient(GQLConfig{
			Endpoint:          srv.URL,
			TurboOAuthToken:   "turbo-token",
			AssertTurboAdFree: true,
			HTTPClient:        srv.Client(),
		})
		if err != nil {
			t.Fatalf("NewGQLClient: %v", err)
		}

		_, err = client.GetLivePlaybackToken(context.Background(), "forsen")
		if !errors.Is(err, ErrAdFreeAssertionFailed) {
			t.Fatalf("expected ErrAdFreeAssertionFailed, got %v", err)
		}
		if errors.Is(err, ErrTurboNotActive) {
			t.Fatalf("did not expect ErrTurboNotActive when turbo=true, got %v", err)
		}
	})
}

func TestGQLVODTokenChaptersAndComments(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req gqlRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Fatalf("decode request: %v", err)
		}

		switch req.OperationName {
		case "PlaybackAccessToken_Template":
			if got := r.Header.Get("X-Device-Id"); got != "" {
				t.Errorf("GetVODPlaybackToken must omit X-Device-Id to avoid Twitch 30s anti-bot slate, got %q", got)
			}
			if req.Variables["isVod"] != true || req.Variables["vodID"] != "222333444" || req.Variables["isLive"] != false || req.Variables["login"] != "" {
				t.Errorf("unexpected VOD token variables: %+v", req.Variables)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"videoPlaybackAccessToken": map[string]any{
						"value":     `{"expires":1765825000,"privileged":false,"authorization":{"forbidden":false,"reason":""}}`,
						"signature": "vod-sig",
					},
				},
			})

		case "VideoPlayer_ChapterSelectButtonVideo":
			pq := req.Extensions["persistedQuery"].(map[string]any)
			if pq["sha256Hash"] != VODChaptersQueryHash {
				t.Errorf("unexpected chapters hash: %v", pq["sha256Hash"])
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"video": map[string]any{
						"id": "222333444",
						"moments": map[string]any{
							"edges": []map[string]any{
								{
									"node": map[string]any{
										"positionMilliseconds": 0,
										"durationMilliseconds": 3600000,
										"description":          "Intro",
										"details": map[string]any{
											"game": map[string]any{
												"id":          "509658",
												"displayName": "Just Chatting",
												"boxArtURL":   "https://img/jc.jpg",
											},
										},
									},
								},
							},
						},
					},
				},
			})

		case "VideoCommentsByOffsetOrCursor":
			if cursor, ok := req.Variables["cursor"]; ok && cursor == "cur-1" {
				_ = json.NewEncoder(w).Encode(map[string]any{
					"data": map[string]any{
						"video": map[string]any{
							"id": "222333444",
							"comments": map[string]any{
								"edges": []map[string]any{
									{
										"cursor": "cur-2",
										"node": map[string]any{
											"id":                   "msg-2",
											"commenter":            nil,
											"contentOffsetSeconds": 90,
											"createdAt":            "2026-12-15T18:01:30Z",
											"message": map[string]any{
												"fragments": []map[string]any{{"text": "deleted user msg"}},
											},
										},
									},
								},
								"pageInfo": map[string]any{"hasNextPage": false},
							},
						},
					},
				})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"data": map[string]any{
					"video": map[string]any{
						"id": "222333444",
						"comments": map[string]any{
							"edges": []map[string]any{
								{
									"cursor": "cur-1",
									"node": map[string]any{
										"id": "msg-1",
										"commenter": map[string]any{
											"id":          "99",
											"login":       "baj1",
											"displayName": "Baj1",
										},
										"contentOffsetSeconds": 14,
										"createdAt":            "2026-12-15T18:00:14Z",
										"message": map[string]any{
											"userColor": "#FF4500",
											"userBadges": []map[string]any{
												{"setID": "subscriber", "version": "36"},
											},
											"fragments": []map[string]any{
												{"text": "forsenE", "emote": map[string]any{"emoteID": "521050", "from": 0}},
												{"text": " LULE"},
											},
										},
									},
								},
							},
							"pageInfo": map[string]any{"hasNextPage": true},
						},
					},
				},
			})

		default:
			t.Fatalf("unexpected operation: %s", req.OperationName)
		}
	}))
	defer srv.Close()

	client, err := NewGQLClient(GQLConfig{
		Endpoint:          srv.URL,
		AssertTurboAdFree: true,
		HTTPClient:        srv.Client(),
	})
	if err != nil {
		t.Fatalf("NewGQLClient: %v", err)
	}

	ctx := context.Background()

	vodTok, err := client.GetVODPlaybackToken(ctx, "222333444")
	if err != nil || vodTok.Signature != "vod-sig" {
		t.Fatalf("GetVODPlaybackToken = %+v, %v", vodTok, err)
	}

	chapters, err := client.GetVODChapters(ctx, "222333444")
	if err != nil || len(chapters) != 1 {
		t.Fatalf("GetVODChapters = %+v, %v", chapters, err)
	}
	if chapters[0].GameID != "509658" || chapters[0].GameName != "Just Chatting" || chapters[0].DurationMS != 3600000 {
		t.Fatalf("unexpected chapter: %+v", chapters[0])
	}

	offset := 0
	p1, err := client.GetVODCommentsPage(ctx, "222333444", &offset, "")
	if err != nil {
		t.Fatalf("GetVODCommentsPage #1: %v", err)
	}
	if !p1.HasNextPage || p1.NextCursor != "cur-1" || len(p1.Comments) != 1 {
		t.Fatalf("unexpected page 1: %+v", p1)
	}
	if p1.Comments[0].Body != "forsenE LULE" || p1.Comments[0].OffsetMS != 14000 || p1.Comments[0].Fragments[0].EmoteID != "521050" {
		t.Fatalf("unexpected comment 1: %+v", p1.Comments[0])
	}

	p2, err := client.GetVODCommentsPage(ctx, "222333444", nil, p1.NextCursor)
	if err != nil {
		t.Fatalf("GetVODCommentsPage #2: %v", err)
	}
	if p2.HasNextPage || p2.NextCursor != "" || len(p2.Comments) != 1 || p2.Comments[0].Body != "deleted user msg" {
		t.Fatalf("unexpected page 2: %+v", p2)
	}
}

func TestUsherMasterPlaylistURLs(t *testing.T) {
	tok := &PlaybackToken{
		Value:     `{"channel":"forsen","turbo":true,"hide_ads":true}`,
		Signature: "deadbeef",
	}

	liveRaw := LiveMasterPlaylistURL("Forsen", tok)
	u, err := url.Parse(liveRaw)
	if err != nil {
		t.Fatalf("parse live URL: %v", err)
	}
	if u.Host != "usher.ttvnw.net" || u.Path != "/api/channel/hls/forsen.m3u8" {
		t.Errorf("unexpected live host/path: %s%s", u.Host, u.Path)
	}
	q := u.Query()
	for k, want := range map[string]string{
		"allow_source":               "true",
		"allow_audio_only":           "true",
		"fast_bread":                 "true",
		"platform":                   "web",
		"player_backend":             "mediaplayer",
		"playlist_include_framerate": "true",
		"supported_codecs":           "avc1",
		"sig":                        "deadbeef",
		"token":                      tok.Value,
	} {
		if got := q.Get(k); got != want {
			t.Errorf("live query %s = %q, want %q", k, got, want)
		}
	}
	if q.Get("p") == "" {
		t.Errorf("expected non-empty random p param")
	}

	vodRaw := VODMasterPlaylistURL("222333444", tok)
	vu, err := url.Parse(vodRaw)
	if err != nil {
		t.Fatalf("parse vod URL: %v", err)
	}
	if vu.Host != "usher.ttvnw.net" || vu.Path != "/vod/222333444.m3u8" {
		t.Errorf("unexpected vod host/path: %s%s", vu.Host, vu.Path)
	}
	if vu.Query().Get("supported_codecs") != "avc1" || vu.Query().Get("sig") != "deadbeef" {
		t.Errorf("unexpected vod query: %v", vu.Query())
	}
}

func TestParseMasterPlaylistAndStrict1080pSelection(t *testing.T) {
	t.Run("passes_1080p60_chunked", func(t *testing.T) {
		playlist := `#EXTM3U
#EXT-X-TWITCH-INFO:NODE="video-edge",MANIFEST-NODE-TYPE="weaver_cluster"
#EXT-X-MEDIA:TYPE=VIDEO,GROUP-ID="chunked",NAME="1080p60 (source)",AUTOSELECT=YES,DEFAULT=YES
#EXT-X-STREAM-INF:BANDWIDTH=6412000,RESOLUTION=1920x1080,CODECS="avc1.64002A,mp4a.40.2",VIDEO="chunked",FRAME-RATE=60.000
https://video-weaver.arn03.hls.ttvnw.net/v1/playlist/source.m3u8
#EXT-X-MEDIA:TYPE=VIDEO,GROUP-ID="720p60",NAME="720p60",AUTOSELECT=YES,DEFAULT=YES
#EXT-X-STREAM-INF:BANDWIDTH=3120000,RESOLUTION=1280x720,CODECS="avc1.4D401F,mp4a.40.2",VIDEO="720p60",FRAME-RATE=60.000
https://video-weaver.arn03.hls.ttvnw.net/v1/playlist/720p60.m3u8
#EXT-X-MEDIA:TYPE=VIDEO,GROUP-ID="audio_only",NAME="Audio Only",AUTOSELECT=NO,DEFAULT=NO
#EXT-X-STREAM-INF:BANDWIDTH=160000,CODECS="mp4a.40.2",VIDEO="audio_only"
https://video-weaver.arn03.hls.ttvnw.net/v1/playlist/audio.m3u8
`
		variants, err := ParseMasterPlaylist(playlist)
		if err != nil {
			t.Fatalf("ParseMasterPlaylist: %v", err)
		}
		if len(variants) != 3 {
			t.Fatalf("len(variants) = %d, want 3", len(variants))
		}

		v, err := SelectSourceVariant(variants, 1080)
		if err != nil {
			t.Fatalf("SelectSourceVariant: %v", err)
		}
		if v.Video != "chunked" || v.Width != 1920 || v.Height != 1080 || v.FrameRate != 60.0 {
			t.Fatalf("unexpected selected variant: %+v", v)
		}
		if v.Codecs != "avc1.64002A,mp4a.40.2" {
			t.Errorf("CODECS broken by comma splitting: got %q", v.Codecs)
		}
		if v.Name != "1080p60 (source)" {
			t.Errorf("Name = %q, want 1080p60 (source)", v.Name)
		}
	})

	t.Run("fails_when_only_720p_480p_audio_only", func(t *testing.T) {
		playlist := `#EXTM3U
#EXT-X-MEDIA:TYPE=VIDEO,GROUP-ID="720p60",NAME="720p60",AUTOSELECT=YES,DEFAULT=YES
#EXT-X-STREAM-INF:BANDWIDTH=3120000,RESOLUTION=1280x720,CODECS="avc1.4D401F,mp4a.40.2",VIDEO="720p60",FRAME-RATE=60.000
https://edge.ttvnw.net/720p60.m3u8
#EXT-X-MEDIA:TYPE=VIDEO,GROUP-ID="480p30",NAME="480p",AUTOSELECT=YES,DEFAULT=YES
#EXT-X-STREAM-INF:BANDWIDTH=1400000,RESOLUTION=852x480,CODECS="avc1.4D401F,mp4a.40.2",VIDEO="480p30",FRAME-RATE=30.000
https://edge.ttvnw.net/480p30.m3u8
#EXT-X-STREAM-INF:BANDWIDTH=160000,CODECS="mp4a.40.2",VIDEO="audio_only"
https://edge.ttvnw.net/audio.m3u8
`
		variants, err := ParseMasterPlaylist(playlist)
		if err != nil {
			t.Fatalf("ParseMasterPlaylist: %v", err)
		}
		_, err = SelectSourceVariant(variants, 1080)
		if !errors.Is(err, ErrNo1080pSource) {
			t.Fatalf("expected ErrNo1080pSource, got %v", err)
		}
		if !strings.Contains(err.Error(), "720p60") {
			t.Errorf("expected available variants in error message, got %q", err.Error())
		}
	})

	t.Run("fails_when_chunked_is_720p", func(t *testing.T) {
		playlist := `#EXTM3U
#EXT-X-MEDIA:TYPE=VIDEO,GROUP-ID="chunked",NAME="720p60 (source)",AUTOSELECT=YES,DEFAULT=YES
#EXT-X-STREAM-INF:BANDWIDTH=3500000,RESOLUTION=1280x720,CODECS="avc1.640020,mp4a.40.2",VIDEO="chunked",FRAME-RATE=60.000
https://edge.ttvnw.net/chunked_720.m3u8
`
		variants, err := ParseMasterPlaylist(playlist)
		if err != nil {
			t.Fatalf("ParseMasterPlaylist: %v", err)
		}
		_, err = SelectSourceVariant(variants, 1080)
		if !errors.Is(err, ErrNo1080pSource) {
			t.Fatalf("expected ErrNo1080pSource when chunked is 1280x720, got %v", err)
		}
	})
}

func TestParseMediaPlaylistPrefetchDiscontinuityAdsMutedAndRelativeURLs(t *testing.T) {
	t.Run("live_prefetch_discontinuity_pdt_relative_urls", func(t *testing.T) {
		body := `#EXTM3U
#EXT-X-VERSION:3
#EXT-X-TARGETDURATION:2
#EXT-X-MEDIA-SEQUENCE:420
#EXT-X-MAP:URI="init.mp4"
#EXT-X-PROGRAM-DATE-TIME:2026-12-15T18:00:00.000Z
#EXTINF:2.000,live
seg_000420.ts
#EXT-X-DISCONTINUITY
#EXT-X-PROGRAM-DATE-TIME:2026-12-15T18:00:05.500Z
#EXTINF:2.000,live
sub/seg_000421.ts
#EXTINF:2.000,live
https://cdn.other.example/abs_422.ts
#EXT-X-TWITCH-PREFETCH:https://edge.ttvnw.net/prefetch_423.ts
#EXT-X-TWITCH-PREFETCH:prefetch_424.ts
`
		pl, err := ParseMediaPlaylist(body, "https://edge.ttvnw.net/v1/stream/index-dvr.m3u8")
		if err != nil {
			t.Fatalf("ParseMediaPlaylist: %v", err)
		}
		if pl.TargetDuration != 2 || pl.MediaSequence != 420 || pl.EndList {
			t.Fatalf("unexpected playlist header: %+v", pl)
		}
		if pl.HasAdMarker {
			t.Fatalf("expected HasAdMarker=false on clean live playlist")
		}
		if pl.MapURI != "init.mp4" || pl.MapURL != "https://edge.ttvnw.net/v1/stream/init.mp4" {
			t.Errorf("unexpected MAP: uri=%q url=%q", pl.MapURI, pl.MapURL)
		}
		// Must have exactly 3 committed segments (both PREFETCH entries skipped).
		if len(pl.Segments) != 3 {
			t.Fatalf("len(Segments) = %d, want 3 (prefetch must be skipped)", len(pl.Segments))
		}

		s0 := pl.Segments[0]
		if s0.Seq != 420 || s0.URL != "https://edge.ttvnw.net/v1/stream/seg_000420.ts" || s0.Discontinuity || s0.DurationMS != 2000 {
			t.Errorf("unexpected seg 0: %+v", s0)
		}
		if !s0.ProgramDate.Equal(time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)) {
			t.Errorf("seg 0 PDT = %v", s0.ProgramDate)
		}

		s1 := pl.Segments[1]
		if s1.Seq != 421 || !s1.Discontinuity || s1.URL != "https://edge.ttvnw.net/v1/stream/sub/seg_000421.ts" {
			t.Errorf("unexpected seg 1: %+v", s1)
		}
		if !s1.ProgramDate.Equal(time.Date(2026, 12, 15, 18, 0, 5, 500_000_000, time.UTC)) {
			t.Errorf("seg 1 PDT = %v", s1.ProgramDate)
		}

		s2 := pl.Segments[2]
		if s2.Seq != 422 || s2.Discontinuity || s2.URL != "https://cdn.other.example/abs_422.ts" {
			t.Errorf("unexpected seg 2: %+v", s2)
		}
	})

	t.Run("stitched_ad_daterange_flagged", func(t *testing.T) {
		body := `#EXTM3U
#EXT-X-TARGETDURATION:2
#EXT-X-MEDIA-SEQUENCE:100
#EXT-X-DATERANGE:ID="stitched-ad-1765821600",CLASS="twitch-stitched-ad",START-DATE="2026-12-15T18:00:02.000Z",DURATION=4.000,X-TV-TWITCH-AD-COMMERCIAL-ID="ad-1"
#EXT-X-PROGRAM-DATE-TIME:2026-12-15T18:00:00.000Z
#EXTINF:2.000,live
seg_100.ts
#EXT-X-PROGRAM-DATE-TIME:2026-12-15T18:00:02.000Z
#EXTINF:2.000,Amazon
ad_101.ts
#EXT-X-PROGRAM-DATE-TIME:2026-12-15T18:00:04.000Z
#EXTINF:2.000,Amazon
ad_102.ts
#EXT-X-PROGRAM-DATE-TIME:2026-12-15T18:00:06.000Z
#EXTINF:2.000,live
seg_103.ts
`
		pl, err := ParseMediaPlaylist(body, "https://edge.ttvnw.net/live/index.m3u8")
		if err != nil {
			t.Fatalf("ParseMediaPlaylist: %v", err)
		}
		if !pl.HasAdMarker {
			t.Fatalf("expected HasAdMarker=true on stitched-ad playlist")
		}
		if len(pl.Segments) != 4 {
			t.Fatalf("len(Segments) = %d, want 4", len(pl.Segments))
		}
		if pl.Segments[0].IsAd {
			t.Errorf("seg 0 before ad window should not be IsAd")
		}
		if !pl.Segments[1].IsAd || !pl.Segments[2].IsAd {
			t.Errorf("segments 1 & 2 inside ad window must be IsAd=true: seg1=%v seg2=%v", pl.Segments[1].IsAd, pl.Segments[2].IsAd)
		}
		if pl.Segments[3].IsAd {
			t.Errorf("seg 3 after ad window should not be IsAd")
		}
	})

	t.Run("scte35_out_flagged_without_pdt", func(t *testing.T) {
		body := `#EXTM3U
#EXT-X-TARGETDURATION:2
#EXT-X-MEDIA-SEQUENCE:1
#EXTINF:2.000,live
seg_1.ts
#EXT-X-DATERANGE:ID="scte-1",SCTE35-OUT=0xFC302500000000000000FFF01405000000017FEFFE2E00010A00000000000000000000
#EXTINF:2.000,
seg_2.ts
#EXT-X-DATERANGE:ID="scte-1",SCTE35-IN=0xFC301100000000000000FFF00506FE00000000
#EXTINF:2.000,live
seg_3.ts
`
		pl, err := ParseMediaPlaylist(body, "https://edge.ttvnw.net/live/index.m3u8")
		if err != nil {
			t.Fatalf("ParseMediaPlaylist: %v", err)
		}
		if !pl.HasAdMarker {
			t.Fatalf("expected HasAdMarker=true for SCTE35-OUT")
		}
		if pl.Segments[0].IsAd || !pl.Segments[1].IsAd || pl.Segments[2].IsAd {
			t.Errorf("unexpected IsAd flags: %v, %v, %v", pl.Segments[0].IsAd, pl.Segments[1].IsAd, pl.Segments[2].IsAd)
		}
	})

	t.Run("vod_muted_segments_and_endlist", func(t *testing.T) {
		body := `#EXTM3U
#EXT-X-TARGETDURATION:10
#EXT-X-MEDIA-SEQUENCE:0
#EXTINF:10.000,
0.ts
#EXTINF:10.000,
1-muted.ts?token=abc
#EXTINF:10.000,
2-muted.m4s
#EXT-X-ENDLIST
`
		pl, err := ParseMediaPlaylist(body, "https://d2e2de1etea730.cloudfront.net/vod123/chunked/index-dvr.m3u8")
		if err != nil {
			t.Fatalf("ParseMediaPlaylist: %v", err)
		}
		if !pl.EndList {
			t.Fatalf("expected EndList=true")
		}
		if len(pl.Segments) != 3 {
			t.Fatalf("len(Segments) = %d, want 3", len(pl.Segments))
		}
		if pl.Segments[0].Muted {
			t.Errorf("0.ts should not be Muted")
		}
		if !pl.Segments[1].Muted {
			t.Errorf("1-muted.ts?token=abc should be Muted=true")
		}
		if !pl.Segments[2].Muted {
			t.Errorf("2-muted.m4s should be Muted=true")
		}
		if pl.Segments[1].URL != "https://d2e2de1etea730.cloudfront.net/vod123/chunked/1-muted.ts?token=abc" {
			t.Errorf("unexpected resolved URL: %q", pl.Segments[1].URL)
		}
	})
}

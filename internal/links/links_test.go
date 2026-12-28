package links

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"image/png"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	dto "github.com/prometheus/client_model/go"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
	"github.com/Shiro836/forsen-vods/internal/metrics"
)

func TestParseYouTubeURL(t *testing.T) {
	tests := []struct {
		name      string
		raw       string
		wantID    string
		wantStart int
		wantOK    bool
	}{
		{
			name:      "standard watch url",
			raw:       "https://www.youtube.com/watch?v=dQw4w9WgXcQ",
			wantID:    "dQw4w9WgXcQ",
			wantStart: 0,
			wantOK:    true,
		},
		{
			name:      "watch url with seconds suffix",
			raw:       "youtube.com/watch?v=r-OLXiI9y8s&t=519s",
			wantID:    "r-OLXiI9y8s",
			wantStart: 519,
			wantOK:    true,
		},
		{
			name:      "watch url with plain integer t",
			raw:       "https://youtube.com/watch?v=r-OLXiI9y8s&t=519",
			wantID:    "r-OLXiI9y8s",
			wantStart: 519,
			wantOK:    true,
		},
		{
			name:      "watch url with compound 1m30s timestamp",
			raw:       "https://www.youtube.com/watch?v=abc_DEF-123&t=1m30s",
			wantID:    "abc_DEF-123",
			wantStart: 90,
			wantOK:    true,
		},
		{
			name:      "watch url with 1h2m3s timestamp",
			raw:       "https://m.youtube.com/watch?v=abc_DEF-123&t=1h2m3s",
			wantID:    "abc_DEF-123",
			wantStart: 3723,
			wantOK:    true,
		},
		{
			name:      "youtu.be short link",
			raw:       "https://youtu.be/dQw4w9WgXcQ?t=42",
			wantID:    "dQw4w9WgXcQ",
			wantStart: 42,
			wantOK:    true,
		},
		{
			name:      "youtube shorts url",
			raw:       "https://www.youtube.com/shorts/abcdefghijk",
			wantID:    "abcdefghijk",
			wantStart: 0,
			wantOK:    true,
		},
		{
			name:      "ocr noisy chrome address bar",
			raw:       "C  youtube.com/watch?v=r-OLXiI9y8s&t=519s  *",
			wantID:    "r-OLXiI9y8s",
			wantStart: 519,
			wantOK:    true,
		},
		{
			name:      "ocr 12-char rn split recovers m",
			raw:       "youtube.com/watch?v=cUupEFjrnHA0&t=42s",
			wantID:    "cUupEFjmHA0",
			wantStart: 42,
			wantOK:    true,
		},
		{
			name:      "ocr 12-char vv split recovers w",
			raw:       "https://www.youtube.com/watch?v=dQvv4w9WgXcQ",
			wantID:    "dQw4w9WgXcQ",
			wantStart: 0,
			wantOK:    true,
		},
		{
			name:   "invalid non-youtube domain",
			raw:    "https://twitch.tv/forsen",
			wantOK: false,
		},
		{
			name:   "invalid short id",
			raw:    "https://www.youtube.com/watch?v=short",
			wantOK: false,
		},
		{
			name:   "invalid 12-char id",
			raw:    "https://www.youtube.com/watch?v=dQw4w9WgXcQ1",
			wantOK: false,
		},
		{
			name:   "empty string",
			raw:    "",
			wantOK: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			id, startSec, ok := ParseYouTubeURL(tc.raw)
			if ok != tc.wantOK {
				t.Fatalf("ParseYouTubeURL(%q) ok=%v, want %v (id=%q, start=%d)", tc.raw, ok, tc.wantOK, id, startSec)
			}
			if !tc.wantOK {
				return
			}
			if id != tc.wantID {
				t.Errorf("ParseYouTubeURL(%q) id=%q, want %q", tc.raw, id, tc.wantID)
			}
			if startSec != tc.wantStart {
				t.Errorf("ParseYouTubeURL(%q) startSec=%d, want %d", tc.raw, startSec, tc.wantStart)
			}
		})
	}
}

func TestExpandHomoglyphs(t *testing.T) {
	t.Run("original first and hamming-1 before hamming-2", func(t *testing.T) {
		raw := "r-OLXil9y8s"
		cands := ExpandHomoglyphs(raw, 50)
		// 'O' has 3 alts ('0','Q','o') and 'l' has 2 alts ('I','1') -> 4*3 = 12 total variants.
		if len(cands) != 12 {
			t.Fatalf("len(cands) = %d, want 12 (%v)", len(cands), cands)
		}
		if cands[0] != raw {
			t.Fatalf("cands[0] = %q, want original %q", cands[0], raw)
		}

		// Verify target r-OLXiI9y8s is present at Hamming distance 1 (indices 1..5).
		foundAt := -1
		seen := make(map[string]bool, len(cands))
		for i, c := range cands {
			if seen[c] {
				t.Fatalf("duplicate candidate %q", c)
			}
			seen[c] = true
			if c == "r-OLXiI9y8s" {
				foundAt = i
			}
		}
		if foundAt < 1 || foundAt > 5 {
			t.Errorf("expected r-OLXiI9y8s at Hamming-1 index [1..5], got index %d (%v)", foundAt, cands)
		}
		// Hamming-1 candidates (indices 1..5) must all differ from raw in exactly 1 position;
		// Hamming-2 candidates (indices 6..11) must differ in exactly 2 positions.
		for i := 1; i <= 5; i++ {
			if d := hammingDist(raw, cands[i]); d != 1 {
				t.Errorf("cands[%d]=%q has hamming distance %d, want 1", i, cands[i], d)
			}
		}
		for i := 6; i <= 11; i++ {
			if d := hammingDist(raw, cands[i]); d != 2 {
				t.Errorf("cands[%d]=%q has hamming distance %d, want 2", i, cands[i], d)
			}
		}
	})

	t.Run("recovers Q misread for zero in cUupEFjmHAQ", func(t *testing.T) {
		cands := ExpandHomoglyphs("cUupEFjmHAQ", 50)
		found := false
		for _, c := range cands {
			if c == "cUupEFjmHA0" {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("ExpandHomoglyphs(\"cUupEFjmHAQ\", 50) = %v, expected to include \"cUupEFjmHA0\"", cands)
		}
		if cands[0] != "cUupEFjmHAQ" || cands[1] != "cUupEFjmHA0" {
			t.Errorf("expected original at [0] and '0' variant at [1], got %v", cands)
		}
	})

	t.Run("cap enforcement on heavily confusable id", func(t *testing.T) {
		raw := "Il1O0Il1O0I"
		cands := ExpandHomoglyphs(raw, 50)
		if len(cands) != 50 {
			t.Fatalf("len(cands) = %d, want cap 50", len(cands))
		}
		if cands[0] != raw {
			t.Fatalf("cands[0] = %q, want %q", cands[0], raw)
		}

		candsSmall := ExpandHomoglyphs(raw, 5)
		if len(candsSmall) != 5 {
			t.Fatalf("len(candsSmall) = %d, want cap 5", len(candsSmall))
		}
	})

	t.Run("no confusable characters", func(t *testing.T) {
		raw := "abcdefghijk"
		cands := ExpandHomoglyphs(raw, 50)
		if len(cands) != 1 || cands[0] != raw {
			t.Fatalf("cands = %v, want [%s]", cands, raw)
		}
	})
}

func hammingDist(a, b string) int {
	d := 0
	for i := 0; i < len(a) && i < len(b); i++ {
		if a[i] != b[i] {
			d++
		}
	}
	return d
}

func TestParseISO8601Duration(t *testing.T) {
	tests := []struct {
		in   string
		want int64
	}{
		{"PT1H2M3S", (3600 + 120 + 3) * 1000},
		{"PT12M", 12 * 60 * 1000},
		{"PT45S", 45 * 1000},
		{"P1DT2H3M4S", (86400 + 7200 + 180 + 4) * 1000},
		{"PT0S", 0},
		{"", 0},
		{"INVALID", 0},
		{"PT", 0},
	}
	for _, tc := range tests {
		if got := ParseISO8601Duration(tc.in); got != tc.want {
			t.Errorf("ParseISO8601Duration(%q) = %d, want %d", tc.in, got, tc.want)
		}
	}
}

func TestCoalesceObservations(t *testing.T) {
	const (
		minPresence = 4000
		hideMerge   = 300000 // 5 min
	)

	t.Run("normal multi-video sequence", func(t *testing.T) {
		obs := []Observation{
			{OffsetMS: 0, YouTubeID: "vidAAAAAAAA", TabTitleHint: "First Video"},
			{OffsetMS: 2000, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 4000, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 6000, YouTubeID: ""},
			{OffsetMS: 8000, YouTubeID: "vidBBBBBBBB", YTStartSec: 15, TabTitleHint: "Second Video"},
			{OffsetMS: 10000, YouTubeID: "vidBBBBBBBB"},
			{OffsetMS: 12000, YouTubeID: "vidBBBBBBBB"},
		}
		segs := CoalesceObservations(obs, minPresence, hideMerge)
		if len(segs) != 2 {
			t.Fatalf("len(segs) = %d, want 2: %+v", len(segs), segs)
		}
		if segs[0].YouTubeID != "vidAAAAAAAA" || segs[0].StartMS != 0 || segs[0].EndMS != 6000 || segs[0].WatchedMS != 6000 {
			t.Errorf("seg[0] = %+v, want vidAAAAAAAA [0..6000] watched=6000", segs[0])
		}
		if segs[1].YouTubeID != "vidBBBBBBBB" || segs[1].StartMS != 8000 || segs[1].EndMS != 14000 || segs[1].WatchedMS != 6000 || segs[1].YTStartSec != 15 {
			t.Errorf("seg[1] = %+v, want vidBBBBBBBB [8000..14000] watched=6000 startSec=15", segs[1])
		}
	})

	t.Run("hide and return same video within 5 min coalesces into 1 segment", func(t *testing.T) {
		obs := []Observation{
			{OffsetMS: 10000, YouTubeID: "vidAAAAAAAA", TabTitleHint: "Long Video"},
			{OffsetMS: 12000, YouTubeID: "vidAAAAAAAA"},
			// Hidden on monitor 2 / fullscreen for 2 minutes (120s <= 300s).
			{OffsetMS: 14000, YouTubeID: ""},
			{OffsetMS: 60000, YouTubeID: ""},
			{OffsetMS: 120000, YouTubeID: ""},
			// Returns to same video.
			{OffsetMS: 134000, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 136000, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 138000, YouTubeID: ""},
		}
		segs := CoalesceObservations(obs, minPresence, hideMerge)
		if len(segs) != 1 {
			t.Fatalf("len(segs) = %d, want 1: %+v", len(segs), segs)
		}
		if segs[0].StartMS != 10000 || segs[0].EndMS != 138000 || segs[0].WatchedMS != 128000 {
			t.Errorf("seg[0] = %+v, want [10000..138000] watched=128000", segs[0])
		}
	})

	t.Run("hide and return after more than 5 min splits into 2 segments", func(t *testing.T) {
		obs := []Observation{
			{OffsetMS: 0, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 2000, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 4000, YouTubeID: ""},
			// Returns 6 minutes later (360s > 300s).
			{OffsetMS: 366000, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 368000, YouTubeID: "vidAAAAAAAA"},
		}
		segs := CoalesceObservations(obs, minPresence, hideMerge)
		if len(segs) != 2 {
			t.Fatalf("len(segs) = %d, want 2: %+v", len(segs), segs)
		}
		if segs[0].StartMS != 0 || segs[0].EndMS != 4000 {
			t.Errorf("seg[0] = %+v, want [0..4000]", segs[0])
		}
		if segs[1].StartMS != 366000 || segs[1].EndMS != 370000 {
			t.Errorf("seg[1] = %+v, want [366000..370000]", segs[1])
		}
	})

	t.Run("hide then switch to different video produces 2 cleanly bounded segments", func(t *testing.T) {
		obs := []Observation{
			{OffsetMS: 0, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 2000, YouTubeID: "vidAAAAAAAA"},
			{OffsetMS: 4000, YouTubeID: ""},
			{OffsetMS: 20000, YouTubeID: ""},
			{OffsetMS: 22000, YouTubeID: "vidBBBBBBBB"},
			{OffsetMS: 24000, YouTubeID: "vidBBBBBBBB"},
		}
		segs := CoalesceObservations(obs, minPresence, hideMerge)
		if len(segs) != 2 {
			t.Fatalf("len(segs) = %d, want 2: %+v", len(segs), segs)
		}
		if segs[0].YouTubeID != "vidAAAAAAAA" || segs[0].StartMS != 0 || segs[0].EndMS != 4000 {
			t.Errorf("seg[0] = %+v, want vidAAAAAAAA [0..4000]", segs[0])
		}
		if segs[1].YouTubeID != "vidBBBBBBBB" || segs[1].StartMS != 22000 || segs[1].EndMS != 26000 {
			t.Errorf("seg[1] = %+v, want vidBBBBBBBB [22000..26000]", segs[1])
		}
	})

	t.Run("brief flash under 4s is dropped", func(t *testing.T) {
		obs := []Observation{
			{OffsetMS: 0, YouTubeID: "vidFLASH111"}, // single 2s sample -> watched 2000ms < 4000ms
			{OffsetMS: 2000, YouTubeID: ""},
			{OffsetMS: 10000, YouTubeID: "vidVALID222"},
			{OffsetMS: 12000, YouTubeID: "vidVALID222"},
		}
		segs := CoalesceObservations(obs, minPresence, hideMerge)
		if len(segs) != 1 {
			t.Fatalf("len(segs) = %d, want 1: %+v", len(segs), segs)
		}
		if segs[0].YouTubeID != "vidVALID222" {
			t.Errorf("seg[0].YouTubeID = %q, want vidVALID222", segs[0].YouTubeID)
		}
	})

	t.Run("merge adjacent resolved links catches homoglyph flip across hide", func(t *testing.T) {
		in := []db.ArchiveLink{
			{Kind: db.LinkKindYouTube, YouTubeID: "r-OLXiI9y8s", StartMS: 0, EndMS: 60000, WatchedMS: 60000},
			{Kind: db.LinkKindYouTube, YouTubeID: "r-OLXiI9y8s", StartMS: 120000, EndMS: 180000, WatchedMS: 60000},
			{Kind: db.LinkKindYouTube, YouTubeID: "dQw4w9WgXcQ", StartMS: 200000, EndMS: 240000, WatchedMS: 40000},
		}
		merged := MergeAdjacentResolvedLinks(in, hideMerge)
		if len(merged) != 2 {
			t.Fatalf("len(merged) = %d, want 2: %+v", len(merged), merged)
		}
		if merged[0].StartMS != 0 || merged[0].EndMS != 180000 || merged[0].WatchedMS != 180000 {
			t.Errorf("merged[0] = %+v, want [0..180000] watched=180000", merged[0])
		}
	})
}

func TestYouTubeResolverDataAPIBatch(t *testing.T) {
	var apiCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiCalls.Add(1)
		if r.URL.Path != "/videos" {
			http.NotFound(w, r)
			return
		}
		if gotPart := r.URL.Query().Get("part"); gotPart != "snippet,contentDetails,statistics" {
			t.Errorf("part = %q, want snippet,contentDetails,statistics", gotPart)
		}
		ids := strings.Split(r.URL.Query().Get("id"), ",")
		var items []map[string]any
		for _, id := range ids {
			if id == "r-OLXiI9y8s" {
				items = append(items, map[string]any{
					"id": "r-OLXiI9y8s",
					"snippet": map[string]any{
						"title":        "Forsen Reacts Test Video",
						"channelId":    "UC12345",
						"channelTitle": "TestChannel",
						"thumbnails": map[string]any{
							"high": map[string]any{"url": "https://i.ytimg.com/vi/r-OLXiI9y8s/hqdefault.jpg"},
						},
					},
					"contentDetails": map[string]any{
						"duration": "PT8M39S",
					},
					"statistics": map[string]any{
						"viewCount": "1234567",
					},
				})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	}))
	defer srv.Close()

	resolver := NewYouTubeResolver("test-api-key", srv.Client())
	resolver.apiBaseURL = srv.URL

	// Pass OCR-corrupted ID r-OLXil9y8s ('l' instead of 'I'): must resolve to r-OLXiI9y8s in 1 API call!
	meta, err := resolver.ResolveCandidateGroup(context.Background(), "r-OLXil9y8s", "Forsen Reacts")
	if err != nil {
		t.Fatalf("ResolveCandidateGroup failed: %v", err)
	}
	if meta == nil {
		t.Fatalf("expected non-nil VideoMeta")
	}
	if calls := apiCalls.Load(); calls != 1 {
		t.Errorf("API calls = %d, want exactly 1 batched call", calls)
	}
	if meta.ID != "r-OLXiI9y8s" {
		t.Errorf("meta.ID = %q, want r-OLXiI9y8s", meta.ID)
	}
	if meta.Title != "Forsen Reacts Test Video" {
		t.Errorf("meta.Title = %q", meta.Title)
	}
	if meta.ChannelName != "TestChannel" || meta.ChannelURL != "https://www.youtube.com/channel/UC12345" {
		t.Errorf("unexpected channel info: %+v", meta)
	}
	if meta.DurationMS != (8*60+39)*1000 {
		t.Errorf("meta.DurationMS = %d, want %d", meta.DurationMS, (8*60+39)*1000)
	}
	if meta.ViewCount == nil || *meta.ViewCount != 1234567 {
		t.Errorf("meta.ViewCount = %v, want 1234567", meta.ViewCount)
	}
	if !meta.Verified {
		t.Errorf("meta.Verified = false, want true")
	}
}

func TestExtractYouTubeChannelIDAndFetchAvatars(t *testing.T) {
	cases := map[string]string{
		"https://www.youtube.com/channel/UCuAXFkgsw1L7xaCfnd5JJOw":  "UCuAXFkgsw1L7xaCfnd5JJOw",
		"https://m.youtube.com/channel/UC12345_abc/videos":          "UC12345_abc",
		"https://www.youtube.com/@handle":                           "",
		"https://twitch.tv/forsen":                                  "",
	}
	for in, want := range cases {
		if got := ExtractYouTubeChannelID(in); got != want {
			t.Errorf("ExtractYouTubeChannelID(%q) = %q, want %q", in, got, want)
		}
	}

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/channels" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"items": []map[string]any{
				{
					"id": "UC12345",
					"snippet": map[string]any{
						"thumbnails": map[string]any{
							"default": map[string]any{"url": "https://yt3.ggpht.com/avatar1.jpg"},
						},
					},
				},
			},
		})
	}))
	defer srv.Close()

	resolver := NewYouTubeResolver("test-key", srv.Client())
	resolver.apiBaseURL = srv.URL
	avatars, err := resolver.FetchChannelAvatars(context.Background(), []string{"UC12345", "UC12345"})
	if err != nil {
		t.Fatalf("FetchChannelAvatars: %v", err)
	}
	if avatars["UC12345"] != "https://yt3.ggpht.com/avatar1.jpg" {
		t.Errorf("avatars = %+v", avatars)
	}
}

func TestYouTubeResolverDisambiguatesWithTabTitleHint(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ids := strings.Split(r.URL.Query().Get("id"), ",")
		var items []map[string]any
		for _, id := range ids {
			switch id {
			case "r-OLXil9y8s":
				items = append(items, map[string]any{
					"id": "r-OLXil9y8s",
					"snippet": map[string]any{
						"title":        "Completely Unrelated Cooking Show",
						"channelId":    "UC_A",
						"channelTitle": "Chef",
					},
					"contentDetails": map[string]any{"duration": "PT5M"},
				})
			case "r-OLXiI9y8s":
				items = append(items, map[string]any{
					"id": "r-OLXiI9y8s",
					"snippet": map[string]any{
						"title":        "Speedrun World Record Analysis",
						"channelId":    "UC_B",
						"channelTitle": "Runner",
					},
					"contentDetails": map[string]any{"duration": "PT12M"},
				})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	}))
	defer srv.Close()

	resolver := NewYouTubeResolver("test-api-key", srv.Client())
	resolver.apiBaseURL = srv.URL

	meta, err := resolver.ResolveCandidateGroup(context.Background(), "r-OLXil9y8s", "Speedrun World Rec - YouTube")
	if err != nil {
		t.Fatalf("ResolveCandidateGroup failed: %v", err)
	}
	if meta == nil || meta.ID != "r-OLXiI9y8s" {
		t.Fatalf("expected hint-matched r-OLXiI9y8s, got %+v", meta)
	}
}

func TestYouTubeResolverRequiresAPIKey(t *testing.T) {
	resolver := NewYouTubeResolver("", nil)

	if _, err := resolver.ResolveBatch(context.Background(), []string{"r-OLXiI9y8s"}); !errors.Is(err, errYouTubeAPIKeyRequired) {
		t.Fatalf("ResolveBatch err = %v, want %v", err, errYouTubeAPIKeyRequired)
	}
	if _, err := resolver.ResolveCandidateGroup(context.Background(), "r-OLXiI9y8s", ""); !errors.Is(err, errYouTubeAPIKeyRequired) {
		t.Fatalf("ResolveCandidateGroup err = %v, want %v", err, errYouTubeAPIKeyRequired)
	}
}

func TestComputeScanWindows(t *testing.T) {
	chapters := []db.ArchiveChapter{
		{OffsetMS: 0, DurationMS: 3600000, GameName: "Just Chatting"},
		{OffsetMS: 3600000, DurationMS: 7200000, GameName: "Minecraft"},
		{OffsetMS: 10800000, DurationMS: 1200000, GameName: "Just Chatting"},
	}

	windows, jcMS := computeScanWindows(12000000, chapters, false)
	if len(windows) != 2 {
		t.Fatalf("len(windows) = %d, want 2: %+v", len(windows), windows)
	}
	if jcMS != 4800000 {
		t.Errorf("jcMS = %d, want 4800000", jcMS)
	}

	// Pure gameplay VOD -> 0 windows.
	gameOnly := []db.ArchiveChapter{
		{OffsetMS: 0, DurationMS: 7200000, GameName: "League of Legends"},
	}
	gw, gjc := computeScanWindows(7200000, gameOnly, false)
	if len(gw) != 0 || gjc != 0 {
		t.Errorf("expected 0 windows for pure gameplay VOD, got %+v (jc=%d)", gw, gjc)
	}

	// No chapters -> capped at 90 minutes.
	nw, njc := computeScanWindows(6*3600*1000, nil, false)
	if len(nw) != 1 || nw[0].EndMS != 90*60*1000 || njc != 90*60*1000 {
		t.Errorf("unexpected no-chapter window: %+v (jc=%d)", nw, njc)
	}

	// Placeholder chapter with empty game metadata -> treated as no chapter data (90-min intro).
	placeholder := []db.ArchiveChapter{
		{OffsetMS: 0, DurationMS: 6 * 3600 * 1000, GameName: "", GameID: "", BoxArtURL: "", Title: "Apr10_2026_14_12_30"},
	}
	pw, pjc := computeScanWindows(6*3600*1000, placeholder, false)
	if len(pw) != 1 || pw[0].EndMS != 90*60*1000 || pjc != 90*60*1000 {
		t.Errorf("unexpected placeholder-chapter window: %+v (jc=%d)", pw, pjc)
	}
	pfw, pfjc := computeScanWindows(6*3600*1000, placeholder, true)
	if len(pfw) != 1 || pfw[0].EndMS != 6*3600*1000 || pfjc != 6*3600*1000 {
		t.Errorf("unexpected placeholder-chapter fullVOD window: %+v (jc=%d)", pfw, pfjc)
	}

	// fullVOD -> entire archive duration.
	fw, _ := computeScanWindows(12000000, gameOnly, true)
	if len(fw) != 1 || fw[0].StartMS != 0 || fw[0].EndMS != 12000000 {
		t.Errorf("unexpected fullVOD window: %+v", fw)
	}
}

func TestComputeStripRect(t *testing.T) {
	url1080 := scaledCropRect(1920, 1080, urlCropX, urlCropY, urlCropW, urlCropH)
	tab1080 := scaledCropRect(1920, 1080, tabCropX, tabCropY, tabCropW, tabCropH)
	strip1080 := computeStripRect(1920, 1080, url1080, tab1080)
	if strip1080 != (cropRect{X: 0, Y: 0, W: 740, H: 76}) {
		t.Fatalf("1080p strip = %+v, want {0 0 740 76}", strip1080)
	}

	layout := NewStripLayout(1920, 1080)
	if layout.FrameBytes() != 740*76*3 {
		t.Fatalf("1080p FrameBytes = %d, want %d", layout.FrameBytes(), 740*76*3)
	}

	// Verify clamping when frame dimensions are smaller than rects.
	clamped := computeStripRect(400, 50, url1080, tab1080)
	if clamped != (cropRect{X: 0, Y: 0, W: 400, H: 50}) {
		t.Fatalf("clamped strip = %+v, want {0 0 400 50}", clamped)
	}
}

func TestMeanAbsDiffRect(t *testing.T) {
	const (
		stripW = 740
		stripH = 76
	)
	urlRect := cropRect{X: urlCropX, Y: urlCropY, W: urlCropW, H: urlCropH}
	tabRect := cropRect{X: tabCropX, Y: tabCropY, W: tabCropW, H: tabCropH}

	makeFilled := func(v byte) []byte {
		buf := make([]byte, stripW*stripH*3)
		for i := range buf {
			buf[i] = v
		}
		return buf
	}
	setPixel := func(buf []byte, x, y int, r, g, b byte) {
		off := (y*stripW + x) * 3
		buf[off] = r
		buf[off+1] = g
		buf[off+2] = b
	}

	t.Run("identical buffers return 0", func(t *testing.T) {
		a := makeFilled(120)
		b := makeFilled(120)
		if got := meanAbsDiffRect(a, b, stripW, stripH, urlRect); got != 0 {
			t.Fatalf("meanAbsDiffRect(identical) = %v, want 0", got)
		}
	})

	t.Run("ignores changes outside urlRect including tabRect and margins", func(t *testing.T) {
		a := makeFilled(200)
		b := makeFilled(200)

		// Flip every pixel in tabRect from 200 to 0.
		for y := tabRect.Y; y < tabRect.Y+tabRect.H; y++ {
			for x := tabRect.X; x < tabRect.X+tabRect.W; x++ {
				setPixel(b, x, y, 0, 0, 0)
			}
		}
		// Flip left margin (x < urlRect.X) and top strip rows (y < urlRect.Y) to 10.
		for y := 0; y < stripH; y++ {
			for x := 0; x < urlRect.X; x++ {
				setPixel(b, x, y, 10, 10, 10)
			}
		}
		for y := 0; y < urlRect.Y; y++ {
			for x := 0; x < stripW; x++ {
				setPixel(b, x, y, 15, 15, 15)
			}
		}

		if got := meanAbsDiffRect(a, b, stripW, stripH, urlRect); got != 0 {
			t.Fatalf("meanAbsDiffRect(outside changes only) = %v, want 0", got)
		}
	})

	t.Run("accurately detects RGB changes inside urlRect", func(t *testing.T) {
		a := makeFilled(100)
		b := makeFilled(100)

		// Change outside urlRect massively (must not affect result).
		for y := tabRect.Y; y < tabRect.Y+tabRect.H; y++ {
			for x := tabRect.X; x < tabRect.X+tabRect.W; x++ {
				setPixel(b, x, y, 255, 255, 255)
			}
		}
		// Shift every RGB channel inside urlRect by (+10, +20, +30) -> mean abs diff = 20.0.
		for y := urlRect.Y; y < urlRect.Y+urlRect.H; y++ {
			for x := urlRect.X; x < urlRect.X+urlRect.W; x++ {
				setPixel(b, x, y, 110, 120, 130)
			}
		}

		got := meanAbsDiffRect(a, b, stripW, stripH, urlRect)
		if math.Abs(got-20.0) > 1e-9 {
			t.Fatalf("meanAbsDiffRect(inside +10/+20/+30) = %v, want 20.0", got)
		}
		if got <= frameDiffThreshold {
			t.Errorf("expected diff %v > frameDiffThreshold %v", got, frameDiffThreshold)
		}
	})

	t.Run("invalid inputs return 255 without panicking", func(t *testing.T) {
		if got := meanAbsDiffRect(nil, nil, stripW, stripH, urlRect); got != 255.0 {
			t.Errorf("nil buffers = %v, want 255", got)
		}
		a := make([]byte, 10)
		b := make([]byte, 10)
		if got := meanAbsDiffRect(a, b, stripW, stripH, urlRect); got != 255.0 {
			t.Errorf("short buffers = %v, want 255", got)
		}
		full := makeFilled(50)
		if got := meanAbsDiffRect(full, full, stripW, stripH, cropRect{X: stripW + 5, Y: 0, W: 10, H: 10}); got != 255.0 {
			t.Errorf("out-of-bounds rect = %v, want 255", got)
		}
	})
}

func TestEvaluateStripPointsBatchedConcurrencyAndOrder(t *testing.T) {
	layout := NewStripLayout(1920, 1080)
	makeTaggedStrip := func(tag byte) []byte {
		buf := make([]byte, layout.FrameBytes())
		for i := range buf {
			buf[i] = tag
		}
		return buf
	}

	tagToRow := map[byte]VisionStripRow{
		10: {IsYouTube: true, YouTubeID: "vidAAAAAAAA", StartSec: 5, TabTitle: "Alpha"},
		20: {IsYouTube: false},
		30: {IsYouTube: true, YouTubeID: "vidBBBBBBBB", StartSec: 12, TabTitle: "Beta"},
		40: {IsYouTube: true, YouTubeID: "vidCCCCCCCC", StartSec: 0, TabTitle: "Gamma"},
	}

	t.Run("batches into groups of 8 with <=2 concurrent calls, preserves order, and expands unchanged frames", func(t *testing.T) {
		var (
			inFlight    atomic.Int32
			maxInFlight atomic.Int32
			batchMu     sync.Mutex
			batchSizes  []int
		)

		vision := &fakeVisionExtractor{
			stripsFn: func(_ context.Context, sheetPNG []byte, rowCount int) ([]VisionStripRow, error) {
				cur := inFlight.Add(1)
				defer inFlight.Add(-1)
				for {
					prev := maxInFlight.Load()
					if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
						break
					}
				}

				batchMu.Lock()
				batchSizes = append(batchSizes, rowCount)
				batchMu.Unlock()

				// Decode PNG to verify raw RGB pixel tag on every row and return rows in reverse order
				// to prove chronological reassembly by row.Idx.
				img, err := png.Decode(bytes.NewReader(sheetPNG))
				if err != nil {
					return nil, err
				}
				// Slight staggered sleep so concurrent batches overlap.
				time.Sleep(15 * time.Millisecond)

				rowStride := layout.StripRect.H + contactSheetRowSepH
				out := make([]VisionStripRow, 0, rowCount)
				for r := rowCount - 1; r >= 0; r-- {
					pr, _, _, _ := img.At(contactSheetGutterW+5, r*rowStride+5).RGBA()
					tag := byte(pr >> 8)
					row := tagToRow[tag]
					row.Idx = r
					out = append(out, row)
				}
				return out, nil
			},
		}

		ext := NewExtractor(ExtractorDeps{Config: config.Defaults(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Vision: vision})

		// 19 sampled points across 40 total frames (gaps between points test static frame propagation).
		// Expect 3 batches of sizes 8, 8, 3.
		tags := []byte{
			10, 10, 10, 20, 20, 30, 30, 30,
			30, 20, 40, 40, 40, 40, 10, 10,
			20, 30, 40,
		}
		points := make([]visionSamplePoint, len(tags))
		for i, tag := range tags {
			fIdx := i * 2 // every second frame is a sampled point; odd frames inherit previous point
			points[i] = visionSamplePoint{
				frameIdx: fIdx,
				offsetMS: 10000 + int64(fIdx)*defaultSampleStepMS,
				stripBuf: makeTaggedStrip(tag),
			}
		}

		obs, err := ext.evaluateStripPoints(context.Background(), 0, 10000, 40, points, layout)
		if err != nil {
			t.Fatalf("evaluateStripPoints failed: %v", err)
		}
		if len(obs) != 40 {
			t.Fatalf("len(obs) = %d, want 40", len(obs))
		}
		if got := maxInFlight.Load(); got > visionBatchConcurrency {
			t.Errorf("max concurrent vision calls = %d, want <= %d", got, visionBatchConcurrency)
		}

		batchMu.Lock()
		gotBatchCount := len(batchSizes)
		totalRows := 0
		for _, sz := range batchSizes {
			if sz > visionStripBatchSize {
				t.Errorf("batch size %d > %d", sz, visionStripBatchSize)
			}
			totalRows += sz
		}
		batchMu.Unlock()
		if gotBatchCount != 3 || totalRows != 19 {
			t.Errorf("batches = %v (count=%d, totalRows=%d), want 3 batches summing to 19", batchSizes, gotBatchCount, totalRows)
		}

		// Verify exact chronological timestamps and propagation across unchanged frames.
		for f := 0; f < 40; f++ {
			wantOffset := int64(10000) + int64(f)*defaultSampleStepMS
			if obs[f].OffsetMS != wantOffset {
				t.Fatalf("obs[%d].OffsetMS = %d, want %d", f, obs[f].OffsetMS, wantOffset)
			}
			ptIdx := f / 2
			if ptIdx >= len(tags) {
				ptIdx = len(tags) - 1
			}
			wantRow := tagToRow[tags[ptIdx]]
			if obs[f].YouTubeID != wantRow.YouTubeID || obs[f].YTStartSec != wantRow.StartSec || obs[f].TabTitleHint != wantRow.TabTitle {
				t.Fatalf("obs[%d] = %+v, want %+v", f, obs[f], wantRow)
			}
		}
	})

	t.Run("single transient batch error logs warning and keeps other batches; all-failed returns error", func(t *testing.T) {
		var callNum atomic.Int32
		partialVision := &fakeVisionExtractor{
			stripsFn: func(_ context.Context, _ []byte, rowCount int) ([]VisionStripRow, error) {
				if callNum.Add(1) == 1 {
					return nil, errors.New("temporary 503")
				}
				out := make([]VisionStripRow, rowCount)
				for i := range out {
					out[i] = VisionStripRow{Idx: i, IsYouTube: true, YouTubeID: "vidBBBBBBBB"}
				}
				return out, nil
			},
		}

		ext := NewExtractor(ExtractorDeps{Config: config.Defaults(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Vision: partialVision})

		makePoints := func(n int) []visionSamplePoint {
			pts := make([]visionSamplePoint, n)
			for i := range pts {
				pts[i] = visionSamplePoint{
					frameIdx: i,
					offsetMS: int64(i) * defaultSampleStepMS,
					stripBuf: makeTaggedStrip(10),
				}
			}
			return pts
		}

		obs, err := ext.evaluateStripPoints(context.Background(), 0, 0, 10, makePoints(10), layout)
		if err != nil {
			t.Fatalf("expected partial batch failure to succeed with remaining batches, got err: %v", err)
		}
		if len(obs) != 10 {
			t.Fatalf("len(obs) = %d, want 10", len(obs))
		}

		// When ALL batches fail, evaluateStripPoints must return an error so the job retries.
		allFailVision := &fakeVisionExtractor{
			stripsFn: func(_ context.Context, _ []byte, _ int) ([]VisionStripRow, error) {
				return nil, errors.New("llama-server unavailable")
			},
		}
		ext = NewExtractor(ExtractorDeps{Config: config.Defaults(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Vision: allFailVision})
		if _, err := ext.evaluateStripPoints(context.Background(), 0, 0, 10, makePoints(10), layout); err == nil {
			t.Fatal("expected error when ALL vision strip batches fail")
		}
	})

	t.Run("preserves active video across obstructed frames in offline batch and live tracker", func(t *testing.T) {
		vision := &fakeVisionExtractor{
			stripsFn: func(_ context.Context, _ []byte, rowCount int) ([]VisionStripRow, error) {
				if rowCount == 1 {
					return nil, errors.New("unexpected single-row call")
				}
				return []VisionStripRow{
					{Idx: 0, IsYouTube: true, YouTubeID: "O7STvvqdvdA", TabTitle: "Can Jane Doe"},
					{Idx: 1, IsYouTube: false, Obstructed: true},
					{Idx: 2, IsYouTube: false, Obstructed: false},
					{Idx: 3, IsYouTube: true, YouTubeID: "3OlO57sdHoE", TabTitle: "Kiara"},
				}, nil
			},
		}

		ext := NewExtractor(ExtractorDeps{Config: config.Defaults(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Vision: vision})

		pts := make([]visionSamplePoint, 4)
		for i := range pts {
			pts[i] = visionSamplePoint{
				frameIdx: i,
				offsetMS: int64(i) * defaultSampleStepMS,
				stripBuf: makeTaggedStrip(byte(i * 10)),
			}
		}

		obs, err := ext.evaluateStripPoints(context.Background(), 0, 2396000, 4, pts, layout)
		if err != nil {
			t.Fatalf("evaluateStripPoints failed: %v", err)
		}
		// Frame 1 is obstructed -> preserves O7STvvqdvdA; frame 2 is genuinely non-YouTube -> clears.
		wantIDs := []string{"O7STvvqdvdA", "O7STvvqdvdA", "", "3OlO57sdHoE"}
		for i, want := range wantIDs {
			if obs[i].YouTubeID != want {
				t.Errorf("obs[%d].YouTubeID = %q, want %q", i, obs[i].YouTubeID, want)
			}
		}

		// Live StripTracker must also preserve active video on obstructed frames.
		var callIdx int
		liveVision := &fakeVisionExtractor{
			stripsFn: func(_ context.Context, _ []byte, _ int) ([]VisionStripRow, error) {
				callIdx++
				switch callIdx {
				case 1:
					return []VisionStripRow{{Idx: 0, IsYouTube: true, YouTubeID: "O7STvvqdvdA", TabTitle: "Can Jane Doe"}}, nil
				case 2:
					return []VisionStripRow{{Idx: 0, IsYouTube: false, Obstructed: true}}, nil
				default:
					return []VisionStripRow{{Idx: 0, IsYouTube: false, Obstructed: false}}, nil
				}
			},
		}
		tracker := NewStripTracker(layout, liveVision, slog.New(slog.NewTextHandler(io.Discard, nil)))
		o1, _, err := tracker.ObserveStrip(context.Background(), 0, makeTaggedStrip(10))
		if err != nil || o1.YouTubeID != "O7STvvqdvdA" {
			t.Fatalf("o1 = %+v, err = %v", o1, err)
		}
		o2, _, err := tracker.ObserveStrip(context.Background(), 2000, makeTaggedStrip(90))
		if err != nil || o2.YouTubeID != "O7STvvqdvdA" {
			t.Fatalf("obstructed live frame should preserve active video: o2 = %+v, err = %v", o2, err)
		}
		o3, _, err := tracker.ObserveStrip(context.Background(), 4000, makeTaggedStrip(180))
		if err != nil || o3.YouTubeID != "" {
			t.Fatalf("non-YouTube live frame should clear active video: o3 = %+v, err = %v", o3, err)
		}
	})
}

func TestExtractorFailsLoudWithoutVision(t *testing.T) {
	ext := NewExtractor(ExtractorDeps{Config: config.Defaults(), Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if ext.Vision != nil {
		t.Fatalf("expected nil Vision with empty config defaults, got %T", ext.Vision)
	}
	if _, err := ext.StartLiveSession(uuid.New(), 1920, 1080); err == nil || !strings.Contains(err.Error(), "vision extractor is nil") {
		t.Fatalf("StartLiveSession err = %v, want vision extractor is nil", err)
	}
	layout := NewStripLayout(1920, 1080)
	if _, err := ext.evaluateStripPoints(context.Background(), 0, 0, 1, nil, layout); err == nil || !strings.Contains(err.Error(), "vision extractor is nil") {
		t.Fatalf("evaluateStripPoints err = %v, want vision extractor is nil", err)
	}
	tracker := NewStripTracker(layout, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if _, _, err := tracker.ObserveStrip(context.Background(), 0, make([]byte, layout.FrameBytes())); err == nil || !strings.Contains(err.Error(), "vision extractor is nil") {
		t.Fatalf("ObserveStrip err = %v, want vision extractor is nil", err)
	}
}

func TestSpanCoalescerStreaming(t *testing.T) {
	c := NewSpanCoalescer(4000, 300_000)

	// Video A visible, then hidden for 30s, then reopened -> must stay open (nothing emitted yet).
	for _, obs := range []Observation{
		{OffsetMS: 0, YouTubeID: "videoAAAAAA"},
		{OffsetMS: 2000, YouTubeID: "videoAAAAAA"},
		{OffsetMS: 4000, YouTubeID: ""},
		{OffsetMS: 30000, YouTubeID: ""},
		{OffsetMS: 34000, YouTubeID: "videoAAAAAA"},
		{OffsetMS: 36000, YouTubeID: "videoAAAAAA"},
	} {
		if seg := c.Push(obs); seg != nil {
			t.Fatalf("unexpected early emission at %dms: %+v", obs.OffsetMS, seg)
		}
	}

	// Switch to Video B -> Video A MUST be emitted immediately with full coalesced span [0..38000].
	emittedA := c.Push(Observation{OffsetMS: 40000, YouTubeID: "videoBBBBBB"})
	if emittedA == nil {
		t.Fatal("expected Video A to emit immediately on switch to Video B")
	}
	if emittedA.YouTubeID != "videoAAAAAA" || emittedA.StartMS != 0 || emittedA.EndMS != 38000 || emittedA.WatchedMS != 38000 {
		t.Fatalf("emittedA = %+v, want videoAAAAAA [0..38000]", emittedA)
	}

	// Video B visible for 6s, then hidden past hideMergeWindowMS (300s) -> emits automatically on empty frame.
	if seg := c.Push(Observation{OffsetMS: 42000, YouTubeID: "videoBBBBBB"}); seg != nil {
		t.Fatalf("unexpected emission: %+v", seg)
	}
	if seg := c.Push(Observation{OffsetMS: 44000, YouTubeID: "videoBBBBBB"}); seg != nil {
		t.Fatalf("unexpected emission: %+v", seg)
	}
	if seg := c.Push(Observation{OffsetMS: 100000, YouTubeID: ""}); seg != nil {
		t.Fatalf("unexpected emission inside hide window: %+v", seg)
	}
	emittedB := c.Push(Observation{OffsetMS: 400000, YouTubeID: ""})
	if emittedB == nil {
		t.Fatal("expected Video B to emit after empty frames exceeded hideMergeWindowMS")
	}
	if emittedB.YouTubeID != "videoBBBBBB" || emittedB.StartMS != 40000 || emittedB.EndMS != 46000 {
		t.Fatalf("emittedB = %+v, want videoBBBBBB [40000..46000]", emittedB)
	}

	// Flash <4s followed by Flush must be discarded.
	if seg := c.Push(Observation{OffsetMS: 410000, YouTubeID: "flash111111"}); seg != nil {
		t.Fatalf("unexpected emission: %+v", seg)
	}
	if seg := c.Flush(); seg != nil {
		t.Fatalf("expected <4s flash to be discarded on Flush, got %+v", seg)
	}
}

type fakeLiveLinkStore struct {
	mu      sync.Mutex
	links   []db.ArchiveLink
	updates int
}

func (f *fakeLiveLinkStore) ListArchiveLinks(_ context.Context, archiveID uuid.UUID) ([]db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []db.ArchiveLink
	for _, l := range f.links {
		if l.ArchiveID == archiveID {
			out = append(out, l)
		}
	}
	return out, nil
}

func (f *fakeLiveLinkStore) CreateArchiveLink(_ context.Context, link db.ArchiveLink) (*db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	link.ID = uuid.New()
	f.links = append(f.links, link)
	cp := link
	return &cp, nil
}

func (f *fakeLiveLinkStore) UpdateArchiveLinkSpan(_ context.Context, id uuid.UUID, endMS, watchedMS int64, ytStartSec int) (*db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.links {
		if f.links[i].ID == id {
			if endMS > f.links[i].EndMS {
				f.links[i].EndMS = endMS
			}
			if watchedMS > f.links[i].WatchedMS {
				f.links[i].WatchedMS = watchedMS
			}
			if f.links[i].YTStartSec == 0 && ytStartSec > 0 {
				f.links[i].YTStartSec = ytStartSec
			}
			f.updates++
			cp := f.links[i]
			return &cp, nil
		}
	}
	return nil, db.ErrNotFound
}

func (f *fakeLiveLinkStore) UpgradeArchiveLink(_ context.Context, link db.ArchiveLink) (*db.ArchiveLink, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.links {
		if f.links[i].ID == link.ID {
			f.links[i].YouTubeID = link.YouTubeID
			f.links[i].URL = link.URL
			f.links[i].Title = link.Title
			f.links[i].ChannelName = link.ChannelName
			f.links[i].ChannelURL = link.ChannelURL
			if link.ThumbnailKey != "" {
				f.links[i].ThumbnailKey = link.ThumbnailKey
			}
			f.links[i].StartMS = link.StartMS
			f.links[i].EndMS = link.EndMS
			f.links[i].WatchedMS = link.WatchedMS
			f.links[i].YTDurationMS = link.YTDurationMS
			f.links[i].YTStartSec = link.YTStartSec
			f.updates++
			cp := f.links[i]
			return &cp, nil
		}
	}
	return nil, db.ErrNotFound
}

func TestLiveSessionSwitchHideReopenAndCategoryExit(t *testing.T) {
	// Mock YouTube Data API v3 server returning metadata for Video A (r-OLXiI9y8s) and Video B (dQw4w9WgXcQ).
	ytSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ids := strings.Split(r.URL.Query().Get("id"), ",")
		type item struct {
			ID      string `json:"id"`
			Snippet struct {
				Title        string `json:"title"`
				ChannelTitle string `json:"channelTitle"`
				ChannelID    string `json:"channelId"`
			} `json:"snippet"`
			ContentDetails struct {
				Duration string `json:"duration"`
			} `json:"contentDetails"`
		}
		var resp struct {
			Items []item `json:"items"`
		}
		for _, id := range ids {
			switch id {
			case "r-OLXiI9y8s":
				var it item
				it.ID = id
				it.Snippet.Title = "Video Alpha"
				it.Snippet.ChannelTitle = "AlphaChannel"
				it.Snippet.ChannelID = "UC_ALPHA"
				it.ContentDetails.Duration = "PT1M8S"
				resp.Items = append(resp.Items, it)
			case "dQw4w9WgXcQ":
				var it item
				it.ID = id
				it.Snippet.Title = "Video Beta"
				it.Snippet.ChannelTitle = "BetaChannel"
				it.Snippet.ChannelID = "UC_BETA"
				it.ContentDetails.Duration = "PT3M33S"
				resp.Items = append(resp.Items, it)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	}))
	defer ytSrv.Close()

	cfg := config.Defaults()
	cfg.TmpDir = t.TempDir()
	cfg.YouTubeAPIKey = "test-key"
	cfg.LinksMinPresenceSec = 4
	cfg.LinksHideMergeWindowSec = 300

	bus := events.NewBus()
	defer bus.Close()
	linkEvCh := bus.Subscribe(context.Background(), events.TopicLinks)

	ytResolver := NewYouTubeResolver("test-key", ytSrv.Client())
	ytResolver.apiBaseURL = ytSrv.URL + "/videos"

	// Encode the synthetic Vision row via pixel intensity in each raw RGB24 strip so
	// StripTracker detects pixel changes cleanly and passes the composed contact-sheet PNG
	// through VisionExtractor.
	tagRows := map[byte]VisionStripRow{
		10: {Idx: 0, IsYouTube: true, YouTubeID: "r-OLXiI9y8s", TabTitle: "Video Alpha"},
		20: {Idx: 0, IsYouTube: false}, // hidden
		30: {Idx: 0, IsYouTube: true, YouTubeID: "r-OLXil9y8s", TabTitle: "Video Alpha"}, // homoglyph l instead of I
		40: {Idx: 0, IsYouTube: true, YouTubeID: "dQw4w9WgXcQ", TabTitle: "Video Beta"},
	}
	ext := NewExtractor(ExtractorDeps{
		Config:   cfg,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		EventBus: bus,
		Resolver: ytResolver,
		Vision: &fakeVisionExtractor{
			stripsFn: func(_ context.Context, sheetPNG []byte, rowCount int) ([]VisionStripRow, error) {
				if rowCount != 1 {
					t.Errorf("live StripTracker rowCount = %d, want 1", rowCount)
				}
				img, err := png.Decode(bytes.NewReader(sheetPNG))
				if err != nil {
					return nil, err
				}
				pr, _, _, _ := img.At(contactSheetGutterW+5, 5).RGBA()
				return []VisionStripRow{tagRows[byte(pr>>8)]}, nil
			},
		},
	})

	fakeStore := &fakeLiveLinkStore{}
	archiveID := uuid.New()
	extractStrip := func(_ context.Context, tsBytes []byte, layout StripLayout) ([]byte, error) {
		tag := tsBytes[0]
		buf := make([]byte, layout.FrameBytes())
		for i := range buf {
			buf[i] = tag
		}
		return buf, nil
	}

	sess, err := ext.startLiveSessionWithStore(archiveID, 1920, 1080, fakeStore, extractStrip)
	if err != nil {
		t.Fatalf("startLiveSessionWithStore failed: %v", err)
	}

	// 1. Video A visible -> hidden -> reopened -> still open, 0 links persisted yet.
	sess.OnSegment(0, 2000, []byte{10}, "Just Chatting")
	sess.OnSegment(2000, 2000, []byte{10}, "Just Chatting")
	sess.OnSegment(4000, 2000, []byte{20}, "Just Chatting")
	sess.OnSegment(20000, 2000, []byte{10}, "Just Chatting")
	sess.OnSegment(22000, 2000, []byte{10}, "Just Chatting")

	// Give worker a moment to process and confirm nothing emitted yet.
	time.Sleep(60 * time.Millisecond)
	fakeStore.mu.Lock()
	countBeforeSwitch := len(fakeStore.links)
	fakeStore.mu.Unlock()
	if countBeforeSwitch != 0 {
		t.Fatalf("expected 0 links before switch (hidden+reopened), got %d", countBeforeSwitch)
	}

	// 2. Switch to Video B -> Video A MUST appear immediately & emit SSE links.updated.
	sess.OnSegment(26000, 2000, []byte{40}, "Just Chatting")
	sess.OnSegment(28000, 2000, []byte{40}, "Just Chatting")

	select {
	case evt := <-linkEvCh:
		if evt.Type != events.LinksUpdated {
			t.Fatalf("SSE event type = %q, want %q", evt.Type, events.LinksUpdated)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE links.updated on link switch")
	}

	fakeStore.mu.Lock()
	if len(fakeStore.links) != 1 || fakeStore.links[0].YouTubeID != "r-OLXiI9y8s" || fakeStore.links[0].WatchedMS != 24000 {
		t.Fatalf("after switch: links = %+v, want 1 link r-OLXiI9y8s watched=24000", fakeStore.links)
	}
	fakeStore.mu.Unlock()

	// 3. Switch game category out of Just Chatting -> Video B MUST flush immediately!
	sess.OnSegment(32000, 2000, []byte{40}, "League of Legends")
	select {
	case evt := <-linkEvCh:
		if evt.Type != events.LinksUpdated {
			t.Fatalf("SSE event type = %q, want %q", evt.Type, events.LinksUpdated)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE links.updated on leaving Just Chatting")
	}

	// 4. Re-enter Just Chatting later with homoglyph I/l variant of Video B -> wait, test homoglyph on Video A:
	// First verify we have both Video A and Video B cleanly persisted.
	sess.Close(true)

	fakeStore.mu.Lock()
	defer fakeStore.mu.Unlock()
	if len(fakeStore.links) != 2 {
		t.Fatalf("final links count = %d, want 2: %+v", len(fakeStore.links), fakeStore.links)
	}
	if fakeStore.links[1].YouTubeID != "dQw4w9WgXcQ" || fakeStore.links[1].StartMS != 26000 || fakeStore.links[1].EndMS != 30000 {
		t.Fatalf("second link = %+v, want dQw4w9WgXcQ [26000..30000]", fakeStore.links[1])
	}
}

func TestExtractSingleKeyframeStripFFmpeg(t *testing.T) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found in PATH")
	}

	// Generate a 2-second 1920x1080 MPEG-TS segment in memory.
	genCmd := exec.Command(
		ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi",
		"-i", "color=c=0x808080:s=1920x1080:r=30:d=1",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "30",
		"-f", "mpegts", "pipe:1",
	)
	tsBytes, err := genCmd.Output()
	if err != nil {
		t.Fatalf("ffmpeg generate synthetic ts failed: %v", err)
	}
	if len(tsBytes) == 0 {
		t.Fatal("generated empty ts segment")
	}

	layout := NewStripLayout(1920, 1080)
	strip, err := ExtractSingleKeyframeStrip(context.Background(), ffmpegPath, tsBytes, layout)
	if err != nil {
		t.Fatalf("ExtractSingleKeyframeStrip failed: %v", err)
	}
	if len(strip) != layout.FrameBytes() {
		t.Fatalf("strip len = %d, want %d", len(strip), layout.FrameBytes())
	}
}

func TestExpandSecondaryOCRVariantsAndResolution(t *testing.T) {
	t.Run("generates single-position same-shape case and glyph flips capped at 50", func(t *testing.T) {
		raw := "cuuPEFjmHA0"
		variants := ExpandSecondaryOCRVariants(raw, 50)
		if len(variants) == 0 || len(variants) > 50 {
			t.Fatalf("len(variants) = %d, want 1..50", len(variants))
		}
		seen := make(map[string]bool, len(variants))
		for _, v := range variants {
			if v == raw {
				t.Fatalf("secondary variants must not re-emit rawID %q", raw)
			}
			if seen[v] {
				t.Fatalf("duplicate secondary variant %q", v)
			}
			seen[v] = true
		}
		// Single-position flips from cuuPEFjmHA0:
		for _, want := range []string{"CuuPEFjmHA0", "cUuPEFjmHA0", "cuUPEFjmHA0", "cuupEFjmHA0", "cuuPEFJmHA0"} {
			if !seen[want] {
				t.Errorf("expected single-edit variant %q in %v", want, variants)
			}
		}

		// Heavy confusable ID must strictly respect the 50-candidate batch cap.
		capped := ExpandSecondaryOCRVariants("cUpVwSxZkJi", 50)
		if len(capped) > 50 {
			t.Fatalf("len(capped) = %d, want <= 50", len(capped))
		}

		// Uppercase L -> lowercase l case-flip recovery (e.g. xmzLOYwzqmg -> xmzlOYwzqmg).
		lVariants := ExpandSecondaryOCRVariants("xmzLOYwzqmg", 50)
		foundL := false
		for _, v := range lVariants {
			if v == "xmzlOYwzqmg" {
				foundL = true
				break
			}
		}
		if !foundL {
			t.Errorf("expected xmzlOYwzqmg in secondary variants for xmzLOYwzqmg, got %v", lVariants)
		}
	})

	t.Run("API v3 stage 1 recovers Q->0 in 1 call and stage 2 recovers u->U and P->p in 2 calls", func(t *testing.T) {
		const realID = "cUupEFjmHA0"
		var apiCalls atomic.Int32
		var maxBatch atomic.Int32

		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			apiCalls.Add(1)
			ids := strings.Split(r.URL.Query().Get("id"), ",")
			if int32(len(ids)) > maxBatch.Load() {
				maxBatch.Store(int32(len(ids)))
			}
			var items []map[string]any
			for _, id := range ids {
				if id == realID {
					items = append(items, map[string]any{
						"id": realID,
						"snippet": map[string]any{
							"title":        "Creeping Out the Cheesecake Factory",
							"channelId":    "UC_REAL",
							"channelTitle": "RealChannel",
						},
						"contentDetails": map[string]any{"duration": "PT10M12S"},
					})
				}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
		}))
		defer srv.Close()

		resolver := NewYouTubeResolver("test-api-key", srv.Client())
		resolver.apiBaseURL = srv.URL

		// Stage 1: Q misread for 0 -> resolves in 1 call.
		apiCalls.Store(0)
		meta, err := resolver.ResolveCandidateGroup(context.Background(), "cUupEFjmHAQ", "Creeping Out")
		if err != nil || meta == nil || meta.ID != realID {
			t.Fatalf("stage 1 Q->0: meta=%+v err=%v, want %s", meta, err, realID)
		}
		if got := apiCalls.Load(); got != 1 {
			t.Errorf("stage 1 API calls = %d, want 1", got)
		}

		// Stage 2: U misread as u -> resolves in 2 batched calls (stage 1 miss, stage 2 hit).
		apiCalls.Store(0)
		meta, err = resolver.ResolveCandidateGroup(context.Background(), "cuupEFjmHA0", "Creeping Out")
		if err != nil || meta == nil || meta.ID != realID {
			t.Fatalf("stage 2 u->U: meta=%+v err=%v, want %s", meta, err, realID)
		}
		if got := apiCalls.Load(); got != 2 {
			t.Errorf("stage 2 u->U API calls = %d, want 2", got)
		}

		// Stage 2: p misread as P -> resolves in 2 batched calls.
		apiCalls.Store(0)
		meta, err = resolver.ResolveCandidateGroup(context.Background(), "cUuPEFjmHA0", "Creeping Out")
		if err != nil || meta == nil || meta.ID != realID {
			t.Fatalf("stage 2 P->p: meta=%+v err=%v, want %s", meta, err, realID)
		}
		if got := apiCalls.Load(); got != 2 {
			t.Errorf("stage 2 P->p API calls = %d, want 2", got)
		}

		// Stage 2B: simultaneous U->u and 0->Q -> also resolves in 2 batched calls.
		apiCalls.Store(0)
		meta, err = resolver.ResolveCandidateGroup(context.Background(), "cuupEFjmHAQ", "Creeping Out")
		if err != nil || meta == nil || meta.ID != realID {
			t.Fatalf("stage 2 combined u->U + Q->0: meta=%+v err=%v, want %s", meta, err, realID)
		}
		if got := apiCalls.Load(); got != 2 {
			t.Errorf("stage 2 combined API calls = %d, want 2", got)
		}

		if mb := maxBatch.Load(); mb > maxYouTubeBatchSize {
			t.Errorf("max batch size = %d, want <= %d", mb, maxYouTubeBatchSize)
		}
	})

	t.Run("recovers all 9 verified 2026 OCR misreads", func(t *testing.T) {
		cases := []struct {
			name      string
			rawID     string
			realID    string
			maxCalls  int32
		}{
			{"multi I/l/1 x3", "11ZilYfVljA", "1IZiIYfVIjA", 2},
			{"multi I->l x2 with O/o", "OI18JoeXIVI", "Ol18JoeXlVI", 1},
			{"multi I->l x2 with 0/Q", "ys0QUI3wCIQ", "ys0QUl3wClQ", 1},
			{"U->J", "tUbzMqJGH4k", "tJbzMqJGH4k", 2},
			{"j->i", "9BBGMPe_j30", "9BBGMPe_i30", 2},
			{"l->J", "0x39ylZvW5g", "0x39yJZvW5g", 2},
			{"V->y", "SxPVVny4ebY", "SxPVyny4ebY", 2},
			{"collapsed __ trailing 8", "G2s2SF_MY08", "G2s2SF__MY0", 2},
			{"collapsed __ trailing A", "8nf_V0XAFAA", "8nf__V0XAFA", 2},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				var calls atomic.Int32
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					var items []map[string]any
					for _, id := range strings.Split(r.URL.Query().Get("id"), ",") {
						if id == tc.realID {
							items = append(items, map[string]any{
								"id": tc.realID,
								"snippet": map[string]any{
									"title":        "Verified " + tc.realID,
									"channelId":    "UC_REAL",
									"channelTitle": "RealChannel",
								},
								"contentDetails": map[string]any{"duration": "PT5M0S"},
							})
						}
					}
					w.Header().Set("Content-Type", "application/json")
					_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
				}))
				defer srv.Close()

				resolver := NewYouTubeResolver("test-api-key", srv.Client())
				resolver.apiBaseURL = srv.URL

				meta, err := resolver.ResolveCandidateGroup(context.Background(), tc.rawID, "")
				if err != nil {
					t.Fatalf("ResolveCandidateGroup(%q) err = %v", tc.rawID, err)
				}
				if meta == nil || meta.ID != tc.realID {
					t.Fatalf("ResolveCandidateGroup(%q) = %+v, want %q", tc.rawID, meta, tc.realID)
				}
				if gotCalls := calls.Load(); gotCalls > tc.maxCalls {
					t.Errorf("ResolveCandidateGroup(%q) took %d API calls, want <= %d", tc.rawID, gotCalls, tc.maxCalls)
				}
			})
		}
	})

	t.Run("collapsed single dash and edge cases", func(t *testing.T) {
		variants := ExpandSecondaryOCRVariants("ab-cdefghij", 50)
		found := false
		for _, v := range variants {
			if v == "ab--cdefghi" {
				found = true
				break
			}
		}
		if !found {
			t.Errorf("expected ab--cdefghi in %v", variants)
		}

		// Already-doubled "__" must not be expanded to "___".
		for _, v := range ExpandSecondaryOCRVariants("ab__cdefghi", 50) {
			if strings.Contains(v, "___") {
				t.Errorf("unexpected triple underscore in %q", v)
			}
		}
	})
}

func TestCleanTabTitleHint(t *testing.T) {
	tests := []struct {
		in   string
		want string
	}{
		{"Creeping Out the Cheesecake Factory - YouTube", "Creeping Out the Cheesecake Factory"},
		{"Creeping Out the Cheesecake Factory - You...", "Creeping Out the Cheesecake Factory"},
		{"Creeping Out the Cheesecake Factory - You…", "Creeping Out the Cheesecake Factory"},
		{"Creeping Out the Cheesecake Factory - Yo", "Creeping Out the Cheesecake Factory"},
		{"Creeping Out the Cheesecake Factory -", "Creeping Out the Cheesecake Factory"},
		{"  Creeping   Out\tthe Cheesecake  - YouTube ", "Creeping Out the Cheesecake"},
		{"Track - Yellow", "Track - Yellow"},
		{"YouTube", ""},
		{"- YouTube", ""},
		{"   | ...  ", ""},
		{"", ""},
	}
	for _, tc := range tests {
		if got := cleanTabTitleHint(tc.in); got != tc.want {
			t.Errorf("cleanTabTitleHint(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestResolveAndMirrorSegmentUnavailableFallback(t *testing.T) {
	newTestExtractor := func(apiKey, apiURL string) *Extractor {
		cfg := config.Defaults()
		cfg.YouTubeAPIKey = apiKey
		cfg.LinksMinPresenceSec = 4
		r := NewYouTubeResolver(apiKey, nil)
		r.apiBaseURL = apiURL
		return NewExtractor(ExtractorDeps{
			Config:   cfg,
			Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
			Resolver: r,
		})
	}

	t.Run("persists removed video with cleaned TabTitleHint and captured VOD frame thumbnail", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		}))
		defer srv.Close()

		ext := newTestExtractor("test-key", srv.URL)
		archiveID := uuid.New()
		metaCache := make(map[string]*VideoMeta)

		var capturedOffset int64 = -1
		captureFn := func(_ context.Context, offsetMS int64, _ string) (unavailableFallbackCapture, error) {
			capturedOffset = offsetMS
			return unavailableFallbackCapture{
				ThumbnailKey: "archives/" + archiveID.String() + "/links/custom_thumb.jpg",
			}, nil
		}

		seg := RawSegment{
			YouTubeID:    "cUupEFjmHA0",
			StartMS:      1675000,
			EndMS:        1715000,
			WatchedMS:    40000,
			YTStartSec:   12,
			TabTitleHint: "Creeping Out the Cheesecake Factory - YouTube",
			Observations: 20,
		}
		got, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, seg, metaCache, captureFn)
		if !ok {
			t.Fatal("expected unavailable YouTube video to be persisted via OCR fallback")
		}
		if got.Kind != db.LinkKindYouTube || got.Source != db.LinkSourceAuto {
			t.Errorf("kind/source = %q/%q, want youtube/auto", got.Kind, got.Source)
		}
		if got.YouTubeID != "cUupEFjmHA0" || got.URL != "https://www.youtube.com/watch?v=cUupEFjmHA0" {
			t.Errorf("unexpected id/url: %+v", got)
		}
		if got.Title != "Creeping Out the Cheesecake Factory" {
			t.Errorf("Title = %q, want %q", got.Title, "Creeping Out the Cheesecake Factory")
		}
		if got.ChannelName != "Unavailable on YouTube" {
			t.Errorf("ChannelName = %q, want %q", got.ChannelName, "Unavailable on YouTube")
		}
		wantThumb := "archives/" + archiveID.String() + "/links/custom_thumb.jpg"
		if got.ThumbnailKey != wantThumb {
			t.Errorf("ThumbnailKey = %q, want %q", got.ThumbnailKey, wantThumb)
		}
		// span=40000 -> min(5000, 20000) = 5000 -> 1675000 + 5000 = 1680000
		if capturedOffset != 1680000 {
			t.Errorf("capture offset = %d, want 1680000", capturedOffset)
		}
		if got.YTStartSec != 12 {
			t.Errorf("YTStartSec = %d, want 12", got.YTStartSec)
		}
	})

	t.Run("short span captures at midpoint and empty hint uses YouTube Video fallback title", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		}))
		defer srv.Close()

		ext := newTestExtractor("test-key", srv.URL)
		archiveID := uuid.New()

		var capturedOffset int64 = -1
		captureFn := func(_ context.Context, offsetMS int64, _ string) (unavailableFallbackCapture, error) {
			capturedOffset = offsetMS
			return unavailableFallbackCapture{}, io.ErrUnexpectedEOF // simulate frame capture failure -> empty thumbnail key
		}

		seg := RawSegment{
			YouTubeID:    "cUupEFjmHA0",
			StartMS:      10000,
			EndMS:        16000,
			WatchedMS:    6000,
			TabTitleHint: " - YouTube",
			Observations: 3,
		}
		got, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, seg, make(map[string]*VideoMeta), captureFn)
		if !ok {
			t.Fatal("expected reliable unavailable video to persist even with empty cleaned title")
		}
		if got.Title != "YouTube Video (cUupEFjmHA0)" {
			t.Errorf("Title = %q, want %q", got.Title, "YouTube Video (cUupEFjmHA0)")
		}
		if got.ChannelName != "Unavailable on YouTube" {
			t.Errorf("ChannelName = %q, want %q", got.ChannelName, "Unavailable on YouTube")
		}
		if got.ThumbnailKey != "" {
			t.Errorf("ThumbnailKey = %q, want empty on capture error", got.ThumbnailKey)
		}
		// Short span=6000 (lastVisibleMS=14000) samples at lastVisibleMS (EndMS-2000=14000)
		// so playlist SPA title updates finish without overshooting past browser close.
		if capturedOffset != 14000 {
			t.Errorf("capture offset = %d, want 14000", capturedOffset)
		}
	})

	t.Run("rejects unreliable single-frame OCR garbage without title", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		}))
		defer srv.Close()

		ext := newTestExtractor("test-key", srv.URL)
		seg := RawSegment{
			YouTubeID:    "cUupEFjmHA0",
			StartMS:      0,
			EndMS:        2000,
			WatchedMS:    2000,
			TabTitleHint: "",
			Observations: 1,
		}
		if _, ok := ext.resolveAndMirrorSegment(context.Background(), uuid.New(), seg, make(map[string]*VideoMeta), nil); ok {
			t.Fatal("expected unreliable single-frame garbage without tab title to be rejected")
		}
	})

	t.Run("uses full title and channel recovered by fallback capture over truncated tab hint", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		}))
		defer srv.Close()

		ext := newTestExtractor("test-key", srv.URL)
		archiveID := uuid.New()
		captureFn := func(_ context.Context, _ int64, hint string) (unavailableFallbackCapture, error) {
			if hint != "Creeping Out the Cheeseca" {
				t.Errorf("unexpected tab hint passed to fallback capture: %q", hint)
			}
			return unavailableFallbackCapture{
				ThumbnailKey: "archives/" + archiveID.String() + "/links/custom_vision.jpg",
				FullTitle:    "Creeping Out the Cheesecake Factory",
				ChannelName:  "CheesecakeCreator",
			}, nil
		}

		seg := RawSegment{
			YouTubeID:    "cUupEFjmHA0",
			StartMS:      1675000,
			EndMS:        1715000,
			WatchedMS:    40000,
			TabTitleHint: "Creeping Out the Cheeseca",
			Observations: 20,
		}
		got, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, seg, make(map[string]*VideoMeta), captureFn)
		if !ok {
			t.Fatal("expected unavailable video to be persisted")
		}
		if got.Title != "Creeping Out the Cheesecake Factory" {
			t.Errorf("Title = %q, want full recovered title", got.Title)
		}
		if got.ChannelName != "CheesecakeCreator" {
			t.Errorf("ChannelName = %q, want CheesecakeCreator", got.ChannelName)
		}
	})

	t.Run("does NOT persist on transient 5xx YouTube API errors", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Error(w, "Service Unavailable", http.StatusServiceUnavailable)
		}))
		defer srv.Close()

		seg := RawSegment{
			YouTubeID:    "cUupEFjmHA0",
			StartMS:      10000,
			EndMS:        30000,
			WatchedMS:    20000,
			TabTitleHint: "Creeping Out the Cheesecake Factory - YouTube",
			Observations: 10,
		}

		// Data API v3 503
		extAPI := newTestExtractor("test-key", srv.URL)
		cacheAPI := make(map[string]*VideoMeta)
		if _, ok := extAPI.resolveAndMirrorSegment(context.Background(), uuid.New(), seg, cacheAPI, nil); ok {
			t.Fatal("expected Data API 503 error NOT to persist unavailable fallback")
		}
		if len(cacheAPI) != 0 {
			t.Errorf("transient API error must not be cached in metaCache, got len=%d", len(cacheAPI))
		}
	})
}

func TestLiveSessionPersistsUnavailableYouTubeVideo(t *testing.T) {
	ytSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
	}))
	defer ytSrv.Close()

	cfg := config.Defaults()
	cfg.TmpDir = t.TempDir()
	cfg.YouTubeAPIKey = "test-key"
	cfg.LinksMinPresenceSec = 4
	cfg.LinksHideMergeWindowSec = 300

	bus := events.NewBus()
	defer bus.Close()
	linkEvCh := bus.Subscribe(context.Background(), events.TopicLinks)

	ytResolver := NewYouTubeResolver(cfg.YouTubeAPIKey, ytSrv.Client())
	ytResolver.apiBaseURL = ytSrv.URL
	ext := NewExtractor(ExtractorDeps{
		Config:   cfg,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		EventBus: bus,
		Resolver: ytResolver,
		Vision: &fakeVisionExtractor{
			stripsFn: func(_ context.Context, _ []byte, _ int) ([]VisionStripRow, error) {
				return []VisionStripRow{{
					Idx:       0,
					IsYouTube: true,
					YouTubeID: "cUupEFjmHA0",
					TabTitle:  "Creeping Out the Cheesecake Factory - You...",
				}}, nil
			},
		},
	})

	fakeStore := &fakeLiveLinkStore{}
	archiveID := uuid.New()
	extractStrip := func(_ context.Context, tsBytes []byte, layout StripLayout) ([]byte, error) {
		buf := make([]byte, layout.FrameBytes())
		for i := range buf {
			buf[i] = tsBytes[0]
		}
		return buf, nil
	}

	sess, err := ext.startLiveSessionWithStore(archiveID, 1920, 1080, fakeStore, extractStrip)
	if err != nil {
		t.Fatalf("startLiveSessionWithStore failed: %v", err)
	}

	sess.OnSegment(0, 2000, []byte{10}, "Just Chatting")
	sess.OnSegment(2000, 2000, []byte{10}, "Just Chatting")
	sess.OnSegment(4000, 2000, []byte{10}, "Just Chatting")
	sess.Close(true)

	select {
	case evt := <-linkEvCh:
		if evt.Type != events.LinksUpdated {
			t.Fatalf("SSE event type = %q, want %q", evt.Type, events.LinksUpdated)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SSE links.updated for unavailable video")
	}

	fakeStore.mu.Lock()
	defer fakeStore.mu.Unlock()
	if len(fakeStore.links) != 1 {
		t.Fatalf("persisted links = %d, want 1: %+v", len(fakeStore.links), fakeStore.links)
	}
	got := fakeStore.links[0]
	if got.YouTubeID != "cUupEFjmHA0" ||
		got.Title != "Creeping Out the Cheesecake Factory" ||
		got.ChannelName != "Unavailable on YouTube" ||
		got.ThumbnailKey != "" ||
		got.WatchedMS != 6000 {
		t.Fatalf("unexpected live unavailable link: %+v", got)
	}
}

type fakeVisionExtractor struct {
	stripsFn func(ctx context.Context, contactSheetPNG []byte, rowCount int) ([]VisionStripRow, error)
	meta     *VisionFrameMeta
	err      error
	calls    int
}

func (f *fakeVisionExtractor) ExtractYouTubeStrips(ctx context.Context, contactSheetPNG []byte, rowCount int) ([]VisionStripRow, error) {
	if f.stripsFn != nil {
		return f.stripsFn(ctx, contactSheetPNG, rowCount)
	}
	return nil, nil
}

func (f *fakeVisionExtractor) ExtractYouTubeFrameMeta(_ context.Context, _ []byte, _ string) (*VisionFrameMeta, error) {
	f.calls++
	return f.meta, f.err
}

func TestRecoverUnavailableMetaFromFrame(t *testing.T) {
	cfg := config.Defaults()
	archiveID := uuid.New()
	sampleJPEG := []byte{0xff, 0xd8, 0xff, 0xd9}

	t.Run("Vision succeeds with title_present=true", func(t *testing.T) {
		vision := &fakeVisionExtractor{
			meta: &VisionFrameMeta{
				TitlePresent: true,
				Title:        "Creeping Out the Cheesecake Factory",
				ChannelName:  "VisionChannel",
			},
		}
		ext := NewExtractor(ExtractorDeps{Config: cfg, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Vision: vision})

		vid, title, ch, notYT := ext.recoverUnavailableMetaFromFrame(
			context.Background(), archiveID, 1680000, sampleJPEG, "Creeping Out the Cheeseca",
		)
		if vid != "" || title != "Creeping Out the Cheesecake Factory" || ch != "VisionChannel" || notYT {
			t.Fatalf("got (%q, %q, %q, %v), want (\"\", Creeping Out the Cheesecake Factory, VisionChannel, false)", vid, title, ch, notYT)
		}
		if vision.calls != 1 {
			t.Errorf("vision calls = %d, want 1", vision.calls)
		}
	})

	t.Run("Vision returns title_present=false -> returns ID only without legacy fallback", func(t *testing.T) {
		ext := NewExtractor(ExtractorDeps{
			Config: cfg,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Vision: &fakeVisionExtractor{
				meta: &VisionFrameMeta{YouTubeID: "cUupEFjmHA0", TitlePresent: false},
			},
		})

		vid, title, ch, notYT := ext.recoverUnavailableMetaFromFrame(
			context.Background(), archiveID, 1680000, sampleJPEG, "Creeping Out the Cheeseca",
		)
		if vid != "cUupEFjmHA0" || title != "" || ch != "" || notYT {
			t.Fatalf("got (%q, %q, %q, %v), want (cUupEFjmHA0, \"\", \"\", false)", vid, title, ch, notYT)
		}
	})

	t.Run("Vision returns NotYouTubePage=true -> signals drop for unverified fallback", func(t *testing.T) {
		ext := NewExtractor(ExtractorDeps{
			Config: cfg,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Vision: &fakeVisionExtractor{
				meta: &VisionFrameMeta{NotYouTubePage: true},
			},
		})

		vid, title, ch, notYT := ext.recoverUnavailableMetaFromFrame(
			context.Background(), archiveID, 1680000, sampleJPEG, "Old Man Assembles Chair",
		)
		if vid != "" || title != "" || ch != "" || !notYT {
			t.Fatalf("got (%q, %q, %q, %v), want empty + notYT=true", vid, title, ch, notYT)
		}
	})

	t.Run("Vision errors -> returns empty metadata cleanly", func(t *testing.T) {
		ext := NewExtractor(ExtractorDeps{
			Config: cfg,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Vision: &fakeVisionExtractor{
				err: io.ErrUnexpectedEOF,
			},
		})

		vid, title, ch, notYT := ext.recoverUnavailableMetaFromFrame(
			context.Background(), archiveID, 1680000, sampleJPEG, "Creeping Out the Cheeseca",
		)
		if vid != "" || title != "" || ch != "" || notYT {
			t.Fatalf("got (%q, %q, %q, %v), want empty", vid, title, ch, notYT)
		}
	})

	t.Run("Vision youtube_id re-resolves against YouTube and coalescer keeps latest playlist tab title", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ids := strings.Split(r.URL.Query().Get("id"), ",")
			w.Header().Set("Content-Type", "application/json")
			for _, id := range ids {
				if id == "tE6EiUN6YmQ" {
					_ = json.NewEncoder(w).Encode(map[string]any{
						"items": []map[string]any{{
							"id": "tE6EiUN6YmQ",
							"snippet": map[string]any{
								"title":        "Oh, I'm gonna~",
								"channelTitle": "konekoto suya",
								"channelId":    "UCtest",
								"thumbnails":   map[string]any{"high": map[string]any{"url": "https://i.ytimg.com/vi/tE6EiUN6YmQ/hqdefault.jpg"}},
							},
							"contentDetails": map[string]any{"duration": "PT6M26S"},
						}},
					})
					return
				}
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		}))
		defer srv.Close()

		ytResolver := NewYouTubeResolver("test-key", srv.Client())
		ytResolver.apiBaseURL = srv.URL
		ext := NewExtractor(ExtractorDeps{Config: cfg, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Resolver: ytResolver})

		seg := RawSegment{
			YouTubeID:    "tEGEIUN6YmQ",
			StartMS:      1940000,
			EndMS:        1944000,
			WatchedMS:    4000,
			TabTitleHint: "I just wanted to simulate a",
			Observations: 2,
		}
		got, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, seg, make(map[string]*VideoMeta), func(_ context.Context, _ int64, _ string) (unavailableFallbackCapture, error) {
			return unavailableFallbackCapture{YouTubeID: "tE6EiUN6YmQ", FullTitle: "Oh, I'm gonna~"}, nil
		})
		if !ok {
			t.Fatal("expected Vision-corrected youtube_id to resolve")
		}
		if got.YouTubeID != "tE6EiUN6YmQ" || got.Title != "Oh, I'm gonna~" || got.ChannelName != "konekoto suya" {
			t.Fatalf("unexpected resolved link: %+v", got)
		}

		c := NewSpanCoalescer(4000, 300000)
		c.Push(Observation{OffsetMS: 1940000, YouTubeID: "tE6EiUN6YmQ", TabTitleHint: "I just wanted to simulate a single drop of water"})
		c.Push(Observation{OffsetMS: 1942000, YouTubeID: "tE6EiUN6YmQ", TabTitleHint: "Oh, I'm gonna~"})
		flushed := c.Flush()
		if flushed == nil || flushed.TabTitleHint != "Oh, I'm gonna~" {
			t.Fatalf("expected latest tab title hint, got %+v", flushed)
		}
	})
}

func TestSecondaryOCRRecoversJToVerticalStroke(t *testing.T) {
	variants := ExpandSecondaryOCRVariants("_J5bZeQ4m9o", 50)
	seen := make(map[string]bool, len(variants))
	for _, v := range variants {
		seen[v] = true
	}
	for _, want := range []string{"_j5bZeQ4m9o", "_l5bZeQ4m9o", "_I5bZeQ4m9o", "_15bZeQ4m9o"} {
		if !seen[want] {
			t.Errorf("expected %q in secondary variants for _J5bZeQ4m9o, got %v", want, variants)
		}
	}

	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var items []map[string]any
		for _, id := range strings.Split(r.URL.Query().Get("id"), ",") {
			if id == "_l5bZeQ4m9o" {
				items = append(items, map[string]any{
					"id": "_l5bZeQ4m9o",
					"snippet": map[string]any{
						"title":        "Tangerudbakken Bjørn Terje drar til Svergie !",
						"channelId":    "UC_SIMEN",
						"channelTitle": "Simenpn93",
					},
					"contentDetails": map[string]any{"duration": "PT3M4S"},
				})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	}))
	defer srv.Close()

	resolver := NewYouTubeResolver("test-key", srv.Client())
	resolver.apiBaseURL = srv.URL

	meta, err := resolver.ResolveCandidateGroup(context.Background(), "_J5bZeQ4m9o", "Tangerudbakken Bjørn Terje")
	if err != nil || meta == nil || meta.ID != "_l5bZeQ4m9o" {
		t.Fatalf("ResolveCandidateGroup(_J5bZeQ4m9o) = (%+v, %v), want _l5bZeQ4m9o", meta, err)
	}
	if calls.Load() != 2 {
		t.Fatalf("API calls = %d, want 2 (stage 1 miss + stage 2 hit)", calls.Load())
	}
}

func TestLevenshteinDistanceAndMergeAdjacentResolvedLinks(t *testing.T) {
	distCases := []struct {
		a, b string
		want int
	}{
		{"_l5bZeQ4m9o", "_l5bZeQ4m9o", 0},
		{"_l5bZeQ4m9o", "_J5bZeQ4m9o", 1},
		{"_l5bZeQ4m9o", "_J5bZeQ4m90", 2},
		{"_l5bZeQ4m9o", "_5bZeQ4m9oo", 2}, // single drop + insert shift
		{"_l5bZeQ4m9o", "xJ5bZeQ4m90", 3},
		{"", "abc", 3},
		{"abc", "", 3},
	}
	for _, tc := range distCases {
		if got := levenshteinDistance(tc.a, tc.b); got != tc.want {
			t.Errorf("levenshteinDistance(%q, %q) = %d, want %d", tc.a, tc.b, got, tc.want)
		}
	}

	const hideMerge int64 = 300_000
	verified := func(id string, start, end int64, ytStart int) db.ArchiveLink {
		return db.ArchiveLink{
			ID:           uuid.New(),
			Kind:         db.LinkKindYouTube,
			YouTubeID:    id,
			URL:          "https://www.youtube.com/watch?v=" + id,
			Title:        "Verified " + id,
			ChannelName:  "Simenpn93",
			ChannelURL:   "https://www.youtube.com/channel/UC_SIMEN",
			ThumbnailKey: "assets/yt/" + id + ".jpg",
			StartMS:      start,
			EndMS:        end,
			WatchedMS:    end - start,
			YTDurationMS: 184_000,
			YTStartSec:   ytStart,
		}
	}
	unresolved := func(id string, start, end int64, title, thumb string) db.ArchiveLink {
		return db.ArchiveLink{
			ID:           uuid.New(),
			Kind:         db.LinkKindYouTube,
			YouTubeID:    id,
			URL:          "https://www.youtube.com/watch?v=" + id,
			Title:        title,
			ChannelName:  unavailableYouTubeChannelName,
			ThumbnailKey: thumb,
			StartMS:      start,
			EndMS:        end,
			WatchedMS:    end - start,
		}
	}

	t.Run("verified followed by unresolved OCR typo (dist 1) extends verified row", func(t *testing.T) {
		in := []db.ArchiveLink{
			verified("_l5bZeQ4m9o", 2750_000, 2782_000, 0),
			unresolved("_f5bZeQ4m9o", 2782_000, 2934_000, "Tangerudbakken Bjørn Terje", ""),
		}
		got := MergeAdjacentResolvedLinks(in, hideMerge)
		if len(got) != 1 || got[0].YouTubeID != "_l5bZeQ4m9o" || got[0].StartMS != 2750_000 || got[0].EndMS != 2934_000 || got[0].WatchedMS != 184_000 {
			t.Fatalf("got %+v, want single merged _l5bZeQ4m9o [2750s..2934s]", got)
		}
	})

	t.Run("unresolved OCR typo followed by verified upgrades ID and metadata", func(t *testing.T) {
		u := unresolved("_f5bZeQ4m9o", 2750_000, 2782_000, "Tangerudbakken", "")
		v := verified("_l5bZeQ4m9o", 2782_000, 2934_000, 42)
		got := MergeAdjacentResolvedLinks([]db.ArchiveLink{u, v}, hideMerge)
		if len(got) != 1 {
			t.Fatalf("len = %d, want 1: %+v", len(got), got)
		}
		if got[0].ID != u.ID || got[0].YouTubeID != "_l5bZeQ4m9o" || got[0].ChannelName != "Simenpn93" || got[0].StartMS != 2750_000 || got[0].EndMS != 2934_000 || got[0].YTStartSec != 42 {
			t.Fatalf("upgraded = %+v", got[0])
		}
	})

	t.Run("two distinct verified videos within dist 1 do not merge", func(t *testing.T) {
		in := []db.ArchiveLink{
			verified("_l5bZeQ4m9o", 0, 10_000, 0),
			verified("_x5bZeQ4m9o", 10_000, 20_000, 0),
		}
		got := MergeAdjacentResolvedLinks(in, hideMerge)
		if len(got) != 2 {
			t.Fatalf("len = %d, want 2 (never merge two distinct verified IDs)", len(got))
		}
	})

	t.Run("dist >= 3 or gap > hideMergeWindowMS does not merge", func(t *testing.T) {
		gotFar := MergeAdjacentResolvedLinks([]db.ArchiveLink{
			verified("_l5bZeQ4m9o", 0, 10_000, 0),
			unresolved("xxxZeQ4m9ox", 10_000, 20_000, "Other", ""),
		}, hideMerge)
		if len(gotFar) != 2 {
			t.Fatalf("dist>=3 len = %d, want 2", len(gotFar))
		}

		gotLate := MergeAdjacentResolvedLinks([]db.ArchiveLink{
			verified("_l5bZeQ4m9o", 0, 10_000, 0),
			unresolved("_f5bZeQ4m9o", 10_000+hideMerge+1000, 400_000, "Same", ""),
		}, hideMerge)
		if len(gotLate) != 2 {
			t.Fatalf("gap>window len = %d, want 2", len(gotLate))
		}
	})

	t.Run("two unresolved spans within dist 1 merge and keep thumbnail", func(t *testing.T) {
		got := MergeAdjacentResolvedLinks([]db.ArchiveLink{
			unresolved("_f5bZeQ4m9o", 0, 10_000, "YouTube Video (_f5bZeQ4m9o)", ""),
			unresolved("_t5bZeQ4m9o", 10_000, 30_000, "Real Tab Title", "archives/a/links/custom_1.jpg"),
		}, hideMerge)
		if len(got) != 1 || got[0].ThumbnailKey != "archives/a/links/custom_1.jpg" || got[0].Title != "Real Tab Title" || got[0].WatchedMS != 30_000 {
			t.Fatalf("unresolved merge = %+v", got)
		}
	})

	t.Run("homoglyph-normalized merge collapses 3 I/l/1 flips into single verified span", func(t *testing.T) {
		got := MergeAdjacentResolvedLinks([]db.ArchiveLink{
			unresolved("11ZilYfVljA", 0, 30_000, "Same Title", ""),
			verified("1IZiIYfVIjA", 30_000, 90_000, 0),
			unresolved("11ZilYfVljA", 90_000, 120_000, "Same Title", ""),
		}, hideMerge)
		if len(got) != 1 || got[0].YouTubeID != "1IZiIYfVIjA" || got[0].StartMS != 0 || got[0].EndMS != 120_000 || got[0].WatchedMS != 120_000 {
			t.Fatalf("got %+v, want single merged verified 1IZiIYfVIjA [0..120000]", got)
		}

		// Two distinct verified IDs with the same normalized homoglyph form must NOT merge.
		distinct := MergeAdjacentResolvedLinks([]db.ArchiveLink{
			verified("11ZilYfVljA", 0, 30_000, 0),
			verified("1IZiIYfVIjA", 30_000, 90_000, 0),
		}, hideMerge)
		if len(distinct) != 2 {
			t.Fatalf("distinct verified len = %d, want 2", len(distinct))
		}
	})
}

func TestLiveSessionMergesCloseUnresolvedOCRTypo(t *testing.T) {
	realMeta := &VideoMeta{
		ID:          "_l5bZeQ4m9o",
		Title:       "Tangerudbakken Bjørn Terje drar til Svergie !",
		ChannelName: "Simenpn93",
		ChannelURL:  "https://www.youtube.com/channel/UC_SIMEN",
		DurationMS:  184_000,
		Verified:    true,
	}

	runSeq := func(t *testing.T, ids []struct {
		id         string
		start, end int64
	}) []db.ArchiveLink {
		t.Helper()
		cfg := config.Defaults()
		cfg.LinksMinPresenceSec = 4
		cfg.LinksHideMergeWindowSec = 300
		ext := NewExtractor(ExtractorDeps{
			Config: cfg,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Vision: &fakeVisionExtractor{},
			Resolver: &fakeLinkResolver{
			groupFn: func(_ context.Context, rawID, _ string) (*VideoMeta, error) {
				if rawID == "_l5bZeQ4m9o" {
					cp := *realMeta
					return &cp, nil
				}
				return nil, nil
			},
		},
		})
		store := &fakeLiveLinkStore{}
		archiveID := uuid.New()
		sess, err := ext.startLiveSessionWithStore(archiveID, 1920, 1080, store, nil)
		if err != nil {
			t.Fatalf("startLiveSessionWithStore: %v", err)
		}
		defer sess.Close(false)
		for _, item := range ids {
			sess.persistFinalizedSegment(context.Background(), RawSegment{
				YouTubeID:    item.id,
				StartMS:      item.start,
				EndMS:        item.end,
				WatchedMS:    item.end - item.start,
				TabTitleHint: "Tangerudbakken Bjørn Terje",
				Observations: 5,
			})
		}
		links, _ := store.ListArchiveLinks(context.Background(), archiveID)
		return links
	}

	// Verified then unresolved typo -> extends verified row.
	got1 := runSeq(t, []struct {
		id         string
		start, end int64
	}{
		{"_l5bZeQ4m9o", 2750_000, 2782_000},
		{"_f5bZeQ4m9o", 2782_000, 2934_000},
	})
	if len(got1) != 1 || got1[0].YouTubeID != "_l5bZeQ4m9o" || got1[0].EndMS != 2934_000 || got1[0].WatchedMS != 184_000 {
		t.Fatalf("verified->unresolved: got %+v", got1)
	}

	// Unresolved typo then verified -> upgrades existing row to verified metadata.
	got2 := runSeq(t, []struct {
		id         string
		start, end int64
	}{
		{"_f5bZeQ4m9o", 2750_000, 2782_000},
		{"_l5bZeQ4m9o", 2782_000, 2934_000},
	})
	if len(got2) != 1 || got2[0].YouTubeID != "_l5bZeQ4m9o" || got2[0].ChannelName != "Simenpn93" || got2[0].StartMS != 2750_000 || got2[0].EndMS != 2934_000 {
		t.Fatalf("unresolved->verified: got %+v", got2)
	}
}

func linkCounterVal(t *testing.T, mode, outcome string) float64 {
	t.Helper()
	var pb dto.Metric
	if err := metrics.LinksResolvedTotal.WithLabelValues(mode, outcome).Write(&pb); err != nil {
		t.Fatalf("write LinksResolvedTotal(%s,%s): %v", mode, outcome, err)
	}
	return pb.GetCounter().GetValue()
}

func TestLinksResolvedTotalOutcomes(t *testing.T) {
	beforePrimary := linkCounterVal(t, "offline", "api_primary")
	beforeSecondary := linkCounterVal(t, "offline", "api_secondary")
	beforeFallback := linkCounterVal(t, "offline", "vision_fallback")
	beforeDropped := linkCounterVal(t, "offline", "dropped_not_youtube")

	// Mock YouTube Data API v3:
	// - "primary1111" matches in Stage 1
	// - "cUupEFjmHA0" matches when Stage 2 flips "cuupEFjmHA0" -> "cUupEFjmHA0"
	// - "fallback111" and "dropped1111" return empty items
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ids := strings.Split(r.URL.Query().Get("id"), ",")
		var items []map[string]any
		for _, id := range ids {
			if id == "primary1111" || id == "cUupEFjmHA0" {
				items = append(items, map[string]any{
					"id": id,
					"snippet": map[string]any{
						"title":        "Title " + id,
						"channelId":    "UC_TEST",
						"channelTitle": "TestChannel",
					},
					"contentDetails": map[string]any{"duration": "PT1M0S"},
				})
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	}))
	defer srv.Close()

	cfg := config.Defaults()
	cfg.YouTubeAPIKey = "test-key"
	cfg.LinksMinPresenceSec = 4
	resolver := NewYouTubeResolver("test-key", srv.Client())
	resolver.apiBaseURL = srv.URL
	ext := NewExtractor(ExtractorDeps{
		Config:   cfg,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Resolver: resolver,
	})
	archiveID := uuid.New()

	// 1. api_primary
	if _, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, RawSegment{
		YouTubeID: "primary1111", StartMS: 0, EndMS: 6000, WatchedMS: 6000, Observations: 3,
	}, make(map[string]*VideoMeta), nil); !ok {
		t.Fatal("expected api_primary segment to resolve")
	}

	// 2. api_secondary (u -> U case flip)
	if _, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, RawSegment{
		YouTubeID: "cuupEFjmHA0", StartMS: 6000, EndMS: 12000, WatchedMS: 6000, Observations: 3,
	}, make(map[string]*VideoMeta), nil); !ok {
		t.Fatal("expected api_secondary segment to resolve")
	}

	// 3. vision_fallback
	if _, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, RawSegment{
		YouTubeID: "fallback111", StartMS: 12000, EndMS: 18000, WatchedMS: 6000, TabTitleHint: "Removed Video - YouTube", Observations: 3,
	}, make(map[string]*VideoMeta), func(_ context.Context, _ int64, _ string) (unavailableFallbackCapture, error) {
		return unavailableFallbackCapture{FullTitle: "Removed Video"}, nil
	}); !ok {
		t.Fatal("expected vision_fallback segment to persist")
	}

	// 4. dropped_not_youtube
	if _, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, RawSegment{
		YouTubeID: "dropped1111", StartMS: 18000, EndMS: 24000, WatchedMS: 6000, TabTitleHint: "Not YouTube", Observations: 3,
	}, make(map[string]*VideoMeta), func(_ context.Context, _ int64, _ string) (unavailableFallbackCapture, error) {
		return unavailableFallbackCapture{NotYouTubePage: true}, nil
	}); ok {
		t.Fatal("expected dropped_not_youtube segment to be dropped")
	}

	if got := linkCounterVal(t, "offline", "api_primary"); got != beforePrimary+1 {
		t.Errorf("api_primary = %v, want %v", got, beforePrimary+1)
	}
	if got := linkCounterVal(t, "offline", "api_secondary"); got != beforeSecondary+1 {
		t.Errorf("api_secondary = %v, want %v", got, beforeSecondary+1)
	}
	if got := linkCounterVal(t, "offline", "vision_fallback"); got != beforeFallback+1 {
		t.Errorf("vision_fallback = %v, want %v", got, beforeFallback+1)
	}
	if got := linkCounterVal(t, "offline", "dropped_not_youtube"); got != beforeDropped+1 {
		t.Errorf("dropped_not_youtube = %v, want %v", got, beforeDropped+1)
	}
}

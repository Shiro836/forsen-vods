package links

import (
	"context"
	"encoding/json"
	"image"
	"image/png"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/events"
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
	if !meta.Verified {
		t.Errorf("meta.Verified = false, want true")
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

func TestYouTubeResolverOEmbedFallback(t *testing.T) {
	var oembedCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		oembedCalls.Add(1)
		targetURL := r.URL.Query().Get("url")
		if strings.HasSuffix(targetURL, "v=r-OLXiI9y8s") {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"title":         "OEmbed Resolved Title",
				"author_name":   "OEmbed Channel",
				"author_url":    "https://www.youtube.com/@oembedchannel",
				"thumbnail_url": "https://i.ytimg.com/vi/r-OLXiI9y8s/hqdefault.jpg",
			})
			return
		}
		http.Error(w, "Not Found", http.StatusNotFound)
	}))
	defer srv.Close()

	resolver := NewYouTubeResolver("", srv.Client())
	resolver.oembedBaseURL = srv.URL

	meta, err := resolver.ResolveCandidateGroup(context.Background(), "r-OLXil9y8s", "")
	if err != nil {
		t.Fatalf("oEmbed ResolveCandidateGroup failed: %v", err)
	}
	if meta == nil {
		t.Fatalf("expected non-nil oEmbed VideoMeta")
	}
	if meta.ID != "r-OLXiI9y8s" || meta.Title != "OEmbed Resolved Title" || meta.ChannelName != "OEmbed Channel" {
		t.Errorf("unexpected oEmbed meta: %+v", meta)
	}
	// Must stop early once match is found (should be <= 4 calls, not all 6 candidates).
	if calls := oembedCalls.Load(); calls >= 6 {
		t.Errorf("expected early exit in oEmbed fallback, made %d calls", calls)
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

	// fullVOD -> entire archive duration.
	fw, _ := computeScanWindows(12000000, gameOnly, true)
	if len(fw) != 1 || fw[0].StartMS != 0 || fw[0].EndMS != 12000000 {
		t.Errorf("unexpected fullVOD window: %+v", fw)
	}
}

func TestRunTesseractRealURLImage(t *testing.T) {
	tesseractPath, err := exec.LookPath("tesseract")
	if err != nil {
		t.Skip("tesseract not found in PATH")
	}
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found in PATH")
	}

	imgPath := filepath.Join(t.TempDir(), "url.png")
	// Render crisp black-on-white URL text matching a 3x upscaled Chrome address bar.
	cmd := exec.Command(
		ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi",
		"-i", "color=c=white:s=960x84:d=1",
		"-vf", "drawtext=text='youtube.com/watch?v=dQw4w9WgXcQ&t=90s':fontcolor=black:fontsize=38:x=24:y=22",
		"-frames:v", "1",
		imgPath,
	)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ffmpeg generate url png failed: %v (%s)", err, string(out))
	}

	ocrText, err := RunTesseract(context.Background(), tesseractPath, imgPath)
	if err != nil {
		t.Fatalf("RunTesseract failed: %v", err)
	}
	id, startSec, ok := ParseYouTubeURL(ocrText)
	if !ok {
		t.Fatalf("ParseYouTubeURL(%q) failed to parse tesseract output", ocrText)
	}
	if id != "dQw4w9WgXcQ" {
		t.Errorf("OCR parsed ID = %q (raw=%q), want dQw4w9WgXcQ", id, ocrText)
	}
	if startSec != 90 {
		t.Errorf("OCR parsed startSec = %d (raw=%q), want 90", startSec, ocrText)
	}
}

func TestComputeStripRect(t *testing.T) {
	url1080 := scaledCropRect(1920, 1080, urlCropX, urlCropY, urlCropW, urlCropH)
	tab1080 := scaledCropRect(1920, 1080, tabCropX, tabCropY, tabCropW, tabCropH)
	strip1080 := computeStripRect(1920, 1080, url1080, tab1080)
	if strip1080 != (cropRect{X: 0, Y: 0, W: 740, H: 72}) {
		t.Fatalf("1080p strip = %+v, want {0 0 740 72}", strip1080)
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
		stripH = 72
	)
	urlRect := cropRect{X: urlCropX, Y: urlCropY, W: urlCropW, H: urlCropH}
	tabRect := cropRect{X: tabCropX, Y: tabCropY, W: tabCropW, H: tabCropH}

	makeFilled := func(v byte) []byte {
		buf := make([]byte, stripW*stripH)
		for i := range buf {
			buf[i] = v
		}
		return buf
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
				b[y*stripW+x] = 0
			}
		}
		// Flip left margin (x < urlRect.X) and top strip rows (y < urlRect.Y) to 10.
		for y := 0; y < stripH; y++ {
			for x := 0; x < urlRect.X; x++ {
				b[y*stripW+x] = 10
			}
		}
		for y := 0; y < urlRect.Y; y++ {
			for x := 0; x < stripW; x++ {
				b[y*stripW+x] = 15
			}
		}

		if got := meanAbsDiffRect(a, b, stripW, stripH, urlRect); got != 0 {
			t.Fatalf("meanAbsDiffRect(outside changes only) = %v, want 0", got)
		}
	})

	t.Run("accurately detects changes inside urlRect", func(t *testing.T) {
		a := makeFilled(100)
		b := makeFilled(100)

		// Change outside urlRect massively (must not affect result).
		for y := tabRect.Y; y < tabRect.Y+tabRect.H; y++ {
			for x := tabRect.X; x < tabRect.X+tabRect.W; x++ {
				b[y*stripW+x] = 255
			}
		}
		// Shift every pixel inside urlRect by +20.
		for y := urlRect.Y; y < urlRect.Y+urlRect.H; y++ {
			for x := urlRect.X; x < urlRect.X+urlRect.W; x++ {
				b[y*stripW+x] = 120
			}
		}

		got := meanAbsDiffRect(a, b, stripW, stripH, urlRect)
		if math.Abs(got-20.0) > 1e-9 {
			t.Fatalf("meanAbsDiffRect(inside +20) = %v, want 20.0", got)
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

func TestUpscaleGrayRectBicubicAndPNG(t *testing.T) {
	const (
		stripW = 80
		stripH = 40
	)
	rect := cropRect{X: 12, Y: 10, W: 32, H: 14}

	t.Run("uniform gray field reproduces exact value and 3x dimensions", func(t *testing.T) {
		strip := make([]byte, stripW*stripH)
		// Fill outside rect with 0, inside rect with 180.
		for y := rect.Y; y < rect.Y+rect.H; y++ {
			for x := rect.X; x < rect.X+rect.W; x++ {
				strip[y*stripW+x] = 180
			}
		}

		img, err := upscaleGrayRectBicubic(strip, stripW, stripH, rect, ocrUpscaleFactor)
		if err != nil {
			t.Fatalf("upscaleGrayRectBicubic failed: %v", err)
		}
		if img.Bounds().Dx() != rect.W*ocrUpscaleFactor || img.Bounds().Dy() != rect.H*ocrUpscaleFactor {
			t.Fatalf("upscaled size = %dx%d, want %dx%d", img.Bounds().Dx(), img.Bounds().Dy(), rect.W*ocrUpscaleFactor, rect.H*ocrUpscaleFactor)
		}
		for y := 0; y < img.Bounds().Dy(); y++ {
			for x := 0; x < img.Bounds().Dx(); x++ {
				if got := img.GrayAt(x, y).Y; got != 180 {
					t.Fatalf("pixel(%d,%d) = %d, want 180 (outside pixels must not bleed in)", x, y, got)
				}
			}
		}
	})

	t.Run("preserves non-blank pattern and round-trips losslessly through PNG", func(t *testing.T) {
		strip := make([]byte, stripW*stripH)
		// Fill outside rect with dark pixels; inside rect with light background (240) and dark glyph strokes (20).
		for i := range strip {
			strip[i] = 5
		}
		for y := rect.Y; y < rect.Y+rect.H; y++ {
			for x := rect.X; x < rect.X+rect.W; x++ {
				strip[y*stripW+x] = 240
			}
		}
		// Draw a 2px-wide vertical bar and a 2px-tall horizontal bar inside rect.
		for sy := 3; sy < rect.H-3; sy++ {
			strip[(rect.Y+sy)*stripW+(rect.X+8)] = 20
			strip[(rect.Y+sy)*stripW+(rect.X+9)] = 20
		}
		for sx := 14; sx < rect.W-4; sx++ {
			strip[(rect.Y+6)*stripW+(rect.X+sx)] = 20
			strip[(rect.Y+7)*stripW+(rect.X+sx)] = 20
		}

		img, err := upscaleGrayRectBicubic(strip, stripW, stripH, rect, ocrUpscaleFactor)
		if err != nil {
			t.Fatalf("upscaleGrayRectBicubic failed: %v", err)
		}

		outPath := filepath.Join(t.TempDir(), "upscaled_url.png")
		if err := writeGrayPNG(outPath, img); err != nil {
			t.Fatalf("writeGrayPNG failed: %v", err)
		}

		f, err := os.Open(outPath)
		if err != nil {
			t.Fatalf("open png failed: %v", err)
		}
		defer f.Close()

		decoded, err := png.Decode(f)
		if err != nil {
			t.Fatalf("png.Decode failed: %v", err)
		}
		grayDecoded, ok := decoded.(*image.Gray)
		if !ok {
			t.Fatalf("decoded image type = %T, want *image.Gray", decoded)
		}
		if grayDecoded.Bounds().Dx() != rect.W*3 || grayDecoded.Bounds().Dy() != rect.H*3 {
			t.Fatalf("decoded size = %dx%d, want %dx%d", grayDecoded.Bounds().Dx(), grayDecoded.Bounds().Dy(), rect.W*3, rect.H*3)
		}

		var minVal uint8 = 255
		var maxVal uint8 = 0
		darkPixels := 0
		for y := 0; y < grayDecoded.Bounds().Dy(); y++ {
			for x := 0; x < grayDecoded.Bounds().Dx(); x++ {
				got := grayDecoded.GrayAt(x, y).Y
				if got != img.GrayAt(x, y).Y {
					t.Fatalf("PNG round-trip mismatch at (%d,%d): decoded=%d, orig=%d", x, y, got, img.GrayAt(x, y).Y)
				}
				if got < minVal {
					minVal = got
				}
				if got > maxVal {
					maxVal = got
				}
				if got < 50 {
					darkPixels++
				}
			}
		}
		if minVal > 30 || maxVal < 230 {
			t.Errorf("unexpected dynamic range after 3x bicubic upscale: min=%d, max=%d", minVal, maxVal)
		}
		if darkPixels == 0 {
			t.Errorf("expected non-blank dark stroke pixels to be preserved after 3x upscale")
		}
		// At pixel-center sample (sx*3+1, sy*3+1), Catmull-Rom has fx=0, fy=0 and reproduces source pixel exactly.
		if got := grayDecoded.GrayAt(8*3+1, 5*3+1).Y; got != 20 {
			t.Errorf("center sample of dark stroke = %d, want 20", got)
		}
		if got := grayDecoded.GrayAt(2*3+1, 2*3+1).Y; got != 240 {
			t.Errorf("center sample of light background = %d, want 240", got)
		}
	})

	t.Run("invalid arguments return errors", func(t *testing.T) {
		buf := make([]byte, stripW*stripH)
		if _, err := upscaleGrayRectBicubic(buf, stripW, stripH, rect, 0); err == nil {
			t.Errorf("expected error for scale=0")
		}
		if _, err := upscaleGrayRectBicubic(buf[:10], stripW, stripH, rect, 3); err == nil {
			t.Errorf("expected error for truncated strip buffer")
		}
		if _, err := upscaleGrayRectBicubic(buf, stripW, stripH, cropRect{X: stripW, Y: 0, W: 5, H: 5}, 3); err == nil {
			t.Errorf("expected error for empty/out-of-bounds rect")
		}
	})
}

func TestUpscaleGrayRectBicubicWithTesseract(t *testing.T) {
	tesseractPath, err := exec.LookPath("tesseract")
	if err != nil {
		t.Skip("tesseract not found in PATH")
	}
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found in PATH")
	}

	const (
		stripW = 740
		stripH = 72
	)
	urlRect := cropRect{X: urlCropX, Y: urlCropY, W: urlCropW, H: urlCropH}

	// Render a 1x 740x72 grayscale strip with a YouTube URL placed inside urlRect.
	cmd := exec.Command(
		ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error",
		"-f", "lavfi",
		"-i", "color=c=white:s=740x72:d=1",
		"-vf", "drawtext=text='youtube.com/watch?v=dQw4w9WgXcQ&t=90s':fontcolor=black:fontsize=16:x=162:y=50,format=gray",
		"-frames:v", "1",
		"-f", "rawvideo",
		"-pix_fmt", "gray",
		"pipe:1",
	)
	rawStrip, err := cmd.Output()
	if err != nil {
		t.Fatalf("ffmpeg generate raw gray strip failed: %v", err)
	}
	if len(rawStrip) != stripW*stripH {
		t.Fatalf("raw strip len = %d, want %d", len(rawStrip), stripW*stripH)
	}

	upscaled, err := upscaleGrayRectBicubic(rawStrip, stripW, stripH, urlRect, ocrUpscaleFactor)
	if err != nil {
		t.Fatalf("upscaleGrayRectBicubic failed: %v", err)
	}
	imgPath := filepath.Join(t.TempDir(), "strip_url_3x.png")
	if err := writeGrayPNG(imgPath, upscaled); err != nil {
		t.Fatalf("writeGrayPNG failed: %v", err)
	}

	ocrText, err := RunTesseract(context.Background(), tesseractPath, imgPath)
	if err != nil {
		t.Fatalf("RunTesseract failed: %v", err)
	}
	id, startSec, ok := ParseYouTubeURL(ocrText)
	if !ok {
		t.Fatalf("ParseYouTubeURL(%q) failed on 3x pure-Go bicubic PNG", ocrText)
	}
	if id != "dQw4w9WgXcQ" || startSec != 90 {
		t.Errorf("OCR parsed id=%q startSec=%d (raw=%q), want dQw4w9WgXcQ startSec=90", id, startSec, ocrText)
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

	ext := NewExtractor(cfg, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ext.SetEventBus(bus)
	ext.Resolver.apiBaseURL = ytSrv.URL + "/videos"

	// Encode the synthetic OCR text in the first byte of each strip frame so StripTracker
	// detects pixel changes cleanly and returns deterministic URLs without invoking Tesseract.
	var (
		ocrMu     sync.Mutex
		nextLabel = map[byte]string{
			10: "youtube.com/watch?v=r-OLXiI9y8s",
			20: "", // hidden
			30: "youtube.com/watch?v=r-OLXil9y8s", // homoglyph l instead of I
			40: "youtube.com/watch?v=dQw4w9WgXcQ",
		}
		currentTag byte
	)
	ext.OCRFunc = func(_ context.Context, imagePath string) (string, error) {
		if strings.HasSuffix(imagePath, "ocr_tab.png") {
			return "Video", nil
		}
		ocrMu.Lock()
		tag := currentTag
		ocrMu.Unlock()
		return nextLabel[tag], nil
	}

	fakeStore := &fakeLiveLinkStore{}
	archiveID := uuid.New()
	extractStrip := func(_ context.Context, tsBytes []byte, layout StripLayout) ([]byte, error) {
		tag := tsBytes[0]
		ocrMu.Lock()
		currentTag = tag
		ocrMu.Unlock()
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

	t.Run("keyless oEmbed does not invoke second-stage variants", func(t *testing.T) {
		var oembedCalls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			oembedCalls.Add(1)
			http.Error(w, "Not Found", http.StatusNotFound)
		}))
		defer srv.Close()

		resolver := NewYouTubeResolver("", srv.Client())
		resolver.oembedBaseURL = srv.URL

		// "cuupEFjmHA0" has only one primary confusable char ('0' -> 4 primary candidates total).
		meta, err := resolver.ResolveCandidateGroup(context.Background(), "cuupEFjmHA0", "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if meta != nil {
			t.Fatalf("expected nil meta, got %+v", meta)
		}
		if calls := oembedCalls.Load(); calls != 4 {
			t.Errorf("oEmbed calls = %d, want 4 (primary homoglyphs only, no stage-2 spam)", calls)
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
	newTestExtractor := func(apiKey, apiURL, oembedURL string) *Extractor {
		cfg := config.Defaults()
		cfg.YouTubeAPIKey = apiKey
		cfg.LinksMinPresenceSec = 4
		ext := NewExtractor(cfg, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ext.Resolver.apiBaseURL = apiURL
		ext.Resolver.oembedBaseURL = oembedURL
		return ext
	}

	t.Run("persists removed video with cleaned TabTitleHint and captured VOD frame thumbnail", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		}))
		defer srv.Close()

		ext := newTestExtractor("test-key", srv.URL, srv.URL)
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
			http.Error(w, "Not Found", http.StatusNotFound)
		}))
		defer srv.Close()

		ext := newTestExtractor("", srv.URL, srv.URL)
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
		// Short span=6000 samples near the end (span-1000=5000 -> 15000) so playlist SPA title updates finish.
		if capturedOffset != 15000 {
			t.Errorf("capture offset = %d, want 15000", capturedOffset)
		}
	})

	t.Run("rejects unreliable single-frame OCR garbage without title", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
		}))
		defer srv.Close()

		ext := newTestExtractor("test-key", srv.URL, srv.URL)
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

		ext := newTestExtractor("test-key", srv.URL, srv.URL)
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

	t.Run("does NOT persist on transient 5xx YouTube API or oEmbed errors", func(t *testing.T) {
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
		extAPI := newTestExtractor("test-key", srv.URL, srv.URL)
		cacheAPI := make(map[string]*VideoMeta)
		if _, ok := extAPI.resolveAndMirrorSegment(context.Background(), uuid.New(), seg, cacheAPI, nil); ok {
			t.Fatal("expected Data API 503 error NOT to persist unavailable fallback")
		}
		if len(cacheAPI) != 0 {
			t.Errorf("transient API error must not be cached in metaCache, got len=%d", len(cacheAPI))
		}

		// oEmbed 503
		extOEmbed := newTestExtractor("", srv.URL, srv.URL)
		cacheOEmbed := make(map[string]*VideoMeta)
		if _, ok := extOEmbed.resolveAndMirrorSegment(context.Background(), uuid.New(), seg, cacheOEmbed, nil); ok {
			t.Fatal("expected oEmbed 503 error NOT to persist unavailable fallback")
		}
		if len(cacheOEmbed) != 0 {
			t.Errorf("transient oEmbed error must not be cached in metaCache, got len=%d", len(cacheOEmbed))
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

	ext := NewExtractor(cfg, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	ext.SetEventBus(bus)
	ext.Resolver.apiBaseURL = ytSrv.URL

	ext.OCRFunc = func(_ context.Context, imagePath string) (string, error) {
		if strings.HasSuffix(imagePath, "ocr_tab.png") {
			return "Creeping Out the Cheesecake Factory - You...", nil
		}
		return "youtube.com/watch?v=cUupEFjmHA0", nil
	}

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

func TestMatchFullTitleFromSparseOCR(t *testing.T) {
	tests := []struct {
		name      string
		tabHint   string
		sparseOCR string
		want      string
	}{
		{
			name:    "matches full title at arbitrary vertical position in sparse OCR",
			tabHint: "Creeping Out the Cheeseca",
			sparseOCR: strings.Join([]string{
				"0:14 / 12:34",
				"HD",
				"Subscribe",
				"124K views 2 years ago",
				"Creeping Out the Cheesecake Factory",
				"Share   Download   Clip",
				"forsen: LULE",
			}, "\n"),
			want: "Creeping Out the Cheesecake Factory",
		},
		{
			name:    "tolerates Chrome tab right-edge fade-out glitch on last 1-2 chars",
			tabHint: "Creeping Out the Cheesecakc",
			sparseOCR: strings.Join([]string{
				"Creeping Out the Cheeseburgers of New York",
				"Creeping Out the Cheesecake Factory",
				"Comments 412",
			}, "\n"),
			want: "Creeping Out the Cheesecake Factory",
		},
		{
			name:    "tolerates 2 garbled fade-out chars at end of tab hint",
			tabHint: "Creeping Out the Cheesecxx",
			sparseOCR: strings.Join([]string{
				"Some subtitle line",
				"Creeping Out the Cheesecake Factory",
			}, "\n"),
			want: "Creeping Out the Cheesecake Factory",
		},
		{
			name:    "strips YouTube tab suffix and trailing ellipsis before matching",
			tabHint: "Creeping Out the Cheeseca - You...",
			sparseOCR: strings.Join([]string{
				"Creeping Out the Cheesecake Factory",
			}, "\n"),
			want: "Creeping Out the Cheesecake Factory",
		},
		{
			name:    "tolerates single mid-string OCR glitch in tab hint",
			tabHint: "Creeping 0ut the Cheeseca",
			sparseOCR: strings.Join([]string{
				"Creeping Out the Cheesecake Factory",
			}, "\n"),
			want: "Creeping Out the Cheesecake Factory",
		},
		{
			name:    "rejects unrelated subtitles and chat lines sharing only a short prefix or substring",
			tabHint: "Creeping Out the Cheeseca",
			sparseOCR: strings.Join([]string{
				"Creeping around the corner in Dark Souls",
				"forsen: Creeping Out the Cheesecake Factory LULE",
				"Welcome back to another video",
				"Subscribe for more content",
			}, "\n"),
			want: "Creeping Out the Cheeseca",
		},
		{
			name:    "falls back cleanly to cleaned tab hint when fullscreen or scrolled past title",
			tabHint: "Creeping Out the Cheeseca - YouTube",
			sparseOCR: strings.Join([]string{
				"Wait what did he just say",
				"Subtitles enabled",
			}, "\n"),
			want: "Creeping Out the Cheeseca",
		},
		{
			name:    "does not attempt match when cleaned tab hint is shorter than 8 chars",
			tabHint: "Cats",
			sparseOCR: strings.Join([]string{
				"Cats and Dogs Compilation 2026",
			}, "\n"),
			want: "Cats",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := matchFullTitleFromSparseOCR(tc.tabHint, tc.sparseOCR); got != tc.want {
				t.Errorf("matchFullTitleFromSparseOCR(%q, ...) = %q, want %q", tc.tabHint, got, tc.want)
			}
		})
	}
}

type fakeVisionExtractor struct {
	meta  *VisionFrameMeta
	err   error
	calls int
}

func (f *fakeVisionExtractor) ExtractYouTubeFrameMeta(_ context.Context, _ []byte, _ string) (*VisionFrameMeta, error) {
	f.calls++
	return f.meta, f.err
}

func TestRecoverUnavailableMetaFromFramePriority(t *testing.T) {
	cfg := config.Defaults()
	archiveID := uuid.New()
	sampleJPEG := []byte{0xff, 0xd8, 0xff, 0xd9}

	t.Run("Vision succeeds with title_present=true and skips sparse Tesseract OCR", func(t *testing.T) {
		ext := NewExtractor(cfg, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		vision := &fakeVisionExtractor{
			meta: &VisionFrameMeta{
				TitlePresent: true,
				Title:        "Creeping Out the Cheesecake Factory",
				ChannelName:  "VisionChannel",
			},
		}
		ext.SetVisionExtractor(vision)

		sparseCalled := false
		ext.SparseOCRFunc = func(_ context.Context, _ string) (string, error) {
			sparseCalled = true
			return "Creeping Out the Cheesecake Factory", nil
		}

		vid, title, ch := ext.recoverUnavailableMetaFromFrame(
			context.Background(), archiveID, 1680000, sampleJPEG,
			func() (string, error) { return "/tmp/unused.png", nil },
			"Creeping Out the Cheeseca",
		)
		if vid != "" || title != "Creeping Out the Cheesecake Factory" || ch != "VisionChannel" {
			t.Fatalf("got (%q, %q, %q), want (\"\", Creeping Out the Cheesecake Factory, VisionChannel)", vid, title, ch)
		}
		if vision.calls != 1 {
			t.Errorf("vision calls = %d, want 1", vision.calls)
		}
		if sparseCalled {
			t.Error("expected sparse OCR to be skipped when Vision returned title_present=true")
		}
	})

	t.Run("Vision returns title_present=false -> falls back to sparse Tesseract match", func(t *testing.T) {
		ext := NewExtractor(cfg, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ext.SetVisionExtractor(&fakeVisionExtractor{
			meta: &VisionFrameMeta{TitlePresent: false},
		})
		ext.SparseOCRFunc = func(_ context.Context, _ string) (string, error) {
			return "Subscribe\nCreeping Out the Cheesecake Factory\nComments", nil
		}

		vid, title, ch := ext.recoverUnavailableMetaFromFrame(
			context.Background(), archiveID, 1680000, sampleJPEG,
			func() (string, error) { return "/tmp/body.png", nil },
			"Creeping Out the Cheeseca",
		)
		if vid != "" || title != "Creeping Out the Cheesecake Factory" || ch != "" {
			t.Fatalf("got (%q, %q, %q), want (\"\", Creeping Out the Cheesecake Factory, \"\")", vid, title, ch)
		}
	})

	t.Run("Vision errors -> falls back cleanly to sparse Tesseract match", func(t *testing.T) {
		ext := NewExtractor(cfg, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ext.SetVisionExtractor(&fakeVisionExtractor{
			err: io.ErrUnexpectedEOF,
		})
		ext.SparseOCRFunc = func(_ context.Context, _ string) (string, error) {
			return "Random noise\nCreeping Out the Cheesecake Factory", nil
		}

		vid, title, ch := ext.recoverUnavailableMetaFromFrame(
			context.Background(), archiveID, 1680000, sampleJPEG,
			func() (string, error) { return "/tmp/body.png", nil },
			"Creeping Out the Cheeseca",
		)
		if vid != "" || title != "Creeping Out the Cheesecake Factory" || ch != "" {
			t.Fatalf("got (%q, %q, %q), want (\"\", Creeping Out the Cheesecake Factory, \"\")", vid, title, ch)
		}
	})

	t.Run("Vision youtube_id re-resolves multi-char OCR error against YouTube and coalescer keeps latest playlist tab title", func(t *testing.T) {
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

		ext := NewExtractor(cfg, nil, nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
		ext.Resolver = NewYouTubeResolver("test-key", srv.Client())
		ext.Resolver.apiBaseURL = srv.URL
		ext.Resolver.oembedBaseURL = srv.URL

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

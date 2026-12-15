package links

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Shiro836/forsen-vods/internal/db"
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
		if len(cands) != 6 {
			t.Fatalf("len(cands) = %d, want 6 (%v)", len(cands), cands)
		}
		if cands[0] != raw {
			t.Fatalf("cands[0] = %q, want original %q", cands[0], raw)
		}

		// Verify target r-OLXiI9y8s is present at Hamming distance 1 (indices 1..3).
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
		if foundAt < 1 || foundAt > 3 {
			t.Errorf("expected r-OLXiI9y8s at Hamming-1 index [1..3], got index %d (%v)", foundAt, cands)
		}
		// Hamming-1 candidates (indices 1..3) must all differ from raw in exactly 1 position;
		// Hamming-2 candidates (indices 4..5) must differ in exactly 2 positions.
		for i := 1; i <= 3; i++ {
			if d := hammingDist(raw, cands[i]); d != 1 {
				t.Errorf("cands[%d]=%q has hamming distance %d, want 1", i, cands[i], d)
			}
		}
		for i := 4; i <= 5; i++ {
			if d := hammingDist(raw, cands[i]); d != 2 {
				t.Errorf("cands[%d]=%q has hamming distance %d, want 2", i, cands[i], d)
			}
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

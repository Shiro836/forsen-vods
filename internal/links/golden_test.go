package links

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

type goldenManifest struct {
	Version            int            `json:"version"`
	DefaultToleranceMS int64          `json:"default_tolerance_ms"`
	VODs               []goldenVODDef `json:"vods"`
}

type goldenVODDef struct {
	ArchiveID string            `json:"archive_id"`
	Day       string            `json:"day"`
	Notes     string            `json:"notes"`
	Chapters  []goldenChapter   `json:"chapters"`
	Links     []goldenLinkExpect `json:"links"`
}

type goldenChapter struct {
	OffsetMS   int64  `json:"offset_ms"`
	DurationMS int64  `json:"duration_ms"`
	GameName   string `json:"game_name"`
}

type goldenLinkExpect struct {
	YouTubeID     string `json:"youtube_id"`
	StartMS       int64  `json:"start_ms"`
	EndMS         int64  `json:"end_ms"`
	YTStartSec    int    `json:"yt_start_sec,omitempty"`
	TitleContains string `json:"title_contains,omitempty"`
	ToleranceMS   int64  `json:"tolerance_ms,omitempty"`
	Unavailable   bool   `json:"unavailable,omitempty"`
}

func sameUnavailableHomoglyphID(a, b string) bool {
	if len(a) != len(b) {
		return false
	}
	norm := func(c byte) byte {
		switch c {
		case 'I', 'l', '1':
			return '1'
		case '0', 'O':
			return '0'
		default:
			return c
		}
	}
	for i := 0; i < len(a); i++ {
		if norm(a[i]) != norm(b[i]) {
			return false
		}
	}
	return true
}

type localFixtureDownloader struct {
	dir string
}

func (d localFixtureDownloader) GetFile(_ context.Context, key, dstPath string) error {
	srcPath := filepath.Join(d.dir, filepath.Base(key))
	if err := os.Link(srcPath, dstPath); err == nil {
		return nil
	}
	in, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("golden fixture open %q: %w", srcPath, err)
	}
	defer in.Close()
	out, err := os.Create(dstPath)
	if err != nil {
		return fmt.Errorf("golden fixture create %q: %w", dstPath, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return fmt.Errorf("golden fixture copy %q -> %q: %w", srcPath, dstPath, err)
	}
	return out.Close()
}

func absInt64(v int64) int64 {
	if v < 0 {
		return -v
	}
	return v
}

func absInt(v int) int {
	if v < 0 {
		return -v
	}
	return v
}

// TestGoldenLinks runs the real FFmpeg + Vision LLM + SpanCoalescer + YouTubeResolver
// extraction pipeline against real downloaded Just Chatting AV1 fMP4 VOD slices stored
// under testdata/links_golden/ (gitignored) and asserts exact video IDs, start/end
// timestamps, watched durations, yt_start_sec, and title recovery.
//
// Run with:
//
//	VISION_LLM_URL=http://127.0.0.1:3334/v1 go test -v -timeout 20m -run TestGoldenLinks ./internal/links
//
// Optional filters/settings:
//   - VISION_LLM_MODEL      (default: qwen36-hauhau)
//   - YOUTUBE_API_KEY       (optional; falls back to YouTube oEmbed when unset)
//   - LINKS_GOLDEN_DIR      (default: ../../testdata/links_golden)
//   - LINKS_GOLDEN_CACHE_DIR (default: <LINKS_GOLDEN_DIR>/.cache; lazy disk cache auto-invalidated when core .go files change)
//   - LINKS_GOLDEN_REFRESH  (optional: "1"/"all" or comma-separated subset of "scan,vision,youtube")
//   - LINKS_GOLDEN_OFFLINE  (optional: "1" to run purely from warm cache without VISION_LLM_URL)
//   - GOLDEN_VODS           (optional comma-separated archive ID prefixes, e.g. "a20b2fbd,a7050bcb")
func TestGoldenLinks(t *testing.T) {
	visionURL := strings.TrimSpace(os.Getenv("VISION_LLM_URL"))
	offline := strings.TrimSpace(os.Getenv("LINKS_GOLDEN_OFFLINE")) == "1"
	if visionURL == "" && !offline {
		t.Skip("skipping golden links suite: set VISION_LLM_URL (or LINKS_GOLDEN_OFFLINE=1 with a warm cache)")
	}

	goldenDir := strings.TrimSpace(os.Getenv("LINKS_GOLDEN_DIR"))
	if goldenDir == "" {
		goldenDir = filepath.Join("..", "..", "testdata", "links_golden")
	}
	if _, err := os.Stat(goldenDir); err != nil {
		t.Skipf("skipping golden links suite: fixture dir %q not found (run: python3 scripts/fetch_links_golden.py)", goldenDir)
	}

	manifestPath := filepath.Join("testdata", "golden_expectations.json")
	rawManifest, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read golden manifest %q: %v", manifestPath, err)
	}
	var manifest goldenManifest
	if err := json.Unmarshal(rawManifest, &manifest); err != nil {
		t.Fatalf("parse golden manifest %q: %v", manifestPath, err)
	}
	defaultTolMS := manifest.DefaultToleranceMS
	if defaultTolMS <= 0 {
		defaultTolMS = 6000
	}

	visionModel := strings.TrimSpace(os.Getenv("VISION_LLM_MODEL"))
	if visionModel == "" {
		visionModel = "qwen36-hauhau"
	}

	var filters []string
	if rawFilter := strings.TrimSpace(os.Getenv("GOLDEN_VODS")); rawFilter != "" {
		for _, part := range strings.Split(rawFilter, ",") {
			if p := strings.TrimSpace(part); p != "" {
				filters = append(filters, strings.ToLower(p))
			}
		}
	}
	matchesFilter := func(archiveID string) bool {
		if len(filters) == 0 {
			return true
		}
		lower := strings.ToLower(archiveID)
		for _, f := range filters {
			if strings.HasPrefix(lower, f) {
				return true
			}
		}
		return false
	}

	cfg := config.Defaults()
	cfg.VisionLLMURL = visionURL
	cfg.VisionLLMModel = visionModel
	cfg.VisionLLMAPIKey = strings.TrimSpace(os.Getenv("VISION_LLM_API_KEY"))
	cfg.YouTubeAPIKey = strings.TrimSpace(os.Getenv("YOUTUBE_API_KEY"))
	cfg.TmpDir = t.TempDir()

	cacheDir := strings.TrimSpace(os.Getenv("LINKS_GOLDEN_CACHE_DIR"))
	if cacheDir == "" {
		cacheDir = filepath.Join(goldenDir, ".cache")
	}
	refresh := parseGoldenCacheRefresh(os.Getenv("LINKS_GOLDEN_REFRESH"))

	scanCoreHash, err := hashPackageSourceFiles("scan_chunk.go", "contact_sheet.go")
	if err != nil {
		t.Fatalf("hash scan core files: %v", err)
	}
	visionCoreHash, err := hashPackageSourceFiles("vision.go", "contact_sheet.go")
	if err != nil {
		t.Fatalf("hash vision core files: %v", err)
	}
	resolverCoreHash, err := hashPackageSourceFiles("youtube_resolver.go", "homoglyphs.go", "youtube_url.go")
	if err != nil {
		t.Fatalf("hash resolver core files: %v", err)
	}

	for _, vod := range manifest.VODs {
		if !matchesFilter(vod.ArchiveID) {
			continue
		}
		vod := vod
		subName := fmt.Sprintf("%s_%s", vod.Day, vod.ArchiveID[:8])
		t.Run(subName, func(t *testing.T) {
			vodDir := filepath.Join(goldenDir, vod.ArchiveID)
			segIdxPath := filepath.Join(vodDir, "segments.json")
			rawIdx, err := os.ReadFile(segIdxPath)
			if err != nil {
				t.Fatalf("fixture missing %q (run: python3 scripts/fetch_links_golden.py %s): %v", segIdxPath, vod.ArchiveID[:8], err)
			}
			var segIdx mediautil.SegmentIndex
			if err := json.Unmarshal(rawIdx, &segIdx); err != nil {
				t.Fatalf("parse %q: %v", segIdxPath, err)
			}
			if len(segIdx.Segments) == 0 {
				t.Fatalf("fixture %q has 0 segments", segIdxPath)
			}

			archiveID, err := uuid.Parse(vod.ArchiveID)
			if err != nil {
				t.Fatalf("parse archive_id %q: %v", vod.ArchiveID, err)
			}

			chapters := make([]db.ArchiveChapter, len(vod.Chapters))
			var durationMS int64
			for i, ch := range vod.Chapters {
				chapters[i] = db.ArchiveChapter{
					ArchiveID:  archiveID,
					OffsetMS:   ch.OffsetMS,
					DurationMS: ch.DurationMS,
					GameName:   ch.GameName,
				}
				if end := ch.OffsetMS + ch.DurationMS; end > durationMS {
					durationMS = end
				}
			}

			baseExt := NewExtractor(ExtractorDeps{
				Config:     cfg,
				Downloader: localFixtureDownloader{dir: vodDir},
				Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
			})

			cachedSampler := &cachingChunkSampler{
				cacheDir: cacheDir,
				coreHash: scanCoreHash,
				refresh:  refresh.scan,
				upstream: chunkSamplerFunc(baseExt.sampleChunk),
			}
			cachedVision := &cachingVisionExtractor{
				cacheDir:        cacheDir,
				coreHash:        visionCoreHash,
				model:           visionModel,
				disableThinking: cfg.VisionDisableThinking,
				refresh:         refresh.vision,
				upstream:        baseExt.Vision,
			}
			var upstreamResolver LinkResolver
			if !offline {
				upstreamResolver = baseExt.Resolver
			}
			cachedResolver := &cachingLinkResolver{
				cacheDir:  cacheDir,
				coreHash:  resolverCoreHash,
				hasAPIKey: cfg.YouTubeAPIKey != "",
				refresh:   refresh.youtube,
				upstream:  upstreamResolver,
			}
			ext := NewExtractor(ExtractorDeps{
				Config:     cfg,
				Downloader: localFixtureDownloader{dir: vodDir},
				Logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
				Vision:     cachedVision,
				Resolver:   cachedResolver,
				sampler:    cachedSampler,
			})

			start := time.Now()
			outcome, err := ext.extractLinksFromIndex(context.Background(), archiveID, durationMS, chapters, &segIdx, false, nil)
			if err != nil {
				t.Fatalf("extractLinksFromIndex failed: %v", err)
			}
			elapsed := time.Since(start)

			t.Logf("scanned %d keyframes (%d transitions) in %s -> %d links (want %d) [cache: scan=%s, vision=%s, youtube=%s]",
				outcome.KeyframesScanned, outcome.ChangedFrames, elapsed.Round(time.Millisecond),
				len(outcome.Links), len(vod.Links),
				cachedSampler.stats.Summary(), cachedVision.stats.Summary(), cachedResolver.stats.Summary())
			for i, l := range outcome.Links {
				t.Logf("  got[%02d] id=%s start=%ds end=%ds watched=%ds yt_start=%d title=%q",
					i, l.YouTubeID, l.StartMS/1000, l.EndMS/1000, l.WatchedMS/1000, l.YTStartSec, l.Title)
			}

			if len(outcome.Links) != len(vod.Links) {
				var wantIDs, gotIDs []string
				for _, w := range vod.Links {
					wantIDs = append(wantIDs, fmt.Sprintf("%s(%ds..%ds)", w.YouTubeID, w.StartMS/1000, w.EndMS/1000))
				}
				for _, g := range outcome.Links {
					gotIDs = append(gotIDs, fmt.Sprintf("%s(%ds..%ds)", g.YouTubeID, g.StartMS/1000, g.EndMS/1000))
				}
				t.Fatalf("link count mismatch: got %d, want %d\n  want: %s\n  got:  %s",
					len(outcome.Links), len(vod.Links), strings.Join(wantIDs, ", "), strings.Join(gotIDs, ", "))
			}

			for i, want := range vod.Links {
				got := outcome.Links[i]
				tolMS := want.ToleranceMS
				if tolMS <= 0 {
					tolMS = defaultTolMS
				}
				idMatch := got.YouTubeID == want.YouTubeID || (want.Unavailable && sameUnavailableHomoglyphID(got.YouTubeID, want.YouTubeID))
				if !idMatch {
					t.Errorf("link[%d] youtube_id = %q, want %q (start=%ds end=%ds)", i, got.YouTubeID, want.YouTubeID, got.StartMS/1000, got.EndMS/1000)
					continue
				}
				if diff := absInt64(got.StartMS - want.StartMS); diff > tolMS {
					t.Errorf("link[%d] (%s) start_ms = %d (%ds), want %d (%ds) ±%dms (diff=%dms)",
						i, want.YouTubeID, got.StartMS, got.StartMS/1000, want.StartMS, want.StartMS/1000, tolMS, diff)
				}
				if diff := absInt64(got.EndMS - want.EndMS); diff > tolMS {
					t.Errorf("link[%d] (%s) end_ms = %d (%ds), want %d (%ds) ±%dms (diff=%dms)",
						i, want.YouTubeID, got.EndMS, got.EndMS/1000, want.EndMS, want.EndMS/1000, tolMS, diff)
				}
				wantWatchedMS := want.EndMS - want.StartMS
				if diff := absInt64(got.WatchedMS - wantWatchedMS); diff > tolMS {
					t.Errorf("link[%d] (%s) watched_ms = %d (%ds), want %d (%ds) ±%dms (diff=%dms)",
						i, want.YouTubeID, got.WatchedMS, got.WatchedMS/1000, wantWatchedMS, wantWatchedMS/1000, tolMS, diff)
				}
				if want.YTStartSec > 0 && absInt(got.YTStartSec-want.YTStartSec) > 2 {
					t.Errorf("link[%d] (%s) yt_start_sec = %d, want %d ±2",
						i, want.YouTubeID, got.YTStartSec, want.YTStartSec)
				}
				if want.TitleContains != "" && !strings.Contains(strings.ToLower(got.Title), strings.ToLower(want.TitleContains)) {
					t.Errorf("link[%d] (%s) title = %q, want substring %q",
						i, want.YouTubeID, got.Title, want.TitleContains)
				}
			}
		})
	}
}

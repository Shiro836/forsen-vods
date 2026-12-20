package links

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

const goldenCacheSchemaVersion = "v1"

type goldenCacheRefresh struct {
	scan    bool
	vision  bool
	youtube bool
}

func parseGoldenCacheRefresh(raw string) goldenCacheRefresh {
	var r goldenCacheRefresh
	raw = strings.TrimSpace(strings.ToLower(raw))
	if raw == "" || raw == "0" || raw == "false" {
		return r
	}
	if raw == "1" || raw == "true" || raw == "all" {
		return goldenCacheRefresh{scan: true, vision: true, youtube: true}
	}
	for _, part := range strings.Split(raw, ",") {
		switch strings.TrimSpace(part) {
		case "scan", "ffmpeg", "sampler":
			r.scan = true
		case "vision", "ocr", "llm":
			r.vision = true
		case "youtube", "yt", "resolver":
			r.youtube = true
		case "all":
			return goldenCacheRefresh{scan: true, vision: true, youtube: true}
		}
	}
	return r
}

func hashPackageSourceFiles(relNames ...string) (string, error) {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		return "", fmt.Errorf("links golden cache: runtime.Caller failed")
	}
	dir := filepath.Dir(thisFile)
	sorted := append([]string(nil), relNames...)
	sort.Strings(sorted)

	h := sha256.New()
	for _, name := range sorted {
		data, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			return "", fmt.Errorf("links golden cache: read core file %q: %w", name, err)
		}
		_, _ = fmt.Fprintf(h, "%s\x00%d\x00", name, len(data))
		h.Write(data)
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func cacheEntryPath(root, namespace, key, ext string) string {
	return filepath.Join(root, namespace, key[:2], key+ext)
}

func writeFileAtomic(dst string, data []byte) error {
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	cleanup = false
	return nil
}

type cacheStats struct {
	hits   atomic.Int64
	misses atomic.Int64
}

func (s *cacheStats) Summary() string {
	return fmt.Sprintf("%d hit / %d miss", s.hits.Load(), s.misses.Load())
}

// --- chunkSampler lazy disk cache ---

type chunkSamplerFunc func(ctx context.Context, workDir string, chunkIdx int, segIdx *mediautil.SegmentIndex, chunk scanWindow, layout StripLayout) (chunkSampleResult, error)

func (f chunkSamplerFunc) SampleChunk(ctx context.Context, workDir string, chunkIdx int, segIdx *mediautil.SegmentIndex, chunk scanWindow, layout StripLayout) (chunkSampleResult, error) {
	return f(ctx, workDir, chunkIdx, segIdx, chunk, layout)
}

type cachedSamplePoint struct {
	FrameIdx int
	OffsetMS int64
	StripBuf []byte
}

type cachedChunkSample struct {
	Points        []cachedSamplePoint
	TotalFrames   int
	ChangedFrames int
}

type cachingChunkSampler struct {
	cacheDir string
	coreHash string
	refresh  bool
	upstream chunkSampler
	stats    cacheStats
}

func (c *cachingChunkSampler) key(segIdx *mediautil.SegmentIndex, chunk scanWindow, layout StripLayout) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|scan|%s|%d|%d|%v|%v|%v|%d|%d|%s|%s|",
		goldenCacheSchemaVersion, c.coreHash,
		layout.FrameW, layout.FrameH, layout.StripRect, layout.RelURLRect, layout.RelTabRect,
		chunk.StartMS, chunk.EndMS, segIdx.Codec, segIdx.InitKey,
	)
	if first, last, ok := segIdx.FindOverlappingRange(chunk.StartMS, chunk.EndMS); ok {
		for _, s := range segIdx.Segments[first : last+1] {
			_, _ = fmt.Fprintf(h, "%s:%d:%d:%d;", s.Key, s.StartMS, s.DurationMS, s.Bytes)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func (c *cachingChunkSampler) SampleChunk(
	ctx context.Context,
	workDir string,
	chunkIdx int,
	segIdx *mediautil.SegmentIndex,
	chunk scanWindow,
	layout StripLayout,
) (chunkSampleResult, error) {
	key := c.key(segIdx, chunk, layout)
	path := cacheEntryPath(c.cacheDir, "scan", key, ".gob.gz")

	if !c.refresh {
		if f, err := os.Open(path); err == nil {
			var decoded cachedChunkSample
			gz, gzErr := gzip.NewReader(f)
			var decErr error
			if gzErr == nil {
				decErr = gob.NewDecoder(gz).Decode(&decoded)
				_ = gz.Close()
			}
			_ = f.Close()
			if gzErr == nil && decErr == nil {
				c.stats.hits.Add(1)
				pts := make([]visionSamplePoint, len(decoded.Points))
				for i, p := range decoded.Points {
					pts[i] = visionSamplePoint{
						frameIdx: p.FrameIdx,
						offsetMS: p.OffsetMS,
						stripBuf: p.StripBuf,
					}
				}
				return chunkSampleResult{
					points:        pts,
					totalFrames:   decoded.TotalFrames,
					changedFrames: decoded.ChangedFrames,
				}, nil
			}
		}
	}

	c.stats.misses.Add(1)
	if c.upstream == nil {
		return chunkSampleResult{}, fmt.Errorf("links golden scan cache miss (key=%s) with nil upstream sampler", key[:12])
	}
	res, err := c.upstream.SampleChunk(ctx, workDir, chunkIdx, segIdx, chunk, layout)
	if err != nil {
		return chunkSampleResult{}, err
	}

	payload := cachedChunkSample{
		Points:        make([]cachedSamplePoint, len(res.points)),
		TotalFrames:   res.totalFrames,
		ChangedFrames: res.changedFrames,
	}
	for i, p := range res.points {
		payload.Points[i] = cachedSamplePoint{
			FrameIdx: p.frameIdx,
			OffsetMS: p.offsetMS,
			StripBuf: p.stripBuf,
		}
	}
	if err := writeGobGzipAtomic(path, payload); err != nil {
		return chunkSampleResult{}, fmt.Errorf("links golden scan cache write: %w", err)
	}
	return res, nil
}

func writeGobGzipAtomic(dst string, v any) error {
	dir := filepath.Dir(dst)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	gz := gzip.NewWriter(tmp)
	if err := gob.NewEncoder(gz).Encode(v); err != nil {
		_ = gz.Close()
		_ = tmp.Close()
		return err
	}
	if err := gz.Close(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, dst); err != nil {
		return err
	}
	cleanup = false
	return nil
}

// --- VisionExtractor lazy disk cache ---

type cachedVisionFrameMeta struct {
	Found          bool   `json:"found"`
	YouTubeID      string `json:"youtube_id"`
	TitlePresent   bool   `json:"title_present"`
	Title          string `json:"title"`
	ChannelName    string `json:"channel_name"`
	NotYouTubePage bool   `json:"not_youtube_page"`
}

type cachingVisionExtractor struct {
	cacheDir        string
	coreHash        string
	model           string
	disableThinking bool
	refresh         bool
	upstream        VisionExtractor
	stats           cacheStats
}

var _ VisionExtractor = (*cachingVisionExtractor)(nil)

func (c *cachingVisionExtractor) stripsKey(contactSheetPNG []byte, rowCount int) string {
	imgSum := sha256.Sum256(contactSheetPNG)
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|vision_strips|%s|%s|%t|%d|%x",
		goldenCacheSchemaVersion, c.coreHash, c.model, c.disableThinking, rowCount, imgSum)
	return hex.EncodeToString(h.Sum(nil))
}

func (c *cachingVisionExtractor) frameMetaKey(frameJPEG []byte, tabTitleHint string) string {
	imgSum := sha256.Sum256(frameJPEG)
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|vision_frame_meta|%s|%s|%t|%s|%x",
		goldenCacheSchemaVersion, c.coreHash, c.model, c.disableThinking, tabTitleHint, imgSum)
	return hex.EncodeToString(h.Sum(nil))
}

func (c *cachingVisionExtractor) ExtractYouTubeStrips(ctx context.Context, contactSheetPNG []byte, rowCount int) ([]VisionStripRow, error) {
	key := c.stripsKey(contactSheetPNG, rowCount)
	path := cacheEntryPath(c.cacheDir, "vision", key, ".json")

	if !c.refresh {
		if raw, err := os.ReadFile(path); err == nil {
			var rows []VisionStripRow
			if err := json.Unmarshal(raw, &rows); err == nil {
				c.stats.hits.Add(1)
				return rows, nil
			}
		}
	}

	c.stats.misses.Add(1)
	if c.upstream == nil {
		return nil, fmt.Errorf("links golden vision cache miss (key=%s): set VISION_LLM_URL to populate cache", key[:12])
	}
	rows, err := c.upstream.ExtractYouTubeStrips(ctx, contactSheetPNG, rowCount)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(rows)
	if err != nil {
		return nil, fmt.Errorf("links golden vision cache marshal: %w", err)
	}
	if err := writeFileAtomic(path, raw); err != nil {
		return nil, fmt.Errorf("links golden vision cache write: %w", err)
	}
	return rows, nil
}

func (c *cachingVisionExtractor) ExtractYouTubeFrameMeta(ctx context.Context, frameJPEG []byte, tabTitleHint string) (*VisionFrameMeta, error) {
	key := c.frameMetaKey(frameJPEG, tabTitleHint)
	path := cacheEntryPath(c.cacheDir, "vision", key, ".json")

	if !c.refresh {
		if raw, err := os.ReadFile(path); err == nil {
			var entry cachedVisionFrameMeta
			if err := json.Unmarshal(raw, &entry); err == nil {
				c.stats.hits.Add(1)
				if !entry.Found {
					return nil, nil
				}
				return &VisionFrameMeta{
					YouTubeID:      entry.YouTubeID,
					TitlePresent:   entry.TitlePresent,
					Title:          entry.Title,
					ChannelName:    entry.ChannelName,
					NotYouTubePage: entry.NotYouTubePage,
				}, nil
			}
		}
	}

	c.stats.misses.Add(1)
	if c.upstream == nil {
		return nil, fmt.Errorf("links golden vision cache miss (key=%s): set VISION_LLM_URL to populate cache", key[:12])
	}
	meta, err := c.upstream.ExtractYouTubeFrameMeta(ctx, frameJPEG, tabTitleHint)
	if err != nil {
		return nil, err
	}
	var entry cachedVisionFrameMeta
	if meta != nil {
		entry = cachedVisionFrameMeta{
			Found:          true,
			YouTubeID:      meta.YouTubeID,
			TitlePresent:   meta.TitlePresent,
			Title:          meta.Title,
			ChannelName:    meta.ChannelName,
			NotYouTubePage: meta.NotYouTubePage,
		}
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return nil, fmt.Errorf("links golden vision cache marshal: %w", err)
	}
	if err := writeFileAtomic(path, raw); err != nil {
		return nil, fmt.Errorf("links golden vision cache write: %w", err)
	}
	return meta, nil
}

// --- LinkResolver lazy disk cache ---

type cachedVideoMetaResult struct {
	Found bool      `json:"found"`
	Meta  VideoMeta `json:"meta"`
}

type cachingLinkResolver struct {
	cacheDir  string
	coreHash  string
	hasAPIKey bool
	refresh   bool
	upstream  LinkResolver
	stats     cacheStats
}

var _ LinkResolver = (*cachingLinkResolver)(nil)

func (c *cachingLinkResolver) batchKey(candidateIDs []string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|yt_batch|%s|%t|%s",
		goldenCacheSchemaVersion, c.coreHash, c.hasAPIKey, strings.Join(candidateIDs, ","))
	return hex.EncodeToString(h.Sum(nil))
}

func (c *cachingLinkResolver) groupKey(rawID, tabTitleHint string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s|yt_group|%s|%t|%s\x00%s",
		goldenCacheSchemaVersion, c.coreHash, c.hasAPIKey, rawID, tabTitleHint)
	return hex.EncodeToString(h.Sum(nil))
}

func (c *cachingLinkResolver) ResolveBatch(ctx context.Context, candidateIDs []string) (map[string]VideoMeta, error) {
	key := c.batchKey(candidateIDs)
	path := cacheEntryPath(c.cacheDir, "youtube", key, ".json")

	if !c.refresh {
		if raw, err := os.ReadFile(path); err == nil {
			var res map[string]VideoMeta
			if err := json.Unmarshal(raw, &res); err == nil {
				c.stats.hits.Add(1)
				return res, nil
			}
		}
	}

	c.stats.misses.Add(1)
	if c.upstream == nil {
		return nil, fmt.Errorf("links golden youtube cache miss (key=%s): run with network access to populate cache", key[:12])
	}
	res, err := c.upstream.ResolveBatch(ctx, candidateIDs)
	if err != nil {
		return nil, err
	}
	raw, err := json.Marshal(res)
	if err != nil {
		return nil, fmt.Errorf("links golden youtube cache marshal: %w", err)
	}
	if err := writeFileAtomic(path, raw); err != nil {
		return nil, fmt.Errorf("links golden youtube cache write: %w", err)
	}
	return res, nil
}

func (c *cachingLinkResolver) ResolveCandidateGroup(ctx context.Context, rawID string, tabTitleHint string) (*VideoMeta, error) {
	key := c.groupKey(rawID, tabTitleHint)
	path := cacheEntryPath(c.cacheDir, "youtube", key, ".json")

	if !c.refresh {
		if raw, err := os.ReadFile(path); err == nil {
			var entry cachedVideoMetaResult
			if err := json.Unmarshal(raw, &entry); err == nil {
				c.stats.hits.Add(1)
				if !entry.Found {
					return nil, nil
				}
				cp := entry.Meta
				return &cp, nil
			}
		}
	}

	c.stats.misses.Add(1)
	if c.upstream == nil {
		return nil, fmt.Errorf("links golden youtube cache miss (key=%s): run with network access to populate cache", key[:12])
	}
	meta, err := c.upstream.ResolveCandidateGroup(ctx, rawID, tabTitleHint)
	if err != nil {
		return nil, err
	}
	var entry cachedVideoMetaResult
	if meta != nil {
		entry = cachedVideoMetaResult{Found: true, Meta: *meta}
	}
	raw, err := json.Marshal(entry)
	if err != nil {
		return nil, fmt.Errorf("links golden youtube cache marshal: %w", err)
	}
	if err := writeFileAtomic(path, raw); err != nil {
		return nil, fmt.Errorf("links golden youtube cache write: %w", err)
	}
	return meta, nil
}

func TestGoldenCacheWrappers(t *testing.T) {
	t.Run("parseGoldenCacheRefresh", func(t *testing.T) {
		if r := parseGoldenCacheRefresh(""); r.scan || r.vision || r.youtube {
			t.Fatalf("empty = %+v, want all false", r)
		}
		if r := parseGoldenCacheRefresh("1"); !r.scan || !r.vision || !r.youtube {
			t.Fatalf("1 = %+v, want all true", r)
		}
		if r := parseGoldenCacheRefresh("vision,yt"); r.scan || !r.vision || !r.youtube {
			t.Fatalf("vision,yt = %+v, want vision+youtube", r)
		}
	})

	t.Run("cachingChunkSampler hits, isolates stripBuf, invalidates on coreHash and refresh", func(t *testing.T) {
		dir := t.TempDir()
		segIdx := &mediautil.SegmentIndex{
			Codec:   "av1",
			InitKey: "init.mp4",
			Segments: []mediautil.SegmentEntry{
				{Seq: 0, Key: "seg_000000.m4s", StartMS: 0, DurationMS: 2000, Bytes: 100},
			},
		}
		layout := NewStripLayout(1920, 1080)
		chunk := scanWindow{StartMS: 0, EndMS: 2000}

		var calls atomic.Int32
		upstream := chunkSamplerFunc(func(_ context.Context, _ string, _ int, _ *mediautil.SegmentIndex, _ scanWindow, _ StripLayout) (chunkSampleResult, error) {
			calls.Add(1)
			return chunkSampleResult{
				points:        []visionSamplePoint{{frameIdx: 0, offsetMS: 0, stripBuf: []byte{1, 2, 3, 4}}},
				totalFrames:   10,
				changedFrames: 2,
			}, nil
		})

		c1 := &cachingChunkSampler{cacheDir: dir, coreHash: "hash-a", upstream: upstream}
		got1, err := c1.SampleChunk(context.Background(), t.TempDir(), 0, segIdx, chunk, layout)
		if err != nil || got1.totalFrames != 10 || len(got1.points) != 1 || calls.Load() != 1 {
			t.Fatalf("first call = (%+v, %v) calls=%d", got1, err, calls.Load())
		}
		// Simulate evaluateStripPoints releasing the buffer after decoding.
		got1.points[0].stripBuf = nil

		// Fresh instance with same coreHash must hit disk cache and return intact stripBuf.
		c2 := &cachingChunkSampler{cacheDir: dir, coreHash: "hash-a", upstream: upstream}
		got2, err := c2.SampleChunk(context.Background(), t.TempDir(), 0, segIdx, chunk, layout)
		if err != nil || len(got2.points) != 1 || len(got2.points[0].stripBuf) != 4 || calls.Load() != 1 {
			t.Fatalf("cached call = (%+v, %v) calls=%d", got2, err, calls.Load())
		}
		if c2.stats.hits.Load() != 1 || c2.stats.misses.Load() != 0 {
			t.Fatalf("unexpected stats: %s", c2.stats.Summary())
		}

		// Changing coreHash forces rebuild.
		c3 := &cachingChunkSampler{cacheDir: dir, coreHash: "hash-b", upstream: upstream}
		if _, err := c3.SampleChunk(context.Background(), t.TempDir(), 0, segIdx, chunk, layout); err != nil || calls.Load() != 2 {
			t.Fatalf("coreHash change: err=%v calls=%d, want 2", err, calls.Load())
		}

		// refresh=true bypasses cache.
		c4 := &cachingChunkSampler{cacheDir: dir, coreHash: "hash-b", refresh: true, upstream: upstream}
		if _, err := c4.SampleChunk(context.Background(), t.TempDir(), 0, segIdx, chunk, layout); err != nil || calls.Load() != 3 {
			t.Fatalf("refresh: err=%v calls=%d, want 3", err, calls.Load())
		}

		// Missing entry with nil upstream returns explicit error.
		c5 := &cachingChunkSampler{cacheDir: dir, coreHash: "hash-c", upstream: nil}
		if _, err := c5.SampleChunk(context.Background(), t.TempDir(), 0, segIdx, chunk, layout); err == nil {
			t.Fatal("expected error on cache miss with nil upstream")
		}
	})

	t.Run("cachingVisionExtractor caches strips and frameMeta including NotYouTubePage", func(t *testing.T) {
		dir := t.TempDir()
		var stripCalls, metaCalls atomic.Int32
		upstream := &funcVisionExtractor{
			stripsFn: func(_ context.Context, _ []byte, _ int) ([]VisionStripRow, error) {
				stripCalls.Add(1)
				return []VisionStripRow{{Idx: 0, IsYouTube: true, YouTubeID: "_l5bZeQ4m9o", TabTitle: "Test"}}, nil
			},
			frameMetaFn: func(_ context.Context, _ []byte, hint string) (*VisionFrameMeta, error) {
				metaCalls.Add(1)
				if hint == "not-yt" {
					return &VisionFrameMeta{NotYouTubePage: true}, nil
				}
				return &VisionFrameMeta{YouTubeID: "_l5bZeQ4m9o", TitlePresent: true, Title: "Full", ChannelName: "Chan"}, nil
			},
		}

		cv := &cachingVisionExtractor{cacheDir: dir, coreHash: "v1", model: "qwen", disableThinking: true, upstream: upstream}
		for range 2 {
			rows, err := cv.ExtractYouTubeStrips(context.Background(), []byte("png-1"), 1)
			if err != nil || len(rows) != 1 || rows[0].YouTubeID != "_l5bZeQ4m9o" {
				t.Fatalf("strips = (%+v, %v)", rows, err)
			}
		}
		if stripCalls.Load() != 1 {
			t.Fatalf("stripCalls = %d, want 1", stripCalls.Load())
		}

		// Different image bytes or coreHash must miss.
		if _, err := cv.ExtractYouTubeStrips(context.Background(), []byte("png-2"), 1); err != nil {
			t.Fatalf("strips png-2: %v", err)
		}
		if stripCalls.Load() != 2 {
			t.Fatalf("stripCalls after png-2 = %d, want 2", stripCalls.Load())
		}

		// FrameMeta round-trips NotYouTubePage (which has json:"-" on VisionFrameMeta).
		for range 2 {
			fm, err := cv.ExtractYouTubeFrameMeta(context.Background(), []byte("jpg-1"), "not-yt")
			if err != nil || fm == nil || !fm.NotYouTubePage {
				t.Fatalf("frameMeta not-yt = (%+v, %v)", fm, err)
			}
		}
		if metaCalls.Load() != 1 {
			t.Fatalf("metaCalls = %d, want 1", metaCalls.Load())
		}

		// Offline wrapper with nil upstream hits cached png-1 and errors on uncached png-3.
		offline := &cachingVisionExtractor{cacheDir: dir, coreHash: "v1", model: "qwen", disableThinking: true}
		if _, err := offline.ExtractYouTubeStrips(context.Background(), []byte("png-1"), 1); err != nil {
			t.Fatalf("offline cached hit failed: %v", err)
		}
		if _, err := offline.ExtractYouTubeStrips(context.Background(), []byte("png-3"), 1); err == nil {
			t.Fatal("expected error on offline vision cache miss")
		}
	})

	t.Run("cachingLinkResolver caches positive and negative results, skips errors", func(t *testing.T) {
		dir := t.TempDir()
		var calls atomic.Int32
		failNext := true
		upstream := &fakeLinkResolver{
			groupFn: func(_ context.Context, rawID, _ string) (*VideoMeta, error) {
				calls.Add(1)
				if failNext {
					failNext = false
					return nil, fmt.Errorf("transient")
				}
				if rawID == "_l5bZeQ4m9o" {
					return &VideoMeta{ID: rawID, Title: "Tangerudbakken", ChannelURL: "https://www.youtube.com/channel/UC1", Verified: true}, nil
				}
				return nil, nil
			},
		}

		cr := &cachingLinkResolver{cacheDir: dir, coreHash: "r1", hasAPIKey: true, upstream: upstream}
		// Errors must not be cached.
		if _, err := cr.ResolveCandidateGroup(context.Background(), "_l5bZeQ4m9o", ""); err == nil {
			t.Fatal("expected transient error")
		}
		// Retry populates cache; third call hits cache.
		for range 2 {
			meta, err := cr.ResolveCandidateGroup(context.Background(), "_l5bZeQ4m9o", "")
			if err != nil || meta == nil || meta.ID != "_l5bZeQ4m9o" {
				t.Fatalf("meta = (%+v, %v)", meta, err)
			}
		}
		if calls.Load() != 2 {
			t.Fatalf("calls = %d, want 2 (1 error + 1 populate + 1 hit)", calls.Load())
		}
		// Negative result (nil, nil) is cached too.
		for range 2 {
			meta, err := cr.ResolveCandidateGroup(context.Background(), "missing1234", "")
			if err != nil || meta != nil {
				t.Fatalf("negative meta = (%+v, %v)", meta, err)
			}
		}
		if calls.Load() != 3 {
			t.Fatalf("calls after negative = %d, want 3", calls.Load())
		}
		// Different hasAPIKey or coreHash invalidates cache.
		crNoKey := &cachingLinkResolver{cacheDir: dir, coreHash: "r1", hasAPIKey: false, upstream: upstream}
		if _, err := crNoKey.ResolveCandidateGroup(context.Background(), "_l5bZeQ4m9o", ""); err != nil || calls.Load() != 4 {
			t.Fatalf("hasAPIKey change: err=%v calls=%d, want 4", err, calls.Load())
		}
	})
}

type funcVisionExtractor struct {
	stripsFn    func(ctx context.Context, png []byte, rowCount int) ([]VisionStripRow, error)
	frameMetaFn func(ctx context.Context, jpg []byte, hint string) (*VisionFrameMeta, error)
}

func (f *funcVisionExtractor) ExtractYouTubeStrips(ctx context.Context, png []byte, rowCount int) ([]VisionStripRow, error) {
	if f.stripsFn != nil {
		return f.stripsFn(ctx, png, rowCount)
	}
	return nil, nil
}

func (f *funcVisionExtractor) ExtractYouTubeFrameMeta(ctx context.Context, jpg []byte, hint string) (*VisionFrameMeta, error) {
	if f.frameMetaFn != nil {
		return f.frameMetaFn(ctx, jpg, hint)
	}
	return nil, nil
}

type fakeLinkResolver struct {
	batchFn func(ctx context.Context, candidateIDs []string) (map[string]VideoMeta, error)
	groupFn func(ctx context.Context, rawID, tabTitleHint string) (*VideoMeta, error)
}

func (f *fakeLinkResolver) ResolveBatch(ctx context.Context, candidateIDs []string) (map[string]VideoMeta, error) {
	if f.batchFn != nil {
		return f.batchFn(ctx, candidateIDs)
	}
	return map[string]VideoMeta{}, nil
}

func (f *fakeLinkResolver) ResolveCandidateGroup(ctx context.Context, rawID, tabTitleHint string) (*VideoMeta, error) {
	if f.groupFn != nil {
		return f.groupFn(ctx, rawID, tabTitleHint)
	}
	return nil, nil
}

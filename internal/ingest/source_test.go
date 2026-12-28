package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Shiro836/forsen-vods/internal/storage"
)

func TestParseArchiveOrgTimestampAndVODID(t *testing.T) {
	cases := []struct {
		id         string
		date       string
		publicDate string
		wantTime   string
		wantVODID  string
	}{
		{
			id:       "forsen-20261031-150024",
			wantTime: "2026-10-31T15:00:24Z",
		},
		{
			id:        "forsen-20260125-150154-twitch-v-2679833234",
			wantTime:  "2026-01-25T15:01:54Z",
			wantVODID: "2679833234",
		},
		{
			id:       "Jan10_2026_15_02_58",
			wantTime: "2026-01-10T15:02:58Z",
		},
		{
			id:       "Oct8_2023_16_00_31",
			wantTime: "2023-10-08T16:00:31Z",
		},
		{
			id:       "Games_and_shit-07-13-2021-17_02_20",
			wantTime: "2021-07-13T17:02:20Z",
		},
		{
			id:       "unknown-identifier",
			date:     "2026-05-01T00:00:00Z",
			wantTime: "2026-05-01T00:00:00Z",
		},
	}

	for _, tc := range cases {
		got := parseArchiveOrgTimestamp(tc.id, tc.date, tc.publicDate)
		if got.UTC().Format(time.RFC3339) != tc.wantTime {
			t.Errorf("parseArchiveOrgTimestamp(%q) = %s, want %s", tc.id, got.UTC().Format(time.RFC3339), tc.wantTime)
		}
		if gotVOD := extractTwitchVODIDFromIdentifier(tc.id); gotVOD != tc.wantVODID {
			t.Errorf("extractTwitchVODIDFromIdentifier(%q) = %q, want %q", tc.id, gotVOD, tc.wantVODID)
		}
	}
}

type fakeVODSource struct {
	name       string
	candidates []VODCandidate
	resolved   map[string]*ResolvedVOD
	resolveErr error
	resolveCnt atomic.Int32
}

func (f *fakeVODSource) Name() string { return f.name }

func (f *fakeVODSource) List(_ context.Context, q SourceListQuery) ([]VODCandidate, error) {
	var out []VODCandidate
	for _, c := range f.candidates {
		if q.ID != "" && c.ExternalID != q.ID && c.TwitchVODID != q.ID {
			continue
		}
		if q.ID == "" && !q.MatchesTimeWindow(c.StartedAt) {
			continue
		}
		out = append(out, c)
	}
	if q.ID != "" && len(out) == 0 {
		return nil, ErrSourceNotFound
	}
	sortCandidates(out, q.SortAsc)
	return out, nil
}

func (f *fakeVODSource) Resolve(_ context.Context, c VODCandidate) (*ResolvedVOD, error) {
	f.resolveCnt.Add(1)
	if f.resolveErr != nil {
		return nil, f.resolveErr
	}
	if r, ok := f.resolved[c.ExternalID]; ok {
		return r, nil
	}
	return nil, ErrSourceNotFound
}

func TestCompositeSourcePriorityAndDedup(t *testing.T) {
	tJan10 := time.Date(2026, 1, 10, 15, 2, 0, 0, time.UTC)
	tFeb12A := time.Date(2026, 2, 12, 15, 0, 15, 0, time.UTC)
	tFeb12ADup := time.Date(2026, 2, 12, 15, 0, 22, 0, time.UTC)    // 7s drift: same stream
	tFeb12B := time.Date(2026, 2, 12, 16, 48, 36, 0, time.UTC)      // 1h48m later: distinct 2nd stream in same source
	tFeb12BReconn := time.Date(2026, 2, 12, 19, 30, 0, 0, time.UTC) // mid-stream reconnect tail from lower-priority TS

	hlsSrc := &fakeVODSource{
		name: ArchiveOrgHLSSourceName,
		candidates: []VODCandidate{
			{SourceName: ArchiveOrgHLSSourceName, ExternalID: "forsen-20260212-150015", StartedAt: tFeb12A, SizeBytes: 5_300_000_000},
			{SourceName: ArchiveOrgHLSSourceName, ExternalID: "forsen-20260212-164836", StartedAt: tFeb12B, SizeBytes: 18_500_000_000},
		},
		resolved: map[string]*ResolvedVOD{
			"forsen-20260212-150015": {Kind: MediaKindHLS, Width: 1920, Height: 1080},
		},
	}
	tsSrc := &fakeVODSource{
		name: ArchiveOrgTSSourceName,
		candidates: []VODCandidate{
			{SourceName: ArchiveOrgTSSourceName, ExternalID: "Jan10_2026_15_02_00", StartedAt: tJan10, SizeBytes: 17_000_000_000},
			{SourceName: ArchiveOrgTSSourceName, ExternalID: "Feb12_2026_15_00_22", StartedAt: tFeb12ADup, SizeBytes: 5_000_000_000},
			{SourceName: ArchiveOrgTSSourceName, ExternalID: "Feb12_2026_19_30_00", StartedAt: tFeb12BReconn, SizeBytes: 3_000_000_000},
		},
		resolved: map[string]*ResolvedVOD{
			"Jan10_2026_15_02_00": {Kind: MediaKindSingleFile, FileURL: "https://example.invalid/jan10.ts"},
		},
	}

	comp := NewCompositeSource("archive_org", hlsSrc, tsSrc)
	got, err := comp.List(context.Background(), SourceListQuery{SortAsc: true})
	if err != nil {
		t.Fatalf("CompositeSource.List failed: %v", err)
	}
	if len(got) != 3 {
		t.Fatalf("expected 3 deduplicated candidates, got %d: %+v", len(got), got)
	}
	// Jan10 from TS, Feb12A from HLS (wins over TS dup), Feb12B from HLS (kept because >90m later).
	wantIDs := []string{"Jan10_2026_15_02_00", "forsen-20260212-150015", "forsen-20260212-164836"}
	for i, want := range wantIDs {
		if got[i].ExternalID != want {
			t.Errorf("candidate[%d].ExternalID = %q, want %q", i, got[i].ExternalID, want)
		}
	}

	// Single-ID lookup falls through to TS child when HLS returns ErrSourceNotFound.
	single, err := comp.List(context.Background(), SourceListQuery{ID: "Jan10_2026_15_02_00"})
	if err != nil || len(single) != 1 || single[0].SourceName != ArchiveOrgTSSourceName {
		t.Fatalf("single-ID lookup failed: items=%+v err=%v", single, err)
	}

	// Resolve routes directly to the owning child.
	res, err := comp.Resolve(context.Background(), single[0])
	if err != nil || res.Kind != MediaKindSingleFile {
		t.Fatalf("Resolve routed wrong: res=%+v err=%v", res, err)
	}
	if tsSrc.resolveCnt.Load() != 1 || hlsSrc.resolveCnt.Load() != 0 {
		t.Fatalf("unexpected resolve counts: ts=%d hls=%d", tsSrc.resolveCnt.Load(), hlsSrc.resolveCnt.Load())
	}
}

func makeSyntheticTS(t *testing.T, width, height int) []byte {
	t.Helper()
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed in test environment")
	}
	dir := t.TempDir()
	out := filepath.Join(dir, "seg.ts")
	cmd := exec.Command(
		"ffmpeg", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", fmt.Sprintf("color=c=black:s=%dx%d:r=60:d=1", width, height),
		"-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo",
		"-t", "1",
		"-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
		"-c:a", "aac", "-f", "mpegts", out,
	)
	if b, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ffmpeg synthetic ts failed: %v: %s", err, string(b))
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatalf("read synthetic ts: %v", err)
	}
	return data
}

func TestArchiveOrgHLSSourceListAndResolve(t *testing.T) {
	seg1080 := makeSyntheticTS(t, 1920, 1080)
	seg720 := makeSyntheticTS(t, 1280, 720)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/advancedsearch.php":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"response": map[string]any{
					"numFound": 3,
					"docs": []map[string]any{
						{"identifier": "forsen-20261031-150024", "title": "forsen-20261031-150024", "date": "2026-10-31", "item_size": 16_000_000_000},
						{"identifier": "forsen-20261030-000000", "title": "tiny", "date": "2026-10-30", "item_size": 5000},
						{"identifier": "forsen-20250101-150000", "title": "old", "date": "2025-01-01", "item_size": 16_000_000_000},
					},
				},
			})
		case r.URL.Path == "/metadata/forsen-20261031-150024":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"identifier": "forsen-20261031-150024", "date": "2026-10-31"},
				"files": []map[string]any{
					{"name": "twitch-chunked/index.m3u8", "source": "original"},
					{"name": "twitch-chunked/0.ts", "source": "original"},
				},
			})
		case r.URL.Path == "/metadata/forsen-20261031-720p":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"identifier": "forsen-20261031-720p", "date": "2026-10-31"},
				"files": []map[string]any{
					{"name": "twitch-chunked/index.m3u8", "source": "original"},
				},
			})
		case r.URL.Path == "/download/forsen-20261031-150024/twitch-chunked/index.m3u8":
			fmt.Fprint(w, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:10\n#EXT-X-PROGRAM-DATE-TIME:2026-10-31T15:00:25.871Z\n#EXTINF:10.000,\n0.ts\n#EXTINF:10.000,\n1.ts\n#EXT-X-ENDLIST\n")
		case r.URL.Path == "/download/forsen-20261031-150024/twitch-chunked/0.ts":
			_, _ = w.Write(seg1080)
		case r.URL.Path == "/download/forsen-20261031-720p/twitch-chunked/index.m3u8":
			fmt.Fprint(w, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:10\n#EXTINF:10.000,\n0.ts\n#EXT-X-ENDLIST\n")
		case r.URL.Path == "/download/forsen-20261031-720p/twitch-chunked/0.ts":
			_, _ = w.Write(seg720)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	quota, err := storage.NewQuotaGuard(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewQuotaGuard: %v", err)
	}
	src := NewArchiveOrgHLSSource(ArchiveOrgHLSSourceConfig{
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
		Quota:      quota,
	})

	cands, err := src.List(context.Background(), SourceListQuery{
		From: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(cands) != 1 || cands[0].ExternalID != "forsen-20261031-150024" {
		t.Fatalf("unexpected candidates: %+v", cands)
	}

	res, err := src.Resolve(context.Background(), cands[0])
	if err != nil {
		t.Fatalf("Resolve 1080p failed: %v", err)
	}
	if res.Kind != MediaKindHLS || res.Width != 1920 || res.Height != 1080 || len(res.Segments) != 2 {
		t.Fatalf("unexpected resolved VOD: %+v", res)
	}
	if gotPDT := res.StartedAt.UTC().Format(time.RFC3339Nano); gotPDT != "2026-10-31T15:00:25.871Z" {
		t.Errorf("StartedAt = %s, want 2026-10-31T15:00:25.871Z", gotPDT)
	}

	// Enforce >=1920x1080 invariant on 720p source.
	_, err = src.Resolve(context.Background(), VODCandidate{ExternalID: "forsen-20261031-720p"})
	if !errors.Is(err, ErrResolutionTooSmall) {
		t.Fatalf("expected ErrResolutionTooSmall for 720p stream, got %v", err)
	}
}

func TestArchiveOrgHLSSourcePrefersUnmutedSiblings(t *testing.T) {
	seg1080 := makeSyntheticTS(t, 1920, 1080)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metadata/forsen-20261214-150243":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"identifier": "forsen-20261214-150243", "date": "2026-12-14"},
				"files": []map[string]any{
					{"name": "twitch-chunked/index.m3u8", "source": "original"},
					{"name": "twitch-chunked/0.ts", "source": "original"},
					{"name": "twitch-chunked/1-muted.ts", "source": "original"},
					{"name": "twitch-chunked/1.ts", "source": "original"},
					{"name": "twitch-chunked/2-muted.ts", "source": "original"},
					{"name": "twitch-chunked/3.ts", "source": "original"},
				},
			})
		case "/download/forsen-20261214-150243/twitch-chunked/index.m3u8":
			fmt.Fprint(w, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:10\n#EXTINF:10.000,\n0.ts\n#EXTINF:10.000,\n1-muted.ts\n#EXTINF:10.000,\n2-muted.ts\n#EXTINF:10.000,\n3.ts\n#EXT-X-ENDLIST\n")
		case "/download/forsen-20261214-150243/twitch-chunked/0.ts":
			_, _ = w.Write(seg1080)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	quota, err := storage.NewQuotaGuard(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewQuotaGuard: %v", err)
	}
	src := NewArchiveOrgHLSSource(ArchiveOrgHLSSourceConfig{
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
		Quota:      quota,
	})

	plan, err := src.ResolvePlan(context.Background(), "forsen-20261214-150243", time.Time{})
	if err != nil {
		t.Fatalf("ResolvePlan failed: %v", err)
	}
	if len(plan.Segments) != 4 {
		t.Fatalf("len(Segments) = %d, want 4", len(plan.Segments))
	}
	// Segment 1 had an unmuted sibling 1.ts -> rewritten and unmuted!
	if !strings.HasSuffix(plan.Segments[1].URL, "/twitch-chunked/1.ts") || plan.Segments[1].Muted || !plan.Segments[1].RawMuted {
		t.Errorf("seg[1] = %+v, want rewritten to 1.ts with Muted=false RawMuted=true", plan.Segments[1])
	}
	// Segment 2 has no unmuted sibling -> remains muted.
	if !strings.HasSuffix(plan.Segments[2].URL, "/twitch-chunked/2-muted.ts") || !plan.Segments[2].Muted || !plan.Segments[2].RawMuted {
		t.Errorf("seg[2] = %+v, want 2-muted.ts with Muted=true RawMuted=true", plan.Segments[2])
	}
	if len(plan.RawMutedSegments) != 1 || plan.RawMutedSegments[0].OffsetMS != 10_000 || plan.RawMutedSegments[0].DurationMS != 20_000 {
		t.Errorf("RawMutedSegments = %+v, want [{10000 20000}]", plan.RawMutedSegments)
	}
	if len(plan.MutedSegments) != 1 || plan.MutedSegments[0].OffsetMS != 20_000 || plan.MutedSegments[0].DurationMS != 10_000 {
		t.Errorf("MutedSegments = %+v, want [{20000 10000}]", plan.MutedSegments)
	}

	res, err := src.Resolve(context.Background(), VODCandidate{ExternalID: "forsen-20261214-150243"})
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if len(res.MutedSegments) != 1 || res.MutedSegments[0].OffsetMS != 20_000 || res.MutedSegments[0].DurationMS != 10_000 {
		t.Errorf("ResolvedVOD.MutedSegments = %+v, want [{20000 10000}]", res.MutedSegments)
	}
	if !strings.HasSuffix(res.Segments[1].URL, "/twitch-chunked/1.ts") || res.Segments[1].Muted {
		t.Errorf("ResolvedVOD.Segments[1] = %+v, want unmuted 1.ts", res.Segments[1])
	}
}

func TestArchiveOrgTSSourceListAndResolve(t *testing.T) {
	var seenAdvancedQ string
	var seenPageProd bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/advancedsearch.php":
			seenAdvancedQ = r.URL.Query().Get("q")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"response": map[string]any{
					"numFound": 3,
					"docs": []map[string]any{
						{"identifier": "Jan10_2026_15_02_58", "title": "Jan10_2026_15_02_58", "date": "2026-01-10", "publicdate": "2026-01-10T22:00:00Z", "item_size": 17_000_000_000},
						{"identifier": "explanationForNoStreams", "title": "note", "date": "2025-03-08", "publicdate": "2025-03-08T18:31:40Z", "item_size": 500},
						{"identifier": "Dec1_2025_15_01_27", "title": "Dec1_2025_15_01_27", "date": "2025-12-01", "publicdate": "2025-12-01T21:00:00Z", "item_size": 16_000_000_000},
					},
				},
			})
		case r.URL.Path == "/services/search/beta/page_production/":
			seenPageProd = true
			_ = json.NewEncoder(w).Encode(map[string]any{
				"response": map[string]any{
					"body": map[string]any{
						"page_elements": map[string]any{
							"uploads": map[string]any{
								"hits": map[string]any{
									"total": 1,
									"hits": []map[string]any{
										{"fields": map[string]any{"identifier": "Dec1_2025_15_01_27", "title": "Dec1_2025_15_01_27", "date": "2025-12-01", "item_size": 16_000_000_000}},
									},
								},
							},
						},
					},
				},
			})
		case r.URL.Path == "/metadata/Jan10_2026_15_02_58":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"identifier": "Jan10_2026_15_02_58", "date": "2026-01-10"},
				"files": []map[string]any{
					{"name": "chat.mp4", "source": "original", "size": "500000000"},
					{"name": "Jan10_2026_15_02_58.ts", "source": "original", "size": "16500000000", "length": "21600.5"},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	src := NewArchiveOrgTSSource(ArchiveOrgTSSourceConfig{
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
	})
	cands, err := src.List(context.Background(), SourceListQuery{
		From: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2026, 2, 1, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if !strings.Contains(seenAdvancedQ, `uploader:"forsenarchival@gmail.com"`) || !strings.Contains(seenAdvancedQ, "publicdate:[2025-12-30 TO 2026-03-03]") {
		t.Fatalf("unexpected advancedsearch query: %q", seenAdvancedQ)
	}
	if len(cands) != 1 || cands[0].ExternalID != "Jan10_2026_15_02_58" {
		t.Fatalf("unexpected candidates: %+v", cands)
	}

	// Verify 2025 window works cleanly via advancedsearch date pushdown.
	cands2025, err := src.List(context.Background(), SourceListQuery{
		From: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("List 2025 failed: %v", err)
	}
	if !strings.Contains(seenAdvancedQ, "publicdate:[2024-12-30 TO 2026-01-31]") {
		t.Fatalf("unexpected 2025 advancedsearch query: %q", seenAdvancedQ)
	}
	if len(cands2025) != 1 || cands2025[0].ExternalID != "Dec1_2025_15_01_27" {
		t.Fatalf("unexpected 2025 candidates: %+v", cands2025)
	}

	// Custom account without uploader email still uses page_production.
	customSrc := NewArchiveOrgTSSource(ArchiveOrgTSSourceConfig{
		BaseURL:    srv.URL,
		Account:    "@customarchive",
		HTTPClient: srv.Client(),
	})
	customCands, err := customSrc.List(context.Background(), SourceListQuery{
		From: time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC),
		To:   time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	})
	if err != nil || !seenPageProd || len(customCands) != 1 {
		t.Fatalf("custom account List failed: err=%v seenPageProd=%v cands=%+v", err, seenPageProd, customCands)
	}

	res, err := src.Resolve(context.Background(), cands[0])
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if res.Kind != MediaKindSingleFile || res.FileExt != ".ts" || !strings.HasSuffix(res.FileURL, "/download/Jan10_2026_15_02_58/Jan10_2026_15_02_58.ts") {
		t.Fatalf("unexpected resolved TS: %+v", res)
	}
	if res.DurationMS != 21600500 {
		t.Errorf("DurationMS = %d, want 21600500", res.DurationMS)
	}
}

func TestArchiveOrgChatHeaderEnricherRangeParse(t *testing.T) {
	var rangeHeaderSeen atomic.Value
	hugeChatPrefix := `{"FileInfo":{"Version":{"Major":1}},"streamer":{"login":"forsen","id":22484632},"video":{"title":"Games and shit!","id":"2915802505","created_at":"2026-10-31T15:00:29Z","length":21060,"chapters":[{"startMilliseconds":0,"lengthMilliseconds":6432000,"description":"Just Chatting","gameId":"509658","gameDisplayName":"Just Chatting","gameBoxArtUrl":"https://static-cdn.jtvnw.net/ttv-boxart/509658-40x53.jpg"},{"startMilliseconds":6432000,"lengthMilliseconds":14628000,"description":"Gone Fishing","gameId":"1377029155","gameDisplayName":"Gone Fishing","gameBoxArtUrl":"https://static-cdn.jtvnw.net/ttv-boxart/1377029155-40x53.jpg"}]},"comments":[{"_id":"c1","message":"truncated` + strings.Repeat("x", 1024)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/metadata/2025-forsen-archive_202601":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{"identifier": "2025-forsen-archive_202601"},
				"files": []map[string]any{
					{"name": "[2026-10-31] chat.json", "source": "original"},
				},
			})
		case strings.Contains(r.URL.Path, "[2026-10-31] chat.json"):
			rangeHeaderSeen.Store(r.Header.Get("Range"))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write([]byte(hugeChatPrefix))
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	enricher := NewArchiveOrgChatHeaderEnricher(ArchiveOrgChatHeaderEnricherConfig{
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
	})

	meta, err := enricher.Enrich(context.Background(), VODCandidate{
		SourceName: ArchiveOrgHLSSourceName,
		ExternalID: "forsen-20261031-150024",
		StartedAt:  time.Date(2026, 10, 31, 15, 0, 24, 0, time.UTC),
	})
	if err != nil {
		t.Fatalf("Enrich failed: %v", err)
	}
	if meta == nil {
		t.Fatal("expected non-nil EnrichedMetadata")
	}
	if gotRange, _ := rangeHeaderSeen.Load().(string); gotRange != "bytes=0-65535" {
		t.Errorf("expected HTTP Range bytes=0-65535, got %q", gotRange)
	}
	if meta.TwitchVODID != "2915802505" || meta.Title != "Games and shit!" || len(meta.Chapters) != 2 {
		t.Fatalf("unexpected enriched metadata: %+v", meta)
	}
	if meta.Chapters[0].GameName != "Just Chatting" || !strings.HasSuffix(meta.Chapters[0].BoxArtURL, "-285x380.jpg") {
		t.Errorf("unexpected chapter 0: %+v", meta.Chapters[0])
	}
}

func TestDownloadFileWithResume(t *testing.T) {
	payload := []byte(strings.Repeat("0123456789abcdef", 4096)) // 64 KiB
	var calls atomic.Int32

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := calls.Add(1)
		if n == 1 {
			// Serve only the first half with full Content-Length to trigger short-read resume.
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(payload[:len(payload)/2])
			return
		}
		rng := r.Header.Get("Range")
		wantPrefix := fmt.Sprintf("bytes=%d-", len(payload)/2)
		if rng != wantPrefix {
			t.Errorf("retry Range = %q, want %q", rng, wantPrefix)
			http.Error(w, "bad range", http.StatusBadRequest)
			return
		}
		rest := payload[len(payload)/2:]
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(rest)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(rest)
	}))
	defer srv.Close()

	dst := filepath.Join(t.TempDir(), "resumed.ts")
	if err := downloadFileWithResume(context.Background(), srv.Client(), srv.URL+"/file.ts", dst, nil); err != nil {
		t.Fatalf("downloadFileWithResume failed: %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("resumed payload mismatch: got %d bytes, want %d bytes", len(got), len(payload))
	}
	if calls.Load() != 2 {
		t.Errorf("expected exactly 2 HTTP requests (initial + resume), got %d", calls.Load())
	}
}

func TestArchiveOrgDirectFileURLs(t *testing.T) {
	meta := &archiveOrgMetadata{
		D1:  "ia600803.us.archive.org",
		D2:  "ia800803.us.archive.org",
		Dir: "/21/items/forsen-20261031-150024",
	}
	urls := archiveOrgDirectFileURLs(defaultArchiveOrgBaseURL, meta, "forsen-20261031-150024", "twitch-chunked/0.ts")
	if len(urls) != 2 {
		t.Fatalf("expected 2 mirror URLs, got %d (%v)", len(urls), urls)
	}
	if urls[0] != "https://ia600803.us.archive.org/21/items/forsen-20261031-150024/twitch-chunked/0.ts" {
		t.Errorf("unexpected d1 URL: %s", urls[0])
	}
	if urls[1] != "https://ia800803.us.archive.org/21/items/forsen-20261031-150024/twitch-chunked/0.ts" {
		t.Errorf("unexpected d2 URL: %s", urls[1])
	}

	// Custom test baseURL should preserve local /download/ path.
	localURLs := archiveOrgDirectFileURLs("http://127.0.0.1:9999", meta, "forsen-20261031-150024", "twitch-chunked/0.ts")
	if len(localURLs) != 1 || localURLs[0] != "http://127.0.0.1:9999/download/forsen-20261031-150024/twitch-chunked/0.ts" {
		t.Errorf("unexpected custom base URLs: %v", localURLs)
	}
}

func TestDownloadSegmentFromMirrorsFailover(t *testing.T) {
	want := []byte("mpegts-segment-payload-ok")
	var m1Calls, m2Calls atomic.Int32

	m1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m1Calls.Add(1)
		http.Error(w, "storage node busy", http.StatusServiceUnavailable)
	}))
	defer m1.Close()

	m2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		m2Calls.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(want)
	}))
	defer m2.Close()

	got, err := downloadSegmentFromMirrors(context.Background(), m1.Client(), []string{m1.URL + "/0.ts", m2.URL + "/0.ts"}, 1024, 3, 5*time.Second)
	if err != nil {
		t.Fatalf("downloadSegmentFromMirrors failed: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("got %q, want %q", string(got), string(want))
	}
	if m1Calls.Load() != 1 || m2Calls.Load() != 1 {
		t.Errorf("expected 1 call to mirror 1 and 1 failover call to mirror 2, got m1=%d m2=%d", m1Calls.Load(), m2Calls.Load())
	}
}

func TestDownloadFileParallelWithMirrors(t *testing.T) {
	payload := make([]byte, 256*1024) // 256 KiB
	for i := range payload {
		payload[i] = byte((i*31 + 17) % 251)
	}

	var m1Hits, m2Hits atomic.Int32
	serveRange := func(w http.ResponseWriter, r *http.Request, failChunk0 bool) {
		if r.Method == http.MethodHead {
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		var start, end int
		if _, err := fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end); err != nil {
			http.Error(w, "missing range", http.StatusBadRequest)
			return
		}
		if failChunk0 && start == 0 {
			http.Error(w, "mirror 1 transient error", http.StatusServiceUnavailable)
			return
		}
		slice := payload[start : end+1]
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
	}

	m1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			m1Hits.Add(1)
		}
		serveRange(w, r, true)
	}))
	defer m1.Close()

	m2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			m2Hits.Add(1)
		}
		serveRange(w, r, false)
	}))
	defer m2.Close()

	dst := filepath.Join(t.TempDir(), "parallel.ts")
	err := downloadFileParallelWithMirrors(
		context.Background(),
		m1.Client(),
		[]string{m1.URL + "/vod.ts", m2.URL + "/vod.ts"},
		dst,
		4,
		64*1024, // minParallelBytes
		32*1024, // 8 chunks of 32 KiB
		nil,
	)
	if err != nil {
		t.Fatalf("downloadFileParallelWithMirrors failed: %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read parallel dst: %v", err)
	}
	if len(got) != len(payload) {
		t.Fatalf("length mismatch: got %d, want %d", len(got), len(payload))
	}
	for i := range payload {
		if got[i] != payload[i] {
			t.Fatalf("byte mismatch at offset %d: got %d, want %d", i, got[i], payload[i])
		}
	}
	if m1Hits.Load() == 0 || m2Hits.Load() == 0 {
		t.Errorf("expected chunks striped across both mirrors, got m1=%d m2=%d", m1Hits.Load(), m2Hits.Load())
	}
}

func TestNewArchiveOrgHTTPClient(t *testing.T) {
	direct, err := NewArchiveOrgHTTPClient("")
	if err != nil {
		t.Fatalf("NewArchiveOrgHTTPClient empty failed: %v", err)
	}
	if direct.Timeout != 0 {
		t.Fatalf("expected 0 global timeout for streaming downloads, got %v", direct.Timeout)
	}

	proxied, err := NewArchiveOrgHTTPClient("socks5://127.0.0.1:1080")
	if err != nil {
		t.Fatalf("NewArchiveOrgHTTPClient socks5 failed: %v", err)
	}
	if proxied.Timeout != 0 {
		t.Fatalf("expected 0 global timeout on proxied client, got %v", proxied.Timeout)
	}
	tr, ok := proxied.Transport.(*http.Transport)
	if !ok || tr.Proxy == nil {
		t.Fatalf("expected *http.Transport with Proxy configured")
	}
	req, err := http.NewRequest(http.MethodGet, "https://archive.org/metadata/test", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	gotProxy, err := tr.Proxy(req)
	if err != nil {
		t.Fatalf("tr.Proxy: %v", err)
	}
	if gotProxy == nil || gotProxy.String() != "socks5://127.0.0.1:1080" {
		t.Fatalf("proxy = %v, want socks5://127.0.0.1:1080", gotProxy)
	}

	if _, err := NewArchiveOrgHTTPClient("ftp://127.0.0.1:21"); err == nil {
		t.Fatalf("expected error for unsupported proxy scheme")
	}
	if _, err := NewArchiveOrgHTTPClient("socks5://"); err == nil {
		t.Fatalf("expected error for missing proxy host")
	}
}

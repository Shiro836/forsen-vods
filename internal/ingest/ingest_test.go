package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

// Compile-time assertion that *LiveRecorder implements chat.OffsetClock.
var _ chat.OffsetClock = (*LiveRecorder)(nil)

func TestRenderHLSPlaylist_EventAndVOD(t *testing.T) {
	idx := &mediautil.SegmentIndex{
		Version:         mediautil.SegmentIndexVersion,
		ArchiveID:       "550e8400-e29b-41d4-a716-446655440000",
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           1920,
		Height:          1080,
		FPS:             60.0,
		TotalDurationMS: 6150,
		Segments: []mediautil.SegmentEntry{
			{
				Seq:           0,
				Key:           "archives/550e8400-e29b-41d4-a716-446655440000/h264/seg_000000.ts",
				StartMS:       0,
				DurationMS:    2000,
				Bytes:         1200000,
				Discontinuity: false,
				PDT:           "2026-12-15T18:00:00Z",
			},
			{
				Seq:           1,
				Key:           "archives/550e8400-e29b-41d4-a716-446655440000/h264/seg_000001.ts",
				StartMS:       2000,
				DurationMS:    2150, // ceil(2.15) == 3
				Bytes:         1350000,
				Discontinuity: true,
				PDT:           "2026-12-15T18:00:10.500Z",
			},
			{
				Seq:           2,
				Key:           "", // verify fallback to seg_%06d.ts
				StartMS:       4150,
				DurationMS:    2000,
				Bytes:         1100000,
				Discontinuity: false,
				PDT:           "", // omit PDT tag when empty
			},
		},
	}

	t.Run("EVENT playlist while live", func(t *testing.T) {
		got := RenderHLSPlaylist(idx, false)
		want := strings.Join([]string{
			"#EXTM3U",
			"#EXT-X-VERSION:3",
			"#EXT-X-TARGETDURATION:3",
			"#EXT-X-MEDIA-SEQUENCE:0",
			"#EXT-X-PLAYLIST-TYPE:EVENT",
			"#EXT-X-PROGRAM-DATE-TIME:2026-12-15T18:00:00Z",
			"#EXTINF:2.000,",
			"seg_000000.ts",
			"#EXT-X-DISCONTINUITY",
			"#EXT-X-PROGRAM-DATE-TIME:2026-12-15T18:00:10.500Z",
			"#EXTINF:2.150,",
			"seg_000001.ts",
			"#EXTINF:2.000,",
			"seg_000002.ts",
			"",
		}, "\n")

		if got != want {
			t.Fatalf("EVENT playlist mismatch\ngot:\n%s\nwant:\n%s", got, want)
		}
		if strings.Contains(got, "#EXT-X-ENDLIST") {
			t.Fatalf("EVENT playlist must not contain #EXT-X-ENDLIST")
		}

		// Verify round-trip parseability with twitch.ParseMediaPlaylist.
		parsed, err := twitch.ParseMediaPlaylist(got, "https://vods.forsen.fun/media/archives/550e8400-e29b-41d4-a716-446655440000/h264/playlist.m3u8")
		if err != nil {
			t.Fatalf("ParseMediaPlaylist failed on EVENT output: %v", err)
		}
		if parsed.EndList {
			t.Fatalf("expected parsed.EndList=false")
		}
		if parsed.TargetDuration != 3 {
			t.Fatalf("expected TargetDuration=3, got %v", parsed.TargetDuration)
		}
		if len(parsed.Segments) != 3 {
			t.Fatalf("expected 3 segments, got %d", len(parsed.Segments))
		}
		if !parsed.Segments[1].Discontinuity {
			t.Fatalf("expected segment 1 to have Discontinuity=true")
		}
		if parsed.Segments[0].Discontinuity || parsed.Segments[2].Discontinuity {
			t.Fatalf("unexpected discontinuity on segment 0 or 2")
		}
		if parsed.Segments[0].ProgramDate.IsZero() || parsed.Segments[1].ProgramDate.IsZero() {
			t.Fatalf("expected parsed PDT timestamps on segments 0 and 1")
		}
		if !parsed.Segments[2].ProgramDate.IsZero() {
			t.Fatalf("expected zero PDT on segment 2")
		}
	})

	t.Run("VOD playlist when finalized", func(t *testing.T) {
		got := RenderHLSPlaylist(idx, true)
		if !strings.Contains(got, "#EXT-X-PLAYLIST-TYPE:VOD\n") {
			t.Fatalf("expected #EXT-X-PLAYLIST-TYPE:VOD in finalized playlist:\n%s", got)
		}
		if !strings.HasSuffix(got, "#EXT-X-ENDLIST\n") {
			t.Fatalf("expected trailing #EXT-X-ENDLIST in finalized playlist:\n%s", got)
		}

		parsed, err := twitch.ParseMediaPlaylist(got, "")
		if err != nil {
			t.Fatalf("ParseMediaPlaylist failed on VOD output: %v", err)
		}
		if !parsed.EndList {
			t.Fatalf("expected parsed.EndList=true")
		}
	})

	t.Run("empty index emits valid minimal playlist", func(t *testing.T) {
		got := RenderHLSPlaylist(&mediautil.SegmentIndex{}, false)
		if !strings.Contains(got, "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:1\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-PLAYLIST-TYPE:EVENT\n") {
			t.Fatalf("unexpected minimal playlist:\n%s", got)
		}
	})
}

func TestSegmentDeduper_PDTRefreshSequenceAndRingBuffer(t *testing.T) {
	t0 := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)

	t.Run("PDT deduplication across token/edge refresh with shifted sequence", func(t *testing.T) {
		d := NewSegmentDeduper(64)

		s1 := twitch.Segment{Seq: 100, URI: "https://edge1.ttvnw.net/v1/segment/a1.ts?sig=1", ProgramDate: t0}
		s2 := twitch.Segment{Seq: 101, URI: "https://edge1.ttvnw.net/v1/segment/a2.ts?sig=1", ProgramDate: t0.Add(2 * time.Second)}
		if d.IsDuplicate(s1) {
			t.Fatalf("s1 should not be duplicate")
		}
		d.MarkSeen(s1)
		if d.IsDuplicate(s2) {
			t.Fatalf("s2 should not be duplicate")
		}
		d.MarkSeen(s2)

		// Same session repeat must be deduplicated.
		if !d.IsDuplicate(s2) {
			t.Fatalf("s2 repeat should be duplicate")
		}

		// Simulate proactive token refresh switching to a different edge with reset media sequence and different URIs.
		d.OnPlaylistRefresh()

		overlapOld := twitch.Segment{Seq: 1, URI: "https://edge2.ttvnw.net/v1/segment/b1.ts?sig=2", ProgramDate: t0}
		overlapSame := twitch.Segment{Seq: 2, URI: "https://edge2.ttvnw.net/v1/segment/b2.ts?sig=2", ProgramDate: t0.Add(2 * time.Second)}
		fresh := twitch.Segment{Seq: 3, URI: "https://edge2.ttvnw.net/v1/segment/b3.ts?sig=2", ProgramDate: t0.Add(4 * time.Second)}

		if !d.IsDuplicate(overlapOld) {
			t.Fatalf("overlapOld (PDT <= maxPDT) should be deduplicated across refresh")
		}
		if !d.IsDuplicate(overlapSame) {
			t.Fatalf("overlapSame (PDT == maxPDT) should be deduplicated across refresh")
		}
		if d.IsDuplicate(fresh) {
			t.Fatalf("fresh segment after refresh should NOT be deduplicated even though Seq=3 < old Seq=101")
		}
		d.MarkSeen(fresh)

		// Now within new session, Seq=3 is again tracked.
		if !d.IsDuplicate(twitch.Segment{Seq: 3, URI: "https://edge2.ttvnw.net/v1/segment/other.ts", ProgramDate: t0.Add(6 * time.Second)}) {
			t.Fatalf("same-session Seq <= maxSeq should be deduplicated")
		}
	})

	t.Run("sequence continuity without PDT", func(t *testing.T) {
		d := NewSegmentDeduper(64)
		s10 := twitch.Segment{Seq: 10, URI: "chunk_10.ts"}
		s11 := twitch.Segment{Seq: 11, URI: "chunk_11.ts"}

		d.MarkSeen(s10)
		if !d.IsDuplicate(twitch.Segment{Seq: 10, URI: "different_name.ts"}) {
			t.Fatalf("expected same-session Seq<=10 to be deduplicated without PDT")
		}
		if !d.IsDuplicate(twitch.Segment{Seq: 9, URI: "older_seq.ts"}) {
			t.Fatalf("expected same-session Seq<10 to be deduplicated without PDT")
		}
		if d.IsDuplicate(s11) {
			t.Fatalf("expected Seq=11 to be accepted")
		}
		d.MarkSeen(s11)
	})

	t.Run("64-entry seen-URI ring buffer and query stripping", func(t *testing.T) {
		d := NewSegmentDeduper(64)

		// Fill exact 64 entries across refreshes (so sequence check doesn't mask ring behavior).
		for i := 0; i < 64; i++ {
			d.OnPlaylistRefresh()
			seg := twitch.Segment{
				Seq: int64(i),
				URI: fmt.Sprintf("https://edge1.ttvnw.net/v1/segment/seg_%03d.ts?token=abc%d", i, i),
			}
			if d.IsDuplicate(seg) {
				t.Fatalf("segment %d unexpectedly marked duplicate", i)
			}
			d.MarkSeen(seg)
		}

		// Entry 0 on a different edge host + different query string MUST still be detected as duplicate.
		d.OnPlaylistRefresh()
		dup0 := twitch.Segment{
			Seq: 999,
			URI: "https://edge9.ttvnw.net/v1/segment/seg_000.ts?token=rotated",
		}
		if !d.IsDuplicate(dup0) {
			t.Fatalf("expected seg_000.ts still in 64-entry ring buffer to be deduplicated")
		}

		// Adding entry 64 evicts entry 0 from the 64-entry ring buffer.
		seg64 := twitch.Segment{
			Seq: 64,
			URI: "https://edge1.ttvnw.net/v1/segment/seg_064.ts?token=xyz",
		}
		if d.IsDuplicate(seg64) {
			t.Fatalf("seg_064.ts should not be duplicate")
		}
		d.MarkSeen(seg64)

		d.OnPlaylistRefresh()
		if d.IsDuplicate(dup0) {
			t.Fatalf("expected seg_000.ts to have been evicted after 65th unique entry")
		}
		// Entry 1 must still be retained.
		dup1 := twitch.Segment{
			Seq: 1000,
			URI: "https://edge9.ttvnw.net/v1/segment/seg_001.ts?token=rotated",
		}
		if !d.IsDuplicate(dup1) {
			t.Fatalf("expected seg_001.ts to remain in 64-entry ring buffer")
		}
	})

	t.Run("Seed restores historical PDT on resume", func(t *testing.T) {
		d := NewSegmentDeduper(64)
		d.Seed(t0.Add(10*time.Second), []string{"https://edge/v1/segment/prev.ts?a=1"})

		if !d.IsDuplicate(twitch.Segment{Seq: 1, URI: "new.ts", ProgramDate: t0.Add(10 * time.Second)}) {
			t.Fatalf("expected segment at seeded PDT to be deduplicated")
		}
		if !d.IsDuplicate(twitch.Segment{Seq: 2, URI: "https://edge2/v1/segment/prev.ts?b=2", ProgramDate: t0.Add(12 * time.Second)}) {
			t.Fatalf("expected seeded URI to be deduplicated")
		}
		if d.IsDuplicate(twitch.Segment{Seq: 3, URI: "brand_new.ts", ProgramDate: t0.Add(12 * time.Second)}) {
			t.Fatalf("expected newer segment after seeded PDT to be accepted")
		}
	})
}

func TestMergeMutedSegments(t *testing.T) {
	helixMuted := []twitch.MutedRange{
		{OffsetMS: 60000, DurationMS: 30000}, // [60s, 90s)
		{OffsetMS: 120000, DurationMS: 10000}, // [120s, 130s)
		{OffsetMS: 5000, DurationMS: 0},       // zero duration ignored
	}

	// Build 11 segments of 10s each (0..110s), marking several as -muted.ts.
	playlistSegs := []twitch.Segment{
		{DurationMS: 10000, Muted: false}, // [0, 10s)
		{DurationMS: 10000, Muted: true},  // [10s, 20s) -muted.ts
		{DurationMS: 10000, Muted: true},  // [20s, 30s) -muted.ts (adjacent -> merges to [10s, 30s))
		{DurationMS: 10000, Muted: false}, // [30s, 40s)
		{DurationMS: 10000, Muted: false}, // [40s, 50s)
		{DurationMS: 10000, Muted: true},  // [50s, 60s) -muted.ts (touches Helix [60s, 90s)!)
		{DurationMS: 10000, Muted: false}, // [60s, 70s) (covered by Helix)
		{DurationMS: 10000, Muted: true},  // [70s, 80s) (inside Helix)
		{DurationMS: 10000, Muted: true},  // [80s, 90s) (inside Helix)
		{DurationMS: 10000, Muted: true},  // [90s, 100s) (extends Helix to [50s, 100s)!)
		{DurationMS: 10000, Muted: false}, // [100s, 110s)
	}

	got := mergeMutedSegments(helixMuted, playlistSegs)
	want := []db.MutedSegment{
		{OffsetMS: 10000, DurationMS: 20000},  // [10s, 30s)
		{OffsetMS: 50000, DurationMS: 50000},  // [50s, 100s)
		{OffsetMS: 120000, DurationMS: 10000}, // [120s, 130s)
	}

	if len(got) != len(want) {
		t.Fatalf("mergeMutedSegments len=%d, want %d: got=%+v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("merged[%d]=%+v, want %+v", i, got[i], want[i])
		}
	}

	// Verify overlapsMutedRange edge boundaries.
	if overlapsMutedRange(0, 10000, got) {
		t.Fatalf("[0, 10000) must not overlap [10000, 30000)")
	}
	if !overlapsMutedRange(10000, 20000, got) {
		t.Fatalf("[10000, 20000) must overlap [10000, 30000)")
	}
	if overlapsMutedRange(30000, 50000, got) {
		t.Fatalf("[30000, 50000) must not overlap")
	}
	if !overlapsMutedRange(60000, 70000, got) {
		t.Fatalf("[60000, 70000) must overlap [50000, 100000)")
	}

	// Verify empty input returns non-nil empty slice.
	empty := mergeMutedSegments(nil, nil)
	if empty == nil || len(empty) != 0 {
		t.Fatalf("expected non-nil empty slice, got %#v", empty)
	}
}

func TestDownloadSegmentWithRetry(t *testing.T) {
	t.Run("retries transient 503 and succeeds", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) < 2 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			w.Header().Set("Content-Type", "video/mp2t")
			_, _ = w.Write([]byte("ts-payload-bytes"))
		}))
		defer srv.Close()

		data, err := downloadSegmentWithRetry(context.Background(), srv.Client(), srv.URL+"/seg.ts", 1024, 3)
		if err != nil {
			t.Fatalf("expected retry success, got %v", err)
		}
		if string(data) != "ts-payload-bytes" {
			t.Fatalf("unexpected payload %q", string(data))
		}
		if calls.Load() != 2 {
			t.Fatalf("expected 2 attempts, got %d", calls.Load())
		}
	})

	t.Run("fails fast on 403 without burning retries", func(t *testing.T) {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusForbidden)
		}))
		defer srv.Close()

		_, err := downloadSegmentWithRetry(context.Background(), srv.Client(), srv.URL+"/seg.ts", 1024, 3)
		if err == nil {
			t.Fatalf("expected 403 error")
		}
		var statusErr *httpStatusError
		if !errors.As(err, &statusErr) || statusErr.StatusCode != http.StatusForbidden {
			t.Fatalf("expected httpStatusError 403, got %v", err)
		}
		if calls.Load() != 1 {
			t.Fatalf("expected fast-fail after 1 attempt, got %d", calls.Load())
		}
	})

	t.Run("enforces safety cap", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(make([]byte, 2048))
		}))
		defer srv.Close()

		_, err := downloadSegmentWithRetry(context.Background(), srv.Client(), srv.URL+"/huge.ts", 1024, 1)
		if err == nil || !strings.Contains(err.Error(), "safety cap") {
			t.Fatalf("expected safety cap error, got %v", err)
		}
	})
}

func TestLiveRecorderTokenRefreshLeadAndInFlightGrace(t *testing.T) {
	cfg := config.Defaults()
	cfg.TokenRefreshLeadSec = 120

	rec := &LiveRecorder{
		cfg:         cfg,
		tokenExpiry: time.Date(2026, 12, 15, 19, 0, 0, 0, time.UTC),
	}

	if rec.needsTokenRefresh(time.Date(2026, 12, 15, 18, 57, 59, 0, time.UTC)) {
		t.Fatalf("should not refresh more than 2m before expiry")
	}
	if !rec.needsTokenRefresh(time.Date(2026, 12, 15, 18, 58, 0, 0, time.UTC)) {
		t.Fatalf("should refresh at exactly 2m before expiry")
	}
	if !rec.needsTokenRefresh(time.Date(2026, 12, 15, 18, 59, 30, 0, time.UTC)) {
		t.Fatalf("should refresh within 2m of expiry")
	}

	// Verify inFlightSegmentContext survives parent cancel for the shutdown grace window.
	parent, cancelParent := context.WithCancel(context.Background())
	segCtx, cleanup := inFlightSegmentContext(parent, 5*time.Second, 150*time.Millisecond)
	defer cleanup()

	cancelParent()
	time.Sleep(30 * time.Millisecond)
	if segCtx.Err() != nil {
		t.Fatalf("expected in-flight segment context to remain alive during shutdown grace, got %v", segCtx.Err())
	}

	select {
	case <-segCtx.Done():
	case <-time.After(1 * time.Second):
		t.Fatalf("expected in-flight segment context to expire after shutdown grace")
	}
}

type fakeLiveStore struct {
	mu      sync.Mutex
	putErr  func(key string, call int) error
	calls   map[string]int
	objects map[string][]byte
}

func newFakeLiveStore(putErr func(key string, call int) error) *fakeLiveStore {
	return &fakeLiveStore{
		putErr:  putErr,
		calls:   make(map[string]int),
		objects: make(map[string][]byte),
	}
}

func (f *fakeLiveStore) Exists(_ context.Context, key string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.objects[key]
	return ok, nil
}

func (f *fakeLiveStore) GetSegmentIndex(_ context.Context, _ string) (*mediautil.SegmentIndex, error) {
	return nil, errors.New("not implemented")
}

func (f *fakeLiveStore) PutSegmentIndex(_ context.Context, _ string, _ *mediautil.SegmentIndex) error {
	return nil
}

func (f *fakeLiveStore) PutBytes(_ context.Context, key string, data []byte, _, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls[key]++
	if f.putErr != nil {
		if err := f.putErr(key, f.calls[key]); err != nil {
			return err
		}
	}
	f.objects[key] = append([]byte(nil), data...)
	return nil
}

func TestLiveRecorder_DiscontinuityAfterFailedSegment(t *testing.T) {
	t.Run("marks Discontinuity=true after skipped download failure", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "seg1.ts") {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			w.Header().Set("Content-Type", "video/mp2t")
			_, _ = w.Write([]byte("ts-bytes"))
		}))
		defer srv.Close()

		archiveID := uuid.New()
		rec := &LiveRecorder{
			cfg:        config.Defaults(),
			store:      newFakeLiveStore(nil),
			httpClient: srv.Client(),
			logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
			archive:    &db.Archive{ID: archiveID},
			segIdx:     &mediautil.SegmentIndex{ArchiveID: archiveID.String()},
			deduper:    NewSegmentDeduper(64),
		}

		t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
		pl := &twitch.MediaPlaylist{
			Segments: []twitch.Segment{
				{Seq: 1, URI: "seg0.ts", URL: srv.URL + "/seg0.ts", DurationMS: 2000, ProgramDate: t0},
				{Seq: 2, URI: "seg1.ts", URL: srv.URL + "/seg1.ts", DurationMS: 2000, ProgramDate: t0.Add(2 * time.Second)},
				{Seq: 3, URI: "seg2.ts", URL: srv.URL + "/seg2.ts", DurationMS: 2000, ProgramDate: t0.Add(4 * time.Second)},
			},
		}

		committed := rec.ingestPlaylistSegments(context.Background(), pl)
		if committed != 2 {
			t.Fatalf("committed = %d, want 2", committed)
		}
		if len(rec.segIdx.Segments) != 2 {
			t.Fatalf("len(Segments) = %d, want 2", len(rec.segIdx.Segments))
		}
		if rec.segIdx.Segments[0].Discontinuity {
			t.Errorf("seg 0 should have Discontinuity=false")
		}
		if !rec.segIdx.Segments[1].Discontinuity {
			t.Errorf("seg after failed download MUST have Discontinuity=true")
		}
	})

	t.Run("marks Discontinuity=true after skipped upload failure", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "video/mp2t")
			_, _ = w.Write([]byte("ts-bytes-" + r.URL.Path))
		}))
		defer srv.Close()

		archiveID := uuid.New()
		failSecond := true
		store := newFakeLiveStore(func(key string, _ int) error {
			// Fail all retry attempts for the second upload (seq 1).
			if failSecond && strings.HasSuffix(key, "seg_000001.ts") {
				return errors.New("simulated minio error")
			}
			return nil
		})

		rec := &LiveRecorder{
			cfg:        config.Defaults(),
			store:      store,
			httpClient: srv.Client(),
			logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
			archive:    &db.Archive{ID: archiveID},
			segIdx:     &mediautil.SegmentIndex{ArchiveID: archiveID.String()},
			deduper:    NewSegmentDeduper(64),
		}

		t0 := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
		// First poll: seg0 succeeds (seq 0), seg1 fails upload (seq 1 never committed).
		pl1 := &twitch.MediaPlaylist{
			Segments: []twitch.Segment{
				{Seq: 1, URI: "seg0.ts", URL: srv.URL + "/seg0.ts", DurationMS: 2000, ProgramDate: t0},
				{Seq: 2, URI: "seg1.ts", URL: srv.URL + "/seg1.ts", DurationMS: 2000, ProgramDate: t0.Add(2 * time.Second)},
			},
		}
		if got := rec.ingestPlaylistSegments(context.Background(), pl1); got != 1 {
			t.Fatalf("first poll committed = %d, want 1", got)
		}

		// MinIO recovers; next playlist delivers seg2 (seq 3).
		failSecond = false
		pl2 := &twitch.MediaPlaylist{
			Segments: []twitch.Segment{
				{Seq: 3, URI: "seg2.ts", URL: srv.URL + "/seg2.ts", DurationMS: 2000, ProgramDate: t0.Add(4 * time.Second)},
			},
		}
		if got := rec.ingestPlaylistSegments(context.Background(), pl2); got != 1 {
			t.Fatalf("second poll committed = %d, want 1", got)
		}
		if len(rec.segIdx.Segments) != 2 {
			t.Fatalf("len(Segments) = %d, want 2", len(rec.segIdx.Segments))
		}
		if !rec.segIdx.Segments[1].Discontinuity {
			t.Errorf("seg after failed upload MUST have Discontinuity=true")
		}
	})
}

func TestLiveRecorder_CurrentOffsetMS_SmoothMonotonicInterpolation(t *testing.T) {
	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	advance := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	rec := &LiveRecorder{
		nowFn: func() time.Time {
			clockMu.Lock()
			defer clockMu.Unlock()
			return curTime
		},
	}

	// Before any segment commits, CurrentOffsetMS stays exact at 0 without drifting.
	rec.resetOffsetClock(0)
	advance(3 * time.Second)
	if got := rec.CurrentOffsetMS(); got != 0 {
		t.Fatalf("before first segment commit: CurrentOffsetMS=%d, want 0", got)
	}

	// Commit segment 0 (2000ms) -> smooth millisecond interpolation begins.
	rec.advanceOffsetClock(2000)
	if got := rec.CurrentOffsetMS(); got != 2000 {
		t.Fatalf("at commit: CurrentOffsetMS=%d, want 2000", got)
	}

	advance(450 * time.Millisecond)
	if got := rec.CurrentOffsetMS(); got != 2450 {
		t.Fatalf("at +450ms: CurrentOffsetMS=%d, want 2450", got)
	}
	if exact := rec.recordedMS.Load(); exact != 2000 {
		t.Fatalf("recordedMS must stay exact at 2000, got %d", exact)
	}

	// Simulate slow network poll (2400ms since last commit) -> offset reaches 4400ms.
	advance(1950 * time.Millisecond)
	if got := rec.CurrentOffsetMS(); got != 4400 {
		t.Fatalf("at +2400ms: CurrentOffsetMS=%d, want 4400", got)
	}

	// Segment 1 (2000ms) commits at +2500ms -> recordedMS steps to 4000,
	// but CurrentOffsetMS MUST NOT go backwards from 4400!
	advance(100 * time.Millisecond)
	rec.advanceOffsetClock(4000)
	if got := rec.CurrentOffsetMS(); got != 4400 {
		t.Fatalf("immediately after step: CurrentOffsetMS=%d, want 4400 (monotonic)", got)
	}
	if exact := rec.recordedMS.Load(); exact != 4000 {
		t.Fatalf("recordedMS must stay exact at 4000, got %d", exact)
	}

	// Once wall clock catches up (+600ms -> 4600), offset resumes smooth forward progress.
	advance(600 * time.Millisecond)
	if got := rec.CurrentOffsetMS(); got != 4600 {
		t.Fatalf("after catch-up +600ms: CurrentOffsetMS=%d, want 4600", got)
	}

	// Long stall (30s) must clamp interpolation at maxOffsetInterpolationMS (6000ms).
	advance(30 * time.Second)
	if got := rec.CurrentOffsetMS(); got != 4000+maxOffsetInterpolationMS {
		t.Fatalf("during 30s stall: CurrentOffsetMS=%d, want %d", got, 4000+maxOffsetInterpolationMS)
	}
	if exact := rec.recordedMS.Load(); exact != 4000 {
		t.Fatalf("recordedMS must still be exact at 4000, got %d", exact)
	}

	// Concurrent -race monotonicity verification.
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var prev int64
			for i := 0; i < 200; i++ {
				cur := rec.CurrentOffsetMS()
				if cur < prev {
					t.Errorf("concurrent CurrentOffsetMS went backwards: %d -> %d", prev, cur)
					return
				}
				prev = cur
			}
		}()
	}
	for step := 1; step <= 10; step++ {
		advance(250 * time.Millisecond)
		rec.advanceOffsetClock(4000 + int64(step)*2000)
	}
	wg.Wait()
}

package web

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/metrics"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

func setupVODDownloadFixtures(t *testing.T) (*Server, *fakeDB, *fakeStore, uuid.UUID, uuid.UUID, uuid.UUID) {
	t.Helper()

	av1ID := uuid.MustParse("550e8400-e29b-41d4-a716-446655440010")
	tsID := uuid.MustParse("550e8400-e29b-41d4-a716-446655440011")
	liveID := uuid.MustParse("550e8400-e29b-41d4-a716-446655440012")
	started := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)

	initBytes := []byte("INIT_HEADER_0123")    // 16 bytes [0..15]
	seg0Bytes := []byte("SEG0_PAYLOAD_ABCDEF") // 19 bytes [16..34]
	seg1Bytes := []byte("SEG1_TAIL_WXYZ!")     // 15 bytes [35..49]
	// Total fMP4 size = 50 bytes

	ts0Bytes := []byte("TS_PACKET_0001") // 14 bytes
	ts1Bytes := []byte("TS_PACKET_0002") // 14 bytes

	av1IndexKey := "archives/" + av1ID.String() + "/av1/segments.json"
	av1InitKey := "archives/" + av1ID.String() + "/av1/init.mp4"
	av1Seg0Key := "archives/" + av1ID.String() + "/av1/seg_000000.m4s"
	av1Seg1Key := "archives/" + av1ID.String() + "/av1/seg_000001.m4s"

	tsIndexKey := "archives/" + tsID.String() + "/h264/segments.json"
	tsSeg0Key := "archives/" + tsID.String() + "/h264/seg_000000.ts"
	tsSeg1Key := "archives/" + tsID.String() + "/h264/seg_000001.ts"

	av1IdxJSON, err := mediautil.MarshalSegmentIndex(&mediautil.SegmentIndex{
		Version:         mediautil.SegmentIndexVersion,
		ArchiveID:       av1ID.String(),
		Codec:           db.CodecAV1,
		Container:       "fmp4",
		Width:           1920,
		Height:          1080,
		FPS:             60,
		InitKey:         av1InitKey,
		TotalDurationMS: 8000,
		Segments: []mediautil.SegmentEntry{
			{Seq: 0, Key: av1Seg0Key, StartMS: 0, DurationMS: 4000, Bytes: int64(len(seg0Bytes))},
			{Seq: 1, Key: av1Seg1Key, StartMS: 4000, DurationMS: 4000, Bytes: int64(len(seg1Bytes))},
		},
	})
	if err != nil {
		t.Fatalf("MarshalSegmentIndex av1: %v", err)
	}

	tsIdxJSON, err := mediautil.MarshalSegmentIndex(&mediautil.SegmentIndex{
		Version:         mediautil.SegmentIndexVersion,
		ArchiveID:       tsID.String(),
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           1920,
		Height:          1080,
		FPS:             60,
		TotalDurationMS: 4000,
		Segments: []mediautil.SegmentEntry{
			{Seq: 0, Key: tsSeg0Key, StartMS: 0, DurationMS: 2000, Bytes: int64(len(ts0Bytes))},
			{Seq: 1, Key: tsSeg1Key, StartMS: 2000, DurationMS: 2000, Bytes: int64(len(ts1Bytes))},
		},
	})
	if err != nil {
		t.Fatalf("MarshalSegmentIndex ts: %v", err)
	}

	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			av1ID: {
				ID:              av1ID,
				Source:          db.SourceLive,
				Status:          db.StatusReady,
				ActiveCodec:     db.CodecAV1,
				Title:           "AV1 Ready VOD",
				Width:           1920,
				Height:          1080,
				FPS:             60,
				StartedAt:       started,
				DurationMS:      8000,
				SegmentIndexKey: av1IndexKey,
			},
			tsID: {
				ID:              tsID,
				Source:          db.SourceLive,
				Status:          db.StatusRecorded,
				ActiveCodec:     db.CodecH264,
				Title:           "H264 Recorded VOD",
				Width:           1920,
				Height:          1080,
				FPS:             60,
				StartedAt:       started,
				DurationMS:      4000,
				SegmentIndexKey: tsIndexKey,
			},
			liveID: {
				ID:              liveID,
				Source:          db.SourceLive,
				Status:          db.StatusRecording,
				ActiveCodec:     db.CodecH264,
				Title:           "Currently Live Stream",
				Width:           1920,
				Height:          1080,
				FPS:             60,
				StartedAt:       started,
				DurationMS:      120000,
				SegmentIndexKey: tsIndexKey,
			},
		},
	}

	fstore := &fakeStore{
		objects: map[string][]byte{
			av1IndexKey: av1IdxJSON,
			av1InitKey:  initBytes,
			av1Seg0Key:  seg0Bytes,
			av1Seg1Key:  seg1Bytes,
			tsIndexKey:  tsIdxJSON,
			tsSeg0Key:   ts0Bytes,
			tsSeg1Key:   ts1Bytes,
		},
	}

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	cfg.TwitchChannelLogin = "forsen"

	srv := newTestServer(t, cfg, fdb, fstore, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})
	return srv, fdb, fstore, av1ID, tsID, liveID
}

func TestVODDownloadFMP4FullAndHeaders(t *testing.T) {
	srv, fdb, fstore, av1ID, _, _ := setupVODDownloadFixtures(t)
	viewerCookie := mustSessionCookie(t, srv, "viewer1")

	req := httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil)
	req.AddCookie(viewerCookie)
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod/{id}/download status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}

	wantBody := append(append([]byte("INIT_HEADER_0123"), []byte("SEG0_PAYLOAD_ABCDEF")...), []byte("SEG1_TAIL_WXYZ!")...)
	if !bytes.Equal(rec.Body.Bytes(), wantBody) {
		t.Fatalf("body mismatch: got %q (%d bytes), want %q (%d bytes)", rec.Body.String(), rec.Body.Len(), string(wantBody), len(wantBody))
	}

	if got := rec.Header().Get("Content-Type"); got != "video/mp4" {
		t.Errorf("Content-Type = %q, want %q", got, "video/mp4")
	}
	if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(wantBody)) {
		t.Errorf("Content-Length = %q, want %d", got, len(wantBody))
	}
	if got := rec.Header().Get("Accept-Ranges"); got != "bytes" {
		t.Errorf("Accept-Ranges = %q, want %q", got, "bytes")
	}
	wantDisp := `attachment; filename="forsen_2026-12-15_full_av1.mp4"`
	if got := rec.Header().Get("Content-Disposition"); got != wantDisp {
		t.Errorf("Content-Disposition = %q, want %q", got, wantDisp)
	}
	if got := rec.Header().Get("Cache-Control"); got != "private, no-store" {
		t.Errorf("Cache-Control = %q, want %q", got, "private, no-store")
	}
	if got := rec.Header().Get("X-Accel-Buffering"); got != "no" {
		t.Errorf("X-Accel-Buffering = %q, want %q", got, "no")
	}

	// Public hot-path: zero DB role queries even when session cookie is present.
	fdb.mu.Lock()
	rc := fdb.roleCalls
	fdb.mu.Unlock()
	if rc != 0 {
		t.Errorf("GetUserRoles calls = %d, want 0", rc)
	}

	// Verify streaming opens at most 1 reader at a time and closes every reader cleanly.
	fstore.mu.Lock()
	openReaders := fstore.openReaders
	maxOpen := fstore.maxOpenReaders
	fstore.mu.Unlock()
	if openReaders != 0 {
		t.Errorf("leaked open readers = %d, want 0", openReaders)
	}
	if maxOpen != 1 {
		t.Errorf("max concurrent open readers = %d, want 1", maxOpen)
	}
}

func TestVODDownloadMPEGTS(t *testing.T) {
	srv, _, _, _, tsID, _ := setupVODDownloadFixtures(t)

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+tsID.String()+"/download", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("GET mpegts status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}

	wantBody := "TS_PACKET_0001TS_PACKET_0002"
	if rec.Body.String() != wantBody {
		t.Fatalf("body = %q, want %q", rec.Body.String(), wantBody)
	}
	if got := rec.Header().Get("Content-Type"); got != "video/mp2t" {
		t.Errorf("Content-Type = %q, want %q", got, "video/mp2t")
	}
	wantDisp := `attachment; filename="forsen_2026-12-15_full_h264.ts"`
	if got := rec.Header().Get("Content-Disposition"); got != wantDisp {
		t.Errorf("Content-Disposition = %q, want %q", got, wantDisp)
	}
	if got := rec.Header().Get("Content-Length"); got != strconv.Itoa(len(wantBody)) {
		t.Errorf("Content-Length = %q, want %d", got, len(wantBody))
	}
}

func TestVODDownloadHEAD(t *testing.T) {
	srv, _, fstore, av1ID, _, _ := setupVODDownloadFixtures(t)

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/vod/"+av1ID.String()+"/download", nil))

	if rec.Code != http.StatusOK {
		t.Fatalf("HEAD status = %d, want 200", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("HEAD body len = %d, want 0", rec.Body.Len())
	}
	if got := rec.Header().Get("Content-Length"); got != "50" {
		t.Errorf("HEAD Content-Length = %q, want %q", got, "50")
	}
	if got := rec.Header().Get("Accept-Ranges"); got != "bytes" {
		t.Errorf("HEAD Accept-Ranges = %q, want %q", got, "bytes")
	}
	fstore.mu.Lock()
	streamCalls := len(fstore.getStreamCalls)
	fstore.mu.Unlock()
	if streamCalls != 0 {
		t.Errorf("HEAD triggered %d GetStream calls, want 0", streamCalls)
	}
}

func TestVODDownloadRanges(t *testing.T) {
	srv, _, fstore, av1ID, _, _ := setupVODDownloadFixtures(t)
	fullData := "INIT_HEADER_0123SEG0_PAYLOAD_ABCDEFSEG1_TAIL_WXYZ!" // 50 bytes

	t.Run("cross 3 object boundaries (mid-init to mid-seg1)", func(t *testing.T) {
		fstore.mu.Lock()
		fstore.getStreamCalls = nil
		fstore.mu.Unlock()

		req := httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil)
		req.Header.Set("Range", "bytes=10-40")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusPartialContent {
			t.Fatalf("status = %d, want 206 (body: %s)", rec.Code, rec.Body.String())
		}
		wantSlice := fullData[10:41]
		if rec.Body.String() != wantSlice {
			t.Fatalf("body = %q, want %q", rec.Body.String(), wantSlice)
		}
		if got := rec.Header().Get("Content-Range"); got != "bytes 10-40/50" {
			t.Errorf("Content-Range = %q, want %q", got, "bytes 10-40/50")
		}
		if got := rec.Header().Get("Content-Length"); got != "31" {
			t.Errorf("Content-Length = %q, want %q", got, "31")
		}
		fstore.mu.Lock()
		calls := append([]string(nil), fstore.getStreamCalls...)
		fstore.mu.Unlock()
		if len(calls) != 3 {
			t.Errorf("GetStream calls = %v (len %d), want 3", calls, len(calls))
		}
	})

	t.Run("suffix range opens only final segment", func(t *testing.T) {
		fstore.mu.Lock()
		fstore.getStreamCalls = nil
		fstore.mu.Unlock()

		req := httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil)
		req.Header.Set("Range", "bytes=-5")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusPartialContent {
			t.Fatalf("status = %d, want 206", rec.Code)
		}
		if rec.Body.String() != "WXYZ!" {
			t.Fatalf("body = %q, want %q", rec.Body.String(), "WXYZ!")
		}
		if got := rec.Header().Get("Content-Range"); got != "bytes 45-49/50" {
			t.Errorf("Content-Range = %q, want %q", got, "bytes 45-49/50")
		}
		if got := rec.Header().Get("Content-Length"); got != "5" {
			t.Errorf("Content-Length = %q, want %q", got, "5")
		}
		fstore.mu.Lock()
		calls := append([]string(nil), fstore.getStreamCalls...)
		fstore.mu.Unlock()
		if len(calls) != 1 || !strings.HasSuffix(calls[0], "seg_000001.m4s") {
			t.Errorf("suffix range GetStream calls = %v, want only seg_000001.m4s", calls)
		}
	})

	t.Run("open-ended range skips init", func(t *testing.T) {
		fstore.mu.Lock()
		fstore.getStreamCalls = nil
		fstore.mu.Unlock()

		req := httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil)
		req.Header.Set("Range", "bytes=20-")
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)

		if rec.Code != http.StatusPartialContent {
			t.Fatalf("status = %d, want 206", rec.Code)
		}
		if rec.Body.String() != fullData[20:] {
			t.Fatalf("body = %q, want %q", rec.Body.String(), fullData[20:])
		}
		if got := rec.Header().Get("Content-Range"); got != "bytes 20-49/50" {
			t.Errorf("Content-Range = %q, want %q", got, "bytes 20-49/50")
		}
		fstore.mu.Lock()
		calls := append([]string(nil), fstore.getStreamCalls...)
		fstore.mu.Unlock()
		if len(calls) != 2 {
			t.Errorf("open-ended range GetStream calls = %v (len %d), want 2", calls, len(calls))
		}
	})

	t.Run("unsatisfiable and invalid ranges return 416", func(t *testing.T) {
		badRanges := []string{
			"bytes=50-55",
			"bytes=100-",
			"bytes=20-10",
			"bytes=-0",
			"bytes=0-1,2-3",
			"items=0-5",
			"bytes=abc-def",
		}
		for _, hdr := range badRanges {
			req := httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil)
			req.Header.Set("Range", hdr)
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)

			if rec.Code != http.StatusRequestedRangeNotSatisfiable {
				t.Errorf("Range %q status = %d, want 416", hdr, rec.Code)
			}
			if got := rec.Header().Get("Content-Range"); got != "bytes */50" {
				t.Errorf("Range %q Content-Range = %q, want %q", hdr, got, "bytes */50")
			}
		}
	})
}

func TestVODDownloadLiveConflictAndMissingStates(t *testing.T) {
	srv, fdb, _, _, _, liveID := setupVODDownloadFixtures(t)

	// Recording archive -> 409 Conflict
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+liveID.String()+"/download", nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("live archive download status = %d, want 409", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "still live") {
		t.Errorf("live archive 409 body = %q, want mention of still live", rec.Body.String())
	}

	// Unindexed archive -> 404 Not Found
	unindexedID := uuid.New()
	fdb.archives[unindexedID] = &db.Archive{
		ID:          unindexedID,
		Status:      db.StatusRecorded,
		ActiveCodec: db.CodecH264,
		Title:       "Unindexed",
	}
	rec2 := httptest.NewRecorder()
	srv.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/vod/"+unindexedID.String()+"/download", nil))
	if rec2.Code != http.StatusNotFound {
		t.Fatalf("unindexed archive download status = %d, want 404", rec2.Code)
	}

	// Unknown archive -> 404 Not Found
	rec3 := httptest.NewRecorder()
	srv.ServeHTTP(rec3, httptest.NewRequest(http.MethodGet, "/vod/"+uuid.New().String()+"/download", nil))
	if rec3.Code != http.StatusNotFound {
		t.Fatalf("missing archive download status = %d, want 404", rec3.Code)
	}
}

func TestVODDownloadConcurrencySemaphoreCap(t *testing.T) {
	srv, _, _, av1ID, _, _ := setupVODDownloadFixtures(t)

	// Fill all semaphore slots.
	for range cap(srv.fullVODSem) {
		srv.fullVODSem <- struct{}{}
	}
	defer func() {
		for len(srv.fullVODSem) > 0 {
			<-srv.fullVODSem
		}
	}()

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("saturated semaphore status = %d, want 429", rec.Code)
	}
	if got := rec.Header().Get("Retry-After"); got != "10" {
		t.Errorf("Retry-After = %q, want %q", got, "10")
	}
}

func TestClipDownloadUsesNoCachePrefix(t *testing.T) {
	archID, clipReadyID, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.NginxAccelCachePrefix = "/_minio_cache"
	cfg.NginxAccelNoCachePrefix = "/_minio_nocache"

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})

	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/clips/"+clipReadyID.String()+"/download", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /clips/{id}/download status = %d, want 200", rec.Code)
	}
	accel := rec.Header().Get("X-Accel-Redirect")
	wantPrefix := "/_minio_nocache/forsen-vods/archives/" + archID.String() + "/clips/" + clipReadyID.String() + ".mp4"
	if !strings.HasPrefix(accel, wantPrefix) {
		t.Errorf("X-Accel-Redirect = %q, want prefix %q", accel, wantPrefix)
	}
	if got := rec.Header().Get("Cache-Control"); got != "public, max-age=86400, immutable" {
		t.Errorf("Cache-Control = %q, want %q", got, "public, max-age=86400, immutable")
	}
}

func TestVODPageRendersDownloadButtonAndFullVODRangeButton(t *testing.T) {
	srv, _, _, av1ID, tsID, liveID := setupVODDownloadFixtures(t)

	// AV1 Ready VOD renders Download Full VOD (AV1 MP4) and #btn-full-vod-range
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String(), nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod/{av1ID} status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		`href="/vod/` + av1ID.String() + `/download"`,
		`Download Full VOD (AV1 MP4)`,
		`id="btn-full-vod-range"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("AV1 VOD page missing %q", want)
		}
	}

	// H.264 Recorded VOD header partial renders Download Full VOD (H.264 TS)
	recTS := httptest.NewRecorder()
	srv.ServeHTTP(recTS, httptest.NewRequest(http.MethodGet, "/vod/"+tsID.String()+"/partials/header", nil))
	if recTS.Code != http.StatusOK {
		t.Fatalf("GET /vod/{tsID}/partials/header status = %d, want 200", recTS.Code)
	}
	if !strings.Contains(recTS.Body.String(), "Download Full VOD (H.264 TS)") {
		t.Errorf("H.264 VOD header partial missing %q", "Download Full VOD (H.264 TS)")
	}

	// Live recording VOD omits Download Full VOD link
	recLive := httptest.NewRecorder()
	srv.ServeHTTP(recLive, httptest.NewRequest(http.MethodGet, "/vod/"+liveID.String()+"/partials/header", nil))
	if recLive.Code != http.StatusOK {
		t.Fatalf("GET /vod/{liveID}/partials/header status = %d, want 200", recLive.Code)
	}
	if strings.Contains(recLive.Body.String(), "/download") {
		t.Errorf("live recording VOD header should not render download link")
	}
}

func promMetricVal(t *testing.T, m prometheus.Metric) float64 {
	t.Helper()
	var pb dto.Metric
	if err := m.Write(&pb); err != nil {
		t.Fatalf("write metric: %v", err)
	}
	if pb.Counter != nil {
		return pb.Counter.GetValue()
	}
	if pb.Gauge != nil {
		return pb.Gauge.GetValue()
	}
	t.Fatalf("unexpected metric type: %s", pb.String())
	return 0
}

func TestDownloadAndWatchedSegmentMetrics(t *testing.T) {
	srv, fdb, _, av1ID, _, _ := setupVODDownloadFixtures(t)
	clipID := uuid.MustParse("550e8400-e29b-41d4-a716-446655440099")
	if fdb.clips == nil {
		fdb.clips = make(map[uuid.UUID]*db.Clip)
	}
	fdb.clips[clipID] = &db.Clip{
		ID:            clipID,
		ArchiveID:     av1ID,
		StartMS:       0,
		EndMS:         8000,
		Format:        db.ClipModeH264,
		Status:        db.ClipReady,
		FilePath:      "archives/" + av1ID.String() + "/clips/" + clipID.String() + ".mp4",
		FileSizeBytes: 123456,
	}

	beforeSeg := promMetricVal(t, metrics.MediaRequestsTotal.WithLabelValues("segment", "av1", "cached"))
	beforeDLCount := promMetricVal(t, metrics.VODDownloadsTotal.WithLabelValues("av1", "full", "completed"))
	beforeDLBytes := promMetricVal(t, metrics.VODDownloadBytesTotal.WithLabelValues("av1"))
	beforeClipDL := promMetricVal(t, metrics.ClipDownloadsTotal.WithLabelValues("h264"))
	beforeClipBytes := promMetricVal(t, metrics.ClipDownloadBytesTotal.WithLabelValues("h264"))
	beforeViews := promMetricVal(t, metrics.VODPageViewsTotal.WithLabelValues("av1"))

	// 1. Watch page view (GET increments; HEAD must not)
	recHead := httptest.NewRecorder()
	srv.ServeHTTP(recHead, httptest.NewRequest(http.MethodHead, "/vod/"+av1ID.String(), nil))
	if recHead.Code != http.StatusOK {
		t.Fatalf("HEAD /vod status = %d, want 200", recHead.Code)
	}
	if got := promMetricVal(t, metrics.VODPageViewsTotal.WithLabelValues("av1")); got != beforeViews {
		t.Errorf("HEAD /vod incremented VODPageViewsTotal(av1) to %v, want %v", got, beforeViews)
	}
	if got := fdb.siteCounters[db.SiteCounterVODViews]; got != 0 {
		t.Errorf("HEAD /vod incremented site counter vod_views to %d, want 0", got)
	}

	recView := httptest.NewRecorder()
	srv.ServeHTTP(recView, httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String(), nil))
	if recView.Code != http.StatusOK {
		t.Fatalf("GET /vod status = %d, want 200", recView.Code)
	}
	if got := promMetricVal(t, metrics.VODPageViewsTotal.WithLabelValues("av1")); got != beforeViews+1 {
		t.Errorf("VODPageViewsTotal(av1) = %v, want %v", got, beforeViews+1)
	}
	if got := fdb.siteCounters[db.SiteCounterVODViews]; got != 1 {
		t.Errorf("site counter vod_views = %d, want 1", got)
	}

	// 2. Watched AV1 segment via /media/* buffers 4s of real watch time and flushes to site_counters
	recSeg := httptest.NewRecorder()
	srv.ServeHTTP(recSeg, httptest.NewRequest(http.MethodGet, "/media/archives/"+av1ID.String()+"/av1/seg_000000.m4s", nil))
	if recSeg.Code != http.StatusOK {
		t.Fatalf("GET /media segment status = %d, want 200", recSeg.Code)
	}
	if got := promMetricVal(t, metrics.MediaRequestsTotal.WithLabelValues("segment", "av1", "cached")); got != beforeSeg+1 {
		t.Errorf("MediaRequestsTotal(segment,av1,cached) = %v, want %v", got, beforeSeg+1)
	}
	srv.FlushPendingCounters(context.Background())
	if got := fdb.siteCounters[db.SiteCounterWatchedSeconds]; got != 4 {
		t.Errorf("site counter watched_seconds = %d, want 4", got)
	}

	// 3. Full VOD download streams 50 bytes and increments persistent site_counters
	recDL := httptest.NewRecorder()
	srv.ServeHTTP(recDL, httptest.NewRequest(http.MethodGet, "/vod/"+av1ID.String()+"/download", nil))
	if recDL.Code != http.StatusOK {
		t.Fatalf("GET /vod/{id}/download status = %d, want 200", recDL.Code)
	}
	if got := promMetricVal(t, metrics.VODDownloadsTotal.WithLabelValues("av1", "full", "completed")); got != beforeDLCount+1 {
		t.Errorf("VODDownloadsTotal(av1,full,completed) = %v, want %v", got, beforeDLCount+1)
	}
	if got := promMetricVal(t, metrics.VODDownloadBytesTotal.WithLabelValues("av1")); got != beforeDLBytes+50 {
		t.Errorf("VODDownloadBytesTotal(av1) = %v, want %v", got, beforeDLBytes+50)
	}
	if got := fdb.siteCounters[db.SiteCounterVODDownloadsCompleted]; got != 1 {
		t.Errorf("site counter vod_downloads_completed = %d, want 1", got)
	}
	if got := fdb.siteCounters[db.SiteCounterVODDownloadBytes]; got != 50 {
		t.Errorf("site counter vod_download_bytes = %d, want 50", got)
	}

	// 4. Clip download redirect records count, stored byte size, and persistent site_counters
	recClip := httptest.NewRecorder()
	srv.ServeHTTP(recClip, httptest.NewRequest(http.MethodGet, "/clips/"+clipID.String()+"/download", nil))
	if recClip.Code != http.StatusOK {
		t.Fatalf("GET /clips/{id}/download status = %d, want 200", recClip.Code)
	}
	if got := promMetricVal(t, metrics.ClipDownloadsTotal.WithLabelValues("h264")); got != beforeClipDL+1 {
		t.Errorf("ClipDownloadsTotal(h264) = %v, want %v", got, beforeClipDL+1)
	}
	if got := promMetricVal(t, metrics.ClipDownloadBytesTotal.WithLabelValues("h264")); got != beforeClipBytes+123456 {
		t.Errorf("ClipDownloadBytesTotal(h264) = %v, want %v", got, beforeClipBytes+123456)
	}
	if got := fdb.siteCounters[db.SiteCounterClipDownloads]; got != 1 {
		t.Errorf("site counter clip_downloads = %d, want 1", got)
	}
	if got := fdb.siteCounters[db.SiteCounterClipDownloadBytes]; got != 123456 {
		t.Errorf("site counter clip_download_bytes = %d, want 123456", got)
	}
}

func TestSSEConnLimiterTracksUniqueOnlineVisitorsAndTabs(t *testing.T) {
	lim := newSSEConnLimiter(10, 4, 4)

	relT1, ok := lim.Acquire("twitch-1", "")
	if !ok {
		t.Fatal("first twitch tab rejected")
	}
	relT2, ok := lim.Acquire("twitch-1", "")
	if !ok {
		t.Fatal("second tab for same twitch user rejected")
	}
	relG1, ok := lim.Acquire("", "203.0.113.10")
	if !ok {
		t.Fatal("guest 1 rejected")
	}
	relG2, ok := lim.Acquire("", "203.0.113.10")
	if !ok {
		t.Fatal("second tab for guest 1 rejected")
	}
	relG3, ok := lim.Acquire("", "203.0.113.11")
	if !ok {
		t.Fatal("guest 2 rejected")
	}

	// 1 unique Twitch user (2 tabs), 2 unique guests (3 tabs), 5 total open tabs.
	if got := promMetricVal(t, metrics.OnlineVisitors.WithLabelValues("twitch")); got != 1 {
		t.Errorf("OnlineVisitors(twitch) = %v, want 1", got)
	}
	if got := promMetricVal(t, metrics.OnlineVisitors.WithLabelValues("guest")); got != 2 {
		t.Errorf("OnlineVisitors(guest) = %v, want 2", got)
	}
	if got := promMetricVal(t, metrics.SSEActiveConnections); got != 5 {
		t.Errorf("SSEActiveConnections = %v, want 5", got)
	}

	// Closing 1 tab of twitch-1 keeps unique twitch visitors at 1.
	relT1()
	if got := promMetricVal(t, metrics.OnlineVisitors.WithLabelValues("twitch")); got != 1 {
		t.Errorf("OnlineVisitors(twitch) after closing 1 of 2 tabs = %v, want 1", got)
	}
	if got := promMetricVal(t, metrics.SSEActiveConnections); got != 4 {
		t.Errorf("SSEActiveConnections = %v, want 4", got)
	}

	relT2()
	relG1()
	relG2()
	relG3()

	if got := promMetricVal(t, metrics.OnlineVisitors.WithLabelValues("twitch")); got != 0 {
		t.Errorf("OnlineVisitors(twitch) after release = %v, want 0", got)
	}
	if got := promMetricVal(t, metrics.OnlineVisitors.WithLabelValues("guest")); got != 0 {
		t.Errorf("OnlineVisitors(guest) after release = %v, want 0", got)
	}
	if got := promMetricVal(t, metrics.SSEActiveConnections); got != 0 {
		t.Errorf("SSEActiveConnections after release = %v, want 0", got)
	}
}

func TestTouchUserLastSeenIsThrottled(t *testing.T) {
	srv, fdb, _, _, _, _ := setupVODDownloadFixtures(t)
	cookie := mustSessionCookie(t, srv, "forsenbaj")

	for range 3 {
		req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
		req.AddCookie(cookie)
		rec := httptest.NewRecorder()
		srv.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
		}
	}

	fdb.mu.Lock()
	var totalTouches int
	for _, n := range fdb.lastSeenTouches {
		totalTouches += n
	}
	fdb.mu.Unlock()
	if totalTouches != 1 {
		t.Errorf("TouchUserLastSeen calls = %d, want 1 (throttled within 5m)", totalTouches)
	}
}

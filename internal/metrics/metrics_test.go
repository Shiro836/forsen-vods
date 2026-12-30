package metrics

import (
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func metricValue(t *testing.T, m prometheus.Metric) float64 {
	t.Helper()
	var pb dto.Metric
	if err := m.Write(&pb); err != nil {
		t.Fatalf("write metric: %v", err)
	}
	if pb.Gauge != nil {
		return pb.Gauge.GetValue()
	}
	if pb.Counter != nil {
		return pb.Counter.GetValue()
	}
	t.Fatalf("unsupported metric type in %s", pb.String())
	return 0
}

func TestNormalizeRoute(t *testing.T) {
	cases := []struct {
		in   string
		want string
	}{
		{"/", "/"},
		{"/login", "/login"},
		{"/metrics", "/metrics"},
		{"/metrics/", "/metrics"},
		{"/vods", "/vods"},
		{"/links", "/links"},
		{"/clips", "/clips"},
		{"/admin", "/admin"},
		{"/sse", "/sse"},
		{"/api/health", "/api/health"},
		{"/static/style.css", "/static/*"},
		{"/static/vendor/htmx.min.js", "/static/*"},
		{"/media/archives/550e8400-e29b-41d4-a716-446655440000/av1/seg_000001.m4s", "/media/*"},
		{"/vod/550e8400-e29b-41d4-a716-446655440000", "/vod/{id}"},
		{"/vod/550e8400-e29b-41d4-a716-446655440000/download", "/vod/{id}/download"},
		{"/vod/550e8400-e29b-41d4-a716-446655440000/chat/12", "/vod/{id}/chat"},
		{"/vod/550e8400-e29b-41d4-a716-446655440000/partials/links", "/vod/{id}/partials/*"},
		{"/vod/550e8400-e29b-41d4-a716-446655440000/partials/header", "/vod/{id}/partials/*"},
		{"/clips/550e8400-e29b-41d4-a716-446655440000", "/clips/{id}"},
		{"/clips/550e8400-e29b-41d4-a716-446655440000/download", "/clips/{id}/download"},
		{"/mod", "/mod"},
		{"/mod/partials/link-warnings", "/mod/*"},
		{"/mod/links/550e8400-e29b-41d4-a716-446655440000/rescan", "/mod/*"},
		{"/mod/segments/550e8400-e29b-41d4-a716-446655440000/delete", "/mod/*"},
		{"/jobs", "/jobs"},
		{"/jobs/partials/batches", "/jobs/partials/batches"},
		{"/jobs/batch/550e8400-e29b-41d4-a716-446655440000", "/jobs/batch/{id}"},
		{"/jobs/batch/550e8400-e29b-41d4-a716-446655440000/cancel", "/jobs/batch/{id}"},
		{"/jobs/batch/550e8400-e29b-41d4-a716-446655440000/partials/jobs", "/jobs/batch/{id}"},
		{"/jobs/550e8400-e29b-41d4-a716-446655440000/retry", "/jobs/{id}"},
		{"/jobs/550e8400-e29b-41d4-a716-446655440000/cancel", "/jobs/{id}"},
		{"/admin/batches/550e8400-e29b-41d4-a716-446655440000", "/other"},
		{"/admin/jobs/550e8400-e29b-41d4-a716-446655440000/retry", "/other"},
		{"/admin/partials/batches", "/other"},
		{"/admin/permissions/grant", "/admin/permissions/*"},
		{"/admin/permissions/revoke", "/admin/permissions/*"},
		{"/admin/partials/permissions", "/admin/partials/permissions"},
		{"/admin/partials/failed-archives", "/admin/partials/failed-archives"},
		{"/admin/links/550e8400-e29b-41d4-a716-446655440000/rescan", "/other"},
		{"/admin/segments/550e8400-e29b-41d4-a716-446655440000/delete", "/other"},
		{"/admin/partials/metrics", "/other"},
		{"/wp-login.php", "/other"},
	}

	for _, tc := range cases {
		if got := NormalizeRoute(tc.in); got != tc.want {
			t.Errorf("NormalizeRoute(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestMiddlewarePreservesFlusherAndRecordsMetrics(t *testing.T) {
	beforeVod := metricValue(t, HTTPRequestsTotal.WithLabelValues(http.MethodGet, "/vod/{id}", "200"))
	beforeSSE := metricValue(t, HTTPRequestsTotal.WithLabelValues(http.MethodGet, "/sse", "200"))

	var activeDuring float64
	var flusherOK bool
	var rcFlushErr error

	h := Middleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		activeDuring = metricValue(t, HTTPActiveConnections)
		if r.URL.Path == "/sse" {
			fl, ok := w.(http.Flusher)
			flusherOK = ok
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(": connected\n\n"))
			if ok {
				fl.Flush()
			}
			rcFlushErr = http.NewResponseController(w).Flush()
			return
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	// Test regular route
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vod/550e8400-e29b-41d4-a716-446655440000", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("vod status = %d, want 200", rec.Code)
	}
	if activeDuring < 1 {
		t.Errorf("HTTPActiveConnections during request = %v, want >= 1", activeDuring)
	}
	if got := metricValue(t, HTTPRequestsTotal.WithLabelValues(http.MethodGet, "/vod/{id}", "200")); got != beforeVod+1 {
		t.Errorf("HTTPRequestsTotal(/vod/{id}) = %v, want %v", got, beforeVod+1)
	}

	// Test SSE route preserves http.Flusher and ResponseController.Flush()
	sseRec := httptest.NewRecorder()
	h.ServeHTTP(sseRec, httptest.NewRequest(http.MethodGet, "/sse?topic=live", nil))
	if !flusherOK {
		t.Fatal("Middleware ResponseWriter did not implement http.Flusher")
	}
	if rcFlushErr != nil {
		t.Fatalf("http.ResponseController.Flush() failed through Middleware: %v", rcFlushErr)
	}
	if !sseRec.Flushed {
		t.Error("expected underlying ResponseRecorder.Flushed == true")
	}
	if got := metricValue(t, HTTPRequestsTotal.WithLabelValues(http.MethodGet, "/sse", "200")); got != beforeSSE+1 {
		t.Errorf("HTTPRequestsTotal(/sse) = %v, want %v", got, beforeSSE+1)
	}
	if activeAfter := metricValue(t, HTTPActiveConnections); activeAfter != 0 {
		t.Errorf("HTTPActiveConnections after requests = %v, want 0", activeAfter)
	}
}

func TestMiddlewareServeMuxPatternExtraction(t *testing.T) {
	mux := http.NewServeMux()
	okHandler := func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}
	mux.HandleFunc("GET /{$}", okHandler)
	mux.HandleFunc("GET /vod/{id}", okHandler)
	mux.HandleFunc("GET /vod/{id}/download", okHandler)
	mux.HandleFunc("HEAD /vod/{id}/download", okHandler)
	mux.HandleFunc("GET /vod/{id}/chat/{chunk}", okHandler)
	mux.HandleFunc("GET /static/{path...}", okHandler)
	mux.HandleFunc("GET /media/{key...}", okHandler)
	mux.HandleFunc("POST /mod/links/{id}/rescan", okHandler)
	mux.HandleFunc("GET /custom/{slug}/detail", okHandler)

	handler := Middleware(mux)

	cases := []struct {
		method    string
		target    string
		wantCode  int
		wantRoute string
	}{
		{http.MethodGet, "/", http.StatusOK, "/"},
		{http.MethodGet, "/vod/550e8400-e29b-41d4-a716-446655440000", http.StatusOK, "/vod/{id}"},
		{http.MethodGet, "/vod/550e8400-e29b-41d4-a716-446655440000/download", http.StatusOK, "/vod/{id}/download"},
		{http.MethodHead, "/vod/550e8400-e29b-41d4-a716-446655440000/download", http.StatusOK, "/vod/{id}/download"},
		{http.MethodGet, "/vod/550e8400-e29b-41d4-a716-446655440000/chat/0003", http.StatusOK, "/vod/{id}/chat"},
		{http.MethodGet, "/static/js/player.js", http.StatusOK, "/static/*"},
		{http.MethodGet, "/media/archives/abc/av1/seg_000001.m4s", http.StatusOK, "/media/*"},
		{http.MethodPost, "/mod/links/550e8400-e29b-41d4-a716-446655440000/rescan", http.StatusOK, "/mod/links/{id}/rescan"},
		{http.MethodGet, "/custom/hello/detail", http.StatusOK, "/custom/{slug}/detail"},
		// Unmatched route leaves r.Pattern empty and falls back to NormalizeRoute -> /other.
		{http.MethodGet, "/does-not-exist", http.StatusNotFound, "/other"},
	}

	// Verify bare catch-all "/" pattern never attributes 404 probes to route="/".
	if got := normalizePattern("/"); got != "" {
		t.Fatalf("normalizePattern(\"/\") = %q, want empty fallback", got)
	}
	if got := normalizeRequestRoute("/", "/wp-login.php"); got != "/other" {
		t.Fatalf("normalizeRequestRoute(\"/\", \"/wp-login.php\") = %q, want /other", got)
	}
	if got := normalizeRequestRoute("/", "/"); got != "/" {
		t.Fatalf("normalizeRequestRoute(\"/\", \"/\") = %q, want /", got)
	}

	for _, tc := range cases {
		statusLabel := strconv.Itoa(tc.wantCode)
		before := metricValue(t, HTTPRequestsTotal.WithLabelValues(tc.method, tc.wantRoute, statusLabel))

		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.target, nil))
		if rec.Code != tc.wantCode {
			t.Fatalf("%s %s status = %d, want %d", tc.method, tc.target, rec.Code, tc.wantCode)
		}

		after := metricValue(t, HTTPRequestsTotal.WithLabelValues(tc.method, tc.wantRoute, statusLabel))
		if after != before+1 {
			t.Errorf("%s %s did not increment route=%q status=%s (before=%v after=%v)",
				tc.method, tc.target, tc.wantRoute, statusLabel, before, after)
		}
	}
}

func TestUpdateSnapshotAndMetricsServerExposition(t *testing.T) {
	stats := &SnapshotStats{
		TotalArchives:      42,
		ReadyArchives:      40,
		AV1Archives:        38,
		TotalDurationMS:    360_000_000, // 100h = 360000s
		TotalSourceBytes:   500_000_000_000,
		TotalArchivedBytes: 150_000_000_000,
		TotalLinks:         310,
		YouTubeLinks:       295,
		CustomSegments:     15,
		TotalClips:         27,
		ReadyClips:         25,
		JobsRunning:        2,
		JobsPending:        3,
		JobsBlocked:        4,
		JobsFailed:         1,
		JobsCompleted:      99,
	}

	UpdateSnapshot(stats, 64.5, true, true, 12345, 5_400_000)

	if got := metricValue(t, ArchivesTotal.WithLabelValues("total")); got != 42 {
		t.Errorf("ArchivesTotal(total) = %v, want 42", got)
	}
	if got := metricValue(t, ArchivesTotal.WithLabelValues("av1")); got != 38 {
		t.Errorf("ArchivesTotal(av1) = %v, want 38", got)
	}
	if got := metricValue(t, ArchiveDurationSecondsTotal); got != 360000 {
		t.Errorf("ArchiveDurationSecondsTotal = %v, want 360000", got)
	}
	if got := metricValue(t, ArchiveBytesTotal.WithLabelValues("av1_archived")); got != 150_000_000_000 {
		t.Errorf("ArchiveBytesTotal(av1_archived) = %v, want 150000000000", got)
	}
	if got := metricValue(t, LinksTotal.WithLabelValues("youtube")); got != 295 {
		t.Errorf("LinksTotal(youtube) = %v, want 295", got)
	}
	if got := metricValue(t, ClipsTotal.WithLabelValues("ready")); got != 25 {
		t.Errorf("ClipsTotal(ready) = %v, want 25", got)
	}
	if got := metricValue(t, JobsByStatus.WithLabelValues("running")); got != 2 {
		t.Errorf("JobsByStatus(running) = %v, want 2", got)
	}
	if got := metricValue(t, LiveRecording); got != 1 {
		t.Errorf("LiveRecording = %v, want 1", got)
	}
	if got := metricValue(t, LiveViewers); got != 12345 {
		t.Errorf("LiveViewers = %v, want 12345", got)
	}
	if got := metricValue(t, LiveDurationSeconds); got != 5400 {
		t.Errorf("LiveDurationSeconds = %v, want 5400", got)
	}
	wantFreeBytes := 64.5 * 1024 * 1024 * 1024
	if got := metricValue(t, TmpfsFreeBytes); got != wantFreeBytes {
		t.Errorf("TmpfsFreeBytes = %v, want %v", got, wantFreeBytes)
	}

	// Verify /metrics exposition format and /healthz on NewMetricsServer
	srv := NewMetricsServer("127.0.0.1:0")

	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, wantMetric := range []string{
		"baj_vods_archives_total",
		"baj_vods_archive_duration_seconds_total",
		"baj_vods_archive_bytes_total",
		"baj_vods_links_total",
		"baj_vods_clips_total",
		"baj_vods_jobs_by_status",
		"baj_vods_tmpfs_free_bytes",
		"baj_vods_live_recording",
		"baj_vods_live_viewers",
		"baj_vods_live_duration_seconds",
		"baj_vods_http_active_connections",
		"go_goroutines",
	} {
		if !strings.Contains(body, wantMetric) {
			t.Errorf("/metrics output missing metric %q", wantMetric)
		}
	}

	hzRec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(hzRec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if hzRec.Code != http.StatusOK || strings.TrimSpace(hzRec.Body.String()) != "ok" {
		t.Fatalf("GET /healthz = %d %q, want 200 ok", hzRec.Code, hzRec.Body.String())
	}
}

func TestStartSnapshotCollectorRunsImmediatelyAndStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	var calls atomic.Int32
	done := make(chan struct{})

	go func() {
		defer close(done)
		StartSnapshotCollector(
			ctx,
			func(_ context.Context) (*SnapshotStats, error) {
				calls.Add(1)
				return &SnapshotStats{TotalArchives: 7, AV1Archives: 5}, nil
			},
			func() (float64, error) { return 50.0, nil },
			func() (bool, int, int64) { return false, 0, 0 },
			20*time.Millisecond,
			slog.New(slog.NewTextHandler(io.Discard, nil)),
		)
	}()

	deadline := time.After(time.Second)
	for calls.Load() < 2 {
		select {
		case <-deadline:
			cancel()
			t.Fatalf("expected collector to run at least twice, got %d calls", calls.Load())
		default:
			time.Sleep(5 * time.Millisecond)
		}
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("StartSnapshotCollector did not exit after context cancellation")
	}

	if got := metricValue(t, ArchivesTotal.WithLabelValues("total")); got != 7 {
		t.Errorf("ArchivesTotal(total) = %v, want 7", got)
	}
}

func TestClassifyMediaKey(t *testing.T) {
	id := "550e8400-e29b-41d4-a716-446655440000"
	cases := []struct {
		key       string
		wantKind  string
		wantCodec string
	}{
		{"archives/" + id + "/av1/seg_000001.m4s", "segment", "av1"},
		{"archives/" + id + "/h264/seg_000001.ts", "segment", "h264"},
		{"archives/" + id + "/h264/stitch_000002.ts", "segment", "h264"},
		{"archives/" + id + "/av1/playlist.m3u8", "playlist", "av1"},
		{"archives/" + id + "/h264/playlist.m3u8", "playlist", "h264"},
		{"archives/" + id + "/av1/init.mp4", "init", "av1"},
		{"archives/" + id + "/av1/segments.json", "segment_index", "av1"},
		{"archives/" + id + "/thumbs/poster.webp", "poster", "none"},
		{"archives/" + id + "/thumbs/thumbs.vtt", "vtt", "none"},
		{"archives/" + id + "/thumbs/sprite_001.webp", "sprite", "none"},
		{"archives/" + id + "/chat/manifest.json", "chat_manifest", "none"},
		{"archives/" + id + "/chat/chunk_0004.json.gz", "chat_chunk", "none"},
		{"archives/" + id + "/links/custom_" + id + ".jpg", "custom_thumb", "none"},
		{"assets/emotes/7tv/abc.webp", "emote", "none"},
		{"assets/badges/sub/0.png", "badge", "none"},
		{"assets/yt/ch/UC123.jpg", "yt_asset", "none"},
		{"unknown/key.bin", "other", "none"},
	}

	for _, tc := range cases {
		gotKind, gotCodec := ClassifyMediaKey(tc.key)
		if gotKind != tc.wantKind || gotCodec != tc.wantCodec {
			t.Errorf("ClassifyMediaKey(%q) = (%q, %q), want (%q, %q)", tc.key, gotKind, gotCodec, tc.wantKind, tc.wantCodec)
		}
	}
}

func TestMiddlewareResponseBytesAndStreamingLatencyExclusion(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /vod/{id}/download", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("0123456789"))
	})
	mux.HandleFunc("GET /vods", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("hello"))
	})

	handler := Middleware(mux)

	beforeDLBytes := metricValue(t, HTTPResponseBytesTotal.WithLabelValues("/vod/{id}/download"))
	beforeVODsBytes := metricValue(t, HTTPResponseBytesTotal.WithLabelValues("/vods"))

	var pbBefore dto.Metric
	if err := HTTPRequestDuration.WithLabelValues(http.MethodGet, "/vod/{id}/download").(prometheus.Metric).Write(&pbBefore); err != nil {
		t.Fatalf("write histogram before: %v", err)
	}
	beforeDLCnt := pbBefore.GetHistogram().GetSampleCount()

	rec1 := httptest.NewRecorder()
	handler.ServeHTTP(rec1, httptest.NewRequest(http.MethodGet, "/vod/550e8400-e29b-41d4-a716-446655440000/download", nil))
	rec2 := httptest.NewRecorder()
	handler.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/vods", nil))

	if got := metricValue(t, HTTPResponseBytesTotal.WithLabelValues("/vod/{id}/download")); got != beforeDLBytes+10 {
		t.Errorf("HTTPResponseBytesTotal(/vod/{id}/download) = %v, want %v", got, beforeDLBytes+10)
	}
	if got := metricValue(t, HTTPResponseBytesTotal.WithLabelValues("/vods")); got != beforeVODsBytes+5 {
		t.Errorf("HTTPResponseBytesTotal(/vods) = %v, want %v", got, beforeVODsBytes+5)
	}

	var pbAfter dto.Metric
	if err := HTTPRequestDuration.WithLabelValues(http.MethodGet, "/vod/{id}/download").(prometheus.Metric).Write(&pbAfter); err != nil {
		t.Fatalf("write histogram after: %v", err)
	}
	if got := pbAfter.GetHistogram().GetSampleCount(); got != beforeDLCnt {
		t.Errorf("HTTPRequestDuration sample count for /vod/{id}/download = %d, want %d (should be excluded)", got, beforeDLCnt)
	}
}

func TestUpdateSnapshotExtendedGaugesAndNilDBPoolCollector(t *testing.T) {
	stats := &SnapshotStats{
		TotalArchives:        10,
		ReadyArchives:        8,
		AV1Archives:          7,
		RecordingArchives:    1,
		RecordedArchives:     0,
		TranscodingArchives:  0,
		FailedArchives:       1,
		H264RetainedArchives: 2,
		LinksWarningArchives: 3,
		ChatArchivedCount:      9,
		SpritesReadyCount:      8,
		MutedArchives:          4,
		MissingChapterArchives: 6,
		TotalLinks:           50,
		YouTubeLinks:         45,
		CustomSegments:       5,
		AutoLinks:            42,
		ManualLinks:          8,
		TotalLinksWatchedMS:  120_000,
		TotalClips:           12,
		ReadyClips:           9,
		QueuedClips:          1,
		RunningClips:         1,
		FailedClips:          1,
		ClipsCopyCount:       7,
		ClipsH264Count:       5,
		ReadyClipsBytes:      1_048_576,
		ReadyClipsDurationMS: 90_000,
		JobsCancelled:             4,
		TotalUsers:                25,
		ActiveUsers24h:            6,
		ActiveUsers7d:             14,
		ActiveUsers30d:            21,
		EmoteAssetsTotal:          1234,
		UniqueGames:               221,
		LinkleSessionsTotal:       55,
		LifetimeVODDownloads:      292,
		LifetimeVODDownloadBytes:  3_023_000_000_000,
		LifetimeClipDownloads:     18,
		LifetimeClipDownloadBytes: 512_000_000,
		LifetimeClipsCreated:      42,
		LifetimeVODViews:          6066,
		LifetimeWatchedSeconds:    143004,
	}

	UpdateSnapshot(stats, 32.0, true, false, 0, 0)

	checks := []struct {
		name string
		m    prometheus.Metric
		want float64
	}{
		{"ArchivesByStatus(failed)", ArchivesByStatus.WithLabelValues("failed"), 1},
		{"ArchivesFeatureCount(links_warning)", ArchivesFeatureCount.WithLabelValues("links_warning"), 3},
		{"ArchivesFeatureCount(muted_archives)", ArchivesFeatureCount.WithLabelValues("muted_archives"), 4},
		{"ArchivesFeatureCount(missing_chapters)", ArchivesFeatureCount.WithLabelValues("missing_chapters"), 6},
		{"LinksBySource(auto)", LinksBySource.WithLabelValues("auto"), 42},
		{"LinksWatchedSecondsTotal", LinksWatchedSecondsTotal, 120},
		{"ClipsByFormat(h264)", ClipsByFormat.WithLabelValues("h264"), 5},
		{"ClipsReadyBytes", ClipsReadyBytes, 1_048_576},
		{"ClipsReadyDurationSeconds", ClipsReadyDurationSeconds, 90},
		{"JobsByStatus(cancelled)", JobsByStatus.WithLabelValues("cancelled"), 4},
		{"UsersTotal", UsersTotal, 25},
		{"UsersActive(24h)", UsersActive.WithLabelValues("24h"), 6},
		{"UsersActive(7d)", UsersActive.WithLabelValues("7d"), 14},
		{"UsersActive(30d)", UsersActive.WithLabelValues("30d"), 21},
		{"UniqueGamesTotal", UniqueGamesTotal, 221},
		{"LinkleSessionsTotal", LinkleSessionsTotal, 55},
		{"LifetimeVODDownloadsTotal", LifetimeVODDownloadsTotal, 292},
		{"LifetimeVODDownloadBytesTotal", LifetimeVODDownloadBytesTotal, 3_023_000_000_000},
		{"LifetimeClipDownloadsTotal", LifetimeClipDownloadsTotal, 18},
		{"LifetimeClipDownloadBytesTotal", LifetimeClipDownloadBytesTotal, 512_000_000},
		{"LifetimeClipsCreatedTotal", LifetimeClipsCreatedTotal, 42},
		{"LifetimeVODViewsTotal", LifetimeVODViewsTotal, 6066},
		{"LifetimeWatchedSecondsTotal", LifetimeWatchedSecondsTotal, 143004},
		{"EmoteAssetsTotal", EmoteAssetsTotal, 1234},
	}
	for _, c := range checks {
		if got := metricValue(t, c.m); got != c.want {
			t.Errorf("%s = %v, want %v", c.name, got, c.want)
		}
	}

	// Nil provider should describe metrics without panicking on Collect.
	col := NewDBPoolCollector(nil)
	descCh := make(chan *prometheus.Desc, 16)
	col.Describe(descCh)
	close(descCh)
	if len(descCh) == 0 {
		t.Fatal("expected NewDBPoolCollector.Describe to emit descriptors")
	}
	metricCh := make(chan prometheus.Metric, 16)
	col.Collect(metricCh)
	close(metricCh)
	if len(metricCh) != 0 {
		t.Fatalf("expected nil provider Collect to emit 0 metrics, got %d", len(metricCh))
	}

	// Non-nil provider emits all 12 pool metrics.
	fakeProv := fakePoolStatsProvider{
		stats: PoolStats{
			AcquiredConns: 2,
			IdleConns:     3,
			TotalConns:    5,
			MaxConns:      10,
			AcquireCount:  42,
		},
	}
	colLive := NewDBPoolCollector(fakeProv)
	liveCh := make(chan prometheus.Metric, 16)
	colLive.Collect(liveCh)
	close(liveCh)
	if len(liveCh) != 12 {
		t.Fatalf("expected 12 pool metrics, got %d", len(liveCh))
	}
}

type fakePoolStatsProvider struct {
	stats PoolStats
}

func (f fakePoolStatsProvider) PoolStats() PoolStats {
	return f.stats
}

func TestNewOperationalCollectorsRegisteredAndExposed(t *testing.T) {
	UnmuteRunsTotal.WithLabelValues("patched").Add(0)
	UnmuteWindowsTotal.WithLabelValues("archive_org_hls", "patched").Add(0)
	UnmuteRecoveredSecondsTotal.Add(0)
	LinksResolvedTotal.WithLabelValues("offline", "api_primary").Add(0)
	TwitchTrackerRequestsTotal.WithLabelValues("cf_solve", "ok").Add(0)
	TwitchTrackerRequestDurationSeconds.WithLabelValues("cf_solve").Observe(1.5)
	ArchiveOrgRouteEventsTotal.WithLabelValues("proxy", "failover").Add(0)

	srv := NewMetricsServer("127.0.0.1:0")
	rec := httptest.NewRecorder()
	srv.Handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"baj_vods_unmute_runs_total",
		"baj_vods_unmute_windows_total",
		"baj_vods_unmute_recovered_seconds_total",
		"baj_vods_links_resolved_total",
		"baj_vods_twitchtracker_requests_total",
		"baj_vods_twitchtracker_request_duration_seconds",
		"baj_vods_archiveorg_route_events_total",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics output missing metric %q", want)
		}
	}
}

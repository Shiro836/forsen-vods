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

	"github.com/Shiro836/forsen-vods/internal/db"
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
		{"/admin/batches/550e8400-e29b-41d4-a716-446655440000", "/admin/batches/{id}"},
		{"/admin/batches/550e8400-e29b-41d4-a716-446655440000/cancel", "/admin/batches/{id}"},
		{"/admin/jobs/550e8400-e29b-41d4-a716-446655440000/retry", "/admin/jobs/{id}"},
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
	stats := &db.PublicStats{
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
			func(_ context.Context) (*db.PublicStats, error) {
				calls.Add(1)
				return &db.PublicStats{TotalArchives: 7, AV1Archives: 5}, nil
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

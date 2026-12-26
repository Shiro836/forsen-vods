package ingest

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

func TestParseRetryAfter(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)

	if got := parseRetryAfter("", now); got != 0 {
		t.Errorf("empty Retry-After = %v, want 0", got)
	}
	if got := parseRetryAfter("7", now); got != 7*time.Second {
		t.Errorf("Retry-After: 7 = %v, want 7s", got)
	}
	if got := parseRetryAfter("999", now); got != mirrorMaxCooldown {
		t.Errorf("Retry-After: 999 = %v, want %v", got, mirrorMaxCooldown)
	}
	if got := parseRetryAfter("-5", now); got != 0 {
		t.Errorf("Retry-After: -5 = %v, want 0", got)
	}

	futureDate := now.Add(15 * time.Second).Format(http.TimeFormat)
	if got := parseRetryAfter(futureDate, now); got != 15*time.Second {
		t.Errorf("HTTP-date Retry-After = %v, want 15s", got)
	}
	pastDate := now.Add(-10 * time.Second).Format(http.TimeFormat)
	if got := parseRetryAfter(pastDate, now); got != 0 {
		t.Errorf("past HTTP-date Retry-After = %v, want 0", got)
	}
}

func TestMirrorSelectorSteersAwayFromDegradedMirror(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	sel := newMirrorSelector()
	sel.nowFn = func() time.Time { return now }

	d1 := "https://ia600101.us.archive.org/item/vod.ts"
	d2 := "https://ia800101.us.archive.org/item/vod.ts"
	urls := []string{d1, d2}

	// Cold start probes both mirrors.
	first, wait1, rel1 := sel.Select(urls, nil)
	second, wait2, rel2 := sel.Select(urls, nil)
	if wait1 != 0 || wait2 != 0 {
		t.Fatalf("unexpected cold-start waits: %v, %v", wait1, wait2)
	}
	if first == second {
		t.Fatalf("expected cold start to probe both mirrors, got %q twice", first)
	}

	// Simulate live Apr9 imbalance: d1 = 0.2 MB/s, d2 = 1.6 MB/s (8x faster).
	sel.RecordSuccess(d1, 200*1024, time.Second)
	sel.RecordSuccess(d2, 1600*1024, time.Second)
	rel1()
	rel2()

	// Next 8 concurrent picks must all go to fast d2 (not degraded d1).
	var releases []func()
	for i := 0; i < 8; i++ {
		u, w, rel := sel.Select(urls, nil)
		releases = append(releases, rel)
		if w != 0 {
			t.Fatalf("pick %d: unexpected wait %v", i, w)
		}
		if u != d2 {
			t.Fatalf("pick %d: got %q, want fast mirror %q", i, u, d2)
		}
	}
	for _, rel := range releases {
		rel()
	}

	// After reprobeWindow elapses, exactly 1 probe should check degraded d1.
	now = now.Add(mirrorReprobeInterval + time.Second)
	probe1, _, relP1 := sel.Select(urls, nil)
	probe2, _, relP2 := sel.Select(urls, nil)
	defer relP1()
	defer relP2()
	if probe1 != d1 {
		t.Errorf("expected periodic re-probe of degraded mirror %q, got %q", d1, probe1)
	}
	if probe2 != d2 {
		t.Errorf("expected second concurrent pick during re-probe to stay on %q, got %q", d2, probe2)
	}
}

func TestMirrorSelectorBalancesEqualMirrorsAndHonorsCooldown(t *testing.T) {
	now := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	sel := newMirrorSelector()
	sel.nowFn = func() time.Time { return now }

	d1 := "https://ia600803.us.archive.org/item/0.ts"
	d2 := "https://ia800803.us.archive.org/item/0.ts"
	urls := []string{d1, d2}

	sel.RecordSuccess(d1, 2*1024*1024, time.Second)
	sel.RecordSuccess(d2, 2*1024*1024, time.Second)

	counts := map[string]int{}
	var rels []func()
	for i := 0; i < 6; i++ {
		u, _, rel := sel.Select(urls, nil)
		counts[u]++
		rels = append(rels, rel)
	}
	for _, rel := range rels {
		rel()
	}
	if counts[d1] != 3 || counts[d2] != 3 {
		t.Fatalf("expected balanced 3/3 split on equal mirrors, got d1=%d d2=%d", counts[d1], counts[d2])
	}

	// Rate-limit d1 with Retry-After: 10s -> immediate routing to d2.
	sel.RecordFailure(d1, 10*time.Second, true)
	u, w, rel := sel.Select(urls, nil)
	rel()
	if u != d2 || w != 0 {
		t.Fatalf("expected immediate failover to d2 with 0 wait, got u=%q wait=%v", u, w)
	}

	// Rate-limit d2 with Retry-After: 4s too -> picks soonest expiring (d2, 4s wait).
	sel.RecordFailure(d2, 4*time.Second, true)
	u, w, rel = sel.Select(urls, nil)
	rel()
	if u != d2 || w != 4*time.Second {
		t.Fatalf("expected soonest cooldown d2 with 4s wait, got u=%q wait=%v", u, w)
	}
}

func TestDownloadSegmentFromMirrorsAdaptiveHedgesSlowPrimary(t *testing.T) {
	want := []byte("fast-hedged-segment-bytes")
	var slowCalls, fastCalls atomic.Int32

	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		slowCalls.Add(1)
		select {
		case <-time.After(3 * time.Second):
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(want)
		case <-r.Context().Done():
		}
	}))
	defer slowSrv.Close()

	fastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fastCalls.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(want)
	}))
	defer fastSrv.Close()

	sel := newMirrorSelector()
	sel.hedgeMin = 60 * time.Millisecond
	sel.hedgeMax = 120 * time.Millisecond
	// Prime fast mirror stats so hedge triggers rapidly.
	sel.RecordSuccess(fastSrv.URL+"/seed.ts", 2*1024*1024, 20*time.Millisecond)
	// Keep slowSrv unmeasured so Select probes slowSrv first, then hedges onto fastSrv.

	start := time.Now()
	got, err := downloadSegmentFromMirrorsAdaptive(
		context.Background(),
		fastSrv.Client(),
		sel,
		[]string{slowSrv.URL + "/0.ts", fastSrv.URL + "/0.ts"},
		1024*1024,
		3,
		5*time.Second,
	)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("downloadSegmentFromMirrorsAdaptive failed: %v", err)
	}
	if string(got) != string(want) {
		t.Fatalf("got %q, want %q", string(got), string(want))
	}
	if elapsed > time.Second {
		t.Fatalf("expected hedged failover in <1s, took %v", elapsed)
	}
	if slowCalls.Load() != 1 || fastCalls.Load() != 1 {
		t.Errorf("expected 1 primary call to slowSrv and 1 hedged call to fastSrv, got slow=%d fast=%d", slowCalls.Load(), fastCalls.Load())
	}
}

func TestDownloadFileParallelAbortsCrawlingMirror(t *testing.T) {
	payload := make([]byte, 256*1024)
	for i := range payload {
		payload[i] = byte((i*17 + 9) % 251)
	}

	var slowHits, fastHits atomic.Int32
	slowSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		slowHits.Add(1)
		var start, end int
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		slice := payload[start : end+1]
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		// Drip 1 KiB then stall so the slow-transfer watchdog aborts it.
		_, _ = w.Write(slice[:min(1024, len(slice))])
		if f, ok := w.(http.Flusher); ok {
			f.Flush()
		}
		select {
		case <-time.After(3 * time.Second):
		case <-r.Context().Done():
		}
	}))
	defer slowSrv.Close()

	fastSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
			w.WriteHeader(http.StatusOK)
			return
		}
		fastHits.Add(1)
		var start, end int
		_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
		slice := payload[start : end+1]
		w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(slice)
	}))
	defer fastSrv.Close()

	sel := newMirrorSelector()
	sel.slowAbortMin = 120 * time.Millisecond
	sel.slowAbortMinSamples = 1
	sel.headerMin = 150 * time.Millisecond
	sel.headerMax = 300 * time.Millisecond

	dst := filepath.Join(t.TempDir(), "fast.ts")
	start := time.Now()
	err := downloadFileParallelWithSelector(
		context.Background(),
		fastSrv.Client(),
		sel,
		[]string{slowSrv.URL + "/vod.ts", fastSrv.URL + "/vod.ts"},
		dst,
		4,
		64*1024,
		32*1024,
		nil,
	)
	elapsed := time.Since(start)
	if err != nil {
		t.Fatalf("downloadFileParallelWithSelector failed: %v", err)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected slow-mirror abort & failover in <2s, took %v", elapsed)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("downloaded payload mismatch")
	}
	if fastHits.Load() < 7 {
		t.Errorf("expected fast mirror to serve almost all chunks, got slow=%d fast=%d", slowHits.Load(), fastHits.Load())
	}
}

func TestDownloadFileParallelSurvivesBothMirrorsSlow(t *testing.T) {
	payload := make([]byte, 128*1024)
	for i := range payload {
		payload[i] = byte((i*31 + 7) % 251)
	}

	// Both mirrors respond slowly (~200ms per chunk), while the selector is primed with
	// artificially high historical throughput. Without disabling slow-abort on final attempts,
	// both mirrors would keep aborting each other until all 6 attempts fail.
	makeSlowServer := func() *httptest.Server {
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodHead {
				w.Header().Set("Accept-Ranges", "bytes")
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(payload)))
				w.WriteHeader(http.StatusOK)
				return
			}
			var start, end int
			_, _ = fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &start, &end)
			slice := payload[start : end+1]
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(slice)))
			w.WriteHeader(http.StatusPartialContent)
			half := len(slice) / 2
			_, _ = w.Write(slice[:half])
			if f, ok := w.(http.Flusher); ok {
				f.Flush()
			}
			select {
			case <-time.After(160 * time.Millisecond):
				_, _ = w.Write(slice[half:])
			case <-r.Context().Done():
			}
		}))
	}
	srvA := makeSlowServer()
	defer srvA.Close()
	srvB := makeSlowServer()
	defer srvB.Close()

	sel := newMirrorSelector()
	sel.slowAbortMin = 60 * time.Millisecond
	sel.slowAbortMinSamples = 1
	sel.headerMin = 500 * time.Millisecond
	sel.headerMax = 1 * time.Second
	// Prime both mirrors with high prior EWMA so initial attempts trigger slow-abort.
	for i := 0; i < 4; i++ {
		sel.RecordSuccess(srvA.URL+"/vod.ts", 8*1024*1024, 50*time.Millisecond)
		sel.RecordSuccess(srvB.URL+"/vod.ts", 8*1024*1024, 50*time.Millisecond)
	}

	dst := filepath.Join(t.TempDir(), "slow_both.ts")
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	if err := downloadFileParallelWithSelector(
		ctx,
		srvA.Client(),
		sel,
		[]string{srvA.URL + "/vod.ts", srvB.URL + "/vod.ts"},
		dst,
		2,
		64*1024,
		64*1024,
		nil,
	); err != nil {
		t.Fatalf("downloadFileParallelWithSelector should survive both mirrors slowing down, got %v", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatalf("read dst: %v", err)
	}
	if string(got) != string(payload) {
		t.Fatalf("downloaded payload mismatch")
	}
}

func TestArchiveOrgHLSSourceProbeFailsOverAcrossMirrors(t *testing.T) {
	seg1080 := makeSyntheticTS(t, 1920, 1080)
	var badHits, goodHits atomic.Int32

	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		badHits.Add(1)
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer badSrv.Close()

	goodSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		goodHits.Add(1)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(seg1080)
	}))
	defer goodSrv.Close()

	quota, err := storage.NewQuotaGuard(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewQuotaGuard: %v", err)
	}
	src := NewArchiveOrgHLSSource(ArchiveOrgHLSSourceConfig{
		HTTPClient: goodSrv.Client(),
		Quota:      quota,
	})

	w, h, _, err := src.probeSegmentZero(context.Background(), []string{
		badSrv.URL + "/0.ts",
		goodSrv.URL + "/0.ts",
	})
	if err != nil {
		t.Fatalf("probeSegmentZero mirror failover failed: %v", err)
	}
	if w != 1920 || h != 1080 {
		t.Fatalf("probeSegmentZero got %dx%d, want 1920x1080", w, h)
	}
	if badHits.Load() < 1 || goodHits.Load() != 1 {
		t.Errorf("expected failover from badSrv to goodSrv, got bad=%d good=%d", badHits.Load(), goodHits.Load())
	}
}

func TestArchiveOrgDirectFileURLsIncludesWorkableServers(t *testing.T) {
	meta := &archiveOrgMetadata{
		D1:              "ia600803.us.archive.org",
		D2:              "ia800803.us.archive.org",
		WorkableServers: []string{"ia800803.us.archive.org", "ia902300.us.archive.org"},
		Dir:             "/21/items/forsen-20261031-150024",
	}
	urls := archiveOrgDirectFileURLs(defaultArchiveOrgBaseURL, meta, "forsen-20261031-150024", "twitch-chunked/0.ts")
	if len(urls) != 3 {
		t.Fatalf("expected 3 deduplicated mirror URLs, got %d (%v)", len(urls), urls)
	}
	if urls[0] != "https://ia800803.us.archive.org/21/items/forsen-20261031-150024/twitch-chunked/0.ts" {
		t.Errorf("expected workable_servers[0] first, got %s", urls[0])
	}
	if urls[1] != "https://ia902300.us.archive.org/21/items/forsen-20261031-150024/twitch-chunked/0.ts" {
		t.Errorf("expected workable_servers[1] second, got %s", urls[1])
	}
	if urls[2] != "https://ia600803.us.archive.org/21/items/forsen-20261031-150024/twitch-chunked/0.ts" {
		t.Errorf("expected remaining d1 mirror third, got %s", urls[2])
	}
}

func TestHandleDownloadVODJobCachesKnownSingleFileAndSkipsReResolve(t *testing.T) {
	fakeHLS := &fakeVODSource{
		name: ArchiveOrgHLSSourceName,
		resolved: map[string]*ResolvedVOD{
			"forsen-20260411-140132": {
				Kind:    MediaKindSingleFile,
				FileURL: "https://example.invalid/Apr11_2026_14_13_04.ts",
			},
		},
	}
	reg := NewSourceRegistry()
	reg.Register(fakeHLS)

	mgr := NewManager(ManagerDeps{
		DB:        &db.Store{},
		Store:     &storage.Client{},
		Sources:   reg,
		Enrichers: []MetadataEnricher{},
	})

	var releases []func()
	for i := 0; i < cap(mgr.singleFileSem); i++ {
		rel, ok := mgr.tryAcquireSingleFileSlot()
		if !ok {
			t.Fatalf("tryAcquireSingleFileSlot %d should succeed", i)
		}
		releases = append(releases, rel)
	}
	defer func() {
		for _, rel := range releases {
			rel()
		}
	}()

	payload, _ := json.Marshal(DownloadVODPayload{
		Source:     ArchiveOrgHLSSourceName,
		ExternalID: "forsen-20260411-140132",
	})
	job := &jobs.Job{
		JobType: jobs.TypeDownloadVOD,
		Payload: payload,
	}

	// First attempt discovers MediaKindSingleFile, marks known single-file, and defers.
	err := mgr.handleDownloadVODJob(context.Background(), job)
	if _, isDefer := jobs.AsDefer(err); !isDefer {
		t.Fatalf("first call expected DeferError, got %v", err)
	}
	if got := fakeHLS.resolveCnt.Load(); got != 1 {
		t.Fatalf("first call resolveCnt = %d, want 1", got)
	}

	// Second attempt while slot is still held must fast-park with ZERO additional Resolve calls.
	err = mgr.handleDownloadVODJob(context.Background(), job)
	if _, isDefer := jobs.AsDefer(err); !isDefer {
		t.Fatalf("second call expected DeferError, got %v", err)
	}
	if got := fakeHLS.resolveCnt.Load(); got != 1 {
		t.Fatalf("second call should skip Resolve while slot is busy, got resolveCnt=%d", got)
	}
}

func TestHandleDownloadVODJobParksWhenSingleFileSlotBusy(t *testing.T) {
	reg := NewSourceRegistry()
	reg.Register(&fakeVODSource{name: ArchiveOrgTSSourceName})

	mgr := NewManager(ManagerDeps{
		DB:      &db.Store{},
		Store:   &storage.Client{},
		Sources: reg,
	})

	var releases []func()
	for i := 0; i < cap(mgr.singleFileSem); i++ {
		rel, ok := mgr.tryAcquireSingleFileSlot()
		if !ok {
			t.Fatalf("tryAcquireSingleFileSlot %d should succeed", i)
		}
		releases = append(releases, rel)
	}
	defer func() {
		for _, rel := range releases {
			rel()
		}
	}()

	if !mgr.isSingleFileSlotBusy() {
		t.Fatal("isSingleFileSlotBusy should be true while all slots are held")
	}

	payload, _ := json.Marshal(DownloadVODPayload{
		Source:     ArchiveOrgTSSourceName,
		ExternalID: "Apr10_2026_14_12_30",
	})
	err := mgr.handleDownloadVODJob(context.Background(), &jobs.Job{
		JobType: jobs.TypeDownloadVOD,
		Payload: payload,
	})
	de, isDefer := jobs.AsDefer(err)
	if !isDefer {
		t.Fatalf("expected jobs.DeferError when single-file scratch slots are occupied, got %v", err)
	}
	if de.Delay <= 0 || de.Reason == "" {
		t.Fatalf("unexpected DeferError fields: %+v", de)
	}

	releases[0]()
	if mgr.isSingleFileSlotBusy() {
		t.Fatal("isSingleFileSlotBusy should be false after releasing a slot")
	}
}

package links

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/jobs"
)

type stubVision struct {
	extractStripsFn func(ctx context.Context, png []byte, rowCount int) ([]VisionStripRow, error)
}

func (s *stubVision) ExtractYouTubeStrips(ctx context.Context, png []byte, rowCount int) ([]VisionStripRow, error) {
	if s.extractStripsFn != nil {
		return s.extractStripsFn(ctx, png, rowCount)
	}
	return []VisionStripRow{{Idx: 0, IsYouTube: false}}, nil
}

func (s *stubVision) ExtractYouTubeFrameMeta(_ context.Context, _ []byte, _ string) (*VisionFrameMeta, error) {
	return &VisionFrameMeta{}, nil
}

func TestLiveSessionRaceOnSegmentAndClose(t *testing.T) {
	for _, finalize := range []bool{false, true} {
		name := "finalize=false"
		if finalize {
			name = "finalize=true"
		}
		t.Run(name, func(t *testing.T) {
			cfg := config.Defaults()
			ext := NewExtractor(ExtractorDeps{
				Config: cfg,
				Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
				Vision: &stubVision{},
			})

			baseGoroutines := runtime.NumGoroutine()

			for iter := 0; iter < 25; iter++ {
				session, err := ext.startLiveSessionWithStore(
					uuid.New(),
					1920, 1080,
					nil,
					func(ctx context.Context, _ []byte, layout StripLayout) ([]byte, error) {
						select {
						case <-ctx.Done():
							return nil, ctx.Err()
						default:
							return make([]byte, layout.FrameBytes()), nil
						}
					},
				)
				if err != nil {
					t.Fatalf("startLiveSessionWithStore failed: %v", err)
				}

				var wg sync.WaitGroup
				startCh := make(chan struct{})

				// Hammer concurrent OnSegment calls with both Just Chatting and category switches.
				for w := 0; w < 8; w++ {
					wg.Add(1)
					go func(workerID int) {
						defer wg.Done()
						<-startCh
						tsPayload := []byte{0x47, 0x00, 0x00, 0x10}
						for i := 0; i < 100; i++ {
							game := "Just Chatting"
							if (i+workerID)%5 == 0 {
								game = "Minecraft"
							}
							session.OnSegment(int64(i*2000), 2000, tsPayload, game)
						}
					}(w)
				}

				// Concurrently invoke Close from multiple goroutines mid-flight.
				for c := 0; c < 3; c++ {
					wg.Add(1)
					go func() {
						defer wg.Done()
						<-startCh
						time.Sleep(time.Duration(iter%3) * time.Millisecond)
						session.Close(finalize)
					}()
				}

				close(startCh)
				wg.Wait()

				// Calling OnSegment after Close must remain a safe no-op.
				session.OnSegment(999_000, 2000, []byte{0x47}, "Just Chatting")
				session.OnSegment(1_001_000, 2000, nil, "Minecraft")
			}

			// Allow runtime goroutines to settle and ensure no leaked worker goroutines.
			deadline := time.Now().Add(2 * time.Second)
			for runtime.NumGoroutine() > baseGoroutines+4 && time.Now().Before(deadline) {
				runtime.Gosched()
				time.Sleep(10 * time.Millisecond)
			}
			if got := runtime.NumGoroutine(); got > baseGoroutines+4 {
				t.Fatalf("possible goroutine leak: before=%d after=%d", baseGoroutines, got)
			}
		})
	}
}

func TestLiveSessionCloseBoundedDrainTimeout(t *testing.T) {
	t.Run("Close(false) cancels in-flight work immediately without waiting full liveOpTimeout", func(t *testing.T) {
		cfg := config.Defaults()
		ext := NewExtractor(ExtractorDeps{
			Config: cfg,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Vision: &stubVision{},
		})

		started := make(chan struct{})
		session, err := ext.startLiveSessionWithStore(
			uuid.New(),
			1920, 1080,
			nil,
			func(ctx context.Context, _ []byte, layout StripLayout) ([]byte, error) {
				select {
				case started <- struct{}{}:
				default:
				}
				<-ctx.Done()
				return nil, ctx.Err()
			},
		)
		if err != nil {
			t.Fatalf("startLiveSessionWithStore failed: %v", err)
		}
		session.drainTimeoutFast = 500 * time.Millisecond

		session.OnSegment(0, 2000, []byte{0x47}, "Just Chatting")
		<-started

		t0 := time.Now()
		session.Close(false)
		elapsed := time.Since(t0)
		if elapsed > 400*time.Millisecond {
			t.Fatalf("Close(false) took %v, expected immediate cancellation", elapsed)
		}
	})

	t.Run("Close(true) enforces bounded drain timeout and cancels stuck worker", func(t *testing.T) {
		cfg := config.Defaults()
		ext := NewExtractor(ExtractorDeps{
			Config: cfg,
			Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
			Vision: &stubVision{},
		})

		started := make(chan struct{})
		var cancelled atomic.Bool
		session, err := ext.startLiveSessionWithStore(
			uuid.New(),
			1920, 1080,
			nil,
			func(ctx context.Context, _ []byte, layout StripLayout) ([]byte, error) {
				select {
				case started <- struct{}{}:
				default:
				}
				<-ctx.Done()
				cancelled.Store(true)
				return nil, ctx.Err()
			},
		)
		if err != nil {
			t.Fatalf("startLiveSessionWithStore failed: %v", err)
		}
		session.drainTimeoutFinish = 80 * time.Millisecond

		session.OnSegment(0, 2000, []byte{0x47}, "Just Chatting")
		<-started

		t0 := time.Now()
		session.Close(true)
		elapsed := time.Since(t0)
		if !cancelled.Load() {
			t.Fatal("expected worker context to be cancelled on drain timeout")
		}
		if elapsed < 50*time.Millisecond || elapsed > 500*time.Millisecond {
			t.Fatalf("Close(true) elapsed = %v, expected ~80ms bounded timeout", elapsed)
		}
	})
}

func TestCropConfigAndStripLayout(t *testing.T) {
	// Zero config falls back to calibrated 1080p defaults.
	zeroCrop := CropConfigFromConfig(config.LinksConfig{})
	defCrop := DefaultCropConfig()
	if zeroCrop != defCrop {
		t.Fatalf("zero CropConfigFromConfig = %+v, want defaults %+v", zeroCrop, defCrop)
	}

	// Custom config values override defaults cleanly.
	customCfg := config.LinksConfig{
		LinksURLCropX: 100,
		LinksURLCropY: 50,
		LinksURLCropW: 700,
		LinksURLCropH: 40,
		LinksTabCropX: 20,
		LinksTabCropY: 4,
		LinksTabCropW: 250,
		LinksTabCropH: 28,
	}
	crop := CropConfigFromConfig(customCfg)
	layout := NewStripLayoutWithCrop(1920, 1080, crop)
	if layout.StripRect != (cropRect{X: 0, Y: 0, W: 800, H: 90}) {
		t.Fatalf("custom StripRect = %+v, want {0 0 800 90}", layout.StripRect)
	}
	if layout.RelURLRect != (cropRect{X: 100, Y: 50, W: 700, H: 40}) {
		t.Fatalf("custom RelURLRect = %+v, want {100 50 700 40}", layout.RelURLRect)
	}
	if layout.RelTabRect != (cropRect{X: 20, Y: 4, W: 250, H: 28}) {
		t.Fatalf("custom RelTabRect = %+v, want {20 4 250 28}", layout.RelTabRect)
	}
}

func TestResolveAndMirrorSegmentFallbackCachesCapturedID(t *testing.T) {
	var apiCalls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiCalls.Add(1)
		ids := r.URL.Query().Get("id")
		w.Header().Set("Content-Type", "application/json")
		if ids == "dQw4w9WgXcQ" || (len(ids) >= 11 && containsCSVItem(ids, "dQw4w9WgXcQ")) {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"items": []map[string]any{
					{
						"id": "dQw4w9WgXcQ",
						"snippet": map[string]any{
							"title":        "Recovered Rick Astley",
							"channelId":    "UCuAXFkgsw1L7xaCfnd5JJOw",
							"channelTitle": "Rick Astley",
						},
						"contentDetails": map[string]any{"duration": "PT3M33S"},
					},
				},
			})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
	}))
	defer srv.Close()

	cfg := config.Defaults()
	cfg.YouTubeAPIKey = "test-key"
	ytResolver := NewYouTubeResolver(cfg.YouTubeAPIKey, srv.Client())
	ytResolver.apiBaseURL = srv.URL
	ext := NewExtractor(ExtractorDeps{
		Config:   cfg,
		Logger:   slog.New(slog.NewTextHandler(io.Discard, nil)),
		Resolver: ytResolver,
	})

	metaCache := make(map[string]*VideoMeta)
	archiveID := uuid.New()

	// Segment 1 has garbled ID that misses API; full-frame Vision fallback recovers real ID dQw4w9WgXcQ.
	seg1 := RawSegment{
		YouTubeID:    "aaaaaaaaaaa",
		StartMS:      0,
		EndMS:        10_000,
		WatchedMS:    10_000,
		TabTitleHint: "Recovered Rick - YouTube",
		Observations: 5,
	}
	fallback := func(_ context.Context, _ int64, _ string) (unavailableFallbackCapture, error) {
		return unavailableFallbackCapture{
			YouTubeID: "dQw4w9WgXcQ",
			FullTitle: "Recovered Rick Astley",
		}, nil
	}
	got1, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, seg1, metaCache, fallback)
	if !ok || got1.YouTubeID != "dQw4w9WgXcQ" {
		t.Fatalf("seg1 resolve = (%+v, %v), want dQw4w9WgXcQ", got1, ok)
	}
	if metaCache["dQw4w9WgXcQ"] == nil {
		t.Fatalf("expected recovered VideoMeta to be cached under captured.YouTubeID key")
	}
	callsAfterFirst := apiCalls.Load()

	// Segment 2 arrives directly with dQw4w9WgXcQ and a different tab title hint: must hit metaCache with 0 new API calls!
	seg2 := RawSegment{
		YouTubeID:    "dQw4w9WgXcQ",
		StartMS:      20_000,
		EndMS:        30_000,
		WatchedMS:    10_000,
		TabTitleHint: "Different truncated tab",
		Observations: 5,
	}
	got2, ok := ext.resolveAndMirrorSegment(context.Background(), archiveID, seg2, metaCache, nil)
	if !ok || got2.YouTubeID != "dQw4w9WgXcQ" || got2.Title != "Recovered Rick Astley" {
		t.Fatalf("seg2 resolve = (%+v, %v), want cached dQw4w9WgXcQ", got2, ok)
	}
	if apiCalls.Load() != callsAfterFirst {
		t.Fatalf("expected 0 additional YouTube API calls on cached captured ID, got %d -> %d", callsAfterFirst, apiCalls.Load())
	}
}

func TestExtractArchiveLinksTypedPermanentErrors(t *testing.T) {
	ext := NewExtractor(ExtractorDeps{
		Config: config.Defaults(),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	_, err := ext.ExtractArchiveLinks(context.Background(), uuid.New(), false, nil)
	if err == nil {
		t.Fatal("expected error when store is nil")
	}
	if !jobs.IsPermanent(err) {
		t.Fatalf("expected permanent error, got %T: %v", err, err)
	}
	if !errors.Is(err, ErrMissingDependency) {
		t.Fatalf("expected ErrMissingDependency, got %v", err)
	}
}

func containsCSVItem(csv, target string) bool {
	start := 0
	for i := 0; i <= len(csv); i++ {
		if i == len(csv) || csv[i] == ',' {
			if csv[start:i] == target {
				return true
			}
			start = i + 1
		}
	}
	return false
}

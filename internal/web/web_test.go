package web

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/minio/minio-go/v7"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/cutter"
	"github.com/Shiro836/forsen-vods/internal/db"
)

// --- In-memory test doubles ---

type fakeDB struct {
	pingErr       error
	archives      map[uuid.UUID]*db.Archive
	chapters      map[uuid.UUID][]db.ArchiveChapter
	viewerSamples map[uuid.UUID][]db.ViewerSample
	games         []db.GameOption
	clips         map[uuid.UUID]*db.ClipJob
	transcodeJobs []db.TranscodeJob
	retriedIDs    []uuid.UUID
	enqueuedIDs   []uuid.UUID
}

func (f *fakeDB) Ping(_ context.Context) error { return f.pingErr }

func (f *fakeDB) ListArchives(_ context.Context, filter db.ArchiveFilter) (*db.ArchiveListResult, error) {
	items := make([]db.ArchiveSummary, 0, len(f.archives))
	for _, a := range f.archives {
		if filter.Status != "" && a.Status != filter.Status {
			continue
		}
		if filter.Codec != "" && a.ActiveCodec != filter.Codec {
			continue
		}
		chs := f.chapters[a.ID]
		gameNames := make([]string, 0, len(chs))
		for _, ch := range chs {
			if ch.GameName != "" {
				gameNames = append(gameNames, ch.GameName)
			}
		}
		items = append(items, db.ArchiveSummary{
			Archive:   *a,
			Chapters:  chs,
			GameNames: gameNames,
		})
	}
	return &db.ArchiveListResult{
		Items:      items,
		TotalCount: len(items),
		Page:       max(1, filter.Page),
		PerPage:    24,
		TotalPages: 1,
	}, nil
}

func (f *fakeDB) ListDistinctGames(_ context.Context) ([]db.GameOption, error) {
	return f.games, nil
}

func (f *fakeDB) GetArchiveByID(_ context.Context, id uuid.UUID) (*db.Archive, error) {
	a, ok := f.archives[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *a
	return &cp, nil
}

func (f *fakeDB) ListChapters(_ context.Context, archiveID uuid.UUID) ([]db.ArchiveChapter, error) {
	return f.chapters[archiveID], nil
}

func (f *fakeDB) ListViewerSamples(_ context.Context, archiveID uuid.UUID) ([]db.ViewerSample, error) {
	return f.viewerSamples[archiveID], nil
}

func (f *fakeDB) ListRecentClips(_ context.Context, _ int) ([]db.ClipJob, error) {
	out := make([]db.ClipJob, 0, len(f.clips))
	for _, j := range f.clips {
		out = append(out, *j)
	}
	return out, nil
}

func (f *fakeDB) GetClipJob(_ context.Context, id uuid.UUID) (*db.ClipJob, error) {
	j, ok := f.clips[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := *j
	return &cp, nil
}

func (f *fakeDB) ListRecentTranscodeJobs(_ context.Context, _ int) ([]db.TranscodeJob, error) {
	return f.transcodeJobs, nil
}

func (f *fakeDB) CountRunningJobs(_ context.Context) (int, int, error) {
	return 1, 0, nil
}

func (f *fakeDB) MarkArchiveRecordedForRetry(_ context.Context, id uuid.UUID) error {
	f.retriedIDs = append(f.retriedIDs, id)
	return nil
}

func (f *fakeDB) EnqueueTranscodeJob(_ context.Context, archiveID uuid.UUID, codec string, preset int, inputBytes int64) (*db.TranscodeJob, error) {
	f.enqueuedIDs = append(f.enqueuedIDs, archiveID)
	return &db.TranscodeJob{
		ID:         uuid.New(),
		ArchiveID:  archiveID,
		Status:     db.TranscodeQueued,
		Codec:      codec,
		Preset:     preset,
		InputBytes: inputBytes,
		CreatedAt:  time.Now().UTC(),
	}, nil
}

type fakeStore struct {
	bucketErr error
	objects   map[string][]byte
}

func (f *fakeStore) EnsureBucket(_ context.Context) error { return f.bucketErr }

func (f *fakeStore) PresignGetURI(_ context.Context, key string, _ time.Duration, downloadFilename string) (string, error) {
	uri := "/forsen-vods/" + strings.TrimLeft(key, "/") + "?X-Amz-Signature=deadbeef"
	if downloadFilename != "" {
		uri += "&response-content-disposition=" + url.QueryEscape(`attachment; filename="`+downloadFilename+`"`)
	}
	return uri, nil
}

func (f *fakeStore) GetStream(_ context.Context, key string) (io.ReadCloser, minio.ObjectInfo, error) {
	data, ok := f.objects[key]
	if !ok {
		return nil, minio.ObjectInfo{}, errors.New("not found")
	}
	return io.NopCloser(bytes.NewReader(data)), minio.ObjectInfo{
		Key:         key,
		Size:        int64(len(data)),
		ContentType: "application/octet-stream",
	}, nil
}

type fakeQuota struct {
	freeGiB float64
	minGiB  int
	err     error
}

func (f *fakeQuota) FreeGiB() (float64, error) { return f.freeGiB, f.err }
func (f *fakeQuota) MinFreeGiB() int           { return f.minGiB }
func (f *fakeQuota) BaseDir() string           { return "/tmp/forsen-vods" }

type fakeCutter struct {
	running   int
	submitFn  func(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, mode string) (*db.ClipJob, error)
}

func (f *fakeCutter) SubmitClip(ctx context.Context, archiveID uuid.UUID, startMS, endMS int64, mode string) (*db.ClipJob, error) {
	if f.submitFn != nil {
		return f.submitFn(ctx, archiveID, startMS, endMS, mode)
	}
	return &db.ClipJob{
		ID:        uuid.New(),
		ArchiveID: archiveID,
		StartMS:   startMS,
		EndMS:     endMS,
		Mode:      mode,
		Status:    db.ClipQueued,
		CreatedAt: time.Now().UTC(),
		ExpiresAt: time.Now().UTC().Add(24 * time.Hour),
	}, nil
}

func (f *fakeCutter) RunningCount() int { return f.running }

func (f *fakeCutter) DownloadFilename(archive *db.Archive, job *db.ClipJob) string {
	return cutter.DownloadFilename(archive, job)
}

type fakeIngest struct {
	state         LiveState
	backfillCalls int
	lastVODID     string
	lastLimit     int
	backfillErr   error
}

func (f *fakeIngest) LiveState() LiveState { return f.state }

func (f *fakeIngest) TriggerBackfill(_ context.Context, vodID string, limit int) error {
	f.backfillCalls++
	f.lastVODID = vodID
	f.lastLimit = limit
	return f.backfillErr
}

type fakeTranscode struct {
	running  int
	notified int
}

func (f *fakeTranscode) RunningCount() int { return f.running }
func (f *fakeTranscode) Notify()           { f.notified++ }

func newTestServer(t *testing.T, cfg config.Config, fdb *fakeDB, fstore *fakeStore, fq *fakeQuota, fc *fakeCutter, fi *fakeIngest, ft *fakeTranscode) *Server {
	t.Helper()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	srv, err := newServerWithDeps(cfg, fdb, fstore, fq, fc, fi, ft, logger)
	if err != nil {
		t.Fatalf("newServerWithDeps failed: %v", err)
	}
	return srv
}

func sampleFixtures() (uuid.UUID, uuid.UUID, *fakeDB) {
	archID := uuid.MustParse("550e8400-e29b-41d4-a716-446655440000")
	failedID := uuid.MustParse("660e8400-e29b-41d4-a716-446655440001")
	clipReadyID := uuid.MustParse("770e8400-e29b-41d4-a716-446655440002")
	clipQueuedID := uuid.MustParse("880e8400-e29b-41d4-a716-446655440003")
	clipFailedID := uuid.MustParse("990e8400-e29b-41d4-a716-446655440004")

	started := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	snapStart := int64(60000)
	snapEnd := int64(92000)
	vmaf := float32(95.42)

	fdb := &fakeDB{
		archives: map[uuid.UUID]*db.Archive{
			archID: {
				ID:                archID,
				Source:            db.SourceLive,
				Status:            db.StatusReady,
				ActiveCodec:       db.CodecAV1,
				Title:             `Games and Shit </script><script>alert(1)</script>`,
				Width:             1920,
				Height:            1080,
				FPS:               60,
				StartedAt:         started,
				DurationMS:        21_600_000,
				SourceSizeBytes:   19_300_000_000,
				ArchivedSizeBytes: 5_200_000_000,
				HLSH264Key:        "archives/" + archID.String() + "/h264/playlist.m3u8",
				HLSAV1Key:         "archives/" + archID.String() + "/av1/playlist.m3u8",
				SegmentIndexKey:   "archives/" + archID.String() + "/av1/segments.json",
				ThumbsVTTKey:      "archives/" + archID.String() + "/thumbs/thumbs.vtt",
				EmoteManifestKey:  "archives/" + archID.String() + "/chat/manifest.json",
				ChatChunkCount:    72,
				MutedSegments:     []db.MutedSegment{{OffsetMS: 300_000, DurationMS: 120_000}},
			},
			failedID: {
				ID:              failedID,
				Source:          db.SourceVODBackfill,
				Status:          db.StatusFailed,
				ActiveCodec:     db.CodecH264,
				Title:           "Failed Backfill Stream",
				Width:           1920,
				Height:          1080,
				FPS:             60,
				StartedAt:       started.Add(-24 * time.Hour),
				DurationMS:      7_200_000,
				SourceSizeBytes: 6_400_000_000,
				ErrorMessage:    "svt-av1 chunk failed",
			},
		},
		chapters: map[uuid.UUID][]db.ArchiveChapter{
			archID: {
				{
					ID:         1,
					ArchiveID:  archID,
					OffsetMS:   0,
					DurationMS: 3_600_000,
					GameID:     "509658",
					GameName:   "Just Chatting",
					BoxArtURL:  "https://static-cdn.jtvnw.net/ttv-boxart/509658-{width}x{height}.jpg",
				},
				{
					ID:         2,
					ArchiveID:  archID,
					OffsetMS:   3_600_000,
					DurationMS: 18_000_000,
					GameID:     "27471",
					GameName:   "Minecraft",
					BoxArtURL:  "https://static-cdn.jtvnw.net/ttv-boxart/27471-{width}x{height}.jpg",
				},
			},
		},
		viewerSamples: map[uuid.UUID][]db.ViewerSample{
			archID: {
				{ArchiveID: archID, OffsetMS: 0, ViewerCount: 8400},
				{ArchiveID: archID, OffsetMS: 3_600_000, ViewerCount: 12500},
				{ArchiveID: archID, OffsetMS: 10_800_000, ViewerCount: 15200},
				{ArchiveID: archID, OffsetMS: 21_600_000, ViewerCount: 9800},
			},
		},
		games: []db.GameOption{
			{GameID: "509658", GameName: "Just Chatting", ArchiveCount: 42},
			{GameID: "27471", GameName: "Minecraft", ArchiveCount: 18},
		},
		clips: map[uuid.UUID]*db.ClipJob{
			clipReadyID: {
				ID:             clipReadyID,
				ArchiveID:      archID,
				StartMS:        62000,
				EndMS:          90000,
				Mode:           db.ClipModeCopy,
				Status:         db.ClipReady,
				SnappedStartMS: &snapStart,
				SnappedEndMS:   &snapEnd,
				FilePath:       "archives/" + archID.String() + "/clips/" + clipReadyID.String() + ".mp4",
				FileSizeBytes:  14_200_000,
				CreatedAt:      started.Add(2 * time.Hour),
				ExpiresAt:      started.Add(26 * time.Hour),
			},
			clipQueuedID: {
				ID:        clipQueuedID,
				ArchiveID: archID,
				StartMS:   120000,
				EndMS:     150000,
				Mode:      db.ClipModeH264,
				Status:    db.ClipQueued,
				CreatedAt: started.Add(3 * time.Hour),
				ExpiresAt: started.Add(27 * time.Hour),
			},
			clipFailedID: {
				ID:           clipFailedID,
				ArchiveID:    archID,
				StartMS:      10000,
				EndMS:        20000,
				Mode:         db.ClipModeH264,
				Status:       db.ClipFailed,
				ErrorMessage: "nvenc timeout",
				CreatedAt:    started.Add(4 * time.Hour),
				ExpiresAt:    started.Add(28 * time.Hour),
			},
		},
		transcodeJobs: []db.TranscodeJob{
			{
				ID:          uuid.New(),
				ArchiveID:   archID,
				Status:      db.TranscodeCompleted,
				Codec:       db.CodecAV1,
				Preset:      5,
				ProgressPct: 100,
				ChunksTotal: 180,
				ChunksDone:  180,
				AvgVMAF:     &vmaf,
				InputBytes:  19_300_000_000,
				OutputBytes: 5_200_000_000,
				CreatedAt:   started.Add(6 * time.Hour),
			},
		},
	}

	return archID, clipReadyID, fdb
}

func TestValidateMediaKey(t *testing.T) {
	validUUID := "550e8400-e29b-41d4-a716-446655440000"

	valid := []string{
		"archives/" + validUUID + "/h264/playlist.m3u8",
		"archives/" + validUUID + "/h264/segments.json",
		"archives/" + validUUID + "/h264/seg_000000.ts",
		"archives/" + validUUID + "/av1/playlist.m3u8",
		"archives/" + validUUID + "/av1/init.mp4",
		"archives/" + validUUID + "/av1/segments.json",
		"archives/" + validUUID + "/av1/seg_012345.m4s",
		"archives/" + validUUID + "/thumbs/thumbs.vtt",
		"archives/" + validUUID + "/thumbs/sprite_000.webp",
		"archives/" + validUUID + "/thumbs/sprite_042.webp",
		"archives/" + validUUID + "/chat/manifest.json",
		"archives/" + validUUID + "/chat/chunk_0000.json.gz",
		"archives/" + validUUID + "/chat/chunk_0123.json.gz",
		"assets/emotes/7tv/01F6MDFCSR0000W57B00000000/2x.webp",
		"assets/emotes/twitch/521050/2x.webp",
		"assets/badges/subscriber/36/2x.png",
	}

	for _, k := range valid {
		got, err := ValidateMediaKey(k)
		if err != nil {
			t.Errorf("ValidateMediaKey(%q) unexpected error: %v", k, err)
		}
		if got != k {
			t.Errorf("ValidateMediaKey(%q) = %q, want %q", k, got, k)
		}
	}

	invalid := []string{
		"",
		"/" + "archives/" + validUUID + "/av1/playlist.m3u8",
		"archives/" + validUUID + "/clips/" + validUUID + ".mp4",
		"archives/" + validUUID + "/av1/../h264/playlist.m3u8",
		"assets/emotes/../../etc/passwd",
		"assets/emotes/./foo.webp",
		"assets/emotes/foo\\bar.webp",
		"assets/emotes/foo\x00.webp",
		"assets/emotes/",
		"assets/private/secret.txt",
		"archives/not-a-uuid/av1/playlist.m3u8",
		"archives/" + validUUID + "/vp9/playlist.m3u8",
		"archives/" + validUUID + "/av1/seg_123.m4s",
		"archives/" + validUUID + "/thumbs/sprite_12.webp",
		"archives/" + validUUID + "/chat/chunk_12.json.gz",
		"secret.env",
	}

	for _, k := range invalid {
		if _, err := ValidateMediaKey(k); err == nil {
			t.Errorf("ValidateMediaKey(%q) expected error, got nil", k)
		}
	}
}

func TestMediaAccelRedirectAndCacheHeaders(t *testing.T) {
	archID, clipReadyID, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.AdminUsername = "admin"
	cfg.AdminPassword = "secret"

	ingest := &fakeIngest{
		state: LiveState{
			State:      "recording",
			ArchiveID:  archID.String(),
			Title:      "Live Stream",
			GameName:   "Just Chatting",
			DurationMS: 650_000, // chunk 2 active
		},
	}

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 60, minGiB: 15}, &fakeCutter{}, ingest, &fakeTranscode{})

	tests := []struct {
		name           string
		path           string
		wantStatus     int
		wantPrefix     string
		wantCacheMatch string
	}{
		{
			name:           "immutable av1 segment uses cache prefix",
			path:           "/media/archives/" + archID.String() + "/av1/seg_000010.m4s",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_cache/forsen-vods/archives/",
			wantCacheMatch: "immutable",
		},
		{
			name:           "live playlist uses nocache prefix",
			path:           "/media/archives/" + archID.String() + "/h264/playlist.m3u8",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_nocache/forsen-vods/archives/",
			wantCacheMatch: "no-store",
		},
		{
			name:           "live archive manifest uses nocache prefix",
			path:           "/media/archives/" + archID.String() + "/chat/manifest.json",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_nocache/forsen-vods/archives/",
			wantCacheMatch: "no-store",
		},
		{
			name:           "live archive active tail chat chunk uses nocache prefix",
			path:           "/vod/" + archID.String() + "/chat/2",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_nocache/forsen-vods/archives/",
			wantCacheMatch: "no-store",
		},
		{
			name:           "live archive sealed old chat chunk uses cache prefix",
			path:           "/vod/" + archID.String() + "/chat/0",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_cache/forsen-vods/archives/",
			wantCacheMatch: "immutable",
		},
		{
			name:           "emote asset uses cache prefix",
			path:           "/media/assets/emotes/7tv/01F6/2x.webp",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_cache/forsen-vods/assets/",
			wantCacheMatch: "immutable",
		},
		{
			name:       "clip object rejected via /media/",
			path:       "/media/archives/" + archID.String() + "/clips/" + clipReadyID.String() + ".mp4",
			wantStatus: http.StatusNotFound,
		},
		{
			name:       "encoded traversal rejected",
			path:       "/media/assets/emotes/%2e%2e/secret.txt",
			wantStatus: http.StatusForbidden,
		},
		{
			name:           "clip download endpoint uses cache prefix and attachment disposition",
			path:           "/clips/" + clipReadyID.String() + "/download",
			wantStatus:     http.StatusOK,
			wantPrefix:     "/_minio_cache/forsen-vods/archives/",
			wantCacheMatch: "immutable",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Unauthenticated media requests must be rejected with 401.
			unauthRec := httptest.NewRecorder()
			srv.ServeHTTP(unauthRec, httptest.NewRequest(http.MethodGet, tc.path, nil))
			if unauthRec.Code != http.StatusUnauthorized {
				t.Fatalf("unauthenticated GET %s status = %d, want 401", tc.path, unauthRec.Code)
			}

			req := httptest.NewRequest(http.MethodGet, tc.path, nil)
			req.AddCookie(mustSessionCookie(t, srv, "viewer1"))
			rec := httptest.NewRecorder()
			srv.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("GET %s status = %d, want %d (body: %s)", tc.path, rec.Code, tc.wantStatus, rec.Body.String())
			}
			if tc.wantPrefix != "" {
				accel := rec.Header().Get("X-Accel-Redirect")
				if !strings.HasPrefix(accel, tc.wantPrefix) {
					t.Errorf("X-Accel-Redirect = %q, want prefix %q", accel, tc.wantPrefix)
				}
				if rec.Body.Len() != 0 {
					t.Errorf("X-Accel-Redirect response must have empty body, got %d bytes", rec.Body.Len())
				}
			}
			if tc.wantCacheMatch != "" {
				cc := rec.Header().Get("Cache-Control")
				if !strings.Contains(cc, tc.wantCacheMatch) {
					t.Errorf("Cache-Control = %q, want substring %q", cc, tc.wantCacheMatch)
				}
			}
		})
	}
}

func mustSessionCookie(t *testing.T, srv *Server, login string) *http.Cookie {
	t.Helper()
	if srv.cfg.SessionSecret == "" {
		srv.cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	}
	val, err := srv.signSession(SessionUser{
		TwitchID:    "12345",
		Login:       login,
		DisplayName: login,
		ExpiresAt:   time.Now().UTC().Add(time.Hour).Unix(),
	})
	if err != nil {
		t.Fatalf("signSession: %v", err)
	}
	return &http.Cookie{Name: sessionCookieName, Value: val}
}

func TestDevDirectMediaProxyOnlyInDevelopment(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	key := "archives/" + archID.String() + "/thumbs/thumbs.vtt"
	fstore := &fakeStore{objects: map[string][]byte{key: []byte("WEBVTT\n\n")}}

	// Production with empty NginxAccelCachePrefix must fail loudly (500).
	prodCfg := config.Defaults()
	prodCfg.AppEnv = "production"
	prodCfg.SessionSecret = "test-session-secret-0123456789abcdef"
	prodCfg.NginxAccelCachePrefix = ""
	prodSrv := newTestServer(t, prodCfg, fdb, fstore, &fakeQuota{freeGiB: 50, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})
	req := httptest.NewRequest(http.MethodGet, "/media/"+key, nil)
	req.AddCookie(mustSessionCookie(t, prodSrv, "viewer1"))
	rec := httptest.NewRecorder()
	prodSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("prod empty accel prefix status = %d, want 500", rec.Code)
	}

	// Explicit development mode with empty prefix serves directly.
	devCfg := config.Defaults()
	devCfg.AppEnv = "development"
	devCfg.SessionSecret = "test-session-secret-0123456789abcdef"
	devCfg.NginxAccelCachePrefix = ""
	devSrv := newTestServer(t, devCfg, fdb, fstore, &fakeQuota{freeGiB: 50, minGiB: 15}, &fakeCutter{}, &fakeIngest{state: LiveState{State: "idle"}}, &fakeTranscode{})
	req = httptest.NewRequest(http.MethodGet, "/media/"+key, nil)
	req.AddCookie(mustSessionCookie(t, devSrv, "viewer1"))
	rec = httptest.NewRecorder()
	devSrv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "WEBVTT\n\n" {
		t.Fatalf("dev direct proxy status=%d body=%q", rec.Code, rec.Body.String())
	}
}

func TestTemplateRenderingAndPages(t *testing.T) {
	archID, clipReadyID, fdb := sampleFixtures()
	clipQueuedID := uuid.MustParse("880e8400-e29b-41d4-a716-446655440003")
	clipFailedID := uuid.MustParse("990e8400-e29b-41d4-a716-446655440004")

	cfg := config.Defaults()
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	cfg.AdminTwitchLogins = []string{"shirogopher"}

	ingest := &fakeIngest{
		state: LiveState{
			State:       "recording",
			ArchiveID:   archID.String(),
			Title:       "Forsen Live Test",
			GameName:    "Minecraft",
			ViewerCount: 14200,
			DurationMS:  4_500_000,
		},
	}

	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 72.4, minGiB: 15}, &fakeCutter{running: 1}, ingest, &fakeTranscode{running: 1})
	userCookie := mustSessionCookie(t, srv, "viewer1")
	authedGet := func(target string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, target, nil)
		r.AddCookie(userCookie)
		return r
	}

	// 0. Unauthenticated GET / shows About + Sign in with Twitch landing page, and /vods redirects to /login.
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Sign in with Twitch to continue") || strings.Contains(rec.Body.String(), `id="vod-grid-partial"`) {
		t.Fatalf("unauthenticated GET / should render login/about page without VOD grid: status=%d", rec.Code)
	}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/vods", nil))
	if rec.Code != http.StatusFound || !strings.HasPrefix(rec.Header().Get("Location"), "/login") {
		t.Fatalf("unauthenticated GET /vods = %d loc=%q, want 302 /login", rec.Code, rec.Header().Get("Location"))
	}

	// 1. Authenticated Index full page
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/"))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET / status = %d, want 200", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "<!DOCTYPE html>") || !strings.Contains(body, `id="vod-grid-partial"`) {
		t.Errorf("GET / missing expected document shell or grid")
	}
	if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Errorf("missing nosniff header")
	}

	// 2. HTMX partial grid request returns ONLY fragment (no <!DOCTYPE html>)
	htmxReq := authedGet("/vods?codec=av1")
	htmxReq.Header.Set("HX-Request", "true")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, htmxReq)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vods HX status = %d, want 200", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "<!DOCTYPE html>") {
		t.Errorf("HTMX partial /vods unexpectedly returned full base layout")
	}
	if !strings.Contains(rec.Body.String(), `id="vod-grid-partial"`) {
		t.Errorf("HTMX partial /vods missing #vod-grid-partial")
	}

	// 3. VOD watch page + XSS JSON safety check
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/vod/"+archID.String()))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /vod/{id} status = %d, want 200", rec.Code)
	}
	vodBody := rec.Body.String()
	if strings.Contains(vodBody, "<script>alert(1)</script>") {
		t.Errorf("XSS payload was not escaped in vod page!")
	}
	if !strings.Contains(vodBody, "/static/js/player.js") || !strings.Contains(vodBody, "/static/js/chat.js") || !strings.Contains(vodBody, "/static/js/cutter.js") {
		t.Errorf("vod page missing ES module scripts")
	}
	if !strings.Contains(vodBody, "/media/archives/"+archID.String()+"/av1/playlist.m3u8") {
		t.Errorf("vod page missing active AV1 HLS playlist URL")
	}
	const cfgMarker = `<script id="vod-config" type="application/json">`
	startIdx := strings.Index(vodBody, cfgMarker)
	if startIdx < 0 {
		t.Fatalf("vod page missing vod-config json block")
	}
	rest := vodBody[startIdx+len(cfgMarker):]
	endIdx := strings.Index(rest, "</script>")
	if endIdx < 0 {
		t.Fatalf("vod page missing closing script tag for vod-config")
	}
	var parsedCfg vodPlayerConfig
	if err := json.Unmarshal([]byte(rest[:endIdx]), &parsedCfg); err != nil {
		t.Fatalf("vod-config JSON failed to unmarshal: %v", err)
	}
	if parsedCfg.ArchiveID != archID.String() || len(parsedCfg.Chapters) != 2 || len(parsedCfg.MutedSegments) != 1 {
		t.Errorf("unexpected vod-config payload: %+v", parsedCfg)
	}

	// 4. Clips page
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/clips"))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Recent Clips") {
		t.Fatalf("GET /clips failed: status=%d", rec.Code)
	}

	// 5. Clip status partials: queued polls every 1s, ready stops polling & shows download
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/clips/"+clipQueuedID.String()))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `hx-trigger="every 1s"`) {
		t.Errorf("queued clip partial should poll every 1s: %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/clips/"+clipReadyID.String()))
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), `hx-trigger="every 1s"`) || !strings.Contains(rec.Body.String(), "/clips/"+clipReadyID.String()+"/download") {
		t.Errorf("ready clip partial should stop polling and show download link: %s", rec.Body.String())
	}

	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/clips/"+clipFailedID.String()))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "nvenc timeout") {
		t.Errorf("failed clip partial should render error message: %s", rec.Body.String())
	}

	// 6. POST /clips
	form := url.Values{
		"archive_id": {archID.String()},
		"start_ms":   {"10000"},
		"end_ms":     {"40000"},
		"mode":       {"copy"},
	}
	postReq := httptest.NewRequest(http.MethodPost, "/clips", strings.NewReader(form.Encode()))
	postReq.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	postReq.Header.Set("HX-Request", "true")
	postReq.AddCookie(userCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, postReq)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `id="clip-status-card"`) {
		t.Fatalf("POST /clips failed: status=%d body=%s", rec.Code, rec.Body.String())
	}

	// 7. Live banner partial (live vs idle)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/partials/live-banner"))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Watch Live DVR") {
		t.Errorf("live banner missing live DVR CTA: %s", rec.Body.String())
	}

	ingest.state = LiveState{State: "idle"}
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, authedGet("/partials/live-banner"))
	if rec.Code != http.StatusOK || strings.Contains(rec.Body.String(), "Watch Live DVR") {
		t.Errorf("idle live banner should not show Watch Live DVR: %s", rec.Body.String())
	}

	// 8. Health API
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /api/health status = %d, want 200", rec.Code)
	}
	var h healthResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &h); err != nil {
		t.Fatalf("unmarshal health json: %v", err)
	}
	if h.Status != "ok" || h.DB != "ok" || h.MinIO != "ok" || h.TranscodeRunning != 1 || h.ClipsRunning != 1 {
		t.Errorf("unexpected health payload: %+v", h)
	}

	// 8b. Degraded health API returns 503 when DB is unreachable
	fdb.pingErr = errors.New("connection refused")
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/health", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /api/health degraded status = %d, want 503", rec.Code)
	}
	fdb.pingErr = nil

	// 9. Static assets embedded
	for _, assetPath := range []string{
		"/static/style.css",
		"/static/vendor/htmx.min.js",
		"/static/vendor/hls.min.js",
		"/static/js/player.js",
		"/static/js/cutter.js",
		"/static/js/chat.js",
	} {
		rec = httptest.NewRecorder()
		srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, assetPath, nil))
		if rec.Code != http.StatusOK || rec.Body.Len() == 0 {
			t.Errorf("GET %s failed: status=%d len=%d", assetPath, rec.Code, rec.Body.Len())
		}
	}
}

func TestAdminTwitchOAuthAndActions(t *testing.T) {
	archID, _, fdb := sampleFixtures()
	cfg := config.Defaults()
	cfg.PublicBaseURL = "https://vods.forsen.fun"
	cfg.TwitchClientID = "test-client-id"
	cfg.TwitchClientSecret = "test-client-secret"
	cfg.SessionSecret = "test-session-secret-0123456789abcdef"
	cfg.AdminTwitchLogins = []string{"shirogopher"}

	// Mock Twitch OAuth token & Helix users endpoints.
	mockUserLogin := "shirogopher"
	oauthMux := http.NewServeMux()
	oauthMux.HandleFunc("/oauth2/token", func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil || r.FormValue("code") != "good-code" {
			http.Error(w, "bad code", http.StatusBadRequest)
			return
		}
		if r.FormValue("redirect_uri") != "https://vods.forsen.fun/auth/twitch/callback" {
			t.Errorf("redirect_uri = %q", r.FormValue("redirect_uri"))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"access_token": "user-tok-123"})
	})
	oauthMux.HandleFunc("/helix/users", func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer user-tok-123" {
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"data": []map[string]any{{
				"id":                "82054454",
				"login":             mockUserLogin,
				"display_name":      mockUserLogin,
				"profile_image_url": "https://static-cdn.jtvnw.net/avatar.png",
			}},
		})
	})
	oauthSrv := httptest.NewServer(oauthMux)
	defer oauthSrv.Close()

	ingest := &fakeIngest{state: LiveState{State: "idle"}}
	tc := &fakeTranscode{}
	srv := newTestServer(t, cfg, fdb, &fakeStore{}, &fakeQuota{freeGiB: 65, minGiB: 15}, &fakeCutter{}, ingest, tc)
	srv.oauthAuthURL = oauthSrv.URL + "/oauth2/authorize"
	srv.oauthTokURL = oauthSrv.URL + "/oauth2/token"
	srv.oauthUserURL = oauthSrv.URL + "/helix/users"
	srv.oauthHTTP = oauthSrv.Client()

	// 1. Unauthenticated GET /admin -> 302 redirect to /auth/twitch/login
	rec := httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/admin", nil))
	if rec.Code != http.StatusFound || !strings.HasPrefix(rec.Header().Get("Location"), "/auth/twitch/login") {
		t.Fatalf("GET /admin without auth = %d loc=%q, want 302 to /auth/twitch/login", rec.Code, rec.Header().Get("Location"))
	}

	// 2. Full OAuth flow for non-admin viewer -> signed in, but GET /admin returns 403
	mockUserLogin = "randomviewer"
	loginRec := httptest.NewRecorder()
	srv.ServeHTTP(loginRec, httptest.NewRequest(http.MethodGet, "/auth/twitch/login", nil))
	if loginRec.Code != http.StatusFound {
		t.Fatalf("login status = %d", loginRec.Code)
	}
	authURL, _ := url.Parse(loginRec.Header().Get("Location"))
	stateParam := authURL.Query().Get("state")
	stateCookies := loginRec.Result().Cookies()

	cbReq := httptest.NewRequest(http.MethodGet, "/auth/twitch/callback?code=good-code&state="+url.QueryEscape(stateParam), nil)
	for _, c := range stateCookies {
		cbReq.AddCookie(c)
	}
	cbRec := httptest.NewRecorder()
	srv.ServeHTTP(cbRec, cbReq)
	if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/" {
		t.Fatalf("non-admin callback = %d loc=%q, want 302 /", cbRec.Code, cbRec.Header().Get("Location"))
	}
	var viewerCookie *http.Cookie
	for _, c := range cbRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			viewerCookie = c
		}
	}
	if viewerCookie == nil {
		t.Fatalf("missing session cookie")
	}

	adminReq := httptest.NewRequest(http.MethodGet, "/admin", nil)
	adminReq.AddCookie(viewerCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, adminReq)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("GET /admin as non-admin = %d, want 403", rec.Code)
	}

	// 3. Full OAuth flow for admin (shirogopher) -> redirects to /admin & grants full access
	mockUserLogin = "shirogopher"
	loginRec = httptest.NewRecorder()
	srv.ServeHTTP(loginRec, httptest.NewRequest(http.MethodGet, "/auth/twitch/login", nil))
	authURL, _ = url.Parse(loginRec.Header().Get("Location"))
	stateParam = authURL.Query().Get("state")

	cbReq = httptest.NewRequest(http.MethodGet, "/auth/twitch/callback?code=good-code&state="+url.QueryEscape(stateParam), nil)
	for _, c := range loginRec.Result().Cookies() {
		cbReq.AddCookie(c)
	}
	cbRec = httptest.NewRecorder()
	srv.ServeHTTP(cbRec, cbReq)
	if cbRec.Code != http.StatusFound || cbRec.Header().Get("Location") != "/admin" {
		t.Fatalf("admin callback = %d loc=%q, want 302 /admin", cbRec.Code, cbRec.Header().Get("Location"))
	}
	var adminCookie *http.Cookie
	for _, c := range cbRec.Result().Cookies() {
		if c.Name == sessionCookieName {
			adminCookie = c
		}
	}
	if adminCookie == nil {
		t.Fatalf("missing admin session cookie")
	}

	// Valid admin session -> 200
	req := httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /admin valid session = %d, want 200", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "System Administration") || !strings.Contains(rec.Body.String(), "shirogopher") {
		t.Errorf("GET /admin missing expected sections or username")
	}

	// Tampered cookie -> 302 to login
	badCookie := *adminCookie
	badCookie.Value = badCookie.Value + "tampered"
	req = httptest.NewRequest(http.MethodGet, "/admin", nil)
	req.AddCookie(&badCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusFound {
		t.Fatalf("tampered cookie status = %d, want 302", rec.Code)
	}

	// POST /admin/backfill without auth -> 401
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/admin/backfill", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("POST /admin/backfill without auth status = %d, want 401", rec.Code)
	}

	// POST /admin/backfill with admin cookie -> 200
	bfForm := url.Values{"vod_id": {"23456789"}, "limit": {"3"}}
	req = httptest.NewRequest(http.MethodPost, "/admin/backfill", strings.NewReader(bfForm.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || ingest.backfillCalls != 1 || ingest.lastVODID != "23456789" || ingest.lastLimit != 3 {
		t.Fatalf("POST /admin/backfill unexpected result: status=%d calls=%d vod=%q limit=%d",
			rec.Code, ingest.backfillCalls, ingest.lastVODID, ingest.lastLimit)
	}

	// POST /admin/transcode/{id}/retry with admin cookie -> 200 & notifies worker
	req = httptest.NewRequest(http.MethodPost, "/admin/transcode/"+archID.String()+"/retry", nil)
	req.AddCookie(adminCookie)
	rec = httptest.NewRecorder()
	srv.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || len(fdb.retriedIDs) != 1 || len(fdb.enqueuedIDs) != 1 || tc.notified != 1 {
		t.Fatalf("POST /admin/transcode/retry unexpected result: status=%d retried=%d enqueued=%d notified=%d",
			rec.Code, len(fdb.retriedIDs), len(fdb.enqueuedIDs), tc.notified)
	}
}

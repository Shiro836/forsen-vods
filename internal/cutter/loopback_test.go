package cutter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/dbtx"
	"github.com/Shiro836/forsen-vods/internal/jobs"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

type fakeObjectStore struct {
	mu           sync.Mutex
	objects      map[string][]byte
	segIndices   map[string]*mediautil.SegmentIndex
	deletedKeys  []string
	putStreamErr error
	onPutStart   func()
}

func newFakeObjectStore(initial map[string][]byte) *fakeObjectStore {
	objs := make(map[string][]byte, len(initial))
	for k, v := range initial {
		cp := make([]byte, len(v))
		copy(cp, v)
		objs[k] = cp
	}
	return &fakeObjectStore{objects: objs}
}

func (f *fakeObjectStore) GetStream(_ context.Context, key string) (io.ReadCloser, storage.ObjectInfo, error) {
	f.mu.Lock()
	data, ok := f.objects[key]
	if ok {
		cp := make([]byte, len(data))
		copy(cp, data)
		data = cp
	}
	f.mu.Unlock()
	if !ok {
		return nil, storage.ObjectInfo{}, fmt.Errorf("fake get %q: %w", key, storage.ErrNotFound)
	}
	return io.NopCloser(bytes.NewReader(data)), storage.ObjectInfo{
		Key:         key,
		Size:        int64(len(data)),
		ContentType: "application/octet-stream",
	}, nil
}

func (f *fakeObjectStore) GetSegmentIndex(_ context.Context, key string) (*mediautil.SegmentIndex, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.segIndices != nil {
		if idx, ok := f.segIndices[key]; ok {
			return idx, nil
		}
	}
	return nil, fmt.Errorf("fake seg index %q: %w", key, storage.ErrNotFound)
}

func (f *fakeObjectStore) PutFile(_ context.Context, key, filePath, _ string) (int64, error) {
	data, err := os.ReadFile(filePath)
	if err != nil {
		return 0, err
	}
	f.mu.Lock()
	f.objects[key] = data
	f.mu.Unlock()
	return int64(len(data)), nil
}

func (f *fakeObjectStore) PutStreamWithSize(_ context.Context, key string, r io.Reader, _ int64, _, _ string) (int64, error) {
	if f.onPutStart != nil {
		f.onPutStart()
	}
	if f.putStreamErr != nil {
		return 0, f.putStreamErr
	}
	data, err := io.ReadAll(r)
	if err != nil {
		return 0, err
	}
	f.mu.Lock()
	f.objects[key] = data
	f.mu.Unlock()
	return int64(len(data)), nil
}

func (f *fakeObjectStore) DeleteObject(_ context.Context, key string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletedKeys = append(f.deletedKeys, key)
	if _, ok := f.objects[key]; !ok {
		return fmt.Errorf("fake delete %q: %w", key, storage.ErrNotFound)
	}
	delete(f.objects, key)
	return nil
}

type fakeCutterDB struct {
	archive         *db.Archive
	reusableClip    *db.Clip
	reusableErr     error
	createClipCalls int
	lastCreateParam db.CreateClipParams
	completedKey    string
	completedSize   int64
	snappedStartMS  *int64
	snappedEndMS    *int64
}

type noopTx struct{}

func (noopTx) Commit(context.Context) error   { return nil }
func (noopTx) Rollback(context.Context) error { return nil }

func (f *fakeCutterDB) Begin(context.Context, dbtx.IsoLevel) (dbtx.Tx, error) {
	return noopTx{}, nil
}

func (f *fakeCutterDB) GetArchiveByID(_ context.Context, id uuid.UUID) (*db.Archive, error) {
	if f.archive == nil || f.archive.ID != id {
		return nil, db.ErrNotFound
	}
	return f.archive, nil
}

func (f *fakeCutterDB) FindReusableClip(_ context.Context, _ uuid.UUID, _, _ int64, _ string) (*db.Clip, error) {
	if f.reusableErr != nil {
		return nil, f.reusableErr
	}
	if f.reusableClip != nil {
		return f.reusableClip, nil
	}
	return nil, db.ErrNotFound
}

func (f *fakeCutterDB) CreateClip(_ context.Context, p db.CreateClipParams) (*db.Clip, error) {
	f.createClipCalls++
	f.lastCreateParam = p
	jobID := p.JobID
	return &db.Clip{
		ID:        p.ID,
		ArchiveID: p.ArchiveID,
		JobID:     &jobID,
		CreatedBy: p.CreatedBy,
		StartMS:   p.StartMS,
		EndMS:     p.EndMS,
		Format:    p.Format,
		Status:    db.ClipQueued,
		ExpiresAt: p.ExpiresAt,
	}, nil
}

func (f *fakeCutterDB) GetClip(_ context.Context, _ uuid.UUID) (*db.Clip, error) {
	return nil, db.ErrNotFound
}
func (f *fakeCutterDB) MarkClipRunning(_ context.Context, _ uuid.UUID) error { return nil }
func (f *fakeCutterDB) CompleteClip(_ context.Context, _ uuid.UUID, snappedStart, snappedEnd *int64, filePath string, fileSize int64) error {
	f.snappedStartMS = snappedStart
	f.snappedEndMS = snappedEnd
	f.completedKey = filePath
	f.completedSize = fileSize
	return nil
}
func (f *fakeCutterDB) FailClip(_ context.Context, _ uuid.UUID, _ string) error { return nil }

type fakeClipJobEnqueuer struct {
	createCalls atomic.Int32
	notifyCalls atomic.Int32
	lastParams  *jobs.CreateJobParams
}

func (f *fakeClipJobEnqueuer) CreateJobTx(_ context.Context, p *jobs.CreateJobParams) (*jobs.Job, error) {
	f.createCalls.Add(1)
	cp := *p
	f.lastParams = &cp
	return &jobs.Job{
		ID:             uuid.New(),
		ArchiveID:      p.ArchiveID,
		JobType:        p.JobType,
		Label:          p.Label,
		Status:         jobs.StatusPending,
		TimeoutSeconds: p.TimeoutSeconds,
	}, nil
}

func (f *fakeClipJobEnqueuer) NotifyEnqueued(_ *jobs.Job) {
	f.notifyCalls.Add(1)
}

func TestLoopbackServerAndPlaylists(t *testing.T) {
	store := newFakeObjectStore(map[string][]byte{
		"av1/init.mp4":       []byte("INIT-MP4-BYTES"),
		"av1/seg_000001.m4s": []byte("SEG-1-FMP4"),
		"av1/seg_000002.m4s": []byte("SEG-2-FMP4"),
		"ts/seg_000000.ts":   []byte("SEG-0-TS"),
		"ts/seg_000001.ts":   []byte("SEG-1-TS"),
		"ts/seg_000002.ts":   []byte("SEG-2-TS"),
		"clips/out.mp4":      []byte("VERIFY-MP4-BYTES"),
	})

	fmp4Idx := &mediautil.SegmentIndex{
		Version:   1,
		Container: containerFMP4,
		InitKey:   "av1/init.mp4",
		Segments: []mediautil.SegmentEntry{
			{Seq: 0, Key: "av1/seg_000000.m4s", StartMS: 0, DurationMS: 4000},
			{Seq: 1, Key: "av1/seg_000001.m4s", StartMS: 4000, DurationMS: 4500},
			{Seq: 2, Key: "av1/seg_000002.m4s", StartMS: 8500, DurationMS: 3800},
			{Seq: 3, Key: "av1/seg_000003.m4s", StartMS: 12300, DurationMS: 4000},
		},
	}

	lb, err := newLoopbackServer(store, fmp4Idx, 1, 2)
	if err != nil {
		t.Fatalf("newLoopbackServer(fmp4): %v", err)
	}
	defer func() { _ = lb.Close() }()

	client := &http.Client{Timeout: 5 * time.Second}
	host := lb.ln.Addr().String()

	getStatusBody := func(method, rawURL string) (int, string) {
		t.Helper()
		req, err := http.NewRequest(method, rawURL, nil)
		if err != nil {
			t.Fatalf("NewRequest(%s, %s): %v", method, rawURL, err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatalf("Do(%s, %s): %v", method, rawURL, err)
		}
		defer resp.Body.Close()
		b, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		return resp.StatusCode, string(b)
	}

	// Token enforcement and method checks.
	if code, _ := getStatusBody(http.MethodGet, "http://"+host+"/badtoken/init"); code != http.StatusNotFound {
		t.Fatalf("bad token status = %d, want 404", code)
	}
	if code, _ := getStatusBody(http.MethodGet, "http://"+host+"/init"); code != http.StatusNotFound {
		t.Fatalf("missing token status = %d, want 404", code)
	}
	if code, _ := getStatusBody(http.MethodPost, lb.BaseURL()+"/init"); code != http.StatusMethodNotAllowed {
		t.Fatalf("POST status = %d, want 405", code)
	}

	// Valid init and in-bounds segments return 200 with exact payloads.
	if code, body := getStatusBody(http.MethodGet, lb.BaseURL()+"/init"); code != http.StatusOK || body != "INIT-MP4-BYTES" {
		t.Fatalf("GET /init = (%d, %q), want (200, INIT-MP4-BYTES)", code, body)
	}
	if code, body := getStatusBody(http.MethodHead, lb.BaseURL()+"/init"); code != http.StatusOK || body != "" {
		t.Fatalf("HEAD /init = (%d, %q), want (200, empty)", code, body)
	}
	if code, body := getStatusBody(http.MethodGet, lb.BaseURL()+"/seg/1"); code != http.StatusOK || body != "SEG-1-FMP4" {
		t.Fatalf("GET /seg/1 = (%d, %q), want (200, SEG-1-FMP4)", code, body)
	}
	if code, body := getStatusBody(http.MethodGet, lb.BaseURL()+"/seg/2"); code != http.StatusOK || body != "SEG-2-FMP4" {
		t.Fatalf("GET /seg/2 = (%d, %q), want (200, SEG-2-FMP4)", code, body)
	}

	// Out-of-bounds and malformed segment indices return 404.
	for _, badPath := range []string{"/seg/0", "/seg/3", "/seg/-1", "/seg/abc", "/seg/1/extra", "/unknown"} {
		if code, _ := getStatusBody(http.MethodGet, lb.BaseURL()+badPath); code != http.StatusNotFound {
			t.Fatalf("GET %s status = %d, want 404", badPath, code)
		}
	}

	// /verify returns 404 until registered, then 200 streaming the verify key.
	if code, _ := getStatusBody(http.MethodGet, lb.VerifyURL()); code != http.StatusNotFound {
		t.Fatalf("unregistered /verify status = %d, want 404", code)
	}
	lb.SetVerifyKey("clips/out.mp4")
	if code, body := getStatusBody(http.MethodGet, lb.VerifyURL()); code != http.StatusOK || body != "VERIFY-MP4-BYTES" {
		t.Fatalf("registered /verify = (%d, %q), want (200, VERIFY-MP4-BYTES)", code, body)
	}

	// Verify fMP4 cut.m3u8 playlist contents.
	fmp4PlaylistPath := filepath.Join(t.TempDir(), "cut_fmp4.m3u8")
	if err := lb.WritePlaylist(fmp4PlaylistPath); err != nil {
		t.Fatalf("WritePlaylist(fmp4): %v", err)
	}
	fmp4Raw, err := os.ReadFile(fmp4PlaylistPath)
	if err != nil {
		t.Fatalf("read fmp4 playlist: %v", err)
	}
	wantFMP4 := strings.Join([]string{
		"#EXTM3U",
		"#EXT-X-VERSION:7",
		"#EXT-X-TARGETDURATION:5",
		"#EXT-X-MEDIA-SEQUENCE:0",
		"#EXT-X-PLAYLIST-TYPE:VOD",
		fmt.Sprintf(`#EXT-X-MAP:URI="%s/init.mp4"`, lb.BaseURL()),
		"#EXTINF:4.500,",
		lb.BaseURL() + "/seg/1.m4s",
		"#EXTINF:3.800,",
		lb.BaseURL() + "/seg/2.m4s",
		"#EXT-X-ENDLIST",
		"",
	}, "\n")
	if string(fmp4Raw) != wantFMP4 {
		t.Fatalf("fMP4 playlist mismatch:\ngot:\n%s\nwant:\n%s", string(fmp4Raw), wantFMP4)
	}

	// Verify MPEG-TS loopback & playlist with #EXT-X-DISCONTINUITY.
	tsIdx := &mediautil.SegmentIndex{
		Version:   1,
		Container: containerMPEGTS,
		Segments: []mediautil.SegmentEntry{
			{Seq: 0, Key: "ts/seg_000000.ts", StartMS: 0, DurationMS: 2000},
			{Seq: 1, Key: "ts/seg_000001.ts", StartMS: 2000, DurationMS: 2100, Discontinuity: true},
			{Seq: 2, Key: "ts/seg_000002.ts", StartMS: 4100, DurationMS: 2000},
		},
	}
	tsLB, err := newLoopbackServer(store, tsIdx, 0, 2)
	if err != nil {
		t.Fatalf("newLoopbackServer(mpegts): %v", err)
	}
	defer func() { _ = tsLB.Close() }()

	if code, _ := getStatusBody(http.MethodGet, tsLB.BaseURL()+"/init"); code != http.StatusNotFound {
		t.Fatalf("MPEG-TS /init status = %d, want 404", code)
	}
	tsPlaylistPath := filepath.Join(t.TempDir(), "cut_ts.m3u8")
	if err := tsLB.WritePlaylist(tsPlaylistPath); err != nil {
		t.Fatalf("WritePlaylist(mpegts): %v", err)
	}
	tsRaw, err := os.ReadFile(tsPlaylistPath)
	if err != nil {
		t.Fatalf("read mpegts playlist: %v", err)
	}
	wantTS := strings.Join([]string{
		"#EXTM3U",
		"#EXT-X-VERSION:3",
		"#EXT-X-TARGETDURATION:3",
		"#EXT-X-MEDIA-SEQUENCE:0",
		"#EXT-X-PLAYLIST-TYPE:VOD",
		"#EXTINF:2.000,",
		tsLB.BaseURL() + "/seg/0.ts",
		"#EXT-X-DISCONTINUITY",
		"#EXTINF:2.100,",
		tsLB.BaseURL() + "/seg/1.ts",
		"#EXTINF:2.000,",
		tsLB.BaseURL() + "/seg/2.ts",
		"#EXT-X-ENDLIST",
		"",
	}, "\n")
	if string(tsRaw) != wantTS {
		t.Fatalf("MPEG-TS playlist mismatch:\ngot:\n%s\nwant:\n%s", string(tsRaw), wantTS)
	}
}

func TestComputeCutTimeoutSeconds(t *testing.T) {
	cases := []struct {
		name   string
		base   time.Duration
		durMS  int64
		format string
		want   int
	}{
		{
			name:   "enforces 300s base floor",
			base:   60 * time.Second,
			durMS:  10_000,
			format: db.ClipModeCopy,
			want:   302,
		},
		{
			name:   "short h264 clip keeps configured base timeout",
			base:   1800 * time.Second,
			durMS:  60_000,
			format: db.ClipModeH264,
			want:   1800,
		},
		{
			name:   "10h h264 clip scales beyond base timeout",
			base:   1800 * time.Second,
			durMS:  10 * 3600 * 1000,
			format: db.ClipModeH264,
			want:   18_600,
		},
		{
			name:   "10h copy clip scales beyond base timeout",
			base:   1800 * time.Second,
			durMS:  10 * 3600 * 1000,
			format: db.ClipModeCopy,
			want:   9_300,
		},
		{
			name:   "caps at 24 hours",
			base:   1800 * time.Second,
			durMS:  100 * 3600 * 1000,
			format: db.ClipModeH264,
			want:   24 * 3600,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := computeCutTimeoutSeconds(tc.base, tc.durMS, tc.format); got != tc.want {
				t.Fatalf("computeCutTimeoutSeconds(%v, %d, %q) = %d, want %d",
					tc.base, tc.durMS, tc.format, got, tc.want)
			}
		})
	}
}

func TestSubmitClipDedupAndTimeout(t *testing.T) {
	archiveID := uuid.New()
	archive := &db.Archive{
		ID:              archiveID,
		DurationMS:      10 * 3600 * 1000, // 10h VOD
		SegmentIndexKey: "archives/test/av1/segments.json",
	}

	t.Run("reuses existing ready clip without creating duplicate job", func(t *testing.T) {
		existing := &db.Clip{
			ID:        uuid.New(),
			ArchiveID: archiveID,
			StartMS:   60_000,
			EndMS:     120_000,
			Format:    db.ClipModeCopy,
			Status:    db.ClipReady,
			FilePath:  "archives/test/clips/existing.mp4",
		}
		fdb := &fakeCutterDB{archive: archive, reusableClip: existing}
		jobEnq := &fakeClipJobEnqueuer{}

		svc := NewService(config.Defaults(), nil, nil, nil, nil)
		svc.db = fdb
		svc.SetJobService(jobEnq)

		got, err := svc.SubmitClip(context.Background(), archiveID, 60_000, 120_000, db.ClipModeCopy, "baj")
		if err != nil {
			t.Fatalf("SubmitClip: %v", err)
		}
		if got.ID != existing.ID {
			t.Fatalf("SubmitClip returned clip %s, want reused %s", got.ID, existing.ID)
		}
		if fdb.createClipCalls != 0 {
			t.Fatalf("CreateClip calls = %d, want 0", fdb.createClipCalls)
		}
		if jobEnq.notifyCalls.Load() != 0 {
			t.Fatalf("notify count = %d, want 0 when reusing clip", jobEnq.notifyCalls.Load())
		}
	})

	t.Run("creates new clip with dynamically scaled timeout on dedup miss", func(t *testing.T) {
		fdb := &fakeCutterDB{archive: archive}
		jobEnq := &fakeClipJobEnqueuer{}

		svc := NewService(config.Defaults(), nil, nil, nil, nil)
		svc.db = fdb
		svc.SetJobService(jobEnq)

		got, err := svc.SubmitClip(context.Background(), archiveID, 0, 10*3600*1000, db.ClipModeH264, "baj")
		if err != nil {
			t.Fatalf("SubmitClip: %v", err)
		}
		if got == nil || fdb.createClipCalls != 1 || jobEnq.createCalls.Load() != 1 {
			t.Fatalf("expected 1 CreateClip+CreateJobTx call, got clipCalls=%d jobCalls=%d clip=%v", fdb.createClipCalls, jobEnq.createCalls.Load(), got)
		}
		if jobEnq.lastParams == nil || jobEnq.lastParams.TimeoutSeconds != 18_600 {
			t.Fatalf("TimeoutSeconds = %+v, want 18600 for 10h h264 clip", jobEnq.lastParams)
		}
		if jobEnq.notifyCalls.Load() != 1 {
			t.Fatalf("notify count = %d, want 1", jobEnq.notifyCalls.Load())
		}
	})

	t.Run("propagates non-NotFound error from FindReusableClip", func(t *testing.T) {
		fdb := &fakeCutterDB{archive: archive, reusableErr: errors.New("db connection lost")}
		svc := NewService(config.Defaults(), nil, nil, nil, nil)
		svc.db = fdb

		if _, err := svc.SubmitClip(context.Background(), archiveID, 0, 60_000, db.ClipModeCopy, "baj"); err == nil {
			t.Fatal("expected error from FindReusableClip failure")
		}
		if fdb.createClipCalls != 0 {
			t.Fatalf("CreateClipWithJob calls = %d, want 0", fdb.createClipCalls)
		}
	})
}

func TestRunFFmpegToStorageAndLoopbackVerify(t *testing.T) {
	t.Run("ffmpeg failure triggers compensating delete and captures stderr", func(t *testing.T) {
		store := newFakeObjectStore(nil)
		cfg := config.Defaults()
		cfg.FFmpegBin = "/bin/sh"
		svc := NewService(cfg, nil, nil, nil, nil)
		svc.store = store

		_, err := svc.runFFmpegToStorage(
			context.Background(),
			uuid.New(),
			"archives/a/clips/fail.mp4",
			[]string{"-c", "printf 'partial'; printf 'boom stderr\\n' >&2; exit 1"},
		)
		if err == nil || !strings.Contains(err.Error(), "boom stderr") {
			t.Fatalf("expected error containing stderr tail, got %v", err)
		}
		store.mu.Lock()
		deleted := append([]string(nil), store.deletedKeys...)
		store.mu.Unlock()
		if len(deleted) != 1 || deleted[0] != "archives/a/clips/fail.mp4" {
			t.Fatalf("compensating deletes = %v, want [archives/a/clips/fail.mp4]", deleted)
		}
	})

	t.Run("upload failure cancels ffmpeg cleanly and triggers compensating delete", func(t *testing.T) {
		store := newFakeObjectStore(nil)
		store.putStreamErr = errors.New("minio unavailable")
		cfg := config.Defaults()
		cfg.FFmpegBin = "/bin/sh"
		svc := NewService(cfg, nil, nil, nil, nil)
		svc.store = store

		start := time.Now()
		_, err := svc.runFFmpegToStorage(
			context.Background(),
			uuid.New(),
			"archives/a/clips/uploadfail.mp4",
			[]string{"-c", "sleep 30"},
		)
		if err == nil {
			t.Fatal("expected error when PutStreamWithSize fails")
		}
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("expected ffmpeg cancellation to return promptly, took %v", elapsed)
		}
		store.mu.Lock()
		deleted := append([]string(nil), store.deletedKeys...)
		store.mu.Unlock()
		if len(deleted) != 1 || deleted[0] != "archives/a/clips/uploadfail.mp4" {
			t.Fatalf("compensating deletes = %v, want [archives/a/clips/uploadfail.mp4]", deleted)
		}
	})

	t.Run("streams fragmented 1080p mp4 via pipe:1 and verifies over loopback /verify", func(t *testing.T) {
		ffmpegPath, err1 := exec.LookPath("ffmpeg")
		ffprobePath, err2 := exec.LookPath("ffprobe")
		if err1 != nil || err2 != nil {
			t.Skip("ffmpeg/ffprobe not installed")
		}

		store := newFakeObjectStore(nil)
		cfg := config.Defaults()
		cfg.FFmpegBin = ffmpegPath
		cfg.FFprobeBin = ffprobePath
		svc := NewService(cfg, nil, nil, nil, nil)
		svc.store = store

		clipKey := "archives/a/clips/streamed1080p.mp4"
		args := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-f", "lavfi", "-i", "color=c=black:s=1920x1080:r=30:d=0.5",
			"-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
			"-movflags", "frag_keyframe+empty_moov+default_base_moof",
			"-f", "mp4",
			"pipe:1",
		}

		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		n, err := svc.runFFmpegToStorage(ctx, uuid.New(), clipKey, args)
		if err != nil {
			t.Fatalf("runFFmpegToStorage: %v", err)
		}
		if n <= 0 {
			t.Fatalf("uploaded size = %d, want > 0", n)
		}

		segIdx := &mediautil.SegmentIndex{
			Version:   1,
			Container: containerFMP4,
			InitKey:   "av1/init.mp4",
			Segments:  []mediautil.SegmentEntry{{Seq: 0, Key: "av1/seg_0.m4s", StartMS: 0, DurationMS: 4000}},
		}
		lb, err := newLoopbackServer(store, segIdx, 0, 0)
		if err != nil {
			t.Fatalf("newLoopbackServer: %v", err)
		}
		defer func() { _ = lb.Close() }()

		lb.SetVerifyKey(clipKey)
		if err := verifyOutputVideo(ctx, ffprobePath, lb.VerifyURL(), 1080); err != nil {
			t.Fatalf("verifyOutputVideo over loopback /verify failed: %v", err)
		}
		if err := verifyOutputVideo(ctx, ffprobePath, lb.VerifyURL(), 1440); err == nil {
			t.Fatal("expected verifyOutputVideo to reject mismatched expectedHeight 1440")
		}
	})
}

func TestWriteRangePlaylistAndVerifyOutputStrictness(t *testing.T) {
	store := newFakeObjectStore(map[string][]byte{
		"av1/init.mp4":       []byte("INIT"),
		"av1/seg_000000.m4s": []byte("S0"),
		"av1/seg_000001.m4s": []byte("S1"),
		"av1/seg_000002.m4s": []byte("S2"),
	})
	idx := &mediautil.SegmentIndex{
		Version:   1,
		Container: containerFMP4,
		InitKey:   "av1/init.mp4",
		Segments: []mediautil.SegmentEntry{
			{Seq: 0, Key: "av1/seg_000000.m4s", StartMS: 0, DurationMS: 4000},
			{Seq: 1, Key: "av1/seg_000001.m4s", StartMS: 4000, DurationMS: 4000},
			{Seq: 2, Key: "av1/seg_000002.m4s", StartMS: 8000, DurationMS: 4000},
		},
	}
	lb, err := newLoopbackServer(store, idx, 0, 2)
	if err != nil {
		t.Fatalf("newLoopbackServer: %v", err)
	}
	defer func() { _ = lb.Close() }()

	subPath := filepath.Join(t.TempDir(), "sub.m3u8")
	if err := lb.WriteRangePlaylist(subPath, 1, 2); err != nil {
		t.Fatalf("WriteRangePlaylist: %v", err)
	}
	raw, err := os.ReadFile(subPath)
	if err != nil {
		t.Fatal(err)
	}
	s := string(raw)
	if strings.Contains(s, "/seg/0.m4s") || !strings.Contains(s, "/seg/1.m4s") || !strings.Contains(s, "/seg/2.m4s") {
		t.Fatalf("unexpected subrange playlist:\n%s", s)
	}
	if err := lb.WriteRangePlaylist(subPath, 2, 1); err == nil {
		t.Fatal("expected error for inverted range")
	}
	if err := lb.WriteRangePlaylist(subPath, 0, 3); err == nil {
		t.Fatal("expected error for out-of-bounds range")
	}

	// Verify verifyOutputVideo rejects 10-bit H.264 and non-H.264 codecs.
	makeProbe := func(codec, pixFmt string) string {
		t.Helper()
		dir := t.TempDir()
		bin := filepath.Join(dir, "ffprobe-stub")
		body := fmt.Sprintf(`{"streams":[{"codec_name":%q,"width":1920,"height":1080,"pix_fmt":%q,"r_frame_rate":"60/1"}],"format":{"duration":"5.0"}}`, codec, pixFmt)
		if err := os.WriteFile(bin, []byte("#!/bin/sh\nprintf '%s' '"+body+"'\n"), 0o755); err != nil {
			t.Fatal(err)
		}
		return bin
	}
	if err := verifyOutputVideo(context.Background(), makeProbe("h264", "yuv420p10le"), "clip.mp4", 1080); err == nil {
		t.Fatal("expected verifyOutputVideo to reject 10-bit yuv420p10le H.264")
	}
	if err := verifyOutputVideo(context.Background(), makeProbe("av1", "yuv420p"), "clip.mp4", 1080); err == nil {
		t.Fatal("expected verifyOutputVideo to reject av1 codec for Mode B H.264")
	}
	if err := verifyOutputVideo(context.Background(), makeProbe("h264", "yuv420p"), "clip.mp4", 1080); err != nil {
		t.Fatalf("expected valid 8-bit 1080p h264 to pass, got %v", err)
	}
}

func TestRealTwitchSampleCopyAndParallelH264Cut(t *testing.T) {
	samplePath := filepath.Join("..", "..", "testdata", "twitch_h264_sample.ts")
	if _, err := os.Stat(samplePath); err != nil {
		t.Skipf("real Twitch sample %q not present locally: %v", samplePath, err)
	}
	ffmpegPath, err1 := exec.LookPath("ffmpeg")
	ffprobePath, err2 := exec.LookPath("ffprobe")
	if err1 != nil || err2 != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	dir := t.TempDir()
	av1MP4 := filepath.Join(dir, "av1_8bit.mp4")

	// Encode real Twitch sample to 8-bit AV1 with 2s GOP so 10s yields 5 independent CMAF segments
	// (exercising both Mode A keyframe snap and Mode B parallel multi-chunk NVENC cut!).
	hasNVENC := true
	nvArgs := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-hwaccel", "cuda", "-hwaccel_output_format", "cuda",
		"-i", samplePath,
		"-map", "0:v:0", "-map", "0:a:0",
		"-vf", "scale_cuda=format=nv12",
		"-c:v", "av1_nvenc", "-preset", "p5", "-tune", "hq", "-multipass", "disabled",
		"-rc", "vbr", "-cq", "40", "-b:v", "0", "-g", "120", "-forced-idr", "1",
		"-color_primaries", "bt709", "-color_trc", "bt709", "-colorspace", "bt709", "-color_range", "tv",
		"-bsf:v", "av1_metadata=color_primaries=1:transfer_characteristics=1:matrix_coefficients=1:color_range=tv",
		"-c:a", "copy", "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart+write_colr",
		av1MP4,
	}
	if err := mediautil.RunFFmpeg(ctx, ffmpegPath, nvArgs, "CUDA_VISIBLE_DEVICES=0"); err != nil {
		hasNVENC = false
		t.Logf("av1_nvenc unavailable (%v); encoding test fixture with 8-bit libsvtav1", err)
		svtArgs := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-i", samplePath,
			"-map", "0:v:0", "-map", "0:a:0",
			"-pix_fmt", "yuv420p", "-c:v", "libsvtav1", "-preset", "8", "-crf", "32",
			"-svtav1-params", "keyint=120:irefresh-type=2:color-primaries=bt709:transfer-characteristics=bt709:matrix-coefficients=bt709:color-range=tv",
			"-c:a", "copy", "-bsf:a", "aac_adtstoasc", "-movflags", "+faststart+write_colr",
			av1MP4,
		}
		if err := mediautil.RunFFmpeg(ctx, ffmpegPath, svtArgs); err != nil {
			t.Fatalf("encode 8-bit AV1 fixture: %v", err)
		}
	}

	cmafDir := filepath.Join(dir, "cmaf")
	if err := os.MkdirAll(cmafDir, 0o750); err != nil {
		t.Fatal(err)
	}
	playlistPath := filepath.Join(cmafDir, "playlist.m3u8")
	if err := mediautil.RunFFmpeg(ctx, ffmpegPath, []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-i", av1MP4, "-c", "copy",
		"-f", "hls", "-hls_time", "2", "-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4", "-hls_fmp4_init_filename", "init.mp4",
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", filepath.Join(cmafDir, "seg_%06d.m4s"),
		playlistPath,
	}); err != nil {
		t.Fatalf("package CMAF fixture: %v", err)
	}

	// Load CMAF segments into fakeObjectStore + SegmentIndex.
	archiveID := uuid.New()
	initKey := fmt.Sprintf("archives/%s/av1/init.mp4", archiveID)
	segIndexKey := fmt.Sprintf("archives/%s/av1/segments.json", archiveID)
	initData, err := os.ReadFile(filepath.Join(cmafDir, "init.mp4"))
	if err != nil {
		t.Fatal(err)
	}
	objs := map[string][]byte{initKey: initData}
	plRaw, err := os.ReadFile(playlistPath)
	if err != nil {
		t.Fatal(err)
	}
	var (
		segs      []mediautil.SegmentEntry
		curStart  int64
		pendingMS int64
	)
	for _, line := range strings.Split(string(plRaw), "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "#EXTINF:") {
			val := strings.TrimSuffix(strings.TrimPrefix(line, "#EXTINF:"), ",")
			sec, parseErr := strconv.ParseFloat(val, 64)
			if parseErr != nil {
				t.Fatalf("parse EXTINF %q: %v", line, parseErr)
			}
			pendingMS = int64(math.Round(sec * 1000))
		} else if strings.HasSuffix(line, ".m4s") {
			data, readErr := os.ReadFile(filepath.Join(cmafDir, line))
			if readErr != nil {
				t.Fatal(readErr)
			}
			key := fmt.Sprintf("archives/%s/av1/%s", archiveID, line)
			objs[key] = data
			segs = append(segs, mediautil.SegmentEntry{
				Seq:        len(segs),
				Key:        key,
				StartMS:    curStart,
				DurationMS: pendingMS,
				Bytes:      int64(len(data)),
			})
			curStart += pendingMS
		}
	}
	if len(segs) < 4 {
		t.Fatalf("expected >=4 CMAF segments for parallel test, got %d", len(segs))
	}

	segIdx := &mediautil.SegmentIndex{
		Version:         1,
		ArchiveID:       archiveID.String(),
		Codec:           db.CodecAV1,
		Container:       containerFMP4,
		Width:           1920,
		Height:          1080,
		FPS:             60,
		InitKey:         initKey,
		TotalDurationMS: curStart,
		Segments:        segs,
	}
	store := newFakeObjectStore(objs)
	store.segIndices = map[string]*mediautil.SegmentIndex{segIndexKey: segIdx}

	archive := &db.Archive{
		ID:              archiveID,
		ActiveCodec:     db.CodecAV1,
		Width:           1920,
		Height:          1080,
		FPS:             60,
		DurationMS:      curStart,
		SegmentIndexKey: segIndexKey,
	}

	probeClip := func(mp4Bytes []byte) (vCodec, vPixFmt string, vStart, vDur, aDur float64) {
		t.Helper()
		p := filepath.Join(t.TempDir(), "clip.mp4")
		if err := os.WriteFile(p, mp4Bytes, 0o600); err != nil {
			t.Fatal(err)
		}
		out, err := exec.Command(ffprobePath, "-v", "error", "-print_format", "json", "-show_streams", "-show_format", p).CombinedOutput()
		if err != nil {
			t.Fatalf("ffprobe clip failed: %v (%s)", err, string(out))
		}
		var parsed struct {
			Streams []struct {
				CodecType string `json:"codec_type"`
				CodecName string `json:"codec_name"`
				PixFmt    string `json:"pix_fmt"`
				StartTime string `json:"start_time"`
				Duration  string `json:"duration"`
			} `json:"streams"`
		}
		if err := json.Unmarshal(out, &parsed); err != nil {
			t.Fatal(err)
		}
		for _, st := range parsed.Streams {
			switch st.CodecType {
			case "video":
				vCodec = st.CodecName
				vPixFmt = st.PixFmt
				vStart, _ = strconv.ParseFloat(st.StartTime, 64)
				vDur, _ = strconv.ParseFloat(st.Duration, 64)
			case "audio":
				aDur, _ = strconv.ParseFloat(st.Duration, 64)
			}
		}
		return
	}

	// 1. Mode A (copy) clip starting mid-segment (2500ms..8500ms) snaps cleanly to segment keyframe.
	t.Run("Mode A copy snaps to keyframe with zero missing initial video", func(t *testing.T) {
		cfg := config.Defaults()
		cfg.TmpDir = t.TempDir()
		cfg.TmpMinFreeGiB = 1
		cfg.FFmpegBin = ffmpegPath
		cfg.FFprobeBin = ffprobePath
		qg, err := storage.NewQuotaGuard(cfg.TmpDir, 1)
		if err != nil {
			t.Fatal(err)
		}
		fdb := &fakeCutterDB{archive: archive}
		svc := NewService(cfg, nil, nil, qg, nil)
		svc.db = fdb
		svc.store = store

		clip := &db.Clip{
			ID:        uuid.New(),
			ArchiveID: archiveID,
			StartMS:   2500,
			EndMS:     8500,
			Format:    db.ClipModeCopy,
		}
		if err := svc.processClip(ctx, clip); err != nil {
			t.Fatalf("Mode A processClip failed: %v", err)
		}
		if fdb.snappedStartMS == nil || *fdb.snappedStartMS != segs[1].StartMS {
			t.Fatalf("snappedStartMS = %v, want seg[1].StartMS=%d", fdb.snappedStartMS, segs[1].StartMS)
		}
		vCodec, vPixFmt, vStart, vDur, aDur := probeClip(store.objects[fdb.completedKey])
		if vCodec != "av1" || vPixFmt != "yuv420p" {
			t.Fatalf("Mode A output = (%s, %s), want (av1, yuv420p)", vCodec, vPixFmt)
		}
		if vStart > 0.2 {
			t.Fatalf("Mode A video start_time = %.3fs (dropped leading video before IDR!); want <= 0.2s", vStart)
		}
		if math.Abs(vDur-aDur) > 0.25 {
			t.Fatalf("Mode A A/V duration mismatch: video=%.3fs audio=%.3fs", vDur, aDur)
		}
	})

	// 2. Mode B (h264) parallel multi-chunk NVENC cut across 8-bit AV1 CMAF.
	t.Run("Mode B parallel multi-chunk h264_nvenc cut produces frame-accurate 8-bit 1080p H.264", func(t *testing.T) {
		if !hasNVENC {
			t.Skip("CUDA NVENC unavailable on host")
		}
		cfg := config.Defaults()
		cfg.TmpDir = t.TempDir()
		cfg.TmpMinFreeGiB = 1
		cfg.FFmpegBin = ffmpegPath
		cfg.FFprobeBin = ffprobePath
		cfg.CutEncoder = "nvenc"
		cfg.NVENCSlots = []int{0, 0} // exercise parallel multi-chunk path on GPU 0
		qg, err := storage.NewQuotaGuard(cfg.TmpDir, 1)
		if err != nil {
			t.Fatal(err)
		}
		fdb := &fakeCutterDB{archive: archive}
		svc := NewService(cfg, nil, nil, qg, nil)
		svc.db = fdb
		svc.store = store

		clip := &db.Clip{
			ID:        uuid.New(),
			ArchiveID: archiveID,
			StartMS:   1500,
			EndMS:     8500, // 7.000s spanning segments 0..4 (5 segments -> parallel!)
			Format:    db.ClipModeH264,
		}
		if err := svc.processClip(ctx, clip); err != nil {
			t.Fatalf("Mode B parallel processClip failed: %v", err)
		}
		vCodec, vPixFmt, vStart, vDur, aDur := probeClip(store.objects[fdb.completedKey])
		if vCodec != "h264" || vPixFmt != "yuv420p" {
			t.Fatalf("Mode B output = (%s, %s), want (h264, yuv420p)", vCodec, vPixFmt)
		}
		if vStart > 0.1 {
			t.Fatalf("Mode B video start_time = %.3fs, want <= 0.1s", vStart)
		}
		if math.Abs(vDur-7.0) > 0.25 {
			t.Fatalf("Mode B video duration = %.3fs, want ~7.000s", vDur)
		}
		if math.Abs(vDur-aDur) > 0.15 {
			t.Fatalf("Mode B A/V duration drift: video=%.3fs audio=%.3fs", vDur, aDur)
		}
		t.Logf("Mode B parallel h264_nvenc clip verified: codec=%s pix_fmt=%s vDur=%.3fs aDur=%.3fs", vCodec, vPixFmt, vDur, aDur)
	})
}

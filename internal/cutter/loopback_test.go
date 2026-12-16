package cutter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

type fakeObjectStore struct {
	mu           sync.Mutex
	objects      map[string][]byte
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

func (f *fakeObjectStore) GetSegmentIndex(_ context.Context, _ string) (*storage.SegmentIndex, error) {
	return nil, errors.New("not implemented")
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
	lastCreateParam db.CreateClipWithJobParams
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

func (f *fakeCutterDB) CreateClipWithJob(_ context.Context, p db.CreateClipWithJobParams) (*db.Clip, error) {
	f.createClipCalls++
	f.lastCreateParam = p
	return &db.Clip{
		ID:        uuid.New(),
		ArchiveID: p.ArchiveID,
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
func (f *fakeCutterDB) CompleteClip(_ context.Context, _ uuid.UUID, _, _ *int64, _ string, _ int64) error {
	return nil
}
func (f *fakeCutterDB) FailClip(_ context.Context, _ uuid.UUID, _ string) error { return nil }

type fakeWakeup struct {
	count atomic.Int32
}

func (w *fakeWakeup) Notify() {
	w.count.Add(1)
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

	fmp4Idx := &storage.SegmentIndex{
		Version:   1,
		Container: containerFMP4,
		InitKey:   "av1/init.mp4",
		Segments: []storage.SegmentEntry{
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
		fmt.Sprintf(`#EXT-X-MAP:URI="%s/init"`, lb.BaseURL()),
		"#EXTINF:4.500,",
		lb.BaseURL() + "/seg/1",
		"#EXTINF:3.800,",
		lb.BaseURL() + "/seg/2",
		"#EXT-X-ENDLIST",
		"",
	}, "\n")
	if string(fmp4Raw) != wantFMP4 {
		t.Fatalf("fMP4 playlist mismatch:\ngot:\n%s\nwant:\n%s", string(fmp4Raw), wantFMP4)
	}

	// Verify MPEG-TS loopback & playlist with #EXT-X-DISCONTINUITY.
	tsIdx := &storage.SegmentIndex{
		Version:   1,
		Container: containerMPEGTS,
		Segments: []storage.SegmentEntry{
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
		tsLB.BaseURL() + "/seg/0",
		"#EXT-X-DISCONTINUITY",
		"#EXTINF:2.100,",
		tsLB.BaseURL() + "/seg/1",
		"#EXTINF:2.000,",
		tsLB.BaseURL() + "/seg/2",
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
		wake := &fakeWakeup{}

		svc := NewService(config.Defaults(), nil, nil, nil, nil)
		svc.db = fdb
		svc.SetWakeupNotifier(wake)

		got, err := svc.SubmitClip(context.Background(), archiveID, 60_000, 120_000, db.ClipModeCopy, "baj")
		if err != nil {
			t.Fatalf("SubmitClip: %v", err)
		}
		if got.ID != existing.ID {
			t.Fatalf("SubmitClip returned clip %s, want reused %s", got.ID, existing.ID)
		}
		if fdb.createClipCalls != 0 {
			t.Fatalf("CreateClipWithJob calls = %d, want 0", fdb.createClipCalls)
		}
		if wake.count.Load() != 0 {
			t.Fatalf("wakeup count = %d, want 0 when reusing clip", wake.count.Load())
		}
	})

	t.Run("creates new clip with dynamically scaled timeout on dedup miss", func(t *testing.T) {
		fdb := &fakeCutterDB{archive: archive}
		wake := &fakeWakeup{}

		svc := NewService(config.Defaults(), nil, nil, nil, nil)
		svc.db = fdb
		svc.SetWakeupNotifier(wake)

		got, err := svc.SubmitClip(context.Background(), archiveID, 0, 10*3600*1000, db.ClipModeH264, "baj")
		if err != nil {
			t.Fatalf("SubmitClip: %v", err)
		}
		if got == nil || fdb.createClipCalls != 1 {
			t.Fatalf("expected 1 CreateClipWithJob call, got calls=%d clip=%v", fdb.createClipCalls, got)
		}
		if fdb.lastCreateParam.TimeoutSeconds != 18_600 {
			t.Fatalf("TimeoutSeconds = %d, want 18600 for 10h h264 clip", fdb.lastCreateParam.TimeoutSeconds)
		}
		if wake.count.Load() != 1 {
			t.Fatalf("wakeup count = %d, want 1", wake.count.Load())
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

		segIdx := &storage.SegmentIndex{
			Version:   1,
			Container: containerFMP4,
			InitKey:   "av1/init.mp4",
			Segments:  []storage.SegmentEntry{{Seq: 0, Key: "av1/seg_0.m4s", StartMS: 0, DurationMS: 4000}},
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

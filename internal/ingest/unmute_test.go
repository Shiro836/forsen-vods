package ingest

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/transcode"
)

func TestPartitionWindowsByAOAvailability(t *testing.T) {
	aoSegs := []ArchiveOrgHLSSegment{
		{Index: 0, StartMS: 0, DurationMS: 10_000, Muted: false},
		{Index: 1, StartMS: 10_000, DurationMS: 10_000, Muted: false},
		{Index: 2, StartMS: 20_000, DurationMS: 10_000, Muted: true},
		{Index: 3, StartMS: 30_000, DurationMS: 10_000, Muted: true},
		{Index: 4, StartMS: 40_000, DurationMS: 10_000, Muted: false},
	}
	windows := []db.MutedSegment{
		{OffsetMS: 10_000, DurationMS: 40_000}, // [10s..50s]: 10-20 ok, 20-40 unrecov, 40-50 ok
	}
	got := partitionWindowsByAOAvailability(windows, aoSegs)
	if len(got) != 3 {
		t.Fatalf("len = %d, want 3: %+v", len(got), got)
	}
	if !got[0].Recoverable || got[0].StartMS != 10_000 || got[0].EndMS != 20_000 {
		t.Errorf("got[0] = %+v, want recoverable [10000..20000]", got[0])
	}
	if got[1].Recoverable || got[1].StartMS != 20_000 || got[1].EndMS != 40_000 {
		t.Errorf("got[1] = %+v, want unrecoverable [20000..40000]", got[1])
	}
	if !got[2].Recoverable || got[2].StartMS != 40_000 || got[2].EndMS != 50_000 {
		t.Errorf("got[2] = %+v, want recoverable [40000..50000]", got[2])
	}
}

func TestRewriteCMAFPlaylistKeys(t *testing.T) {
	pl := "#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-MAP:URI=\"init.mp4\"\n#EXTINF:4.000000,\nseg_000000.m4s\n#EXTINF:4.000000,\nseg_000001.m4s\n#EXTINF:4.000000,\nseg_000002.m4s\n#EXT-X-ENDLIST\n"
	got, n := rewriteCMAFPlaylistKeys(pl, map[string]string{
		"seg_000001.m4s": "stitch_000001.m4s",
	})
	if n != 1 {
		t.Fatalf("replaced = %d, want 1", n)
	}
	if !strings.Contains(got, "#EXTINF:4.000000,\nstitch_000001.m4s\n") {
		t.Fatalf("unexpected rewritten playlist:\n%s", got)
	}
	if strings.Contains(got, "seg_000001.m4s") {
		t.Fatalf("old segment key remained:\n%s", got)
	}
}

type fakeUnmuteDB struct {
	mu           sync.Mutex
	archives     map[uuid.UUID]db.Archive
	aoMatches    map[uuid.UUID]string
	updatedMuted map[uuid.UUID][]db.MutedSegment
	updatedSize  map[uuid.UUID]int64
}

func (f *fakeUnmuteDB) GetArchiveByID(_ context.Context, id uuid.UUID) (*db.Archive, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	a, ok := f.archives[id]
	if !ok {
		return nil, db.ErrNotFound
	}
	cp := a
	return &cp, nil
}

func (f *fakeUnmuteDB) ListReadyAV1ArchivesForUnmute(_ context.Context) ([]db.Archive, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []db.Archive
	for _, a := range f.archives {
		out = append(out, a)
	}
	return out, nil
}

func (f *fakeUnmuteDB) FindArchiveOrgHLSMatch(_ context.Context, archive *db.Archive) (string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.aoMatches[archive.ID], nil
}

func (f *fakeUnmuteDB) UpdateArchiveMutedAndSize(_ context.Context, archiveID uuid.UUID, muted []db.MutedSegment, archivedSizeBytes int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	a := f.archives[archiveID]
	a.MutedSegments = append([]db.MutedSegment(nil), muted...)
	if archivedSizeBytes > 0 {
		a.ArchivedSizeBytes = archivedSizeBytes
	}
	f.archives[archiveID] = a
	if f.updatedMuted == nil {
		f.updatedMuted = make(map[uuid.UUID][]db.MutedSegment)
	}
	if f.updatedSize == nil {
		f.updatedSize = make(map[uuid.UUID]int64)
	}
	f.updatedMuted[archiveID] = append([]db.MutedSegment(nil), muted...)
	f.updatedSize[archiveID] = archivedSizeBytes
	return nil
}

type fakeUnmuteStorage struct {
	mu      sync.Mutex
	objects map[string][]byte
	deleted []string
}

func (s *fakeUnmuteStorage) GetBytes(_ context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.objects[key]
	if !ok {
		return nil, fmt.Errorf("missing %s", key)
	}
	return append([]byte(nil), b...), nil
}

func (s *fakeUnmuteStorage) GetSegmentIndex(ctx context.Context, key string) (*mediautil.SegmentIndex, error) {
	b, err := s.GetBytes(ctx, key)
	if err != nil {
		return nil, err
	}
	return mediautil.UnmarshalSegmentIndex(b)
}

func (s *fakeUnmuteStorage) DownloadToFile(ctx context.Context, key, dstPath string) (int64, error) {
	b, err := s.GetBytes(ctx, key)
	if err != nil {
		return 0, err
	}
	if err := os.WriteFile(dstPath, b, 0o600); err != nil {
		return 0, err
	}
	return int64(len(b)), nil
}

func (s *fakeUnmuteStorage) PutBytes(_ context.Context, key string, data []byte, _, _ string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[key] = append([]byte(nil), data...)
	return nil
}

func (s *fakeUnmuteStorage) PutFile(_ context.Context, key, filePath, _ string) (int64, error) {
	b, err := os.ReadFile(filePath)
	if err != nil {
		return 0, err
	}
	s.mu.Lock()
	s.objects[key] = b
	s.mu.Unlock()
	return int64(len(b)), nil
}

func (s *fakeUnmuteStorage) PutSegmentIndex(ctx context.Context, key string, idx *mediautil.SegmentIndex) error {
	b, err := mediautil.MarshalSegmentIndex(idx)
	if err != nil {
		return err
	}
	return s.PutBytes(ctx, key, b, "application/json", "")
}

func (s *fakeUnmuteStorage) Head(_ context.Context, key string) (storage.ObjectInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.objects[key]
	if !ok {
		return storage.ObjectInfo{}, fmt.Errorf("missing %s", key)
	}
	return storage.ObjectInfo{Key: key, Size: int64(len(b))}, nil
}

func (s *fakeUnmuteStorage) DeleteObject(_ context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.objects, key)
	s.deleted = append(s.deleted, key)
	return nil
}

type fakePlanResolver struct {
	plan *ArchiveOrgHLSPlan
}

func (r *fakePlanResolver) ResolvePlan(_ context.Context, _ string, _ time.Time) (*ArchiveOrgHLSPlan, error) {
	return r.plan, nil
}

func TestUnmuterEndToEndAV1(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	// Check libsvtav1 availability for 1080p AV1 fixture.
	encCheck, err := exec.Command("ffmpeg", "-hide_banner", "-encoders").CombinedOutput()
	if err != nil || !strings.Contains(string(encCheck), "libsvtav1") {
		t.Skip("libsvtav1 not available in test environment")
	}

	ctx := context.Background()
	dir := t.TempDir()

	// Build 12s 1920x1080 AV1 CMAF VOD (3x 4s segments) with [4s..8s] muted,
	// plus matching 12s unmuted MPEG-TS segment served via httptest.
	unmutedTSPath := filepath.Join(dir, "unmuted_0.ts")
	runUnmuteTestFFmpeg(t,
		"-f", "lavfi", "-i", "color=c=0x112233:s=1920x1080:r=30:d=12",
		"-f", "lavfi", "-i", "aevalsrc=0.4*sin(2*PI*(300+40*t)*t)|0.4*sin(2*PI*(300+40*t)*t):s=48000:d=12",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "120", "-keyint_min", "120", "-sc_threshold", "0", "-pix_fmt", "yuv420p",
		"-c:a", "aac", "-b:a", "128k",
		"-f", "mpegts", unmutedTSPath,
	)

	mutedAV1MP4 := filepath.Join(dir, "muted_av1.mp4")
	runUnmuteTestFFmpeg(t,
		"-i", unmutedTSPath,
		"-c:v", "libsvtav1", "-preset", "12", "-crf", "50", "-pix_fmt", "yuv420p",
		"-svtav1-params", "keyint=120:irefresh-type=2:scd=0:lp=2",
		"-af", "volume=enable='between(t,3.9,8.1)':volume=0",
		"-c:a", "aac", "-b:a", "128k",
		mutedAV1MP4,
	)

	cmafDir := filepath.Join(dir, "cmaf")
	if err := os.MkdirAll(cmafDir, 0o750); err != nil {
		t.Fatal(err)
	}
	plPath := filepath.Join(cmafDir, "playlist.m3u8")
	runUnmuteTestFFmpeg(t,
		"-i", mutedAV1MP4,
		"-c", "copy",
		"-f", "hls", "-hls_time", "4", "-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4", "-hls_fmp4_init_filename", "init.mp4",
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", filepath.Join(cmafDir, "seg_%06d.m4s"),
		plPath,
	)

	archID := uuid.New()
	plBytes, err := os.ReadFile(plPath)
	if err != nil {
		t.Fatal(err)
	}
	segIdx, err := transcode.ParsePackagedPlaylist(plBytes, archID.String(), 1920, 1080, 30, func(fn string) (int64, error) {
		st, stErr := os.Stat(filepath.Join(cmafDir, fn))
		if stErr != nil {
			return 0, stErr
		}
		return st.Size(), nil
	})
	if err != nil {
		t.Fatalf("ParsePackagedPlaylist: %v", err)
	}

	fakeStore := &fakeUnmuteStorage{objects: make(map[string][]byte)}
	initBytes, _ := os.ReadFile(filepath.Join(cmafDir, "init.mp4"))
	fakeStore.objects[segIdx.InitKey] = initBytes
	var origTotalSize int64 = int64(len(initBytes) + len(plBytes))
	for _, seg := range segIdx.Segments {
		b, _ := os.ReadFile(filepath.Join(cmafDir, filepath.Base(seg.Key)))
		fakeStore.objects[seg.Key] = b
		origTotalSize += int64(len(b))
	}
	av1Prefix := fmt.Sprintf("archives/%s/av1", archID)
	fakeStore.objects[av1Prefix+"/playlist.m3u8"] = plBytes
	if err := fakeStore.PutSegmentIndex(ctx, av1Prefix+"/segments.json", segIdx); err != nil {
		t.Fatal(err)
	}

	unmutedTSBytes, err := os.ReadFile(unmutedTSPath)
	if err != nil {
		t.Fatal(err)
	}
	aoSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/0.ts" {
			_, _ = w.Write(unmutedTSBytes)
			return
		}
		http.NotFound(w, r)
	}))
	defer aoSrv.Close()

	fakeDB := &fakeUnmuteDB{
		archives: map[uuid.UUID]db.Archive{
			archID: {
				ID:                archID,
				Source:            db.SourceVODBackfill,
				Status:            db.StatusReady,
				ActiveCodec:       db.CodecAV1,
				Width:             1920,
				Height:            1080,
				FPS:               30,
				StartedAt:         time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC),
				DurationMS:        segIdx.TotalDurationMS,
				ArchivedSizeBytes: origTotalSize,
				HLSAV1Key:         av1Prefix + "/playlist.m3u8",
				SegmentIndexKey:   av1Prefix + "/segments.json",
				MutedSegments:     []db.MutedSegment{{OffsetMS: 4_000, DurationMS: 4_000}},
			},
		},
		aoMatches: map[uuid.UUID]string{
			archID: "forsen-20261212-150000",
		},
	}

	quota, err := storage.NewQuotaGuard(t.TempDir(), 1)
	if err != nil {
		t.Fatal(err)
	}

	unmuter, err := NewUnmuter(UnmuteDeps{
		DB:    fakeDB,
		Store: fakeStore,
		Quota: quota,
		ArchiveOrg: &fakePlanResolver{
			plan: &ArchiveOrgHLSPlan{
				Identifier:      "forsen-20261212-150000",
				TotalDurationMS: segIdx.TotalDurationMS,
				Segments: []ArchiveOrgHLSSegment{
					{Index: 0, StartMS: 0, DurationMS: segIdx.TotalDurationMS, URL: aoSrv.URL + "/0.ts", Muted: false},
				},
			},
		},
		HTTPClient: aoSrv.Client(),
		MinFreeGiB: 1,
	})
	if err != nil {
		t.Fatal(err)
	}

	report, err := unmuter.Run(ctx, UnmuteOptions{ArchiveID: archID})
	if err != nil {
		t.Fatalf("Unmuter.Run failed: %v (report=%+v)", err, report)
	}
	if report.Patched != 1 || report.SegmentsPatched != 1 {
		t.Fatalf("unexpected report: %+v", report)
	}

	// Verify playlist & segments.json now point to stitch_000001.m4s, old seg_000001.m4s deleted, DB muted cleared!
	newPL := string(fakeStore.objects[av1Prefix+"/playlist.m3u8"])
	if !strings.Contains(newPL, "stitch_000001.m4s") || strings.Contains(newPL, "seg_000001.m4s") {
		t.Fatalf("playlist not updated properly:\n%s", newPL)
	}
	if _, stillThere := fakeStore.objects[av1Prefix+"/seg_000001.m4s"]; stillThere {
		t.Errorf("expected old muted seg_000001.m4s to be deleted")
	}
	if len(fakeDB.updatedMuted[archID]) != 0 {
		t.Errorf("expected DB muted_segments to be cleared, got %+v", fakeDB.updatedMuted[archID])
	}

	// Idempotency: re-running on the same archive should skip cleanly (0 patched)!
	fakeDB.archives[archID] = func() db.Archive {
		a := fakeDB.archives[archID]
		a.MutedSegments = []db.MutedSegment{{OffsetMS: 4_000, DurationMS: 4_000}}
		return a
	}()
	report2, err := unmuter.Run(ctx, UnmuteOptions{ArchiveID: archID})
	if err != nil {
		t.Fatalf("second Unmuter.Run failed: %v", err)
	}
	if report2.Patched != 0 || report2.MetadataUpdated != 1 {
		t.Fatalf("expected second run to detect already-unmuted audio and only clear metadata, got %+v", report2)
	}
}

func runUnmuteTestFFmpeg(t *testing.T, args ...string) {
	t.Helper()
	full := append([]string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}, args...)
	cmd := exec.Command("ffmpeg", full...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ffmpeg %v failed: %v\n%s", args, err, string(out))
	}
}

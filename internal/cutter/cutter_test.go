package cutter

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

func TestDownloadFilename(t *testing.T) {
	startedAt := time.Date(2026, 12, 15, 18, 0, 0, 0, time.UTC)
	archive := &db.Archive{
		ID:        uuid.New(),
		StartedAt: startedAt,
	}

	t.Run("standard h264 clip", func(t *testing.T) {
		clip := &db.Clip{
			StartMS: (1*3600 + 23*60 + 10) * 1000,
			EndMS:   (1*3600 + 24*60 + 5) * 1000,
			Format:  db.ClipModeH264,
		}
		got := DownloadFilename(archive, clip)
		want := "forsen_2026-12-15_01h23m10s-01h24m05s_h264.mp4"
		if got != want {
			t.Fatalf("DownloadFilename() = %q, want %q", got, want)
		}
	})

	t.Run("copy mode prefers snapped timestamps when present", func(t *testing.T) {
		snappedStart := int64(8000)
		snappedEnd := int64(20000)
		clip := &db.Clip{
			StartMS:        10500,
			EndMS:          18200,
			Format:         db.ClipModeCopy,
			SnappedStartMS: &snappedStart,
			SnappedEndMS:   &snappedEnd,
		}
		got := DownloadFilename(archive, clip)
		want := "forsen_2026-12-15_00h00m08s-00h00m20s_copy.mp4"
		if got != want {
			t.Fatalf("DownloadFilename() = %q, want %q", got, want)
		}
	})

	t.Run("sanitizes unsafe channel and format characters", func(t *testing.T) {
		cfg := config.Defaults()
		cfg.TwitchChannelLogin = "../ForSen; rm -rf /\"\r\n"
		svc := NewService(cfg, nil, nil, nil, nil)

		clip := &db.Clip{
			StartMS: -5000,
			EndMS:   65000,
			Format:  "h264/../../evil\"",
		}
		got := svc.DownloadFilename(archive, clip)
		if strings.ContainsAny(got, `/\" ;`+"\r\n") {
			t.Fatalf("filename contains unsafe characters: %q", got)
		}
		want := "forsenrm-rf_2026-12-15_00h00m00s-00h01m05s_h264evil.mp4"
		if got != want {
			t.Fatalf("Service.DownloadFilename() = %q, want %q", got, want)
		}
	})

	t.Run("nil archive and job fallbacks", func(t *testing.T) {
		got := DownloadFilename(nil, nil)
		want := "forsen_unknown_00h00m00s-00h00m00s_clip.mp4"
		if got != want {
			t.Fatalf("DownloadFilename(nil, nil) = %q, want %q", got, want)
		}
	})
}

func TestValidateAndClampCutRequest(t *testing.T) {
	archive := &db.Archive{
		ID:              uuid.New(),
		DurationMS:      3_600_000, // 1h
		SegmentIndexKey: "archives/test/av1/segments.json",
	}

	t.Run("valid copy request", func(t *testing.T) {
		endMS, err := validateAndClampCutRequest(archive, 10_000, 70_000, db.ClipModeCopy, 3600, 600)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endMS != 70_000 {
			t.Fatalf("clamped endMS = %d, want 70000", endMS)
		}
	})

	t.Run("clamps endMS within 5000ms slider rounding tolerance", func(t *testing.T) {
		endMS, err := validateAndClampCutRequest(archive, 3_550_000, 3_604_500, db.ClipModeH264, 3600, 600)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if endMS != archive.DurationMS {
			t.Fatalf("clamped endMS = %d, want %d", endMS, archive.DurationMS)
		}
	})

	t.Run("rejects endMS beyond 5000ms tolerance", func(t *testing.T) {
		_, err := validateAndClampCutRequest(archive, 3_550_000, 3_605_001, db.ClipModeH264, 3600, 600)
		if !errors.Is(err, ErrInvalidCutRequest) {
			t.Fatalf("expected ErrInvalidCutRequest, got %v", err)
		}
	})

	t.Run("rejects invalid mode", func(t *testing.T) {
		_, err := validateAndClampCutRequest(archive, 0, 10_000, "av1", 3600, 600)
		if !errors.Is(err, ErrInvalidCutRequest) {
			t.Fatalf("expected ErrInvalidCutRequest, got %v", err)
		}
	})

	t.Run("rejects negative start and non-positive range", func(t *testing.T) {
		if _, err := validateAndClampCutRequest(archive, -1, 10_000, db.ClipModeCopy, 3600, 600); !errors.Is(err, ErrInvalidCutRequest) {
			t.Fatalf("expected ErrInvalidCutRequest for negative start, got %v", err)
		}
		if _, err := validateAndClampCutRequest(archive, 10_000, 10_000, db.ClipModeCopy, 3600, 600); !errors.Is(err, ErrInvalidCutRequest) {
			t.Fatalf("expected ErrInvalidCutRequest for equal start/end, got %v", err)
		}
	})

	t.Run("enforces copy and h264 max duration caps when positive and allows unlimited when zero", func(t *testing.T) {
		if _, err := validateAndClampCutRequest(archive, 0, 601_000, db.ClipModeH264, 3600, 600); !errors.Is(err, ErrInvalidCutRequest) {
			t.Fatalf("expected ErrInvalidCutRequest for h264 cap, got %v", err)
		}
		if _, err := validateAndClampCutRequest(archive, 0, 121_000, db.ClipModeCopy, 120, 600); !errors.Is(err, ErrInvalidCutRequest) {
			t.Fatalf("expected ErrInvalidCutRequest for copy cap, got %v", err)
		}
		if endMS, err := validateAndClampCutRequest(archive, 0, 3_600_000, db.ClipModeH264, 0, 0); err != nil || endMS != 3_600_000 {
			t.Fatalf("expected unlimited h264 clip when cap=0, got endMS=%d err=%v", endMS, err)
		}
		if endMS, err := validateAndClampCutRequest(archive, 0, 3_600_000, db.ClipModeCopy, 0, 0); err != nil || endMS != 3_600_000 {
			t.Fatalf("expected unlimited copy clip when cap=0, got endMS=%d err=%v", endMS, err)
		}
	})

	t.Run("rejects archive with empty segment index", func(t *testing.T) {
		unindexed := &db.Archive{ID: uuid.New(), DurationMS: 60_000}
		if _, err := validateAndClampCutRequest(unindexed, 0, 10_000, db.ClipModeCopy, 3600, 600); !errors.Is(err, ErrInvalidCutRequest) {
			t.Fatalf("expected ErrInvalidCutRequest for unindexed archive, got %v", err)
		}
	})
}

func TestBuildCopyFFmpegArgs(t *testing.T) {
	t.Run("fmp4", func(t *testing.T) {
		args, err := buildCopyFFmpegArgs(containerFMP4, "/tmp/work/raw.mp4", "/tmp/work/out.mp4", 2.5, 7.0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-ss", "2.500",
			"-i", "/tmp/work/raw.mp4",
			"-t", "7.000",
			"-c", "copy",
			"-use_editlist", "1",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("fmp4 copy args mismatch:\ngot:  %v\nwant: %v", args, want)
		}
	})

	t.Run("mpegts", func(t *testing.T) {
		args, err := buildCopyFFmpegArgs(containerMPEGTS, "/tmp/work/list.txt", "/tmp/work/out.mp4", 1.25, 12.0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-ss", "1.250",
			"-f", "concat",
			"-safe", "0",
			"-i", "/tmp/work/list.txt",
			"-t", "12.000",
			"-c", "copy",
			"-bsf:a", "aac_adtstoasc",
			"-use_editlist", "1",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("mpegts copy args mismatch:\ngot:  %v\nwant: %v", args, want)
		}
	})

	t.Run("unsupported container", func(t *testing.T) {
		if _, err := buildCopyFFmpegArgs("webm", "/tmp/in", "/tmp/out.mp4", 0, 5.0); err == nil {
			t.Fatal("expected error for unsupported container")
		}
	})
}

func TestBuildH264FFmpegArgs(t *testing.T) {
	assertNoScalingFilter := func(t *testing.T, args []string) {
		t.Helper()
		for _, arg := range args {
			if arg == "-vf" || arg == "-filter:v" || arg == "-s" || strings.Contains(arg, "scale") {
				t.Fatalf("Mode B args must not contain scaling filters, found %q in %v", arg, args)
			}
		}
	}

	t.Run("nvenc fmp4 puts -ss before -i", func(t *testing.T) {
		args, err := buildH264FFmpegArgs("nvenc", containerFMP4, "/tmp/work/raw.mp4", "/tmp/work/out.mp4", 4.25, 30.5)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertNoScalingFilter(t, args)

		want := []string{
			"-hide_banner", "-loglevel", "error", "-y",
			"-hwaccel", "cuda",
			"-ss", "4.250",
			"-i", "/tmp/work/raw.mp4",
			"-t", "30.500",
			"-c:v", "h264_nvenc",
			"-preset", "p6",
			"-tune", "hq",
			"-rc", "vbr",
			"-cq", "20",
			"-b:v", "0",
			"-maxrate", "12M",
			"-bufsize", "24M",
			"-pix_fmt", "yuv420p",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("fmp4 h264 nvenc args mismatch:\ngot:  %v\nwant: %v", args, want)
		}

		ssIdx := slices.Index(args, "-ss")
		iIdx := slices.Index(args, "-i")
		if ssIdx < 0 || iIdx < 0 || ssIdx >= iIdx {
			t.Fatalf("expected -ss before -i for fmp4, got ssIdx=%d iIdx=%d", ssIdx, iIdx)
		}
	})

	t.Run("nvenc mpegts puts -ss after -i for concat demuxer accuracy", func(t *testing.T) {
		args, err := buildH264FFmpegArgs("nvenc", containerMPEGTS, "/tmp/work/list.txt", "/tmp/work/out.mp4", 2.125, 15.0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertNoScalingFilter(t, args)

		want := []string{
			"-hide_banner", "-loglevel", "error", "-y",
			"-hwaccel", "cuda",
			"-f", "concat",
			"-safe", "0",
			"-i", "/tmp/work/list.txt",
			"-ss", "2.125",
			"-t", "15.000",
			"-c:v", "h264_nvenc",
			"-preset", "p6",
			"-tune", "hq",
			"-rc", "vbr",
			"-cq", "20",
			"-b:v", "0",
			"-maxrate", "12M",
			"-bufsize", "24M",
			"-pix_fmt", "yuv420p",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("mpegts h264 nvenc args mismatch:\ngot:  %v\nwant: %v", args, want)
		}

		ssIdx := slices.Index(args, "-ss")
		iIdx := slices.Index(args, "-i")
		if ssIdx < 0 || iIdx < 0 || ssIdx <= iIdx {
			t.Fatalf("expected -ss after -i for mpegts concat, got ssIdx=%d iIdx=%d", ssIdx, iIdx)
		}
	})

	t.Run("libx264 fmp4 and mpegts emit clean software args without cuda", func(t *testing.T) {
		argsFMP4, err := buildH264FFmpegArgs("libx264", containerFMP4, "/tmp/work/raw.mp4", "/tmp/work/out.mp4", 4.25, 30.5)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertNoScalingFilter(t, argsFMP4)
		wantFMP4 := []string{
			"-hide_banner", "-loglevel", "error", "-y",
			"-ss", "4.250",
			"-i", "/tmp/work/raw.mp4",
			"-t", "30.500",
			"-c:v", "libx264",
			"-preset", "medium",
			"-crf", "20",
			"-pix_fmt", "yuv420p",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(argsFMP4, wantFMP4) {
			t.Fatalf("fmp4 libx264 args mismatch:\ngot:  %v\nwant: %v", argsFMP4, wantFMP4)
		}

		argsTS, err := buildH264FFmpegArgs("libx264", containerMPEGTS, "/tmp/work/list.txt", "/tmp/work/out.mp4", 2.125, 15.0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertNoScalingFilter(t, argsTS)
		wantTS := []string{
			"-hide_banner", "-loglevel", "error", "-y",
			"-f", "concat",
			"-safe", "0",
			"-i", "/tmp/work/list.txt",
			"-ss", "2.125",
			"-t", "15.000",
			"-c:v", "libx264",
			"-preset", "medium",
			"-crf", "20",
			"-pix_fmt", "yuv420p",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(argsTS, wantTS) {
			t.Fatalf("mpegts libx264 args mismatch:\ngot:  %v\nwant: %v", argsTS, wantTS)
		}
	})

	t.Run("clamps negative relStartSec, defaults empty encoder to nvenc, rejects invalid duration and encoder", func(t *testing.T) {
		args, err := buildH264FFmpegArgs("", containerFMP4, "/tmp/raw.mp4", "/tmp/out.mp4", -1.5, 5.0)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		ssIdx := slices.Index(args, "-ss")
		if ssIdx < 0 || args[ssIdx+1] != "0.000" {
			t.Fatalf("expected clamped -ss 0.000, got args=%v", args)
		}
		if !slices.Contains(args, "h264_nvenc") {
			t.Fatalf("expected empty encoder to default to h264_nvenc, got %v", args)
		}

		if _, err := buildH264FFmpegArgs("nvenc", containerFMP4, "/tmp/raw.mp4", "/tmp/out.mp4", 0, 0); err == nil {
			t.Fatal("expected error for zero duration")
		}
		if _, err := buildH264FFmpegArgs("qsv", containerFMP4, "/tmp/raw.mp4", "/tmp/out.mp4", 0, 5.0); err == nil {
			t.Fatal("expected error for unsupported cut encoder")
		}
	})
}

func TestGPURoundRobin(t *testing.T) {
	cfg := config.Defaults()
	cfg.CutNVENCGPUs = []int{0, 1}
	svc := NewService(cfg, nil, nil, nil, nil)

	// Sequential distribution should strictly alternate 0, 1, 0, 1, 0, 1.
	gotSeq := make([]int, 6)
	for i := range gotSeq {
		gotSeq[i] = svc.nextNVENCGPU()
	}
	wantSeq := []int{0, 1, 0, 1, 0, 1}
	if !slices.Equal(gotSeq, wantSeq) {
		t.Fatalf("sequential GPU round-robin = %v, want %v", gotSeq, wantSeq)
	}

	// Concurrent distribution under -race should balance evenly across GPU 0 and GPU 1.
	const totalCalls = 1000
	counts := make([]int, 2)
	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := [2]int{}
			for range totalCalls / 10 {
				gpu := svc.nextNVENCGPU()
				local[gpu]++
			}
			mu.Lock()
			counts[0] += local[0]
			counts[1] += local[1]
			mu.Unlock()
		}()
	}
	wg.Wait()

	if counts[0] != totalCalls/2 || counts[1] != totalCalls/2 {
		t.Fatalf("concurrent GPU distribution = %v, want [%d %d]", counts, totalCalls/2, totalCalls/2)
	}
}

func TestReaperSweepOrphanScratch(t *testing.T) {
	tmpRoot := t.TempDir()
	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	oldTime := now.Add(-45 * time.Minute)
	freshTime := now.Add(-5 * time.Minute)

	cfg := config.Defaults()
	cfg.TmpDir = tmpRoot

	reaper := NewReaper(cfg, nil, nil, nil)
	reaper.now = func() time.Time { return now }

	makeScratchDir := func(rel string, dirTime, fileTime time.Time) string {
		t.Helper()
		full := filepath.Join(tmpRoot, rel)
		if err := os.MkdirAll(full, 0o750); err != nil {
			t.Fatalf("mkdir %s: %v", full, err)
		}
		f := filepath.Join(full, "data.bin")
		if err := os.WriteFile(f, []byte("scratch"), 0o640); err != nil {
			t.Fatalf("write %s: %v", f, err)
		}
		if err := os.Chtimes(f, fileTime, fileTime); err != nil {
			t.Fatalf("chtimes file %s: %v", f, err)
		}
		if err := os.Chtimes(full, dirTime, dirTime); err != nil {
			t.Fatalf("chtimes dir %s: %v", full, err)
		}
		return full
	}

	// Old orphaned dirs in all 6 managed scratch categories (must be removed).
	oldCut := makeScratchDir("cuts/clip-old", oldTime, oldTime)
	oldTranscode := makeScratchDir("transcode/job-old", oldTime, oldTime)
	oldThumb := makeScratchDir("thumbs/archive-old", oldTime, oldTime)
	oldStitch := makeScratchDir("stitch/job-old", oldTime, oldTime)
	oldLinks := makeScratchDir("links/scan-old", oldTime, oldTime)
	oldBench := makeScratchDir("bench/run-old", oldTime, oldTime)

	// Fresh dirs (must be preserved during 30m age sweep).
	freshCut := makeScratchDir("cuts/clip-fresh", freshTime, freshTime)
	// Old parent dir whose nested file was updated recently (active long-running job -> must be preserved).
	activeTranscode := makeScratchDir("transcode/job-active", oldTime, freshTime)

	// Unmanaged directory outside managed scratch subdirs (must never be touched).
	unmanaged := makeScratchDir("other/keep-me", oldTime, oldTime)

	removed, err := reaper.SweepOrphanScratch(30 * time.Minute)
	if err != nil {
		t.Fatalf("SweepOrphanScratch failed: %v", err)
	}
	if removed != 6 {
		t.Fatalf("SweepOrphanScratch removed = %d, want 6", removed)
	}

	assertRemoved := func(path string) {
		t.Helper()
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %q to be removed, stat err=%v", path, err)
		}
	}
	assertExists := func(path string) {
		t.Helper()
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected %q to still exist, stat err=%v", path, err)
		}
	}

	assertRemoved(oldCut)
	assertRemoved(oldTranscode)
	assertRemoved(oldThumb)
	assertRemoved(oldStitch)
	assertRemoved(oldLinks)
	assertRemoved(oldBench)
	assertExists(freshCut)
	assertExists(activeTranscode)
	assertExists(unmanaged)

	// CleanAllScratchOnStartup removes all remaining entries under managed subdirs regardless of age.
	startupRemoved, err := reaper.CleanAllScratchOnStartup()
	if err != nil {
		t.Fatalf("CleanAllScratchOnStartup failed: %v", err)
	}
	if startupRemoved != 2 {
		t.Fatalf("CleanAllScratchOnStartup removed = %d, want 2", startupRemoved)
	}

	assertRemoved(freshCut)
	assertRemoved(activeTranscode)
	assertExists(unmanaged)
}

func TestReaperRefusesUnsafeTmpDir(t *testing.T) {
	for _, badDir := range []string{"", "/", "relative/tmp"} {
		cfg := config.Defaults()
		cfg.TmpDir = badDir
		r := NewReaper(cfg, nil, nil, nil)
		if _, err := r.SweepOrphanScratch(30 * time.Minute); err == nil {
			t.Fatalf("expected SweepOrphanScratch to refuse unsafe TmpDir %q", badDir)
		}
	}
}

func TestStorageNotFoundHelper(t *testing.T) {
	if storage.IsNotFound(nil) {
		t.Fatal("nil error should not be NotFound")
	}
	if !storage.IsNotFound(storage.ErrNotFound) {
		t.Fatal("expected storage.ErrNotFound to be NotFound")
	}
	wrapped := fmt.Errorf("storage: delete %q: %w", "archives/x/clips/y.mp4", storage.ErrNotFound)
	if !storage.IsNotFound(wrapped) {
		t.Fatal("expected wrapped storage.ErrNotFound to be NotFound")
	}
	if storage.IsNotFound(errors.New("access denied")) {
		t.Fatal("unrelated error should not be treated as NotFound")
	}
}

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
	assertSSAfterInput := func(t *testing.T, args []string) {
		t.Helper()
		wlIdx := slices.Index(args, "-protocol_whitelist")
		iIdx := slices.Index(args, "-i")
		ssIdx := slices.Index(args, "-ss")
		if wlIdx < 0 || iIdx < 0 || ssIdx < 0 {
			t.Fatalf("missing required flags in %v", args)
		}
		if wlIdx >= iIdx {
			t.Fatalf("expected -protocol_whitelist before -i, got %v", args)
		}
		if ssIdx <= iIdx {
			t.Fatalf("expected -ss after -i cut.m3u8, got ssIdx=%d iIdx=%d in %v", ssIdx, iIdx, args)
		}
	}

	t.Run("fmp4 file faststart omits -ss when keyframe-snapped (relStartSec == 0)", func(t *testing.T) {
		args, err := buildCopyFFmpegArgs(containerFMP4, "/tmp/work/cut.m3u8", "/tmp/work/out.mp4", 0, 7.0, false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if slices.Contains(args, "-ss") {
			t.Fatalf("keyframe-snapped copy should omit -ss, got %v", args)
		}
		want := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-t", "7.000",
			"-c", "copy",
			"-use_editlist", "1",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("fmp4 copy snapped file args mismatch:\ngot:  %v\nwant: %v", args, want)
		}
	})

	t.Run("fmp4 file faststart with explicit relStartSec puts -ss after -i", func(t *testing.T) {
		args, err := buildCopyFFmpegArgs(containerFMP4, "/tmp/work/cut.m3u8", "/tmp/work/out.mp4", 2.5, 7.0, false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertSSAfterInput(t, args)
		want := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-ss", "2.500",
			"-t", "7.000",
			"-c", "copy",
			"-use_editlist", "1",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("fmp4 copy file args mismatch:\ngot:  %v\nwant: %v", args, want)
		}
	})

	t.Run("fmp4 streaming pipe", func(t *testing.T) {
		args, err := buildCopyFFmpegArgs(containerFMP4, "/tmp/work/cut.m3u8", "", 2.5, 900.0, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertSSAfterInput(t, args)
		want := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-ss", "2.500",
			"-t", "900.000",
			"-c", "copy",
			"-movflags", "frag_keyframe+empty_moov+default_base_moof",
			"-f", "mp4",
			"pipe:1",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("fmp4 copy stream args mismatch:\ngot:  %v\nwant: %v", args, want)
		}
	})

	t.Run("mpegts file and streaming pipe keep aac_adtstoasc", func(t *testing.T) {
		argsFile, err := buildCopyFFmpegArgs(containerMPEGTS, "/tmp/work/cut.m3u8", "/tmp/work/out.mp4", 1.25, 12.0, false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertSSAfterInput(t, argsFile)
		wantFile := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-ss", "1.250",
			"-t", "12.000",
			"-c", "copy",
			"-bsf:a", "aac_adtstoasc",
			"-use_editlist", "1",
			"-movflags", "+faststart",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(argsFile, wantFile) {
			t.Fatalf("mpegts copy file args mismatch:\ngot:  %v\nwant: %v", argsFile, wantFile)
		}

		argsStream, err := buildCopyFFmpegArgs(containerMPEGTS, "/tmp/work/cut.m3u8", "", 1.25, 1200.0, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertSSAfterInput(t, argsStream)
		wantStream := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-ss", "1.250",
			"-t", "1200.000",
			"-c", "copy",
			"-bsf:a", "aac_adtstoasc",
			"-movflags", "frag_keyframe+empty_moov+default_base_moof",
			"-f", "mp4",
			"pipe:1",
		}
		if !slices.Equal(argsStream, wantStream) {
			t.Fatalf("mpegts copy stream args mismatch:\ngot:  %v\nwant: %v", argsStream, wantStream)
		}
	})

	t.Run("validation errors", func(t *testing.T) {
		if _, err := buildCopyFFmpegArgs("webm", "/tmp/cut.m3u8", "/tmp/out.mp4", 0, 5.0, false); err == nil {
			t.Fatal("expected error for unsupported container")
		}
		if _, err := buildCopyFFmpegArgs(containerFMP4, "/tmp/cut.m3u8", "", 0, 5.0, false); err == nil {
			t.Fatal("expected error for empty outPath when streamOut=false")
		}
		if _, err := buildCopyFFmpegArgs(containerFMP4, "/tmp/cut.m3u8", "/tmp/out.mp4", 0, 0, false); err == nil {
			t.Fatal("expected error for zero duration")
		}
	})
}

func TestBuildH264FFmpegArgs(t *testing.T) {
	assertNoResizeAndSSAfterInput := func(t *testing.T, args []string) {
		t.Helper()
		for _, arg := range args {
			if arg == "-s" || strings.Contains(arg, "scale=") || strings.Contains(arg, "w=") || strings.Contains(arg, "h=") {
				t.Fatalf("Mode B args must not resize frames, found %q in %v", arg, args)
			}
		}
		iIdx := slices.Index(args, "-i")
		ssIdx := slices.Index(args, "-ss")
		if iIdx < 0 || ssIdx < 0 || ssIdx <= iIdx {
			t.Fatalf("expected -ss after -i cut.m3u8, got ssIdx=%d iIdx=%d in %v", ssIdx, iIdx, args)
		}
	}

	t.Run("nvenc file faststart uses zero-copy cuda nv12 and puts -ss after -i cut.m3u8", func(t *testing.T) {
		args, err := buildH264FFmpegArgs("nvenc", containerFMP4, "/tmp/work/cut.m3u8", "/tmp/work/out.mp4", 4.25, 30.5, false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertNoResizeAndSSAfterInput(t, args)

		want := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-hwaccel", "cuda",
			"-hwaccel_output_format", "cuda",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-ss", "4.250",
			"-t", "30.500",
			"-vf", "scale_cuda=format=nv12,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv",
			"-c:v", "h264_nvenc",
			"-preset", "p5",
			"-tune", "hq",
			"-rc", "vbr",
			"-cq", "20",
			"-b:v", "0",
			"-maxrate", "12M",
			"-bufsize", "24M",
			"-color_primaries", "bt709",
			"-color_trc", "bt709",
			"-colorspace", "bt709",
			"-color_range", "tv",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "+faststart+write_colr",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("h264 nvenc file args mismatch:\ngot:  %v\nwant: %v", args, want)
		}
	})

	t.Run("nvenc streaming pipe emits fragmented mp4 to pipe:1", func(t *testing.T) {
		args, err := buildH264FFmpegArgs("nvenc", containerMPEGTS, "/tmp/work/cut.m3u8", "", 2.125, 1800.0, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertNoResizeAndSSAfterInput(t, args)

		want := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-hwaccel", "cuda",
			"-hwaccel_output_format", "cuda",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-ss", "2.125",
			"-t", "1800.000",
			"-vf", "scale_cuda=format=nv12,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv",
			"-c:v", "h264_nvenc",
			"-preset", "p5",
			"-tune", "hq",
			"-rc", "vbr",
			"-cq", "20",
			"-b:v", "0",
			"-maxrate", "12M",
			"-bufsize", "24M",
			"-color_primaries", "bt709",
			"-color_trc", "bt709",
			"-colorspace", "bt709",
			"-color_range", "tv",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "frag_keyframe+empty_moov+default_base_moof",
			"-f", "mp4",
			"pipe:1",
		}
		if !slices.Equal(args, want) {
			t.Fatalf("h264 nvenc stream args mismatch:\ngot:  %v\nwant: %v", args, want)
		}
	})

	t.Run("libx264 file and streaming pipe emit clean software args without cuda", func(t *testing.T) {
		argsFile, err := buildH264FFmpegArgs("libx264", containerFMP4, "/tmp/work/cut.m3u8", "/tmp/work/out.mp4", 4.25, 30.5, false)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertNoResizeAndSSAfterInput(t, argsFile)
		if slices.Contains(argsFile, "-hwaccel") {
			t.Fatalf("libx264 must not pass -hwaccel: %v", argsFile)
		}
		wantFile := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-ss", "4.250",
			"-t", "30.500",
			"-c:v", "libx264",
			"-preset", "medium",
			"-crf", "20",
			"-pix_fmt", "yuv420p",
			"-color_primaries", "bt709",
			"-color_trc", "bt709",
			"-colorspace", "bt709",
			"-color_range", "tv",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "+faststart+write_colr",
			"/tmp/work/out.mp4",
		}
		if !slices.Equal(argsFile, wantFile) {
			t.Fatalf("libx264 file args mismatch:\ngot:  %v\nwant: %v", argsFile, wantFile)
		}

		argsStream, err := buildH264FFmpegArgs("libx264", containerMPEGTS, "/tmp/work/cut.m3u8", "", 2.125, 1800.0, true)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		assertNoResizeAndSSAfterInput(t, argsStream)
		wantStream := []string{
			"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
			"-protocol_whitelist", "file,http,tcp",
			"-i", "/tmp/work/cut.m3u8",
			"-ss", "2.125",
			"-t", "1800.000",
			"-c:v", "libx264",
			"-preset", "medium",
			"-crf", "20",
			"-pix_fmt", "yuv420p",
			"-color_primaries", "bt709",
			"-color_trc", "bt709",
			"-colorspace", "bt709",
			"-color_range", "tv",
			"-c:a", "aac",
			"-b:a", "192k",
			"-movflags", "frag_keyframe+empty_moov+default_base_moof",
			"-f", "mp4",
			"pipe:1",
		}
		if !slices.Equal(argsStream, wantStream) {
			t.Fatalf("libx264 stream args mismatch:\ngot:  %v\nwant: %v", argsStream, wantStream)
		}
	})

	t.Run("clamps negative relStartSec, defaults empty encoder to nvenc, rejects invalid inputs", func(t *testing.T) {
		args, err := buildH264FFmpegArgs("", containerFMP4, "/tmp/cut.m3u8", "/tmp/out.mp4", -1.5, 5.0, false)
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

		if _, err := buildH264FFmpegArgs("nvenc", containerFMP4, "/tmp/cut.m3u8", "/tmp/out.mp4", 0, 0, false); err == nil {
			t.Fatal("expected error for zero duration")
		}
		if _, err := buildH264FFmpegArgs("qsv", containerFMP4, "/tmp/cut.m3u8", "/tmp/out.mp4", 0, 5.0, false); err == nil {
			t.Fatal("expected error for unsupported cut encoder")
		}
		if _, err := buildH264FFmpegArgs("nvenc", "webm", "/tmp/cut.m3u8", "/tmp/out.mp4", 0, 5.0, false); err == nil {
			t.Fatal("expected error for unsupported container")
		}
		if _, err := buildH264FFmpegArgs("nvenc", containerFMP4, "/tmp/cut.m3u8", "", 0, 5.0, false); err == nil {
			t.Fatal("expected error for empty outPath when streamOut=false")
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

func TestPlanH264CutChunks(t *testing.T) {
	makeIdx := func(count int, segDurMS int64) *storage.SegmentIndex {
		segs := make([]storage.SegmentEntry, count)
		for i := range segs {
			segs[i] = storage.SegmentEntry{
				Seq:        i,
				Key:        fmt.Sprintf("av1/seg_%06d.m4s", i),
				StartMS:    int64(i) * segDurMS,
				DurationMS: segDurMS,
			}
		}
		return &storage.SegmentIndex{
			Version:         1,
			Container:       containerFMP4,
			InitKey:         "av1/init.mp4",
			TotalDurationMS: int64(count) * segDurMS,
			Segments:        segs,
		}
	}

	t.Run("short clip or single slot stays on single-process path", func(t *testing.T) {
		idx := makeIdx(10, 4000)
		if got := planH264CutChunks(idx, 1, 3, 5000, 15000, 6); got != nil {
			t.Fatalf("expected nil for <4 segments, got %+v", got)
		}
		if got := planH264CutChunks(idx, 1, 8, 5000, 35000, 1); got != nil {
			t.Fatalf("expected nil for single slot, got %+v", got)
		}
	})

	t.Run("6-slot partition covers exact segment boundaries with prime lead and exact end trim", func(t *testing.T) {
		idx := makeIdx(30, 4000) // 120s of 4s AV1 segments
		// Clip [9500ms, 105500ms) -> overlaps segments [2..26] (25 segments, 96s)
		chunks := planH264CutChunks(idx, 2, 26, 9500, 105500, 6)
		if len(chunks) != 6 {
			t.Fatalf("len(chunks) = %d, want 6", len(chunks))
		}

		// Chunk 0 includes leading prime segment 1 (StartMS=4000), relStart=5500ms.
		c0 := chunks[0]
		if c0.PrimeStart != 1 || c0.RelStartMS != 5500 {
			t.Fatalf("chunk 0 prime/relStart = (%d, %d), want (1, 5500)", c0.PrimeStart, c0.RelStartMS)
		}
		wantC0Dur := idx.Segments[c0.RangeEnd].EndMS() - 9500
		if c0.DurationMS != wantC0Dur {
			t.Fatalf("chunk 0 dur = %d, want %d", c0.DurationMS, wantC0Dur)
		}

		// Interior chunks are contiguous and decode full segment ranges without seek/trim.
		prevEnd := c0.RangeEnd
		for i := 1; i < len(chunks)-1; i++ {
			ch := chunks[i]
			if ch.PrimeStart != prevEnd+1 {
				t.Fatalf("chunk %d PrimeStart=%d, want contiguous %d", i, ch.PrimeStart, prevEnd+1)
			}
			if ch.RelStartMS != 0 || ch.DurationMS != 0 {
				t.Fatalf("interior chunk %d must have RelStartMS=0 DurationMS=0, got (%d, %d)", i, ch.RelStartMS, ch.DurationMS)
			}
			prevEnd = ch.RangeEnd
		}

		// Last chunk ends at lastIdx=26 and trims exactly to clipEndMS=105500.
		last := chunks[len(chunks)-1]
		if last.PrimeStart != prevEnd+1 || last.RangeEnd != 26 || last.RelStartMS != 0 {
			t.Fatalf("last chunk = %+v, want PrimeStart=%d RangeEnd=26 RelStartMS=0", last, prevEnd+1)
		}
		wantLastDur := int64(105500) - idx.Segments[last.PrimeStart].StartMS
		if last.DurationMS != wantLastDur {
			t.Fatalf("last chunk dur = %d, want %d", last.DurationMS, wantLastDur)
		}
	})

	t.Run("exact segment-end clip leaves last chunk DurationMS=0", func(t *testing.T) {
		idx := makeIdx(20, 4000)
		chunks := planH264CutChunks(idx, 0, 15, 0, 64000, 6)
		if len(chunks) < 2 {
			t.Fatalf("expected parallel chunks, got %d", len(chunks))
		}
		if last := chunks[len(chunks)-1]; last.DurationMS != 0 {
			t.Fatalf("exact segment-end last chunk DurationMS = %d, want 0", last.DurationMS)
		}
	})
}

func TestBuildH264ParallelHelpers(t *testing.T) {
	vArgs, err := buildH264VideoChunkFFmpegArgs(containerFMP4, "/tmp/c0.m3u8", "/tmp/v0.mp4", 1.5, 10.5)
	if err != nil {
		t.Fatalf("buildH264VideoChunkFFmpegArgs: %v", err)
	}
	joined := strings.Join(vArgs, " ")
	for _, want := range []string{
		"-hwaccel cuda -hwaccel_output_format cuda",
		"-ss 1.500 -t 10.500",
		"-vf scale_cuda=format=nv12,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv",
		"-c:v h264_nvenc -preset p5",
		"-g 240 -forced-idr 1",
		"-color_primaries bt709 -color_trc bt709 -colorspace bt709 -color_range tv",
		"-an -movflags +faststart+write_colr /tmp/v0.mp4",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("video chunk args missing %q in: %s", want, joined)
		}
	}

	interiorArgs, err := buildH264VideoChunkFFmpegArgs(containerFMP4, "/tmp/c1.m3u8", "/tmp/v1.mp4", 0, 0)
	if err != nil {
		t.Fatalf("buildH264VideoChunkFFmpegArgs(interior): %v", err)
	}
	if slices.Contains(interiorArgs, "-ss") || slices.Contains(interiorArgs, "-t") {
		t.Fatalf("interior video chunk must omit -ss and -t, got %v", interiorArgs)
	}

	aArgs, err := buildH264AudioOnlyFFmpegArgs("/tmp/cut.m3u8", "/tmp/audio.m4a", 1.5, 42.0)
	if err != nil {
		t.Fatalf("buildH264AudioOnlyFFmpegArgs: %v", err)
	}
	if !strings.Contains(strings.Join(aArgs, " "), "-ss 1.500 -t 42.000 -map 0:a:0 -vn -c:a aac -b:a 192k") {
		t.Fatalf("unexpected audio args: %v", aArgs)
	}

	muxFile, err := buildH264ConcatMuxArgs("/tmp/v.txt", "/tmp/a.m4a", "/tmp/out.mp4", false)
	if err != nil {
		t.Fatalf("buildH264ConcatMuxArgs(file): %v", err)
	}
	if !strings.Contains(strings.Join(muxFile, " "), "-f concat -safe 0 -i /tmp/v.txt -i /tmp/a.m4a -map 0:v:0 -map 1:a:0 -c copy -movflags +faststart+write_colr /tmp/out.mp4") {
		t.Fatalf("unexpected file mux args: %v", muxFile)
	}

	muxStream, err := buildH264ConcatMuxArgs("/tmp/v.txt", "/tmp/a.m4a", "", true)
	if err != nil {
		t.Fatalf("buildH264ConcatMuxArgs(stream): %v", err)
	}
	if !strings.Contains(strings.Join(muxStream, " "), "-movflags frag_keyframe+empty_moov+default_base_moof -f mp4 pipe:1") {
		t.Fatalf("unexpected stream mux args: %v", muxStream)
	}
}

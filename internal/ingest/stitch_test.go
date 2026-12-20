package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
	"github.com/Shiro836/forsen-vods/internal/twitch"
)

func makeLiveSegs(start time.Time, count int, segDurMS int64, startSeq int) []mediautil.SegmentEntry {
	out := make([]mediautil.SegmentEntry, count)
	for i := 0; i < count; i++ {
		pdt := start.Add(time.Duration(int64(i)*segDurMS) * time.Millisecond).UTC()
		out[i] = mediautil.SegmentEntry{
			Seq:        startSeq + i,
			Key:        fmt.Sprintf("archives/test/h264/seg_%06d.ts", startSeq+i),
			StartMS:    int64(startSeq+i) * segDurMS,
			DurationMS: segDurMS,
			Bytes:      1024,
			PDT:        pdt.Format(time.RFC3339Nano),
		}
	}
	return out
}

func TestDetectGaps_NoGap(t *testing.T) {
	vodStart := time.Date(2026, 6, 1, 17, 0, 0, 0, time.UTC)
	// VOD is 120s. Live starts 4s late, has 2s jitter, ends 5s early — all < 15s minGap.
	live := makeLiveSegs(vodStart.Add(4*time.Second), 55, 2000, 0) // covers [4s, 114s]
	gaps, err := DetectGaps(vodStart, 120_000, live, 15*time.Second)
	if err != nil {
		t.Fatalf("DetectGaps unexpected error: %v", err)
	}
	if len(gaps) != 0 {
		t.Fatalf("expected 0 gaps, got %+v", gaps)
	}
}

func TestDetectGaps_PrefixMiddleTailMultiGap(t *testing.T) {
	vodStart := time.Date(2026, 6, 1, 17, 0, 0, 0, time.UTC)
	// VOD is 300s [0..300s].
	// Live span 1: [30s..100s] (35 x 2s, indices 0..34) -> 30s prefix gap before idx 0
	// Small 2s hiccup inside span 1 (<=3s tolerance) should merge seamlessly.
	// Middle gap: [100s..145s] -> 45s middle gap before idx 35
	// Live span 2: [145s..200s] -> 10s hiccup [200s..210s] (<15s minGap -> NOT reported)
	// Live span 3: [210s..260s]
	// Tail gap: [260s..300s] -> 40s tail gap at idx len(live)
	span1A := makeLiveSegs(vodStart.Add(30*time.Second), 10, 2000, 0)                  // [30s..50s]
	span1B := makeLiveSegs(vodStart.Add(52*time.Second), 24, 2000, len(span1A))        // [52s..100s] (2s jitter <= 3s)
	span2 := makeLiveSegs(vodStart.Add(145*time.Second), 28, 2000, len(span1A)+len(span1B)) // [145s..201s]
	span3 := makeLiveSegs(vodStart.Add(210*time.Second), 25, 2000, len(span1A)+len(span1B)+len(span2)) // [210s..260s]

	var live []mediautil.SegmentEntry
	live = append(live, span1A...)
	live = append(live, span1B...)
	live = append(live, span2...)
	live = append(live, span3...)

	gaps, err := DetectGaps(vodStart, 300_000, live, 0) // 0 defaults to 15s
	if err != nil {
		t.Fatalf("DetectGaps unexpected error: %v", err)
	}
	if len(gaps) != 3 {
		t.Fatalf("expected 3 gaps (prefix, middle, tail), got %d: %+v", len(gaps), gaps)
	}

	// Prefix
	if gaps[0].Kind != GapPrefix || gaps[0].DurationMS != 30_000 || gaps[0].InsertBeforeLiveIdx != 0 {
		t.Errorf("gaps[0] = %+v, want prefix 30000ms before idx 0", gaps[0])
	}
	if !gaps[0].StartUTC.Equal(vodStart) || !gaps[0].EndUTC.Equal(vodStart.Add(30*time.Second)) {
		t.Errorf("gaps[0] bounds = [%s, %s]", gaps[0].StartUTC, gaps[0].EndUTC)
	}

	// Middle
	wantMidIdx := len(span1A) + len(span1B)
	if gaps[1].Kind != GapMiddle || gaps[1].DurationMS != 45_000 || gaps[1].InsertBeforeLiveIdx != wantMidIdx {
		t.Errorf("gaps[1] = %+v, want middle 45000ms before idx %d", gaps[1], wantMidIdx)
	}
	if !gaps[1].StartUTC.Equal(vodStart.Add(100*time.Second)) || !gaps[1].EndUTC.Equal(vodStart.Add(145*time.Second)) {
		t.Errorf("gaps[1] bounds = [%s, %s]", gaps[1].StartUTC, gaps[1].EndUTC)
	}

	// Tail
	if gaps[2].Kind != GapTail || gaps[2].DurationMS != 40_000 || gaps[2].InsertBeforeLiveIdx != len(live) {
		t.Errorf("gaps[2] = %+v, want tail 40000ms at idx %d", gaps[2], len(live))
	}
	if !gaps[2].StartUTC.Equal(vodStart.Add(260*time.Second)) || !gaps[2].EndUTC.Equal(vodStart.Add(300*time.Second)) {
		t.Errorf("gaps[2] bounds = [%s, %s]", gaps[2].StartUTC, gaps[2].EndUTC)
	}
}

func TestDetectGaps_Errors(t *testing.T) {
	vodStart := time.Date(2026, 6, 1, 17, 0, 0, 0, time.UTC)

	if _, err := DetectGaps(vodStart, 60_000, nil, 15*time.Second); !errors.Is(err, ErrEmptyH264Index) {
		t.Errorf("expected ErrEmptyH264Index for empty liveSegs, got %v", err)
	}

	segsMissingPDT := makeLiveSegs(vodStart, 3, 2000, 0)
	segsMissingPDT[1].PDT = ""
	if _, err := DetectGaps(vodStart, 60_000, segsMissingPDT, 15*time.Second); !errors.Is(err, ErrMissingPDT) {
		t.Errorf("expected ErrMissingPDT for segment missing PDT, got %v", err)
	}

	segsBadPDT := makeLiveSegs(vodStart, 2, 2000, 0)
	segsBadPDT[0].PDT = "not-a-timestamp"
	if _, err := DetectGaps(vodStart, 60_000, segsBadPDT, 15*time.Second); !errors.Is(err, ErrInvalidPDT) {
		t.Errorf("expected ErrInvalidPDT for invalid PDT, got %v", err)
	}
}

func TestStitchHelpers(t *testing.T) {
	segs := []mediautil.SegmentEntry{
		{Seq: 0, Key: "archives/a/h264/seg_000000.ts", StartMS: 0, DurationMS: 2000, Muted: false},
		{Seq: 1, Key: "archives/a/h264/stitch_000004.ts", StartMS: 2000, DurationMS: 10000, Muted: true},
		{Seq: 2, Key: "archives/a/h264/stitch_000005.ts", StartMS: 12000, DurationMS: 10000, Muted: true},
		{Seq: 3, Key: "archives/a/h264/seg_000001.ts", StartMS: 22000, DurationMS: 2000, Muted: false},
		{Seq: 4, Key: "archives/a/h264/stitch_000002.ts", StartMS: 24000, DurationMS: 6000, Muted: true},
	}

	if got := nextAvailableStitchSeq(segs); got != 6 {
		t.Errorf("nextAvailableStitchSeq = %d, want 6", got)
	}

	muted := collectMutedSegmentsFromIndex(segs)
	want := []db.MutedSegment{
		{OffsetMS: 2000, DurationMS: 20000},
		{OffsetMS: 24000, DurationMS: 6000},
	}
	if len(muted) != len(want) || muted[0] != want[0] || muted[1] != want[1] {
		t.Errorf("collectMutedSegmentsFromIndex = %+v, want %+v", muted, want)
	}

	if got := snapToNearestKeyframe([]float64{0, 2, 4, 6, 8}, 3.7); got != 4 {
		t.Errorf("snapToNearestKeyframe(3.7) = %v, want 4", got)
	}
}

// TestFFmpeg_Synthetic1080p60PrefixSpliceIntegration runs a real end-to-end FFmpeg/FFprobe
// lossless stream-copy boundary trim and stitched HLS playlist verification at 1920x1080@60fps:
// - Generates a synthetic 30s 1080p60 H.264+AAC MPEG-TS stream (keyframes every 2s).
// - Splits into 3 x 10s "VOD" segments (0..10s, 10..20s, 20..30s).
// - Splits a "live" recording starting at t=14s into 8 x 2s segments (14..30s).
// - Detects the 14s prefix gap via DetectGaps.
// - Trims the overlapping 10s VOD boundary segment (seg 1: 10..20s -> 4s covering 10..14s)
//   via TrimMPEGTSStreamCopy without re-encoding.
// - Also verifies non-zero startSec keyframe-snapped trimming and <1.5s sliver rejection.
// - Renders a finalized stitched HLS playlist via RenderHLSPlaylist and probes it with ffprobe
//   to assert exact 1920x1080, 60fps, and total duration within ±2s of 30s.
func TestFFmpeg_Synthetic1080p60PrefixSpliceIntegration(t *testing.T) {
	ffmpegBin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found in PATH")
	}
	ffprobeBin, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe not found in PATH")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	tmpDir := t.TempDir()
	srcTS := filepath.Join(tmpDir, "source_30s_1080p60.ts")

	// 1. Generate synthetic 30s 1920x1080@60fps H.264 + AAC MPEG-TS with 2s GOPs (120 frames).
	runFFmpeg(t, ctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=1920x1080:rate=60:duration=30",
		"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=30",
		"-c:v", "libx264", "-preset", "ultrafast", "-tune", "zerolatency",
		"-pix_fmt", "yuv420p", "-g", "120", "-keyint_min", "120", "-sc_threshold", "0",
		"-c:a", "aac", "-b:a", "128k",
		"-f", "mpegts", srcTS,
	)

	// 2. Split into 3 x 10s "VOD" segments: vod_0.ts (0..10s), vod_1.ts (10..20s), vod_2.ts (20..30s).
	vodPaths := make([]string, 3)
	for i := 0; i < 3; i++ {
		vodPaths[i] = filepath.Join(tmpDir, fmt.Sprintf("vod_%d.ts", i))
		runFFmpeg(t, ctx, ffmpegBin,
			"-hide_banner", "-loglevel", "error", "-y",
			"-ss", fmt.Sprintf("%d", i*10),
			"-i", srcTS,
			"-t", "10",
			"-c", "copy", "-mpegts_copyts", "0", "-f", "mpegts", vodPaths[i],
		)
	}

	// 3. Split "live" recording starting at t=14s into 8 x 2s segments (seg_000000.ts .. seg_000007.ts).
	vodStart := time.Date(2026, 6, 1, 18, 0, 0, 0, time.UTC)
	liveEntries := make([]mediautil.SegmentEntry, 8)
	for i := 0; i < 8; i++ {
		segName := fmt.Sprintf("seg_%06d.ts", i)
		segPath := filepath.Join(tmpDir, segName)
		startOffsetSec := 14 + i*2
		runFFmpeg(t, ctx, ffmpegBin,
			"-hide_banner", "-loglevel", "error", "-y",
			"-ss", fmt.Sprintf("%d", startOffsetSec),
			"-i", srcTS,
			"-t", "2",
			"-c", "copy", "-mpegts_copyts", "0", "-f", "mpegts", segPath,
		)
		durSec, hasVideo, hasAudio, err := probeSegmentVideoAndDuration(ctx, ffprobeBin, segPath)
		if err != nil || !hasVideo || !hasAudio {
			t.Fatalf("probe live seg %d: dur=%v hasVideo=%v hasAudio=%v err=%v", i, durSec, hasVideo, hasAudio, err)
		}
		info, _ := os.Stat(segPath)
		liveEntries[i] = mediautil.SegmentEntry{
			Seq:        i,
			Key:        "archives/test/h264/" + segName,
			StartMS:    int64(i * 2000),
			DurationMS: int64(math.Round(durSec * 1000)),
			Bytes:      info.Size(),
			PDT:        vodStart.Add(time.Duration(startOffsetSec) * time.Second).Format(time.RFC3339Nano),
		}
	}

	// 4. Detect prefix gap (14s) with minGap=10s.
	gaps, err := DetectGaps(vodStart, 30_000, liveEntries, 10*time.Second)
	if err != nil {
		t.Fatalf("DetectGaps failed: %v", err)
	}
	if len(gaps) != 1 || gaps[0].Kind != GapPrefix || gaps[0].InsertBeforeLiveIdx != 0 {
		t.Fatalf("unexpected gaps: %+v", gaps)
	}
	if gaps[0].DurationMS != 14_000 {
		t.Fatalf("prefix gap duration = %dms, want 14000ms", gaps[0].DurationMS)
	}

	// 5. Verify degenerate sliver (< 1.5s) is cleanly skipped with ErrTrimSliverTooShort.
	sliverOut := filepath.Join(tmpDir, "sliver.ts")
	if _, err := TrimMPEGTSStreamCopy(ctx, ffmpegBin, ffprobeBin, vodPaths[1], sliverOut, 0, 1.0); !errors.Is(err, ErrTrimSliverTooShort) {
		t.Fatalf("expected ErrTrimSliverTooShort for 1.0s trim, got %v", err)
	}

	// 6. Verify non-zero startSec keyframe-exact trim (e.g., mid/tail seam at 4s..10s of vod_1.ts).
	tailTrimOut := filepath.Join(tmpDir, "tail_trim.ts")
	tailDurMS, err := TrimMPEGTSStreamCopy(ctx, ffmpegBin, ffprobeBin, vodPaths[1], tailTrimOut, 4.0, 6.0)
	if err != nil {
		t.Fatalf("non-zero startSec TrimMPEGTSStreamCopy failed: %v", err)
	}
	if math.Abs(float64(tailDurMS)-6000.0) > 1500.0 {
		t.Fatalf("non-zero startSec trimmed duration = %dms, want ~6000ms", tailDurMS)
	}

	// 7. Trim overlapping boundary segment vod_1.ts (10s..20s) to 4s (10s..14s) via TrimMPEGTSStreamCopy.
	stitch0Path := filepath.Join(tmpDir, "stitch_000000.ts")
	vod0Bytes, err := os.ReadFile(vodPaths[0])
	if err != nil {
		t.Fatalf("read vod_0: %v", err)
	}
	if err := os.WriteFile(stitch0Path, vod0Bytes, 0o600); err != nil {
		t.Fatalf("write stitch_000000.ts: %v", err)
	}
	vod0DurSec, _, _, err := probeSegmentVideoAndDuration(ctx, ffprobeBin, stitch0Path)
	if err != nil {
		t.Fatalf("probe stitch_000000.ts: %v", err)
	}

	stitch1Path := filepath.Join(tmpDir, "stitch_000001.ts")
	stitch1DurMS, err := TrimMPEGTSStreamCopy(ctx, ffmpegBin, ffprobeBin, vodPaths[1], stitch1Path, 0, 4.0)
	if err != nil {
		t.Fatalf("TrimMPEGTSStreamCopy boundary segment failed: %v", err)
	}
	if math.Abs(float64(stitch1DurMS)-4000.0) > 1000.0 {
		t.Fatalf("trimmed boundary segment duration = %dms, want ~4000ms", stitch1DurMS)
	}
	stitch1Info, _ := os.Stat(stitch1Path)

	// 8. Build stitched SegmentIndex with Discontinuity: true at the VOD->Live transition and render HLS playlist.
	stitchedSegs := make([]mediautil.SegmentEntry, 0, 2+len(liveEntries))
	stitchedSegs = append(stitchedSegs,
		mediautil.SegmentEntry{
			Seq:        0,
			Key:        "archives/test/h264/stitch_000000.ts",
			StartMS:    0,
			DurationMS: int64(math.Round(vod0DurSec * 1000)),
			Bytes:      int64(len(vod0Bytes)),
			PDT:        vodStart.Format(time.RFC3339Nano),
		},
		mediautil.SegmentEntry{
			Seq:        1,
			Key:        "archives/test/h264/stitch_000001.ts",
			StartMS:    int64(math.Round(vod0DurSec * 1000)),
			DurationMS: stitch1DurMS,
			Bytes:      stitch1Info.Size(),
			PDT:        vodStart.Add(10 * time.Second).Format(time.RFC3339Nano),
		},
	)
	cursorMS := stitchedSegs[0].DurationMS + stitchedSegs[1].DurationMS
	for i, le := range liveEntries {
		le.Seq = 2 + i
		le.StartMS = cursorMS
		if i == 0 {
			le.Discontinuity = true
		}
		cursorMS += le.DurationMS
		stitchedSegs = append(stitchedSegs, le)
	}

	idx := &mediautil.SegmentIndex{
		Version:         mediautil.SegmentIndexVersion,
		ArchiveID:       uuid.NewString(),
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           1920,
		Height:          1080,
		FPS:             60,
		TotalDurationMS: cursorMS,
		Segments:        stitchedSegs,
	}

	playlistPath := filepath.Join(tmpDir, "playlist.m3u8")
	m3u8 := RenderHLSPlaylist(idx, true)
	if !strings.Contains(m3u8, "#EXT-X-DISCONTINUITY\n") {
		t.Fatalf("rendered playlist missing #EXT-X-DISCONTINUITY at splice seam:\n%s", m3u8)
	}
	if err := os.WriteFile(playlistPath, []byte(m3u8), 0o600); err != nil {
		t.Fatalf("write stitched playlist: %v", err)
	}

	// 9. Probe stitched HLS playlist directly via ffprobe and assert exact 1920x1080, 60fps, ~30s!
	var stdout, stderr bytes.Buffer
	cmd := exec.CommandContext(
		ctx,
		ffprobeBin,
		"-v", "error",
		"-allowed_extensions", "ALL",
		"-show_entries", "format=duration:stream=codec_type,width,height,r_frame_rate,avg_frame_rate",
		"-of", "json",
		playlistPath,
	)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("ffprobe stitched playlist failed: %v\nstderr: %s", err, stderr.String())
	}

	var probe struct {
		Format struct {
			Duration string `json:"duration"`
		} `json:"format"`
		Streams []struct {
			CodecType    string `json:"codec_type"`
			Width        int    `json:"width"`
			Height       int    `json:"height"`
			RFrameRate   string `json:"r_frame_rate"`
			AvgFrameRate string `json:"avg_frame_rate"`
		} `json:"streams"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &probe); err != nil {
		t.Fatalf("unmarshal ffprobe playlist json: %v\nraw: %s", err, stdout.String())
	}

	totalDurSec, err := strconv.ParseFloat(strings.TrimSpace(probe.Format.Duration), 64)
	if err != nil {
		t.Fatalf("parse probed playlist duration %q: %v", probe.Format.Duration, err)
	}
	if math.Abs(totalDurSec-30.0) > 2.0 {
		t.Fatalf("stitched HLS playlist duration = %.3fs, want 30.0s ±2.0s", totalDurSec)
	}

	foundVideo := false
	for _, st := range probe.Streams {
		if st.CodecType != "video" {
			continue
		}
		foundVideo = true
		if st.Width != 1920 || st.Height != 1080 {
			t.Fatalf("stitched playlist video resolution = %dx%d, want 1920x1080", st.Width, st.Height)
		}
		fps := parseRationalFPS(st.RFrameRate)
		if fps == 0 {
			fps = parseRationalFPS(st.AvgFrameRate)
		}
		if math.Abs(fps-60.0) > 0.5 {
			t.Fatalf("stitched playlist video fps = %.3f (r=%q avg=%q), want 60.0", fps, st.RFrameRate, st.AvgFrameRate)
		}
	}
	if !foundVideo {
		t.Fatalf("stitched playlist missing video stream: %+v", probe.Streams)
	}

	t.Logf("Verified stitched 1080p60 HLS playlist: duration=%.3fs (index=%dms), boundary_trim=%dms",
		totalDurSec, idx.TotalDurationMS, stitch1DurMS)
}

func TestTrimMPEGTSStreamCopy_RejectsVideoOnlySegment(t *testing.T) {
	ffmpegBin, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found in PATH")
	}
	ffprobeBin, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe not found in PATH")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	tmpDir := t.TempDir()
	videoOnlyTS := filepath.Join(tmpDir, "video_only.ts")
	runFFmpeg(t, ctx, ffmpegBin,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "color=c=black:s=320x180:r=30:d=4",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "30",
		"-an", "-f", "mpegts", videoOnlyTS,
	)

	outTS := filepath.Join(tmpDir, "trimmed_video_only.ts")
	_, trimErr := TrimMPEGTSStreamCopy(ctx, ffmpegBin, ffprobeBin, videoOnlyTS, outTS, 0, 3.0)
	if trimErr == nil {
		t.Fatalf("expected TrimMPEGTSStreamCopy to reject video-only segment")
	}
	if !strings.Contains(trimErr.Error(), "no valid audio stream") {
		t.Fatalf("expected 'no valid audio stream' error, got: %v", trimErr)
	}
	if _, statErr := os.Stat(outTS); !os.IsNotExist(statErr) {
		t.Fatalf("expected rejected output file %q to be cleaned up", outTS)
	}
}

func TestRebuildStitchedTimeline_TrimmedAndUntrimmedSeams(t *testing.T) {
	combined := []timelineEntry{
		// Prefix gap: 2 untrimmed VOD segments followed by 1 trimmed boundary segment
		{entry: mediautil.SegmentEntry{Key: "stitch_000000.ts", DurationMS: 10_000, Bytes: 100, Muted: true}, isVOD: true, isTrimmed: false},
		{entry: mediautil.SegmentEntry{Key: "stitch_000001.ts", DurationMS: 10_000, Bytes: 100, Muted: true}, isVOD: true, isTrimmed: false},
		{entry: mediautil.SegmentEntry{Key: "stitch_000002.ts", DurationMS: 4_000, Bytes: 50}, isVOD: true, isTrimmed: true},
		// Live span (2 segments)
		{entry: mediautil.SegmentEntry{Key: "seg_000000.ts", DurationMS: 2_000, Bytes: 30, Muted: true}, isVOD: false},
		{entry: mediautil.SegmentEntry{Key: "seg_000001.ts", DurationMS: 2_000, Bytes: 30}, isVOD: false},
		// Middle gap: trimmed start -> untrimmed middle -> trimmed end
		{entry: mediautil.SegmentEntry{Key: "stitch_000003.ts", DurationMS: 5_000, Bytes: 60}, isVOD: true, isTrimmed: true},
		{entry: mediautil.SegmentEntry{Key: "stitch_000004.ts", DurationMS: 10_000, Bytes: 100}, isVOD: true, isTrimmed: false},
		{entry: mediautil.SegmentEntry{Key: "stitch_000005.ts", DurationMS: 3_000, Bytes: 40}, isVOD: true, isTrimmed: true},
		// Adjacent trimmed segment (e.g. two short boundary trims)
		{entry: mediautil.SegmentEntry{Key: "stitch_000006.ts", DurationMS: 3_000, Bytes: 40}, isVOD: true, isTrimmed: true},
		// Live tail
		{entry: mediautil.SegmentEntry{Key: "seg_000002.ts", DurationMS: 2_000, Bytes: 30}, isVOD: false},
	}

	rebuilt, totalDurMS, totalBytes := rebuildStitchedTimeline(combined)
	if len(rebuilt) != len(combined) {
		t.Fatalf("len(rebuilt)=%d, want %d", len(rebuilt), len(combined))
	}
	if totalDurMS != 51_000 || totalBytes != 580 {
		t.Fatalf("totals=(%dms, %d bytes), want (51000ms, 580 bytes)", totalDurMS, totalBytes)
	}

	wantDiscont := []bool{
		false, // 0: first segment
		false, // 1: untrimmed VOD -> untrimmed VOD
		true,  // 2: untrimmed VOD -> trimmed VOD (PTS reset!)
		true,  // 3: trimmed VOD -> live
		false, // 4: live -> live
		true,  // 5: live -> trimmed VOD
		true,  // 6: trimmed VOD -> untrimmed VOD (PTS jump!)
		true,  // 7: untrimmed VOD -> trimmed VOD (PTS reset!)
		true,  // 8: trimmed VOD -> trimmed VOD (both PTS reset!)
		true,  // 9: trimmed VOD -> live
	}
	for i, want := range wantDiscont {
		if rebuilt[i].Discontinuity != want {
			t.Errorf("seg %d (%s): Discontinuity=%v, want %v", i, rebuilt[i].Key, rebuilt[i].Discontinuity, want)
		}
		if rebuilt[i].Seq != i {
			t.Errorf("seg %d: Seq=%d, want %d", i, rebuilt[i].Seq, i)
		}
	}
	if rebuilt[3].Muted {
		t.Errorf("live segment 3 must always have Muted=false")
	}
	if !rebuilt[0].Muted || !rebuilt[1].Muted {
		t.Errorf("VOD segments 0,1 must preserve Muted=true")
	}

	gotShifts := computeChatOffsetShifts(combined, rebuilt)
	wantShifts := []chat.OffsetShift{
		{PreStitchOffsetMS: 0, DeltaMS: 24_000},
		{PreStitchOffsetMS: 4_000, DeltaMS: 21_000},
	}
	if len(gotShifts) != len(wantShifts) || gotShifts[0] != wantShifts[0] || gotShifts[1] != wantShifts[1] {
		t.Errorf("computeChatOffsetShifts = %+v, want %+v", gotShifts, wantShifts)
	}
}

func TestComputeChatOffsetShifts_PrefixMiddleAndTail(t *testing.T) {
	t.Run("prefix_middle_and_tail", func(t *testing.T) {
		combined := []timelineEntry{
			// Prefix gap: 1220s + trimmed 10s = 1230s
			{entry: mediautil.SegmentEntry{Key: "stitch_000000.ts", DurationMS: 1_220_000}, isVOD: true},
			{entry: mediautil.SegmentEntry{Key: "stitch_000001.ts", DurationMS: 10_000}, isVOD: true, isTrimmed: true},
			// Live span 1: 12_431s total
			{entry: mediautil.SegmentEntry{Key: "seg_000000.ts", DurationMS: 6_000_000}, isVOD: false},
			{entry: mediautil.SegmentEntry{Key: "seg_000001.ts", DurationMS: 6_431_000}, isVOD: false},
			// Middle gap: trimmed 3.5s + 220s + trimmed 6.5s = 230s
			{entry: mediautil.SegmentEntry{Key: "stitch_000002.ts", DurationMS: 3_500}, isVOD: true, isTrimmed: true},
			{entry: mediautil.SegmentEntry{Key: "stitch_000003.ts", DurationMS: 220_000}, isVOD: true},
			{entry: mediautil.SegmentEntry{Key: "stitch_000004.ts", DurationMS: 6_500}, isVOD: true, isTrimmed: true},
			// Live span 2: 3_000s total
			{entry: mediautil.SegmentEntry{Key: "seg_000002.ts", DurationMS: 3_000_000}, isVOD: false},
			// Tail gap: 300s (must NOT produce an OffsetShift)
			{entry: mediautil.SegmentEntry{Key: "stitch_000005.ts", DurationMS: 300_000}, isVOD: true},
		}

		rebuilt, _, _ := rebuildStitchedTimeline(combined)
		shifts := computeChatOffsetShifts(combined, rebuilt)
		want := []chat.OffsetShift{
			{PreStitchOffsetMS: 0, DeltaMS: 1_230_000},
			{PreStitchOffsetMS: 12_431_000, DeltaMS: 230_000},
		}
		if len(shifts) != len(want) {
			t.Fatalf("len(shifts) = %d (%+v), want %d (%+v)", len(shifts), shifts, len(want), want)
		}
		for i := range want {
			if shifts[i] != want[i] {
				t.Errorf("shifts[%d] = %+v, want %+v", i, shifts[i], want[i])
			}
		}
	})

	t.Run("middle_gap_only", func(t *testing.T) {
		combined := []timelineEntry{
			{entry: mediautil.SegmentEntry{Key: "seg_000000.ts", DurationMS: 100_000}, isVOD: false},
			{entry: mediautil.SegmentEntry{Key: "stitch_000000.ts", DurationMS: 45_000}, isVOD: true},
			{entry: mediautil.SegmentEntry{Key: "seg_000001.ts", DurationMS: 100_000}, isVOD: false},
			{entry: mediautil.SegmentEntry{Key: "stitch_000001.ts", DurationMS: 30_000}, isVOD: true},
			{entry: mediautil.SegmentEntry{Key: "seg_000002.ts", DurationMS: 100_000}, isVOD: false},
		}
		rebuilt, _, _ := rebuildStitchedTimeline(combined)
		shifts := computeChatOffsetShifts(combined, rebuilt)
		want := []chat.OffsetShift{
			{PreStitchOffsetMS: 100_000, DeltaMS: 45_000},
			{PreStitchOffsetMS: 200_000, DeltaMS: 30_000},
		}
		if len(shifts) != len(want) || shifts[0] != want[0] || shifts[1] != want[1] {
			t.Fatalf("shifts = %+v, want %+v", shifts, want)
		}
	})

	t.Run("tail_gap_only", func(t *testing.T) {
		combined := []timelineEntry{
			{entry: mediautil.SegmentEntry{Key: "seg_000000.ts", DurationMS: 100_000}, isVOD: false},
			{entry: mediautil.SegmentEntry{Key: "stitch_000000.ts", DurationMS: 45_000}, isVOD: true},
		}
		rebuilt, _, _ := rebuildStitchedTimeline(combined)
		shifts := computeChatOffsetShifts(combined, rebuilt)
		if len(shifts) != 0 {
			t.Fatalf("expected 0 shifts for tail-only stitch, got %+v", shifts)
		}
	})
}

func runFFmpeg(t *testing.T, ctx context.Context, bin string, args ...string) {
	t.Helper()
	var stderr bytes.Buffer
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("ffmpeg %v failed: %v\nstderr: %s", args, err, stderr.String())
	}
}

func parseRationalFPS(s string) float64 {
	s = strings.TrimSpace(s)
	if s == "" || s == "0/0" {
		return 0
	}
	if numStr, denStr, ok := strings.Cut(s, "/"); ok {
		num, err1 := strconv.ParseFloat(numStr, 64)
		den, err2 := strconv.ParseFloat(denStr, 64)
		if err1 == nil && err2 == nil && den > 0 {
			return num / den
		}
		return 0
	}
	v, _ := strconv.ParseFloat(s, 64)
	return v
}

// --- Stitch ordering & QuotaGuard unit tests ---

type fakeStitchTrace struct {
	mu     sync.Mutex
	events []string
}

func (tr *fakeStitchTrace) record(ev string) {
	tr.mu.Lock()
	tr.events = append(tr.events, ev)
	tr.mu.Unlock()
}

func (tr *fakeStitchTrace) snapshot() []string {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return append([]string(nil), tr.events...)
}

type fakeStitchDB struct {
	trace      *fakeStitchTrace
	archive    *db.Archive
	chapters   []db.ArchiveChapter
	shiftsGot  []db.OffsetShift
	updateErr  error
	updated    *db.StitchArchiveUpdateParams
}

func (f *fakeStitchDB) GetArchiveByID(_ context.Context, id uuid.UUID) (*db.Archive, error) {
	if f.archive == nil || f.archive.ID != id {
		return nil, db.ErrNotFound
	}
	cp := *f.archive
	return &cp, nil
}

func (f *fakeStitchDB) UpdateArchiveVODLink(_ context.Context, _ uuid.UUID, _ string, _ []db.MutedSegment) error {
	return nil
}

func (f *fakeStitchDB) ShiftArchiveTimelineOffsets(_ context.Context, _ uuid.UUID, shifts []db.OffsetShift) error {
	f.trace.record("db:ShiftArchiveTimelineOffsets")
	f.shiftsGot = append([]db.OffsetShift(nil), shifts...)
	return nil
}

func (f *fakeStitchDB) ListChapters(_ context.Context, _ uuid.UUID) ([]db.ArchiveChapter, error) {
	return append([]db.ArchiveChapter(nil), f.chapters...), nil
}

func (f *fakeStitchDB) InsertChapterIfAbsent(_ context.Context, ch db.ArchiveChapter) (bool, error) {
	f.trace.record("db:InsertChapterIfAbsent")
	f.chapters = append(f.chapters, ch)
	return true, nil
}

func (f *fakeStitchDB) UpsertGame(_ context.Context, _ db.Game) error { return nil }

func (f *fakeStitchDB) UpdateArchiveAfterStitch(_ context.Context, p db.StitchArchiveUpdateParams) error {
	f.trace.record("db:UpdateArchiveAfterStitch")
	if f.updateErr != nil {
		return f.updateErr
	}
	cp := p
	f.updated = &cp
	return nil
}

func (f *fakeStitchDB) UpdateArchiveEmoteManifest(_ context.Context, _ uuid.UUID, _ string, _ int) error {
	f.trace.record("db:UpdateArchiveEmoteManifest")
	return nil
}

type fakeStitchStore struct {
	mu      sync.Mutex
	trace   *fakeStitchTrace
	objects map[string][]byte
	indexes map[string]*mediautil.SegmentIndex
}

func (f *fakeStitchStore) Exists(_ context.Context, key string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.objects[key]; ok {
		return true, nil
	}
	_, ok := f.indexes[key]
	return ok, nil
}

func (f *fakeStitchStore) GetBytes(_ context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	b, ok := f.objects[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	return append([]byte(nil), b...), nil
}

func (f *fakeStitchStore) PutBytes(_ context.Context, key string, data []byte, _, _ string) error {
	f.mu.Lock()
	f.objects[key] = append([]byte(nil), data...)
	f.mu.Unlock()
	switch {
	case strings.Contains(key, "/h264/stitch_"):
		f.trace.record("store:PutStitchTS:" + filepath.Base(key))
	case strings.HasSuffix(key, "/h264/playlist.m3u8"):
		f.trace.record("store:PutH264Playlist")
	case strings.Contains(key, "/chat/chunk_"):
		f.trace.record("store:PutChatChunk")
	case strings.HasSuffix(key, "/chat/manifest.json"):
		f.trace.record("store:PutChatManifest")
	}
	return nil
}

func (f *fakeStitchStore) DeleteObject(_ context.Context, key string) error {
	f.mu.Lock()
	delete(f.objects, key)
	f.mu.Unlock()
	return nil
}

func (f *fakeStitchStore) GetSegmentIndex(_ context.Context, key string) (*mediautil.SegmentIndex, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	idx, ok := f.indexes[key]
	if !ok {
		return nil, storage.ErrNotFound
	}
	cp := *idx
	cp.Segments = append([]mediautil.SegmentEntry(nil), idx.Segments...)
	return &cp, nil
}

func (f *fakeStitchStore) PutSegmentIndex(_ context.Context, key string, idx *mediautil.SegmentIndex) error {
	f.mu.Lock()
	cp := *idx
	cp.Segments = append([]mediautil.SegmentEntry(nil), idx.Segments...)
	f.indexes[key] = &cp
	f.mu.Unlock()
	f.trace.record("store:PutH264SegmentIndex")
	return nil
}

type fakeStitchHelix struct {
	video *twitch.Video
}

func (f *fakeStitchHelix) GetVideoByID(_ context.Context, _ string) (*twitch.Video, error) {
	cp := *f.video
	return &cp, nil
}

func (f *fakeStitchHelix) GetArchiveVideos(_ context.Context, _ string, _ int) ([]twitch.Video, error) {
	return []twitch.Video{*f.video}, nil
}

func (f *fakeStitchHelix) GetGames(_ context.Context, _ []string) ([]twitch.Game, error) {
	return nil, nil
}

type fakeStitchGQL struct {
	chapters []twitch.VODChapter
}

func (f *fakeStitchGQL) GetVODPlaybackToken(_ context.Context, _ string) (*twitch.PlaybackToken, error) {
	return &twitch.PlaybackToken{Value: `{"expires":4102444800}`, Signature: "sig"}, nil
}

func (f *fakeStitchGQL) GetVODChapters(_ context.Context, _ string) ([]twitch.VODChapter, error) {
	return f.chapters, nil
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func newStitchFixture(t *testing.T, quota *storage.QuotaGuard, dbUpdateErr error) (uuid.UUID, stitchDeps, *fakeStitchTrace, *fakeStitchDB, *fakeStitchStore) {
	t.Helper()
	archiveID := uuid.New()
	vodID := "999888777"
	vodStart := time.Date(2026, 6, 1, 18, 0, 0, 0, time.UTC)

	// VOD has 6 x 10s segments = 60s [18:00:00 .. 18:01:00].
	// Live recording started 20s late: 4 x 10s segments [18:00:20 .. 18:01:00].
	// Prefix gap is exactly 20s -> matches VOD seg 0 (10s) + VOD seg 1 (10s) with ZERO FFmpeg trimming needed!
	liveSegs := make([]mediautil.SegmentEntry, 4)
	for i := 0; i < 4; i++ {
		liveSegs[i] = mediautil.SegmentEntry{
			Seq:        i,
			Key:        h264SegmentKey(archiveID, i),
			StartMS:    int64(i * 10_000),
			DurationMS: 10_000,
			Bytes:      500,
			PDT:        vodStart.Add(time.Duration(20+i*10) * time.Second).Format(time.RFC3339Nano),
		}
	}

	trace := &fakeStitchTrace{}
	liveChunk, err := chat.EncodeChunkGzip(chat.Chunk{
		ChunkIndex: 0,
		StartMS:    0,
		EndMS:      chat.DefaultBucketMS,
		Messages: []chat.Message{
			{ID: "live-1", OffsetMS: 5000, User: "baj", Text: "forsenE"},
		},
	})
	if err != nil {
		t.Fatalf("encode live chat chunk: %v", err)
	}

	origPlaylist := "#EXTM3U\nORIGINAL_PLAYLIST\n"
	origIdx := &mediautil.SegmentIndex{
		Version:         mediautil.SegmentIndexVersion,
		ArchiveID:       archiveID.String(),
		Codec:           db.CodecH264,
		Container:       "mpegts",
		Width:           1920,
		Height:          1080,
		FPS:             60,
		TotalDurationMS: 40_000,
		Segments:        liveSegs,
	}

	store := &fakeStitchStore{
		trace: trace,
		objects: map[string][]byte{
			h264PlaylistKey(archiveID):  []byte(origPlaylist),
			chat.ChunkKey(archiveID, 0): liveChunk,
		},
		indexes: map[string]*mediautil.SegmentIndex{
			h264SegmentIndexKey(archiveID): origIdx,
		},
	}

	fakeDB := &fakeStitchDB{
		trace: trace,
		archive: &db.Archive{
			ID:             archiveID,
			TwitchVODID:    &vodID,
			StartedAt:      vodStart.Add(20 * time.Second),
			DurationMS:     40_000,
			ChatChunkCount: 1,
		},
		chapters: []db.ArchiveChapter{
			{ArchiveID: archiveID, OffsetMS: 0, GameID: "509658", GameName: "Just Chatting", Title: "Intro"},
		},
		updateErr: dbUpdateErr,
	}

	masterM3U8 := strings.Join([]string{
		"#EXTM3U",
		`#EXT-X-MEDIA:TYPE=VIDEO,GROUP-ID="chunked",NAME="1080p60 (source)",AUTOSELECT=YES,DEFAULT=YES`,
		`#EXT-X-STREAM-INF:BANDWIDTH=6000000,RESOLUTION=1920x1080,CODECS="avc1.64002a,mp4a.40.2",VIDEO="chunked",FRAME-RATE=60.000`,
		"https://vod.example/media/index-dvr.m3u8",
		"",
	}, "\n")
	mediaLines := []string{"#EXTM3U", "#EXT-X-VERSION:3", "#EXT-X-TARGETDURATION:10", "#EXT-X-MEDIA-SEQUENCE:0"}
	for i := 0; i < 6; i++ {
		mediaLines = append(mediaLines, "#EXTINF:10.000,", fmt.Sprintf("https://vod.example/media/%d.ts", i))
	}
	mediaLines = append(mediaLines, "#EXT-X-ENDLIST", "")
	mediaM3U8 := strings.Join(mediaLines, "\n")

	httpClient := &http.Client{
		Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			var body string
			status := http.StatusOK
			switch {
			case strings.Contains(req.URL.Host, "usher.ttvnw.net"):
				body = masterM3U8
			case req.URL.Path == "/media/index-dvr.m3u8":
				body = mediaM3U8
			case strings.HasPrefix(req.URL.Path, "/media/") && strings.HasSuffix(req.URL.Path, ".ts"):
				body = "fake-mpegts-bytes-" + filepath.Base(req.URL.Path)
			case strings.Contains(req.URL.Host, "justlog.example"):
				tsMS := vodStart.Add(5 * time.Second).UnixMilli()
				body = fmt.Sprintf("@id=gap-1;display-name=PrefixBaj;tmi-sent-ts=%d :prefixbaj!prefixbaj@tmi.twitch.tv PRIVMSG #forsen :missed intro\r\n", tsMS)
			default:
				status = http.StatusNotFound
			}
			return &http.Response{
				StatusCode: status,
				Status:     http.StatusText(status),
				Body:       io.NopCloser(strings.NewReader(body)),
				Header:     make(http.Header),
			}, nil
		}),
	}

	deps := stitchDeps{
		cfg: config.Config{
			TwitchChannelLogin:    "forsen",
			TwitchBroadcasterID:   "22484632",
			TwitchMinSourceHeight: 1080,
			JustLogBaseURL:        "https://justlog.example",
			ChatChunkDurationMS:   chat.DefaultBucketMS,
		},
		db:         fakeDB,
		store:      store,
		quota:      quota,
		helix:      &fakeStitchHelix{video: &twitch.Video{ID: vodID, Title: "Stream", CreatedAt: vodStart, DurationMS: 60_000}},
		gql:        &fakeStitchGQL{chapters: []twitch.VODChapter{{OffsetMS: 0, DurationMS: 20_000, GameID: "509658", GameName: "Just Chatting", Description: "Intro"}}},
		httpClient: httpClient,
		logger:     slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	return archiveID, deps, trace, fakeDB, store
}

func TestStitchArchiveGaps_RequiresQuotaGuard(t *testing.T) {
	t.Run("nil QuotaGuard fails loudly without falling back to os.TempDir", func(t *testing.T) {
		archiveID, deps, _, _, _ := newStitchFixture(t, nil, nil)
		_, err := stitchArchiveGaps(context.Background(), deps, archiveID, nil)
		if err == nil || !strings.Contains(err.Error(), "QuotaGuard") {
			t.Fatalf("expected QuotaGuard error, got %v", err)
		}
	})

	t.Run("insufficient scratch space fails with ErrInsufficientScratchSpace", func(t *testing.T) {
		// Require 100 PiB free so Statfs always triggers ErrInsufficientScratchSpace.
		quota, err := storage.NewQuotaGuard(t.TempDir(), 100_000_000)
		if err != nil {
			t.Fatalf("NewQuotaGuard: %v", err)
		}
		archiveID, deps, _, _, _ := newStitchFixture(t, quota, nil)
		_, err = stitchArchiveGaps(context.Background(), deps, archiveID, nil)
		if !errors.Is(err, storage.ErrInsufficientScratchSpace) {
			t.Fatalf("expected storage.ErrInsufficientScratchSpace, got %v", err)
		}
	})
}

func TestStitchArchiveGaps_ManifestUploadedAfterChatAndDBCommit(t *testing.T) {
	quota, err := storage.NewQuotaGuard(t.TempDir(), 1)
	if err != nil {
		t.Fatalf("NewQuotaGuard: %v", err)
	}

	t.Run("commits stitch blobs, chat merge, DB shifts, DB archive update, then H.264 manifest last", func(t *testing.T) {
		archiveID, deps, trace, fakeDB, store := newStitchFixture(t, quota, nil)
		res, err := stitchArchiveGaps(context.Background(), deps, archiveID, nil)
		if err != nil {
			t.Fatalf("stitchArchiveGaps failed: %v", err)
		}
		if res.GapsStitched != 1 || res.SegmentsAdded != 2 || res.PrefixShiftMS != 20_000 || res.NewDurationMS != 60_000 {
			t.Fatalf("unexpected StitchResult: %+v", res)
		}
		if res.ChatMessagesAdded != 1 {
			t.Fatalf("ChatMessagesAdded = %d, want 1", res.ChatMessagesAdded)
		}
		if len(fakeDB.shiftsGot) != 1 || fakeDB.shiftsGot[0].PreStitchOffsetMS != 0 || fakeDB.shiftsGot[0].DeltaMS != 20_000 {
			t.Fatalf("ShiftArchiveTimelineOffsets got %+v, want [{0 20000}]", fakeDB.shiftsGot)
		}

		events := trace.snapshot()
		idxOf := func(prefix string) int {
			for i, ev := range events {
				if strings.HasPrefix(ev, prefix) {
					return i
				}
			}
			return -1
		}
		iStitchTS := idxOf("store:PutStitchTS:")
		iChat := idxOf("store:PutChatChunk")
		iShift := idxOf("db:ShiftArchiveTimelineOffsets")
		iDBUpdate := idxOf("db:UpdateArchiveAfterStitch")
		iPlaylist := idxOf("store:PutH264Playlist")
		iSegIdx := idxOf("store:PutH264SegmentIndex")

		if iStitchTS < 0 || iChat < 0 || iShift < 0 || iDBUpdate < 0 || iPlaylist < 0 || iSegIdx < 0 {
			t.Fatalf("missing expected trace steps: %v", events)
		}
		if !(iStitchTS < iChat && iChat < iShift && iShift < iDBUpdate && iDBUpdate < iPlaylist && iPlaylist < iSegIdx) {
			t.Fatalf("invalid stitch commit ordering: %v", events)
		}

		finalIdx := store.indexes[h264SegmentIndexKey(archiveID)]
		if len(finalIdx.Segments) != 6 || finalIdx.TotalDurationMS != 60_000 {
			t.Fatalf("final segment index mismatch: len=%d dur=%d", len(finalIdx.Segments), finalIdx.TotalDurationMS)
		}
	})

	t.Run("DB update failure prevents overwriting H.264 playlist and segments.json", func(t *testing.T) {
		archiveID, deps, trace, _, store := newStitchFixture(t, quota, errors.New("simulated db failure"))
		_, err := stitchArchiveGaps(context.Background(), deps, archiveID, nil)
		if err == nil {
			t.Fatal("expected error when DB update fails")
		}
		for _, ev := range trace.snapshot() {
			if ev == "store:PutH264Playlist" || ev == "store:PutH264SegmentIndex" {
				t.Fatalf("manifest/index must NOT be overwritten when DB commit fails; trace=%v", trace.snapshot())
			}
		}
		if got := string(store.objects[h264PlaylistKey(archiveID)]); !strings.Contains(got, "ORIGINAL_PLAYLIST") {
			t.Fatalf("original playlist was unexpectedly modified: %q", got)
		}
		if got := len(store.indexes[h264SegmentIndexKey(archiveID)].Segments); got != 4 {
			t.Fatalf("original segment index was unexpectedly modified: len=%d, want 4", got)
		}
	})
}

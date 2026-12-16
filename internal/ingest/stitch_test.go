package ingest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Shiro836/forsen-vods/internal/chat"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

func makeLiveSegs(start time.Time, count int, segDurMS int64, startSeq int) []storage.SegmentEntry {
	out := make([]storage.SegmentEntry, count)
	for i := 0; i < count; i++ {
		pdt := start.Add(time.Duration(int64(i)*segDurMS) * time.Millisecond).UTC()
		out[i] = storage.SegmentEntry{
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

	var live []storage.SegmentEntry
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

	if _, err := DetectGaps(vodStart, 60_000, nil, 15*time.Second); err == nil {
		t.Errorf("expected error for empty liveSegs")
	}

	segsMissingPDT := makeLiveSegs(vodStart, 3, 2000, 0)
	segsMissingPDT[1].PDT = ""
	if _, err := DetectGaps(vodStart, 60_000, segsMissingPDT, 15*time.Second); err == nil {
		t.Errorf("expected error for segment missing PDT")
	}

	segsBadPDT := makeLiveSegs(vodStart, 2, 2000, 0)
	segsBadPDT[0].PDT = "not-a-timestamp"
	if _, err := DetectGaps(vodStart, 60_000, segsBadPDT, 15*time.Second); err == nil {
		t.Errorf("expected error for invalid PDT")
	}
}

func TestStitchHelpers(t *testing.T) {
	segs := []storage.SegmentEntry{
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
	liveEntries := make([]storage.SegmentEntry, 8)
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
		liveEntries[i] = storage.SegmentEntry{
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
	stitchedSegs := make([]storage.SegmentEntry, 0, 2+len(liveEntries))
	stitchedSegs = append(stitchedSegs,
		storage.SegmentEntry{
			Seq:        0,
			Key:        "archives/test/h264/stitch_000000.ts",
			StartMS:    0,
			DurationMS: int64(math.Round(vod0DurSec * 1000)),
			Bytes:      int64(len(vod0Bytes)),
			PDT:        vodStart.Format(time.RFC3339Nano),
		},
		storage.SegmentEntry{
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

	idx := &storage.SegmentIndex{
		Version:         storage.SegmentIndexVersion,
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
		{entry: storage.SegmentEntry{Key: "stitch_000000.ts", DurationMS: 10_000, Bytes: 100, Muted: true}, isVOD: true, isTrimmed: false},
		{entry: storage.SegmentEntry{Key: "stitch_000001.ts", DurationMS: 10_000, Bytes: 100, Muted: true}, isVOD: true, isTrimmed: false},
		{entry: storage.SegmentEntry{Key: "stitch_000002.ts", DurationMS: 4_000, Bytes: 50}, isVOD: true, isTrimmed: true},
		// Live span (2 segments)
		{entry: storage.SegmentEntry{Key: "seg_000000.ts", DurationMS: 2_000, Bytes: 30, Muted: true}, isVOD: false},
		{entry: storage.SegmentEntry{Key: "seg_000001.ts", DurationMS: 2_000, Bytes: 30}, isVOD: false},
		// Middle gap: trimmed start -> untrimmed middle -> trimmed end
		{entry: storage.SegmentEntry{Key: "stitch_000003.ts", DurationMS: 5_000, Bytes: 60}, isVOD: true, isTrimmed: true},
		{entry: storage.SegmentEntry{Key: "stitch_000004.ts", DurationMS: 10_000, Bytes: 100}, isVOD: true, isTrimmed: false},
		{entry: storage.SegmentEntry{Key: "stitch_000005.ts", DurationMS: 3_000, Bytes: 40}, isVOD: true, isTrimmed: true},
		// Adjacent trimmed segment (e.g. two short boundary trims)
		{entry: storage.SegmentEntry{Key: "stitch_000006.ts", DurationMS: 3_000, Bytes: 40}, isVOD: true, isTrimmed: true},
		// Live tail
		{entry: storage.SegmentEntry{Key: "seg_000002.ts", DurationMS: 2_000, Bytes: 30}, isVOD: false},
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
			{entry: storage.SegmentEntry{Key: "stitch_000000.ts", DurationMS: 1_220_000}, isVOD: true},
			{entry: storage.SegmentEntry{Key: "stitch_000001.ts", DurationMS: 10_000}, isVOD: true, isTrimmed: true},
			// Live span 1: 12_431s total
			{entry: storage.SegmentEntry{Key: "seg_000000.ts", DurationMS: 6_000_000}, isVOD: false},
			{entry: storage.SegmentEntry{Key: "seg_000001.ts", DurationMS: 6_431_000}, isVOD: false},
			// Middle gap: trimmed 3.5s + 220s + trimmed 6.5s = 230s
			{entry: storage.SegmentEntry{Key: "stitch_000002.ts", DurationMS: 3_500}, isVOD: true, isTrimmed: true},
			{entry: storage.SegmentEntry{Key: "stitch_000003.ts", DurationMS: 220_000}, isVOD: true},
			{entry: storage.SegmentEntry{Key: "stitch_000004.ts", DurationMS: 6_500}, isVOD: true, isTrimmed: true},
			// Live span 2: 3_000s total
			{entry: storage.SegmentEntry{Key: "seg_000002.ts", DurationMS: 3_000_000}, isVOD: false},
			// Tail gap: 300s (must NOT produce an OffsetShift)
			{entry: storage.SegmentEntry{Key: "stitch_000005.ts", DurationMS: 300_000}, isVOD: true},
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
			{entry: storage.SegmentEntry{Key: "seg_000000.ts", DurationMS: 100_000}, isVOD: false},
			{entry: storage.SegmentEntry{Key: "stitch_000000.ts", DurationMS: 45_000}, isVOD: true},
			{entry: storage.SegmentEntry{Key: "seg_000001.ts", DurationMS: 100_000}, isVOD: false},
			{entry: storage.SegmentEntry{Key: "stitch_000001.ts", DurationMS: 30_000}, isVOD: true},
			{entry: storage.SegmentEntry{Key: "seg_000002.ts", DurationMS: 100_000}, isVOD: false},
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
			{entry: storage.SegmentEntry{Key: "seg_000000.ts", DurationMS: 100_000}, isVOD: false},
			{entry: storage.SegmentEntry{Key: "stitch_000000.ts", DurationMS: 45_000}, isVOD: true},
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

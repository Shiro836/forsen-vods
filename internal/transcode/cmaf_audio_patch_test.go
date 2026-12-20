package transcode

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

func TestCMAFAudioPatchEndToEnd(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed in test environment")
	}

	ctx := context.Background()
	dir := t.TempDir()

	// 1. Build a 12-second reference MPEG-TS with continuous unmuted sine+chirp audio.
	// Using a varying frequency makes cross-correlation lag unique!
	unmutedTS := filepath.Join(dir, "unmuted.ts")
	runTestFFmpeg(t,
		"-f", "lavfi", "-i", "testsrc2=s=320x180:r=30:d=12",
		"-f", "lavfi", "-i", "aevalsrc=0.4*sin(2*PI*(300+40*t)*t)|0.4*sin(2*PI*(300+40*t)*t):s=48000:d=12",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "120", "-keyint_min", "120", "-sc_threshold", "0", "-pix_fmt", "yuv420p",
		"-c:a", "aac", "-b:a", "128k",
		"-f", "mpegts", unmutedTS,
	)

	// 2. Build a matching 12-second CMAF fMP4 playlist (3x 4s segments) where the middle 4s [4s..8s] is muted.
	mutedMP4 := filepath.Join(dir, "muted_src.mp4")
	runTestFFmpeg(t,
		"-i", unmutedTS,
		"-c:v", "copy",
		"-af", "volume=enable='between(t,3.9,8.1)':volume=0",
		"-c:a", "aac", "-b:a", "128k",
		mutedMP4,
	)

	cmafDir := filepath.Join(dir, "cmaf")
	if err := os.MkdirAll(cmafDir, 0o750); err != nil {
		t.Fatal(err)
	}
	playlistPath := filepath.Join(cmafDir, "playlist.m3u8")
	runTestFFmpeg(t,
		"-i", mutedMP4,
		"-c", "copy",
		"-f", "hls",
		"-hls_time", "4",
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4",
		"-hls_fmp4_init_filename", "init.mp4",
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", filepath.Join(cmafDir, "seg_%06d.m4s"),
		playlistPath,
	)

	initPath := filepath.Join(cmafDir, "init.mp4")
	seg0Path := filepath.Join(cmafDir, "seg_000000.m4s")
	seg1Path := filepath.Join(cmafDir, "seg_000001.m4s")
	seg2Path := filepath.Join(cmafDir, "seg_000002.m4s")

	// Verify seg1 is indeed silent before patching.
	seg1Check := filepath.Join(dir, "seg1_before.mp4")
	if err := mediautil.ConcatFilesBinary(seg1Check, initPath, seg1Path); err != nil {
		t.Fatal(err)
	}
	_, maxBefore, err := MeasureAudioVolumeDB(ctx, "ffmpeg", seg1Check)
	if err != nil {
		t.Fatalf("MeasureAudioVolumeDB before: %v", err)
	}
	if maxBefore > -60 {
		t.Fatalf("expected seg1 to be muted before patch, got max_volume=%.1f dB", maxBefore)
	}

	// 3. Parse init.mp4 and segments.
	initBytes, err := os.ReadFile(initPath)
	if err != nil {
		t.Fatal(err)
	}
	initMeta, err := ParseInitMP4(initBytes)
	if err != nil {
		t.Fatalf("ParseInitMP4: %v", err)
	}
	if initMeta.AudioTimescale != 48000 || initMeta.AudioCodec != "mp4a" {
		t.Fatalf("unexpected initMeta: %+v", initMeta)
	}

	seg1Bytes, err := os.ReadFile(seg1Path)
	if err != nil {
		t.Fatal(err)
	}
	seg2Bytes, err := os.ReadFile(seg2Path)
	if err != nil {
		t.Fatal(err)
	}
	parsed1, err := ParseCMAFSegment(seg1Bytes, initMeta.VideoTrackID, initMeta.AudioTrackID)
	if err != nil {
		t.Fatalf("ParseCMAFSegment(seg1): %v", err)
	}
	parsed2, err := ParseCMAFSegment(seg2Bytes, initMeta.VideoTrackID, initMeta.AudioTrackID)
	if err != nil {
		t.Fatalf("ParseCMAFSegment(seg2): %v", err)
	}

	// 4. Extract AAC track from unmuted MPEG-TS and verify cross-correlation alignment on seg0!
	audioMP4 := filepath.Join(dir, "unmuted_audio.mp4")
	if err := ExtractMPEGTSToAudioMP4(ctx, "ffmpeg", []string{unmutedTS}, audioMP4); err != nil {
		t.Fatalf("ExtractMPEGTSToAudioMP4: %v", err)
	}
	audioRaw, err := os.ReadFile(audioMP4)
	if err != nil {
		t.Fatal(err)
	}
	audioTrack, err := ParseMP4AudioTrack(audioRaw)
	if err != nil {
		t.Fatalf("ParseMP4AudioTrack: %v", err)
	}
	if audioTrack.Timescale != 48000 || len(audioTrack.Frames) < 500 {
		t.Fatalf("unexpected audioTrack: ts=%d frames=%d", audioTrack.Timescale, len(audioTrack.Frames))
	}

	// Cross-correlate an interior 1s slice of seg0 against unmuted_audio.mp4 at 8 kHz
	// so small +/- AAC priming shifts remain strictly within valid non-negative lags.
	seg0Check := filepath.Join(dir, "seg0_before.mp4")
	if err := mediautil.ConcatFilesBinary(seg0Check, initPath, seg0Path); err != nil {
		t.Fatal(err)
	}
	pcmSeg0, err := DecodeMonoPCM(ctx, "ffmpeg", seg0Check, 8000)
	if err != nil {
		t.Fatal(err)
	}
	pcmUnmuted, err := DecodeMonoPCM(ctx, "ffmpeg", audioMP4, 8000)
	if err != nil {
		t.Fatal(err)
	}
	const needleOff = 2000
	needleEnd := min(len(pcmSeg0), needleOff+8000)
	corr, lag8k, ok := CrossCorrelatePCM(pcmSeg0[needleOff:needleEnd], pcmUnmuted, 0, 8000)
	if !ok || corr < 0.90 {
		t.Fatalf("CrossCorrelatePCM failed: ok=%v corr=%.4f lag=%d", ok, corr, lag8k)
	}
	signedShift48k := int64(lag8k-needleOff) * 6

	// 5. Slice unmuted AAC frames for seg1 and rebuild seg1 bit-exact on video!
	srcStartSample := max(int64(0), parsed1.AudioBaseDecodeTime+signedShift48k)
	tfdtList, frameSlices, err := SliceAudioFramesForSegments(
		[]*ParsedCMAFSegment{parsed1},
		parsed2.AudioBaseDecodeTime,
		audioTrack,
		srcStartSample,
	)
	if err != nil {
		t.Fatalf("SliceAudioFramesForSegments: %v", err)
	}
	patchedBytes, err := RebuildCMAFSegmentWithAudio(parsed1, tfdtList[0], frameSlices[0])
	if err != nil {
		t.Fatalf("RebuildCMAFSegmentWithAudio: %v", err)
	}

	// Verify Track 1 video payload is 100% bit-for-bit identical after re-parsing!
	reparsed1, err := ParseCMAFSegment(patchedBytes, initMeta.VideoTrackID, initMeta.AudioTrackID)
	if err != nil {
		t.Fatalf("ParseCMAFSegment(patched): %v", err)
	}
	if !bytes.Equal(reparsed1.VideoPayload, parsed1.VideoPayload) {
		t.Fatalf("video payload changed! before=%d after=%d", len(parsed1.VideoPayload), len(reparsed1.VideoPayload))
	}
	if reparsed1.VideoBaseDecodeTime != parsed1.VideoBaseDecodeTime {
		t.Fatalf("video tfdt changed: %d != %d", reparsed1.VideoBaseDecodeTime, parsed1.VideoBaseDecodeTime)
	}

	patchedPath := filepath.Join(cmafDir, "stitch_000001.m4s")
	if err := os.WriteFile(patchedPath, patchedBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	// Verify patched seg1 is now unmuted!
	seg1After := filepath.Join(dir, "seg1_after.mp4")
	if err := mediautil.ConcatFilesBinary(seg1After, initPath, patchedPath); err != nil {
		t.Fatal(err)
	}
	_, maxAfter, err := MeasureAudioVolumeDB(ctx, "ffmpeg", seg1After)
	if err != nil {
		t.Fatalf("MeasureAudioVolumeDB after: %v", err)
	}
	if maxAfter < -15 {
		t.Fatalf("expected patched seg1 to have unmuted audio, got max_volume=%.1f dB", maxAfter)
	}

	// Verify full combined stream [init, seg0, stitch_000001, seg2] decodes with ZERO errors!
	if err := VerifyCombinedCMAFDecodes(ctx, "ffmpeg", dir, initPath, []string{seg0Path, patchedPath, seg2Path}); err != nil {
		t.Fatalf("VerifyCombinedCMAFDecodes failed: %v", err)
	}
}

func runTestFFmpeg(t *testing.T, args ...string) {
	t.Helper()
	full := append([]string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}, args...)
	cmd := exec.Command("ffmpeg", full...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("ffmpeg %v failed: %v\n%s", args, err, string(out))
	}
}

func TestParseMPEGTSFirstPTSSecWithoutPAT(t *testing.T) {
	// Build a minimal 3-packet buffer (no PAT/PMT) with an audio PES packet at 1234.5s (111,105,000 ticks).
	pts := int64(1234.5 * 90000)
	buf := make([]byte, tsPacketSize*3)
	for i := 0; i < 3; i++ {
		off := i * tsPacketSize
		buf[off] = tsSyncByte
		if i == 0 {
			buf[off+1] = 0x41 // PUSI=1, PID=0x0100
			buf[off+2] = 0x00
			buf[off+3] = 0x10 // payload only
			p := buf[off+4:]
			p[0], p[1], p[2], p[3] = 0x00, 0x00, 0x01, 0xC0 // audio PES
			p[6] = 0x80
			p[7] = 0x80 // PTS flag
			p[8] = 5
			p[9] = byte(0x21 | (((pts >> 30) & 0x07) << 1))
			p[10] = byte((pts >> 22) & 0xFF)
			p[11] = byte(0x01 | (((pts >> 15) & 0x7F) << 1))
			p[12] = byte((pts >> 7) & 0xFF)
			p[13] = byte(0x01 | ((pts & 0x7F) << 1))
		} else {
			buf[off+1] = 0x1F // null packet
			buf[off+2] = 0xFF
			buf[off+3] = 0x10
		}
	}
	got, ok := ParseMPEGTSFirstPTSSec(buf)
	if !ok {
		t.Fatalf("expected ParseMPEGTSFirstPTSSec to find PTS without PAT/PMT")
	}
	if diff := got - 1234.5; diff < -0.01 || diff > 0.01 {
		t.Fatalf("ParseMPEGTSFirstPTSSec = %.4f, want 1234.5", got)
	}
}

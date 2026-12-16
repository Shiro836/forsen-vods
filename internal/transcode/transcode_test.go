package transcode

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/db"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
	"github.com/Shiro836/forsen-vods/internal/storage"
)

func TestSelectProfileForChapter(t *testing.T) {
	cfg := config.Defaults()

	cases := []struct {
		game     string
		wantName string
		wantSCM  int
		wantCRF  int
	}{
		{"Just Chatting", ProfileNameReact, 1, 29},
		{"  just chatting ", ProfileNameReact, 1, 29},
		{"Pools, Hot Tubs, and Beaches", ProfileNameReact, 1, 29},
		{"Talk Shows & Podcasts", ProfileNameReact, 1, 29},
		{"Special Events", ProfileNameReact, 1, 29},
		{"Art", ProfileNameReact, 1, 29},
		{"Music", ProfileNameReact, 1, 29},
		{"", ProfileNameReact, 1, 29},

		{"Hearthstone", ProfileNameGame2D, 2, 26},
		{"Chess", ProfileNameGame2D, 2, 26},
		{"Slay the Spire", ProfileNameGame2D, 2, 26},
		{"Balatro", ProfileNameGame2D, 2, 26},
		{"Teamfight Tactics", ProfileNameGame2D, 2, 26},
		{"Terraria", ProfileNameGame2D, 2, 26},
		{"The Binding of Isaac: Repentance", ProfileNameGame2D, 2, 26},
		{"Poker", ProfileNameGame2D, 2, 26},
		{"GeoGuessr", ProfileNameGame2D, 2, 26},
		{"Auto Chess", ProfileNameGame2D, 2, 26},

		{"Minecraft", ProfileNameGame3D, 2, 25},
		{"League of Legends", ProfileNameGame3D, 2, 25},
		{"Dota 2", ProfileNameGame3D, 2, 25},
		{"Elden Ring", ProfileNameGame3D, 2, 25},
		{"Counter-Strike 2", ProfileNameGame3D, 2, 25},
	}

	for _, tc := range cases {
		got := SelectProfileForChapter(tc.game, cfg)
		if got.Name != tc.wantName || got.SCM != tc.wantSCM || got.CRF != tc.wantCRF {
			t.Errorf("SelectProfileForChapter(%q) = %+v, want {Name:%s SCM:%d CRF:%d}",
				tc.game, got, tc.wantName, tc.wantSCM, tc.wantCRF)
		}
	}
}

func TestBuildChunkPlan(t *testing.T) {
	cfg := config.Defaults()

	// Build 120 segments of 2s each (240s total):
	//   [0s .. 100s)   -> Just Chatting (react)
	//   [100s .. 160s) -> Hearthstone (game_2d) with discontinuity at seg 65 (130s)
	//   [160s .. 240s) -> Elden Ring (game_3d)
	segs := make([]storage.SegmentEntry, 120)
	for i := 0; i < 120; i++ {
		segs[i] = storage.SegmentEntry{
			Seq:           i,
			Key:           fmt.Sprintf("archives/test/h264/seg_%06d.ts", i),
			StartMS:       int64(i) * 2000,
			DurationMS:    2000,
			Discontinuity: i == 65,
		}
	}
	idx := &storage.SegmentIndex{
		Version:         storage.SegmentIndexVersion,
		ArchiveID:       "test",
		Codec:           db.CodecH264,
		Container:       "mpegts",
		TotalDurationMS: 240_000,
		Segments:        segs,
	}

	// Pass chapters unsorted to verify BuildChunkPlan sorts safely without mutating caller order.
	chapters := []db.ArchiveChapter{
		{OffsetMS: 160_000, GameName: "Elden Ring"},
		{OffsetMS: 0, GameName: "Just Chatting"},
		{OffsetMS: 100_000, GameName: "Hearthstone"},
	}

	// Target 60s chunks:
	// - Just Chatting [0..100s): 60s [0..60s) + 40s [60..100s) -> 2 chunks
	// - Hearthstone [100..160s) with discont at 130s: 30s [100..130s) + 30s [130..160s) (DiscontinuityBefore=true) -> 2 chunks
	// - Elden Ring [160..240s): 60s [160..220s) + 20s [220..240s) -> 2 chunks
	chunks := BuildChunkPlan(idx, chapters, 60, cfg)

	type wantChunk struct {
		startMS int64
		endMS   int64
		profile string
		scm     int
		crf     int
		discont bool
	}
	want := []wantChunk{
		{0, 60_000, ProfileNameReact, 1, 29, false},
		{60_000, 100_000, ProfileNameReact, 1, 29, false},
		{100_000, 130_000, ProfileNameGame2D, 2, 26, false},
		{130_000, 160_000, ProfileNameGame2D, 2, 26, true},
		{160_000, 220_000, ProfileNameGame3D, 2, 25, false},
		{220_000, 240_000, ProfileNameGame3D, 2, 25, false},
	}

	if len(chunks) != len(want) {
		t.Fatalf("got %d chunks, want %d: %+v", len(chunks), len(want), chunks)
	}

	var totalSegs int
	for i, w := range want {
		c := chunks[i]
		if c.Index != i {
			t.Errorf("chunk %d: Index=%d, want %d", i, c.Index, i)
		}
		if c.StartMS != w.startMS || c.EndMS != w.endMS {
			t.Errorf("chunk %d: range [%d, %d), want [%d, %d)", i, c.StartMS, c.EndMS, w.startMS, w.endMS)
		}
		if c.Profile.Name != w.profile || c.Profile.SCM != w.scm || c.Profile.CRF != w.crf {
			t.Errorf("chunk %d: profile=%+v, want %s(scm=%d,crf=%d)", i, c.Profile, w.profile, w.scm, w.crf)
		}
		if c.DiscontinuityBefore != w.discont {
			t.Errorf("chunk %d: DiscontinuityBefore=%v, want %v", i, c.DiscontinuityBefore, w.discont)
		}
		totalSegs += len(c.Segments)
	}
	if totalSegs != len(segs) {
		t.Errorf("total planned segments = %d, want %d", totalSegs, len(segs))
	}

	// Verify nil/empty index returns nil.
	if got := BuildChunkPlan(nil, chapters, 90, cfg); got != nil {
		t.Errorf("BuildChunkPlan(nil) = %v, want nil", got)
	}
}

func TestBuildVTT(t *testing.T) {
	archiveID := "550e8400-e29b-41d4-a716-446655440000"
	// 25 min 20 sec = 1,520,000 ms -> 102 cues:
	//   cue 0:   00:00:00.000 --> 00:00:15.000  sprite_000.webp#xywh=0,0,160,90
	//   cue 1:   00:00:15.000 --> 00:00:30.000  sprite_000.webp#xywh=160,0,160,90
	//   cue 10:  00:02:30.000 --> 00:02:45.000  sprite_000.webp#xywh=0,90,160,90
	//   cue 99:  00:24:45.000 --> 00:25:00.000  sprite_000.webp#xywh=1440,810,160,90
	//   cue 100: 00:25:00.000 --> 00:25:15.000  sprite_001.webp#xywh=0,0,160,90
	//   cue 101: 00:25:15.000 --> 00:25:20.000  sprite_001.webp#xywh=160,0,160,90
	vtt := buildVTT(archiveID, 1_520_000, 15)

	if !strings.HasPrefix(vtt, "WEBVTT\n\n") {
		t.Fatalf("missing WEBVTT header: %q", vtt[:min(len(vtt), 40)])
	}

	wantSnippets := []string{
		"00:00:00.000 --> 00:00:15.000\n/media/archives/" + archiveID + "/thumbs/sprite_000.webp#xywh=0,0,160,90\n",
		"00:00:15.000 --> 00:00:30.000\n/media/archives/" + archiveID + "/thumbs/sprite_000.webp#xywh=160,0,160,90\n",
		"00:02:30.000 --> 00:02:45.000\n/media/archives/" + archiveID + "/thumbs/sprite_000.webp#xywh=0,90,160,90\n",
		"00:24:45.000 --> 00:25:00.000\n/media/archives/" + archiveID + "/thumbs/sprite_000.webp#xywh=1440,810,160,90\n",
		"00:25:00.000 --> 00:25:15.000\n/media/archives/" + archiveID + "/thumbs/sprite_001.webp#xywh=0,0,160,90\n",
		"00:25:15.000 --> 00:25:20.000\n/media/archives/" + archiveID + "/thumbs/sprite_001.webp#xywh=160,0,160,90\n",
	}

	for _, s := range wantSnippets {
		if !strings.Contains(vtt, s) {
			t.Errorf("VTT missing expected cue:\n%s", s)
		}
	}

	// Ensure cue count is exact (102 cues).
	cueCount := strings.Count(vtt, " --> ")
	if cueCount != 102 {
		t.Errorf("got %d VTT cues, want 102", cueCount)
	}

	// Verify multi-hour timestamp formatting.
	if got := formatVTTTimestamp(2*3_600_000 + 3*60_000 + 4*1_000 + 56); got != "02:03:04.056" {
		t.Errorf("formatVTTTimestamp = %q, want 02:03:04.056", got)
	}
}

func TestParsePackagedPlaylist(t *testing.T) {
	archiveID := "550e8400-e29b-41d4-a716-446655440000"
	playlist := strings.Join([]string{
		"#EXTM3U",
		"#EXT-X-VERSION:7",
		"#EXT-X-TARGETDURATION:4",
		"#EXT-X-MEDIA-SEQUENCE:0",
		"#EXT-X-PLAYLIST-TYPE:VOD",
		"#EXT-X-INDEPENDENT-SEGMENTS",
		`#EXT-X-MAP:URI="init.mp4"`,
		"#EXTINF:4.000000,",
		"seg_000000.m4s",
		"#EXTINF:4.000000,",
		"seg_000001.m4s",
		"#EXT-X-DISCONTINUITY",
		"#EXTINF:3.500000,",
		"seg_000002.m4s",
		"#EXT-X-ENDLIST",
	}, "\n")

	sizes := map[string]int64{
		"seg_000000.m4s": 1_100_000,
		"seg_000001.m4s": 1_250_000,
		"seg_000002.m4s": 980_000,
	}

	idx, err := ParsePackagedPlaylist([]byte(playlist), archiveID, 1920, 1080, 60.0, func(fn string) (int64, error) {
		sz, ok := sizes[fn]
		if !ok {
			return 0, fmt.Errorf("unexpected file %s", fn)
		}
		return sz, nil
	})
	if err != nil {
		t.Fatalf("ParsePackagedPlaylist unexpected error: %v", err)
	}

	if idx.Version != storage.SegmentIndexVersion {
		t.Errorf("Version=%d, want %d", idx.Version, storage.SegmentIndexVersion)
	}
	if idx.Codec != db.CodecAV1 || idx.Container != "fmp4" {
		t.Errorf("Codec=%q Container=%q, want av1/fmp4", idx.Codec, idx.Container)
	}
	if idx.InitKey != "archives/"+archiveID+"/av1/init.mp4" {
		t.Errorf("InitKey=%q", idx.InitKey)
	}
	if idx.TotalDurationMS != 11_500 {
		t.Errorf("TotalDurationMS=%d, want 11500", idx.TotalDurationMS)
	}
	if len(idx.Segments) != 3 {
		t.Fatalf("len(Segments)=%d, want 3", len(idx.Segments))
	}

	s2 := idx.Segments[2]
	if s2.Seq != 2 || s2.StartMS != 8000 || s2.DurationMS != 3500 || s2.Bytes != 980_000 || !s2.Discontinuity {
		t.Errorf("segment[2] = %+v, unexpected fields", s2)
	}
	if s2.Key != "archives/"+archiveID+"/av1/seg_000002.m4s" {
		t.Errorf("segment[2].Key = %q", s2.Key)
	}

	// Playlist missing #EXT-X-MAP must fail.
	if _, err := ParsePackagedPlaylist([]byte("#EXTM3U\n#EXTINF:4.0,\nseg_000000.m4s\n"), archiveID, 1920, 1080, 60, nil); err == nil {
		t.Errorf("expected error for playlist missing #EXT-X-MAP")
	}
}

func TestVerifyAV1Output(t *testing.T) {
	ctx := context.Background()

	// Helper writing a tiny stub ffprobe binary emitting controlled JSON.
	makeFakeFFprobe := func(jsonBody string) string {
		t.Helper()
		dir := t.TempDir()
		binPath := filepath.Join(dir, "ffprobe-stub")
		payloadPath := filepath.Join(dir, "payload.json")
		if err := os.WriteFile(payloadPath, []byte(jsonBody), 0o600); err != nil {
			t.Fatalf("write payload: %v", err)
		}
		script := fmt.Sprintf("#!/bin/sh\ncat %q\n", payloadPath)
		if err := os.WriteFile(binPath, []byte(script), 0o755); err != nil {
			t.Fatalf("write stub ffprobe: %v", err)
		}
		return binPath
	}

	dummyMedia := filepath.Join(t.TempDir(), "sample.mp4")
	if err := os.WriteFile(dummyMedia, []byte("stub"), 0o600); err != nil {
		t.Fatal(err)
	}

	t.Run("valid 8-bit 1080p60 AV1 + AAC passes", func(t *testing.T) {
		ffprobe := makeFakeFFprobe(`{
			"streams": [
				{"codec_type":"video","codec_name":"av1","pix_fmt":"yuv420p","width":1920,"height":1080,"r_frame_rate":"60/1","avg_frame_rate":"60/1"},
				{"codec_type":"audio","codec_name":"aac"}
			],
			"format": {"duration":"60.500","bit_rate":"2300000"}
		}`)
		res, err := VerifyAV1Output(ctx, ffprobe, dummyMedia, 1920, 1080, 60_000)
		if err != nil {
			t.Fatalf("expected valid AV1 output to pass, got error: %v", err)
		}
		if res.VideoCodec != "av1" || res.PixFmt != "yuv420p" || res.AudioCodec != "aac" || res.Width != 1920 || res.Height != 1080 {
			t.Errorf("unexpected probe result: %+v", res)
		}
		if math.Abs(res.FPS-60.0) > 0.001 {
			t.Errorf("FPS=%v, want 60", res.FPS)
		}
		if res.DurationMS != 60_500 || res.Bitrate != 2_300_000 {
			t.Errorf("DurationMS=%d Bitrate=%d", res.DurationMS, res.Bitrate)
		}
	})

	t.Run("rejects 10-bit AV1 yuv420p10le and missing pix_fmt", func(t *testing.T) {
		tenBit := makeFakeFFprobe(`{
			"streams": [
				{"codec_type":"video","codec_name":"av1","pix_fmt":"yuv420p10le","width":1920,"height":1080,"r_frame_rate":"60/1"},
				{"codec_type":"audio","codec_name":"aac"}
			],
			"format": {"duration":"60.000"}
		}`)
		if _, err := VerifyAV1Output(ctx, tenBit, dummyMedia, 1920, 1080, 60_000); err == nil {
			t.Fatal("expected 10-bit yuv420p10le AV1 to be rejected")
		}

		missingPixFmt := makeFakeFFprobe(`{
			"streams": [
				{"codec_type":"video","codec_name":"av1","width":1920,"height":1080,"r_frame_rate":"60/1"},
				{"codec_type":"audio","codec_name":"aac"}
			],
			"format": {"duration":"60.000"}
		}`)
		if _, err := VerifyAV1Output(ctx, missingPixFmt, dummyMedia, 1920, 1080, 60_000); err == nil {
			t.Fatal("expected missing pix_fmt to be rejected")
		}
	})

	t.Run("rejects wrong video codec h264", func(t *testing.T) {
		ffprobe := makeFakeFFprobe(`{
			"streams": [
				{"codec_type":"video","codec_name":"h264","pix_fmt":"yuv420p","width":1920,"height":1080,"r_frame_rate":"60/1"},
				{"codec_type":"audio","codec_name":"aac"}
			],
			"format": {"duration":"60.000"}
		}`)
		if _, err := VerifyAV1Output(ctx, ffprobe, dummyMedia, 1920, 1080, 60_000); err == nil {
			t.Fatal("expected h264 video codec to be rejected")
		}
	})

	t.Run("rejects forbidden opus audio codec", func(t *testing.T) {
		ffprobe := makeFakeFFprobe(`{
			"streams": [
				{"codec_type":"video","codec_name":"av1","pix_fmt":"yuv420p","width":1920,"height":1080,"r_frame_rate":"60/1"},
				{"codec_type":"audio","codec_name":"opus"}
			],
			"format": {"duration":"60.000"}
		}`)
		if _, err := VerifyAV1Output(ctx, ffprobe, dummyMedia, 1920, 1080, 60_000); err == nil {
			t.Fatal("expected opus audio codec to be rejected")
		}
	})

	t.Run("rejects downscaled 720p output even if expectedHeight is 720", func(t *testing.T) {
		ffprobe := makeFakeFFprobe(`{
			"streams": [
				{"codec_type":"video","codec_name":"av1","pix_fmt":"yuv420p","width":1280,"height":720,"r_frame_rate":"60/1"},
				{"codec_type":"audio","codec_name":"aac"}
			],
			"format": {"duration":"60.000"}
		}`)
		if _, err := VerifyAV1Output(ctx, ffprobe, dummyMedia, 1920, 1080, 60_000); err == nil {
			t.Fatal("expected 720p output to be rejected against 1080p expectation")
		}
		if _, err := VerifyAV1Output(ctx, ffprobe, dummyMedia, 1280, 720, 60_000); err == nil {
			t.Fatal("expected 720p output to be rejected by non-negotiable >=1080p invariant")
		}
	})

	t.Run("rejects excessive duration drift and respects 0.5% tolerance on long VODs", func(t *testing.T) {
		// Short clip: 60s expected -> tolerance = max(2000ms, 300ms) = 2000ms.
		// 55s actual -> diff 5000ms > 2000ms -> reject.
		shortFail := makeFakeFFprobe(`{
			"streams": [
				{"codec_type":"video","codec_name":"av1","pix_fmt":"yuv420p","width":1920,"height":1080,"r_frame_rate":"60/1"},
				{"codec_type":"audio","codec_name":"aac"}
			],
			"format": {"duration":"55.000"}
		}`)
		if _, err := VerifyAV1Output(ctx, shortFail, dummyMedia, 1920, 1080, 60_000); err == nil {
			t.Fatal("expected 5s duration mismatch on 60s clip to be rejected")
		}

		// Long 6h VOD: 21,600,000ms -> 0.5% = 108,000ms. 30s drift is within 0.5%.
		if err := ValidateDurationParity(21_630_000, 21_600_000); err != nil {
			t.Errorf("expected 30s drift on 6h VOD to be within 0.5%% tolerance: %v", err)
		}
		if err := ValidateDurationParity(21_800_000, 21_600_000); err == nil {
			t.Errorf("expected 200s drift on 6h VOD to exceed 0.5%% tolerance")
		}
	})
}

func TestBuildSVTAV1ChunkArgsInvariants(t *testing.T) {
	cfg := config.Defaults()
	prof := SelectProfileForChapter("Just Chatting", cfg)

	argsTS := buildSVTAV1ChunkArgs("/tmp/list.txt", "/tmp/chunk_00000.mp4", false, true, prof, 5, 60.0, cfg)
	joinedTS := strings.Join(argsTS, " ")

	mustContain := []string{
		"-f concat -safe 0 -i /tmp/list.txt",
		"-pix_fmt yuv420p",
		"-c:v libsvtav1",
		"-preset 5",
		"-crf 29",
		"tune=0:scm=1:fast-decode=1:film-grain=0:keyint=240:irefresh-type=2:scd=1:lp=2:pin=0:color-primaries=bt709:transfer-characteristics=bt709:matrix-coefficients=bt709:color-range=tv",
		"-c:a copy",
		"-bsf:a aac_adtstoasc",
		"-movflags +faststart+write_colr",
	}
	for _, needle := range mustContain {
		if !strings.Contains(joinedTS, needle) {
			t.Errorf("SVT-AV1 args missing %q\nfull args: %s", needle, joinedTS)
		}
	}
	if strings.Contains(joinedTS, "yuv420p10le") || strings.Contains(joinedTS, "p010le") {
		t.Errorf("SVT-AV1 args MUST be strictly 8-bit: %s", joinedTS)
	}
	if strings.Contains(joinedTS, "-vf") || strings.Contains(joinedTS, "scale=") {
		t.Errorf("SVT-AV1 args MUST NOT contain any scaling filter: %s", joinedTS)
	}
	if strings.Contains(joinedTS, "libopus") {
		t.Errorf("SVT-AV1 args MUST NEVER encode Opus: %s", joinedTS)
	}

	// Single-segment MPEG-TS input passes -i seg.ts directly (no -f concat) while keeping aac_adtstoasc.
	argsDirectTS := strings.Join(buildSVTAV1ChunkArgs("/tmp/seg_000000.ts", "/tmp/chunk_00000.mp4", false, false, prof, 5, 60.0, cfg), " ")
	if strings.Contains(argsDirectTS, "-f concat") {
		t.Errorf("direct single-TS input must not use -f concat: %s", argsDirectTS)
	}
	if !strings.Contains(argsDirectTS, "-i /tmp/seg_000000.ts") || !strings.Contains(argsDirectTS, "-bsf:a aac_adtstoasc") {
		t.Errorf("direct single-TS input missing -i or aac_adtstoasc: %s", argsDirectTS)
	}

	// fMP4 input must NOT apply aac_adtstoasc bitstream filter.
	argsFMP4 := buildSVTAV1ChunkArgs("/tmp/in.mp4", "/tmp/chunk_00000.mp4", true, false, prof, 5, 60.0, cfg)
	if strings.Contains(strings.Join(argsFMP4, " "), "aac_adtstoasc") {
		t.Errorf("fMP4 input should not include aac_adtstoasc: %v", argsFMP4)
	}
}

func TestBuildSpriteFFmpegArgsExplicitGPUChoice(t *testing.T) {
	gpuArgs := strings.Join(buildSpriteFFmpegArgs("/tmp/list.txt", "/tmp/sprite_000.webp", false, 1, 15, 0, 1_500_000), " ")
	if !strings.Contains(gpuArgs, "-hwaccel cuda -hwaccel_device 1") {
		t.Errorf("expected CUDA hwaccel device 1 in args: %s", gpuArgs)
	}
	if !strings.Contains(gpuArgs, "fps=1/15,scale=160:90:force_original_aspect_ratio=decrease,pad=160:90:(ow-iw)/2:(oh-ih)/2,tile=10x10") {
		t.Errorf("unexpected sprite filtergraph: %s", gpuArgs)
	}
	if !strings.Contains(gpuArgs, "-c:v libwebp -q:v 74 -frames:v 1") {
		t.Errorf("unexpected webp encoder flags: %s", gpuArgs)
	}

	cpuArgs := strings.Join(buildSpriteFFmpegArgs("/tmp/batch.mp4", "/tmp/sprite_000.webp", true, -1, 15, 2500, 1_500_000), " ")
	if strings.Contains(cpuArgs, "-hwaccel") {
		t.Errorf("expected explicit CPU decode when SpriteNVDECGPU < 0, got: %s", cpuArgs)
	}
}

func TestParseVMAFReportAndFormatMarkdown(t *testing.T) {
	raw := `{
		"frames": [
			{"metrics": {"vmaf": 90.0}},
			{"metrics": {"vmaf": 92.0}},
			{"metrics": {"vmaf": 94.0}},
			{"metrics": {"vmaf": 96.0}},
			{"metrics": {"vmaf": 98.0}}
		],
		"pooled_metrics": {
			"vmaf": {
				"mean": 94.0,
				"harmonic_mean": 93.91
			}
		}
	}`
	stats, err := parseVMAFReport([]byte(raw))
	if err != nil {
		t.Fatalf("parseVMAFReport error: %v", err)
	}
	if stats.Mean != 94.0 || stats.HarmonicMean != 93.91 || stats.P5 != 90.0 || stats.P1 != 90.0 {
		t.Errorf("unexpected vmaf stats: %+v", stats)
	}

	md := FormatBenchMarkdown([]BenchRow{
		{
			Sample:          "react.mp4",
			Encoder:         "libsvtav1",
			Preset:          "5",
			CRF:             29,
			SCM:             1,
			SourceBitrateK:  7000,
			EncodedBitrateK: 1100,
			SizeRatioPct:    15.7,
			SavingsPct:      84.3,
			FPS:             24.5,
			Est6hMinutes:    73.5,
			VMAFMean:        95.4,
			VMAFHarmonic:    95.2,
			VMAFP5:          92.1,
			VMAFP1:          90.4,
		},
	})
	if !strings.Contains(md, "| react.mp4 | libsvtav1 | 5 | 29 | 1 |") {
		t.Errorf("unexpected bench markdown output:\n%s", md)
	}
}

func TestBuildNVENCAV1ChunkArgsZeroCopy(t *testing.T) {
	cfg := config.Defaults()
	args := buildNVENCAV1ChunkArgs("/tmp/list.txt", "/tmp/out.mp4", false, true, Profile{Name: "game_3d", NVENCCQ: 40}, 60, cfg)
	joined := strings.Join(args, " ")

	for _, want := range []string{
		"-hwaccel cuda",
		"-hwaccel_output_format cuda",
		"-f concat -safe 0 -i /tmp/list.txt",
		"-vf scale_cuda=format=nv12,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv",
		"-c:v av1_nvenc",
		"-preset p5",
		"-multipass disabled",
		"-color_primaries bt709",
		"-color_trc bt709",
		"-colorspace bt709",
		"-color_range tv",
		"-bsf:v av1_metadata=color_primaries=1:transfer_characteristics=1:matrix_coefficients=1:color_range=tv",
		"-bsf:a aac_adtstoasc",
		"-movflags +faststart+write_colr",
	} {
		if !strings.Contains(joined, want) {
			t.Errorf("buildNVENCAV1ChunkArgs missing %q in: %s", want, joined)
		}
	}
	for _, forbidden := range []string{"-pix_fmt", "p010le", "yuv420p10le"} {
		if strings.Contains(joined, forbidden) {
			t.Errorf("buildNVENCAV1ChunkArgs must not contain %q (strictly 8-bit zero-copy CUDA): %s", forbidden, joined)
		}
	}

	// Single-segment MPEG-TS run passes -i seg.ts directly without -f concat.
	directArgs := strings.Join(buildNVENCAV1ChunkArgs("/tmp/seg_000000.ts", "/tmp/out.mp4", false, false, Profile{Name: "game_3d", NVENCCQ: 40}, 60, cfg), " ")
	if strings.Contains(directArgs, "-f concat") {
		t.Errorf("direct single-TS NVENC args must not use -f concat: %s", directArgs)
	}
	if !strings.Contains(directArgs, "-i /tmp/seg_000000.ts") || !strings.Contains(directArgs, "-bsf:a aac_adtstoasc") {
		t.Errorf("direct single-TS NVENC args missing -i or aac_adtstoasc: %s", directArgs)
	}
}

func TestDetectMPEGTSStreamSignatureAndGrouping(t *testing.T) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found in PATH")
	}

	dir := t.TempDir()
	vidFirst := filepath.Join(dir, "vid_first.ts")
	audFirst := filepath.Join(dir, "aud_first.ts")

	// Generate video-first TS (stream 0 = h264 0x100, stream 1 = aac 0x101)
	if out, err := exec.Command(ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "color=c=black:s=160x90:r=30:d=0.5",
		"-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo:d=0.5",
		"-map", "0:v:0", "-map", "1:a:0",
		"-c:v", "libx264", "-preset", "ultrafast",
		"-c:a", "aac", "-shortest", "-f", "mpegts", vidFirst,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate vidFirst ts: %v (%s)", err, string(out))
	}

	// Generate audio-first TS (stream 0 = aac 0x100, stream 1 = h264 0x101, matching Twitch)
	if out, err := exec.Command(ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo:d=0.5",
		"-f", "lavfi", "-i", "color=c=black:s=160x90:r=30:d=0.5",
		"-map", "0:a:0", "-map", "1:v:0",
		"-c:a", "aac",
		"-c:v", "libx264", "-preset", "ultrafast", "-shortest", "-f", "mpegts", audFirst,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate audFirst ts: %v (%s)", err, string(out))
	}

	sigV := detectMPEGTSStreamSignature(vidFirst)
	sigA := detectMPEGTSStreamSignature(audFirst)
	if sigV == "" || sigA == "" {
		t.Fatalf("expected non-empty signatures: sigV=%q sigA=%q", sigV, sigA)
	}
	if sigV == sigA {
		t.Fatalf("expected different signatures for video-first vs audio-first TS, both got %q", sigV)
	}

	runs := groupSegmentsBySignature([]string{vidFirst, audFirst, audFirst, vidFirst}, detectMPEGTSStreamSignature)
	if len(runs) != 3 || len(runs[0]) != 1 || len(runs[1]) != 2 || len(runs[2]) != 1 {
		t.Fatalf("unexpected runs grouping: %v", runs)
	}
}

func TestComputeVMAFNormalizedAgainstUntaggedH264(t *testing.T) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found in PATH")
	}
	dir := t.TempDir()
	refUntagged := filepath.Join(dir, "ref_untagged.mp4")
	distBT709 := filepath.Join(dir, "dist_bt709.mp4")
	vmafLog := filepath.Join(dir, "vmaf.json")

	// Untagged H.264 reference (no color_primaries/trc/space) vs BT.709-tagged 8-bit copy.
	// Without setparams normalization in computeVMAF, libvmaf inserts a bogus BT.601->BT.709
	// swscale conversion that drops VMAF by ~40 points.
	if out, err := exec.Command(ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=640x360:rate=30:duration=1",
		"-pix_fmt", "yuv420p", "-c:v", "libx264", "-preset", "ultrafast", "-crf", "18",
		refUntagged,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate untagged ref: %v (%s)", err, string(out))
	}
	if out, err := exec.Command(ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-i", refUntagged,
		"-pix_fmt", "yuv420p", "-c:v", "libx264", "-preset", "ultrafast", "-crf", "18",
		"-color_primaries", "bt709", "-color_trc", "bt709", "-colorspace", "bt709", "-color_range", "tv",
		distBT709,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate bt709 dist: %v (%s)", err, string(out))
	}

	stats, err := computeVMAF(context.Background(), ffmpegPath, distBT709, refUntagged, vmafLog, 2)
	if err != nil {
		t.Fatalf("computeVMAF failed: %v", err)
	}
	if stats.Mean < 90.0 {
		t.Fatalf("expected normalized VMAF >= 90 on untagged ref vs bt709 dist, got mean=%.2f", stats.Mean)
	}
}

func TestRealTwitchSample8BitAV1CMAFPipeline(t *testing.T) {
	samplePath := filepath.Join("..", "..", "testdata", "twitch_h264_sample.ts")
	if _, err := os.Stat(samplePath); err != nil {
		t.Skipf("real Twitch sample %q not present locally: %v", samplePath, err)
	}
	ffmpegPath, err1 := exec.LookPath("ffmpeg")
	ffprobePath, err2 := exec.LookPath("ffprobe")
	if err1 != nil || err2 != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}

	ctx := context.Background()
	dir := t.TempDir()
	chunkMP4 := filepath.Join(dir, "chunk_00000.mp4")
	cfg := config.Defaults()
	prof := SelectProfileForChapter("World of Warcraft", cfg)

	// Prefer production NVENC path; fall back to SVT-AV1 only if this host lacks an NVIDIA GPU.
	nvArgs := buildNVENCAV1ChunkArgs(samplePath, chunkMP4, false, false, prof, 60.0, cfg)
	if err := mediautil.RunFFmpeg(ctx, ffmpegPath, nvArgs, "CUDA_VISIBLE_DEVICES=0"); err != nil {
		t.Logf("av1_nvenc unavailable on host (%v); exercising 8-bit libsvtav1 chunk path instead", err)
		svtArgs := buildSVTAV1ChunkArgs(samplePath, chunkMP4, false, false, prof, 8, 60.0, cfg)
		if err := mediautil.RunFFmpeg(ctx, ffmpegPath, svtArgs); err != nil {
			t.Fatalf("8-bit AV1 chunk encode failed: %v", err)
		}
	}

	// Package into CMAF fMP4 HLS exactly as TranscodeArchiveAV1 does.
	pkgDir := filepath.Join(dir, "cmaf")
	if err := os.MkdirAll(pkgDir, 0o750); err != nil {
		t.Fatal(err)
	}
	playlistPath := filepath.Join(pkgDir, "playlist.m3u8")
	pkgArgs := []string{
		"-hide_banner", "-loglevel", "error", "-y",
		"-i", chunkMP4,
		"-c", "copy",
		"-f", "hls",
		"-hls_time", "4",
		"-hls_playlist_type", "vod",
		"-hls_segment_type", "fmp4",
		"-hls_fmp4_init_filename", "init.mp4",
		"-hls_flags", "independent_segments",
		"-hls_segment_filename", filepath.Join(pkgDir, "seg_%06d.m4s"),
		playlistPath,
	}
	if err := mediautil.RunFFmpeg(ctx, ffmpegPath, pkgArgs); err != nil {
		t.Fatalf("CMAF packaging failed: %v", err)
	}

	initPath := filepath.Join(pkgDir, "init.mp4")
	initBytes, err := os.ReadFile(initPath)
	if err != nil {
		t.Fatalf("read init.mp4: %v", err)
	}
	if !bytes.Contains(initBytes, []byte("av1C")) {
		t.Fatalf("init.mp4 missing av1C box")
	}
	if !bytes.Contains(initBytes, []byte("colr")) {
		t.Fatalf("init.mp4 missing colr box")
	}

	probeMP4 := filepath.Join(dir, "verify_first.mp4")
	if err := mediautil.ConcatFilesBinary(probeMP4, initPath, filepath.Join(pkgDir, "seg_000000.m4s")); err != nil {
		t.Fatalf("concat verify_first.mp4: %v", err)
	}

	res, err := VerifyAV1Output(ctx, ffprobePath, probeMP4, 1920, 1080, 0)
	if err != nil {
		t.Fatalf("VerifyAV1Output failed on real Twitch 8-bit AV1 CMAF: %v", err)
	}
	if res.VideoCodec != "av1" || res.PixFmt != "yuv420p" || res.AudioCodec != "aac" {
		t.Fatalf("unexpected real CMAF probe: %+v", res)
	}

	// Verify full BT.709 colorimetry tags are present (never unknown).
	out, err := exec.Command(ffprobePath,
		"-v", "error", "-select_streams", "v:0",
		"-show_entries", "stream=color_range,color_space,color_transfer,color_primaries",
		"-of", "default=nw=1", probeMP4,
	).CombinedOutput()
	if err != nil {
		t.Fatalf("ffprobe colorimetry failed: %v (%s)", err, string(out))
	}
	colorOut := string(out)
	for _, want := range []string{"color_range=tv", "color_space=bt709", "color_transfer=bt709", "color_primaries=bt709"} {
		if !strings.Contains(colorOut, want) {
			t.Errorf("real 8-bit AV1 CMAF missing %q in ffprobe output:\n%s", want, colorOut)
		}
	}

	// Verify VMAF on the real Twitch sample is healthy (not color-corrupted).
	vmafStats, err := computeVMAF(ctx, ffmpegPath, chunkMP4, samplePath, filepath.Join(dir, "vmaf.json"), 4)
	if err != nil {
		t.Fatalf("computeVMAF on real Twitch sample failed: %v", err)
	}
	if vmafStats.Mean < 85.0 {
		t.Fatalf("unexpectedly low VMAF on real Twitch sample: mean=%.2f p5=%.2f", vmafStats.Mean, vmafStats.P5)
	}
	t.Logf("Real Twitch 8-bit AV1 CMAF verified: pix_fmt=%s mean_vmaf=%.2f p5=%.2f", res.PixFmt, vmafStats.Mean, vmafStats.P5)
}

func TestNVENC8BitAV1HandlesUnknownColorimetryInput(t *testing.T) {
	ffmpegPath, err1 := exec.LookPath("ffmpeg")
	ffprobePath, err2 := exec.LookPath("ffprobe")
	if err1 != nil || err2 != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}

	ctx := context.Background()
	dir := t.TempDir()
	untaggedTS := filepath.Join(dir, "untagged_outro.ts")
	outMP4 := filepath.Join(dir, "out_av1.mp4")

	// Simulate Twitch's untagged outro slate (color_range=unknown, color_space=unknown).
	// Without setparams after scale_cuda=format=nv12, FFmpeg 9 inserts auto_scale_0 and
	// crashes with -38 (Function not implemented).
	if out, err := exec.Command(ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "color=c=black:s=1920x1080:r=30:d=1",
		"-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo:d=1",
		"-map", "0:v:0", "-map", "1:a:0",
		"-pix_fmt", "yuv420p", "-c:v", "libx264", "-preset", "ultrafast",
		"-c:a", "aac", "-shortest", "-f", "mpegts", untaggedTS,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate untagged ts: %v (%s)", err, string(out))
	}

	cfg := config.Defaults()
	prof := SelectProfileForChapter("World of Warcraft", cfg)
	nvArgs := buildNVENCAV1ChunkArgs(untaggedTS, outMP4, false, false, prof, 30.0, cfg)
	if err := mediautil.RunFFmpeg(ctx, ffmpegPath, nvArgs, "CUDA_VISIBLE_DEVICES=0"); err != nil {
		if strings.Contains(err.Error(), "Cannot load libcuda") || strings.Contains(err.Error(), "No CUDA") || strings.Contains(err.Error(), "Device creation failed") {
			t.Skipf("CUDA NVENC unavailable on host: %v", err)
		}
		t.Fatalf("buildNVENCAV1ChunkArgs failed on untagged colorimetry input: %v", err)
	}

	res, err := VerifyAV1Output(ctx, ffprobePath, outMP4, 1920, 1080, 0)
	if err != nil {
		t.Fatalf("VerifyAV1Output failed on untagged-input AV1 output: %v", err)
	}
	if res.PixFmt != "yuv420p" {
		t.Fatalf("pix_fmt = %q, want yuv420p", res.PixFmt)
	}
}

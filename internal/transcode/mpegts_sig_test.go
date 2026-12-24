package transcode

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Shiro836/forsen-vods/internal/config"
	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

// buildTSPacket creates a single 188-byte MPEG-TS packet with payload-only AFC=1.
func buildTSPacket(pid int, pusi bool, cc byte, payload []byte) []byte {
	pkt := make([]byte, tsPacketSize)
	for i := range pkt {
		pkt[i] = 0xFF
	}
	pkt[0] = tsSyncByte
	b1 := byte((pid >> 8) & 0x1F)
	if pusi {
		b1 |= 0x40
	}
	pkt[1] = b1
	pkt[2] = byte(pid & 0xFF)
	pkt[3] = 0x10 | (cc & 0x0F) // payload only
	copy(pkt[4:], payload)
	return pkt
}

func buildPATSection(pmtPID int) []byte {
	// 8 header bytes + 4 program entry bytes + 4 CRC32 bytes = 16 bytes (section_length = 13)
	secLen := 5 + 4 + 4
	sec := make([]byte, 3+secLen)
	sec[0] = 0x00 // PAT table_id
	sec[1] = 0xB0 | byte((secLen>>8)&0x0F)
	sec[2] = byte(secLen & 0xFF)
	sec[3] = 0x00 // transport_stream_id
	sec[4] = 0x01
	sec[5] = 0xC1 // version 0, current_next=1
	sec[6] = 0x00 // section_number
	sec[7] = 0x00 // last_section_number
	// Program 1 -> pmtPID
	sec[8] = 0x00
	sec[9] = 0x01
	sec[10] = 0xE0 | byte((pmtPID>>8)&0x1F)
	sec[11] = byte(pmtPID & 0xFF)
	// 4 zero CRC bytes at end
	return sec
}

type pmtES struct {
	streamType byte
	pid        int
	descLen    int
}

func buildPMTSection(progInfoLen int, streams []pmtES) []byte {
	var body []byte
	body = append(body,
		0x00, 0x01, // program_number
		0xC1,       // version 0, current_next=1
		0x00, 0x00, // section_number, last_section_number
		0xE1, 0x00, // PCR PID 0x100
		0xF0|byte((progInfoLen>>8)&0x0F), byte(progInfoLen&0xFF),
	)
	for i := 0; i < progInfoLen; i++ {
		body = append(body, 0xAA)
	}
	for _, s := range streams {
		body = append(body,
			s.streamType,
			0xE0|byte((s.pid>>8)&0x1F), byte(s.pid&0xFF),
			0xF0|byte((s.descLen>>8)&0x0F), byte(s.descLen&0xFF),
		)
		for i := 0; i < s.descLen; i++ {
			body = append(body, 0xBB)
		}
	}
	body = append(body, 0, 0, 0, 0) // CRC32 placeholder

	secLen := len(body)
	sec := make([]byte, 3+secLen)
	sec[0] = 0x02 // PMT table_id
	sec[1] = 0xB0 | byte((secLen>>8)&0x0F)
	sec[2] = byte(secLen & 0xFF)
	copy(sec[3:], body)
	return sec
}

func buildPESPacketWithPTS(pid int, streamID byte, pts int64) []byte {
	pes := make([]byte, 20)
	pes[0] = 0x00
	pes[1] = 0x00
	pes[2] = 0x01
	pes[3] = streamID
	pes[4] = 0x00
	pes[5] = 0x00
	pes[6] = 0x80 // MPEG-2 PES
	pes[7] = 0x80 // PTS only (pts_dts_flags = 2)
	pes[8] = 0x05 // header data len
	pes[9] = 0x20 | byte((pts>>29)&0x0E) | 0x01
	pes[10] = byte((pts >> 22) & 0xFF)
	pes[11] = byte((pts>>14)&0xFE) | 0x01
	pes[12] = byte((pts >> 7) & 0xFF)
	pes[13] = byte((pts<<1)&0xFE) | 0x01
	return buildTSPacket(pid, true, 0, pes)
}

func packetizePSISection(pid int, sec []byte, pointerPad int) []byte {
	var out []byte
	firstPayload := make([]byte, 0, tsPacketSize-4)
	firstPayload = append(firstPayload, byte(pointerPad))
	for i := 0; i < pointerPad; i++ {
		firstPayload = append(firstPayload, 0xEE)
	}
	avail := (tsPacketSize - 4) - len(firstPayload)
	take := len(sec)
	if take > avail {
		take = avail
	}
	firstPayload = append(firstPayload, sec[:take]...)
	out = append(out, buildTSPacket(pid, true, 0, firstPayload)...)

	rem := sec[take:]
	cc := byte(1)
	for len(rem) > 0 {
		chunk := len(rem)
		if chunk > tsPacketSize-4 {
			chunk = tsPacketSize - 4
		}
		out = append(out, buildTSPacket(pid, false, cc, rem[:chunk])...)
		rem = rem[chunk:]
		cc = (cc + 1) & 0x0F
	}
	return out
}

func TestParseMPEGTSInfo_MultiPacketPMTIncludesTimedID3AndPTS(t *testing.T) {
	pmtPID := 0x1000
	patSec := buildPATSection(pmtPID)
	// Program info descriptor of 160 bytes forces the PMT across 2 TS packets (>183 bytes).
	pmtSec := buildPMTSection(160, []pmtES{
		{streamType: 0x0F, pid: 0x0100, descLen: 12}, // AAC
		{streamType: 0x1B, pid: 0x0101, descLen: 20}, // H.264
		{streamType: 0x15, pid: 0x0102, descLen: 10}, // timed_id3 (MUST be included!)
	})
	if len(pmtSec) <= tsPacketSize-5 {
		t.Fatalf("expected multi-packet PMT > %d bytes, got %d", tsPacketSize-5, len(pmtSec))
	}

	var tsBuf []byte
	tsBuf = append(tsBuf, packetizePSISection(0, patSec, 0)...)
	// Also test non-zero pointer_field on the first PMT packet.
	tsBuf = append(tsBuf, packetizePSISection(pmtPID, pmtSec, 4)...)
	wantAudioPTS := int64(12_000 * ptsClockHz)
	wantVideoPTS := int64(12_000*ptsClockHz + 3000)
	tsBuf = append(tsBuf, buildPESPacketWithPTS(0x0100, 0xC0, wantAudioPTS)...)
	tsBuf = append(tsBuf, buildPESPacketWithPTS(0x0101, 0xE0, wantVideoPTS)...)

	info := parseMPEGTSInfo(tsBuf)
	wantSig := "0f:0100,1b:0101,15:0102"
	if info.Signature != wantSig {
		t.Fatalf("multi-packet PMT signature = %q, want %q", info.Signature, wantSig)
	}
	if !info.HasAudioPTS || info.FirstAudioPTS != wantAudioPTS {
		t.Fatalf("audio PTS = (%v, %d), want (true, %d)", info.HasAudioPTS, info.FirstAudioPTS, wantAudioPTS)
	}
	if !info.HasVideoPTS || info.FirstVideoPTS != wantVideoPTS {
		t.Fatalf("video PTS = (%v, %d), want (true, %d)", info.HasVideoPTS, info.FirstVideoPTS, wantVideoPTS)
	}

	// Verify 0x15 timed_id3 absence produces a DIFFERENT signature so concat splits them.
	pmtNoID3 := buildPMTSection(0, []pmtES{
		{streamType: 0x0F, pid: 0x0100},
		{streamType: 0x1B, pid: 0x0101},
	})
	var tsNoID3 []byte
	tsNoID3 = append(tsNoID3, packetizePSISection(0, patSec, 0)...)
	tsNoID3 = append(tsNoID3, packetizePSISection(pmtPID, pmtNoID3, 0)...)
	sigNoID3 := parseMPEGTSStreamSignature(tsNoID3)
	if sigNoID3 != "0f:0100,1b:0101" {
		t.Fatalf("no-ID3 signature = %q, want 0f:0100,1b:0101", sigNoID3)
	}
	if sigNoID3 == info.Signature {
		t.Fatalf("expected 0x15 timed_id3 presence to change signature")
	}
}

func TestGroupSegmentsForConcat_Rules(t *testing.T) {
	t.Run("timed_id3 presence vs absence splits runs", func(t *testing.T) {
		infos := map[string]mpegtsSegmentInfo{
			"a.ts": {Signature: "0f:0100,1b:0101,15:0102", HasVideoPTS: true, FirstVideoPTS: 100 * ptsClockHz},
			"b.ts": {Signature: "0f:0100,1b:0101", HasVideoPTS: true, FirstVideoPTS: 102 * ptsClockHz},
			"c.ts": {Signature: "0f:0100,1b:0101", HasVideoPTS: true, FirstVideoPTS: 104 * ptsClockHz},
		}
		runs := groupSegmentsForConcat([]string{"a.ts", "b.ts", "c.ts"}, []int64{2000, 2000, 2000}, func(p string) mpegtsSegmentInfo {
			return infos[p]
		})
		if len(runs) != 2 || len(runs[0].Paths) != 1 || len(runs[1].Paths) != 2 {
			t.Fatalf("expected 2 runs ([1, 2]) when 0x15 disappears, got %+v", runs)
		}
		if runs[0].StartIdx != 0 || runs[0].EndIdx != 1 || runs[1].StartIdx != 1 || runs[1].EndIdx != 3 {
			t.Fatalf("unexpected run indices: %+v", runs)
		}
	})

	t.Run("empty or unparseable signature is always isolated and never merged", func(t *testing.T) {
		infos := map[string]mpegtsSegmentInfo{
			"a1.ts":  {Signature: "0f:0100,1b:0101"},
			"bad.ts": {Signature: ""},
			"bad2.ts": {Signature: ""},
			"a2.ts":  {Signature: "0f:0100,1b:0101"},
		}
		runs := groupSegmentsForConcat([]string{"a1.ts", "bad.ts", "bad2.ts", "a2.ts"}, nil, func(p string) mpegtsSegmentInfo {
			return infos[p]
		})
		if len(runs) != 4 {
			t.Fatalf("expected 4 isolated runs around empty signatures, got %d: %+v", len(runs), runs)
		}
		for i, r := range runs {
			if len(r.Paths) != 1 || r.StartIdx != i || r.EndIdx != i+1 {
				t.Errorf("run %d = %+v, want isolated 1-segment run", i, r)
			}
		}
	})

	t.Run("PTS discontinuities split runs while normal monotonic progression and 33-bit wrap stay grouped", func(t *testing.T) {
		// Untrimmed VOD at 12000s -> trimmed PTS reset at 1.4s -> untrimmed VOD at 12020s
		infos := map[string]mpegtsSegmentInfo{
			"vod0.ts":  {Signature: "0f:0100,1b:0101", HasVideoPTS: true, FirstVideoPTS: 12_000 * ptsClockHz, HasAudioPTS: true, FirstAudioPTS: 12_000 * ptsClockHz},
			"vod1.ts":  {Signature: "0f:0100,1b:0101", HasVideoPTS: true, FirstVideoPTS: 12_010 * ptsClockHz, HasAudioPTS: true, FirstAudioPTS: 12_010 * ptsClockHz},
			"trim.ts":  {Signature: "0f:0100,1b:0101", HasVideoPTS: true, FirstVideoPTS: int64(1.4 * ptsClockHz), HasAudioPTS: true, FirstAudioPTS: int64(1.4 * ptsClockHz)},
			"vod2.ts":  {Signature: "0f:0100,1b:0101", HasVideoPTS: true, FirstVideoPTS: 12_020 * ptsClockHz, HasAudioPTS: true, FirstAudioPTS: 12_020 * ptsClockHz},
			"wrap0.ts": {Signature: "0f:0100,1b:0101", HasVideoPTS: true, FirstVideoPTS: ptsMod - 2*ptsClockHz, HasAudioPTS: true, FirstAudioPTS: ptsMod - 2*ptsClockHz},
			"wrap1.ts": {Signature: "0f:0100,1b:0101", HasVideoPTS: true, FirstVideoPTS: 1000, HasAudioPTS: true, FirstAudioPTS: 1000},
		}

		runs := groupSegmentsForConcat(
			[]string{"vod0.ts", "vod1.ts", "trim.ts", "vod2.ts"},
			[]int64{10_000, 10_000, 4_000, 10_000},
			func(p string) mpegtsSegmentInfo { return infos[p] },
		)
		if len(runs) != 3 || len(runs[0].Paths) != 2 || len(runs[1].Paths) != 1 || len(runs[2].Paths) != 1 {
			t.Fatalf("expected [vod0+vod1], [trim], [vod2] runs, got %+v", runs)
		}

		// 33-bit wrap-around (~2s forward delta across 2^33) should stay in one run.
		wrapRuns := groupSegmentsForConcat(
			[]string{"wrap0.ts", "wrap1.ts"},
			[]int64{2_000, 2_000},
			func(p string) mpegtsSegmentInfo { return infos[p] },
		)
		if len(wrapRuns) != 1 || len(wrapRuns[0].Paths) != 2 {
			t.Fatalf("expected 33-bit wrap-around with +2s delta to stay in 1 run, got %+v", wrapRuns)
		}
	})
}

// TestFFmpeg_MixedPIDAndPTSReset_EncodeAndSprites exercises the real FFmpeg pipeline on
// synthetic MPEG-TS segments mixing video-first, audio-first, and high-PTS vs PTS-reset
// segments for BOTH chunk AV1 encoding and WebP hover sprite generation.
func TestFFmpeg_MixedPIDAndPTSReset_EncodeAndSprites(t *testing.T) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		t.Skip("ffmpeg not found in PATH")
	}
	ffprobePath, err := exec.LookPath("ffprobe")
	if err != nil {
		t.Skip("ffprobe not found in PATH")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	dir := t.TempDir()
	vidFirst := filepath.Join(dir, "seg_000000_vidfirst.ts")
	audFirstHighPTS := filepath.Join(dir, "seg_000001_audfirst_highpts.ts")
	audFirstTrimPTS := filepath.Join(dir, "seg_000002_audfirst_trimpts.ts")

	runCmd := func(args ...string) {
		t.Helper()
		cmd := exec.CommandContext(ctx, ffmpegPath, args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("ffmpeg %v failed: %v\n%s", args, err, string(out))
		}
	}

	// 1. Video-first 2s segment (stream 0 = h264, stream 1 = aac, PTS ~1.4s)
	runCmd(
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "color=c=red:s=160x90:r=30:d=2",
		"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:d=2",
		"-map", "0:v:0", "-map", "1:a:0",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "30",
		"-c:a", "aac", "-shortest", "-f", "mpegts", vidFirst,
	)

	// 2. Audio-first 2s segment at high PTS (~12000s, simulating untrimmed Twitch VOD)
	runCmd(
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "sine=frequency=660:sample_rate=48000:d=2",
		"-f", "lavfi", "-i", "color=c=green:s=160x90:r=30:d=2",
		"-map", "0:a:0", "-map", "1:v:0",
		"-c:a", "aac",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "30",
		"-output_ts_offset", "12000",
		"-shortest", "-f", "mpegts", audFirstHighPTS,
	)

	// 3. Audio-first 2s segment with reset PTS (~1.4s, simulating trimmed stitch_*.ts)
	runCmd(
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "sine=frequency=880:sample_rate=48000:d=2",
		"-f", "lavfi", "-i", "color=c=blue:s=160x90:r=30:d=2",
		"-map", "0:a:0", "-map", "1:v:0",
		"-c:a", "aac",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "30",
		"-shortest", "-f", "mpegts", audFirstTrimPTS,
	)

	// Verify pure-Go inspector detects BOTH the PID swap AND the PTS reset!
	localSegs := []string{vidFirst, audFirstHighPTS, audFirstTrimPTS}
	durs := []int64{2000, 2000, 2000}
	runs := groupSegmentsForConcat(localSegs, durs, inspectMPEGTSSegment)
	if len(runs) != 3 {
		for _, p := range localSegs {
			t.Logf("%s -> %+v", filepath.Base(p), inspectMPEGTSSegment(p))
		}
		t.Fatalf("expected 3 uniform runs (PID swap + PTS reset), got %d: %+v", len(runs), runs)
	}

	cfg := config.Defaults()
	cfg.FFmpegBin = ffmpegPath
	cfg.FFprobeBin = ffprobePath
	cfg.SpriteNVDECGPU = -1
	worker := &Worker{
		cfg:    cfg,
		logger: slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})),
	}

	// Verify multi-run AV1 chunk encoding succeeds cleanly on mixed-PID + PTS-reset segments.
	t.Run("encodeLocalMPEGTSSegments succeeds across mixed PID and PTS reset", func(t *testing.T) {
		chunkDir := filepath.Join(dir, "chunk_work")
		if err := os.MkdirAll(chunkDir, 0o750); err != nil {
			t.Fatal(err)
		}
		outMP4 := filepath.Join(dir, "mixed_chunk.mp4")
		prof := Profile{Name: ProfileNameReact, SCM: 1, CRF: 35}
		if err := worker.encodeLocalMPEGTSSegments(ctx, 0, chunkDir, localSegs, durs, outMP4, prof, 12, 30.0, -1); err != nil {
			t.Fatalf("encodeLocalMPEGTSSegments failed on mixed-PID/PTS-reset segments: %v", err)
		}

		// Probe output MP4 with ffprobe to confirm valid av1 + aac and ~6s combined duration.
		out, err := exec.CommandContext(ctx, ffprobePath,
			"-v", "error",
			"-show_entries", "format=duration:stream=codec_type,codec_name",
			"-of", "json",
			outMP4,
		).CombinedOutput()
		if err != nil {
			t.Fatalf("ffprobe mixed_chunk.mp4 failed: %v (%s)", err, string(out))
		}
		var probe struct {
			Format  struct{ Duration string `json:"duration"` } `json:"format"`
			Streams []struct {
				CodecType string `json:"codec_type"`
				CodecName string `json:"codec_name"`
			} `json:"streams"`
		}
		if err := json.Unmarshal(out, &probe); err != nil {
			t.Fatalf("unmarshal ffprobe output: %v", err)
		}
		var hasAV1, hasAAC bool
		for _, s := range probe.Streams {
			if s.CodecType == "video" && s.CodecName == "av1" {
				hasAV1 = true
			}
			if s.CodecType == "audio" && s.CodecName == "aac" {
				hasAAC = true
			}
		}
		if !hasAV1 || !hasAAC {
			t.Fatalf("expected av1+aac in encoded mixed chunk, got streams: %+v", probe.Streams)
		}
		durSec, err := strconv.ParseFloat(strings.TrimSpace(probe.Format.Duration), 64)
		if err != nil || durSec < 4.5 || durSec > 7.5 {
			t.Fatalf("unexpected encoded mixed chunk duration %q (parsed=%.3f)", probe.Format.Duration, durSec)
		}
	})

	// Verify multi-run sprite generation succeeds cleanly on mixed-PID + PTS-reset segments.
	t.Run("renderSpriteBatchLocal succeeds across mixed PID and PTS reset", func(t *testing.T) {
		batchDir := filepath.Join(dir, "sprite_work")
		if err := os.MkdirAll(batchDir, 0o750); err != nil {
			t.Fatal(err)
		}
		outWebP := filepath.Join(batchDir, "sprite_000.webp")
		segs := []mediautil.SegmentEntry{
			{Seq: 0, StartMS: 0, DurationMS: 2000},
			{Seq: 1, StartMS: 2000, DurationMS: 2000},
			{Seq: 2, StartMS: 4000, DurationMS: 2000},
		}
		if err := worker.renderSpriteBatchLocal(ctx, batchDir, outWebP, 0, 0, 6000, 2, false, "", localSegs, segs); err != nil {
			t.Fatalf("renderSpriteBatchLocal failed on mixed-PID/PTS-reset segments: %v", err)
		}

		out, err := exec.CommandContext(ctx, ffprobePath,
			"-v", "error",
			"-show_entries", "stream=codec_name,width,height",
			"-of", "json",
			outWebP,
		).CombinedOutput()
		if err != nil {
			t.Fatalf("ffprobe sprite_000.webp failed: %v (%s)", err, string(out))
		}
		var probe struct {
			Streams []struct {
				CodecName string `json:"codec_name"`
				Width     int    `json:"width"`
				Height    int    `json:"height"`
			} `json:"streams"`
		}
		if err := json.Unmarshal(out, &probe); err != nil {
			t.Fatalf("unmarshal sprite ffprobe: %v", err)
		}
		if len(probe.Streams) == 0 || probe.Streams[0].CodecName != "webp" ||
			probe.Streams[0].Width != spriteCols*spriteTileWidth ||
			probe.Streams[0].Height != spriteRows*spriteTileHeight {
			t.Fatalf("unexpected sprite webp probe: %+v", probe.Streams)
		}
	})
}

func TestPlanSpriteRuns(t *testing.T) {
	segs := []mediautil.SegmentEntry{
		{Seq: 0, StartMS: 0, DurationMS: 10_000},
		{Seq: 1, StartMS: 10_000, DurationMS: 10_000}, // [0..20s) -> run 0
		{Seq: 2, StartMS: 20_000, DurationMS: 4_000},  // [20..24s) -> run 1 (no 15s boundary falls inside!)
		{Seq: 3, StartMS: 24_000, DurationMS: 36_000}, // [24..60s) -> run 2 (covers 30s, 45s)
	}
	runs := []segmentRun{
		{StartIdx: 0, EndIdx: 2, Paths: []string{"s0.ts", "s1.ts"}},
		{StartIdx: 2, EndIdx: 3, Paths: []string{"s2.ts"}},
		{StartIdx: 3, EndIdx: 4, Paths: []string{"s3.ts"}},
	}

	total, plans := planSpriteRuns(runs, segs, 0, 60_000, 15)
	if total != 4 {
		t.Fatalf("totalTiles = %d, want 4", total)
	}
	// Tiles: k=0 (0s) & k=1 (15s) -> run 0; run 1 skipped (no tile in [20..24s)); k=2 (30s) & k=3 (45s) -> run 2.
	if len(plans) != 2 {
		t.Fatalf("expected 2 non-empty run plans, got %d: %+v", len(plans), plans)
	}
	if plans[0].StartTileIdx != 0 || plans[0].TileCount != 2 || plans[0].LeadMS != 0 {
		t.Errorf("plan[0] = %+v, want start=0 count=2 lead=0", plans[0])
	}
	if plans[1].StartTileIdx != 2 || plans[1].TileCount != 2 || plans[1].LeadMS != 6_000 {
		t.Errorf("plan[1] = %+v, want start=2 count=2 lead=6000 (30s - 24s)", plans[1])
	}
	_ = fmt.Sprint(plans)
}

func TestFilterVideoRunsSkipsTrailingAudioOnlyLiveSegment(t *testing.T) {
	sig := "0f:0100,1b:0101,15:0102"
	infos := map[string]mpegtsSegmentInfo{
		"s0.ts": {Signature: sig, HasVideoPTS: true, FirstVideoPTS: 90000, HasAudioPTS: true, FirstAudioPTS: 90000},
		"s1.ts": {Signature: sig, HasVideoPTS: true, FirstVideoPTS: 270000, HasAudioPTS: true, FirstAudioPTS: 270000},
		// Trailing Twitch stream-end segment: valid PMT declaring H.264+AAC, 47 AAC packets, 0 H.264 packets.
		"s2_audio_only.ts": {Signature: sig, HasVideoPTS: false, HasAudioPTS: true, FirstAudioPTS: 450000},
		// Unparseable segment keeps NoVideo=false so it is never silently discarded as audio-only.
		"s3_corrupt.ts": {Signature: ""},
	}
	inspect := func(p string) mpegtsSegmentInfo { return infos[p] }

	runs := groupSegmentsForConcat([]string{"s0.ts", "s1.ts", "s2_audio_only.ts", "s3_corrupt.ts"}, []int64{2000, 2000, 1000, 2000}, inspect)
	if len(runs) != 3 {
		t.Fatalf("expected 3 runs before filter, got %d: %+v", len(runs), runs)
	}
	if runs[0].NoVideo || !runs[1].NoVideo || runs[2].NoVideo {
		t.Fatalf("unexpected NoVideo flags: run0=%v run1=%v run2=%v", runs[0].NoVideo, runs[1].NoVideo, runs[2].NoVideo)
	}

	valid, skipped := filterVideoRuns(runs)
	if skipped != 1 || len(valid) != 2 {
		t.Fatalf("filterVideoRuns = (%d valid, %d skipped), want (2, 1)", len(valid), skipped)
	}
	if len(valid[0].Paths) != 2 || valid[0].Paths[0] != "s0.ts" || valid[0].Paths[1] != "s1.ts" {
		t.Fatalf("unexpected valid[0] paths: %v", valid[0].Paths)
	}
	if len(valid[1].Paths) != 1 || valid[1].Paths[0] != "s3_corrupt.ts" {
		t.Fatalf("unexpected valid[1] paths: %v", valid[1].Paths)
	}
}

func TestFFmpeg_EncodeLocalMPEGTSSegments_SkipsAudioOnlyTrailingSegment(t *testing.T) {
	ffmpegPath, err1 := exec.LookPath("ffmpeg")
	ffprobePath, err2 := exec.LookPath("ffprobe")
	if err1 != nil || err2 != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}

	ctx := context.Background()
	dir := t.TempDir()
	goodSeg := filepath.Join(dir, "seg_good.ts")
	audioOnlySeg := filepath.Join(dir, "seg_audio_only.ts")

	if out, err := exec.CommandContext(ctx, ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo:d=2",
		"-f", "lavfi", "-i", "color=c=blue:s=320x180:r=30:d=2",
		"-map", "0:a:0", "-map", "1:v:0",
		"-c:a", "aac", "-c:v", "libx264", "-preset", "ultrafast", "-pix_fmt", "yuv420p",
		"-shortest", "-f", "mpegts", goodSeg,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate good seg: %v (%s)", err, string(out))
	}

	// Audio-only trailing TS segment (valid PAT/PMT, AAC audio, zero video packets).
	if out, err := exec.CommandContext(ctx, ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo:d=1",
		"-map", "0:a:0",
		"-c:a", "aac", "-f", "mpegts", audioOnlySeg,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate audio-only seg: %v (%s)", err, string(out))
	}

	info := inspectMPEGTSSegment(audioOnlySeg)
	if info.Signature == "" || info.HasVideoPTS || !info.HasAudioPTS {
		t.Fatalf("expected valid audio-only TS info, got %+v", info)
	}

	cfg := config.Defaults()
	cfg.FFmpegBin = ffmpegPath
	cfg.FFprobeBin = ffprobePath
	worker := &Worker{cfg: cfg}

	chunkDir := filepath.Join(dir, "work")
	if err := os.MkdirAll(chunkDir, 0o750); err != nil {
		t.Fatal(err)
	}
	outMP4 := filepath.Join(dir, "out.mp4")
	prof := Profile{Name: ProfileNameReact, SCM: 1, CRF: 35}

	// Trailing audio-only segment must be skipped cleanly instead of failing with EOF on 0:v:0.
	if err := worker.encodeLocalMPEGTSSegments(ctx, 200, chunkDir, []string{goodSeg, audioOnlySeg}, []int64{2000, 1000}, outMP4, prof, 12, 30.0, -1); err != nil {
		t.Fatalf("encodeLocalMPEGTSSegments failed with trailing audio-only segment: %v", err)
	}

	probe, err := ProbeFile(ctx, ffprobePath, outMP4)
	if err != nil {
		t.Fatalf("ProbeFile(out.mp4): %v", err)
	}
	if probe.VideoCodec != "av1" || probe.PixFmt != "yuv420p" || probe.AudioCodec != "aac" {
		t.Fatalf("unexpected probe result: %+v", probe)
	}

	// Chunk consisting ONLY of audio-only segment(s) returns errChunkNoVideo cleanly.
	onlyAudioDir := filepath.Join(dir, "work_only_audio")
	if err := os.MkdirAll(onlyAudioDir, 0o750); err != nil {
		t.Fatal(err)
	}
	err = worker.encodeLocalMPEGTSSegments(ctx, 201, onlyAudioDir, []string{audioOnlySeg}, []int64{1000}, filepath.Join(dir, "unused.mp4"), prof, 12, 30.0, -1)
	if err != errChunkNoVideo {
		t.Fatalf("expected errChunkNoVideo for audio-only chunk, got %v", err)
	}
}

func TestEncodeLocalMPEGTSSegmentsNoConcatDurationDrift(t *testing.T) {
	ffmpegPath, err1 := exec.LookPath("ffmpeg")
	ffprobePath, err2 := exec.LookPath("ffprobe")
	if err1 != nil || err2 != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}

	ctx := context.Background()
	dir := t.TempDir()
	monoTS := filepath.Join(dir, "mono.ts")
	segDir := filepath.Join(dir, "segs")
	if err := os.MkdirAll(segDir, 0o750); err != nil {
		t.Fatal(err)
	}

	// Build a 12-second audio-first H.264+AAC MPEG-TS stream and segment it into 2s HLS chunks
	// identically to single_file.go (-map 0 -dn -c copy -f hls).
	if out, err := exec.Command(ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "anullsrc=r=48000:cl=stereo:d=12",
		"-f", "lavfi", "-i", "color=c=blue:s=160x90:r=30:d=12",
		"-map", "0:a:0", "-map", "1:v:0",
		"-c:a", "aac", "-c:v", "libx264", "-preset", "ultrafast", "-g", "60", "-keyint_min", "60", "-sc_threshold", "0",
		"-shortest", "-f", "mpegts", monoTS,
	).CombinedOutput(); err != nil {
		t.Fatalf("generate monolithic ts: %v (%s)", err, string(out))
	}

	m3u8Path := filepath.Join(segDir, "index.m3u8")
	if out, err := exec.Command(ffmpegPath,
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-i", monoTS, "-map", "0", "-dn", "-c", "copy",
		"-f", "hls", "-hls_time", "2", "-hls_list_size", "0",
		"-hls_playlist_type", "vod", "-hls_segment_type", "mpegts",
		"-hls_segment_filename", filepath.Join(segDir, "seg_%06d.ts"),
		m3u8Path,
	).CombinedOutput(); err != nil {
		t.Fatalf("segment monolithic ts: %v (%s)", err, string(out))
	}

	rawM3U8, err := os.ReadFile(m3u8Path)
	if err != nil {
		t.Fatal(err)
	}
	var segPaths []string
	var dursMS []int64
	for _, line := range strings.Split(string(rawM3U8), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		segPaths = append(segPaths, filepath.Join(segDir, line))
		dursMS = append(dursMS, 2000)
	}
	if len(segPaths) < 5 {
		t.Fatalf("expected >=5 HLS segments, got %d", len(segPaths))
	}

	origProbe, err := ProbeFile(ctx, ffprobePath, monoTS)
	if err != nil {
		t.Fatalf("ProbeFile(mono.ts): %v", err)
	}

	cfg := config.Defaults()
	cfg.FFmpegBin = ffmpegPath
	cfg.FFprobeBin = ffprobePath
	worker := &Worker{cfg: cfg}
	outMP4 := filepath.Join(dir, "encoded.mp4")
	chunkDir := filepath.Join(dir, "work")
	if err := os.MkdirAll(chunkDir, 0o750); err != nil {
		t.Fatal(err)
	}

	if err := worker.encodeLocalMPEGTSSegments(ctx, 300, chunkDir, segPaths, dursMS, outMP4, Profile{Name: ProfileNameReact, SCM: 1, CRF: 35}, 12, 30.0, -1); err != nil {
		t.Fatalf("encodeLocalMPEGTSSegments failed: %v", err)
	}

	encProbe, err := ProbeFile(ctx, ffprobePath, outMP4)
	if err != nil {
		t.Fatalf("ProbeFile(encoded.mp4): %v", err)
	}
	diffMS := encProbe.DurationMS - origProbe.DurationMS
	if diffMS < 0 {
		diffMS = -diffMS
	}
	// Binary MPEG-TS concat must preserve original duration tightly (<=100ms across 6 segments,
	// avoiding the ~23ms/seg = +140ms inflation of -f concat without duration directives).
	if diffMS > 100 {
		t.Fatalf("duration drifted across %d segments: orig=%dms encoded=%dms diff=%dms", len(segPaths), origProbe.DurationMS, encProbe.DurationMS, diffMS)
	}
}

func TestPackageChunksToCMAF_NoAACOverhangDrift(t *testing.T) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	ffprobePath, err2 := exec.LookPath("ffprobe")
	if err != nil || err2 != nil {
		t.Skip("ffmpeg/ffprobe not installed")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	dir := t.TempDir()
	monoTS := filepath.Join(dir, "mono.ts")
	if out, err := exec.CommandContext(ctx, ffmpegPath,
		"-hide_banner", "-loglevel", "error", "-y",
		"-f", "lavfi", "-i", "testsrc2=size=320x180:rate=60:duration=40",
		"-f", "lavfi", "-i", "sine=frequency=440:sample_rate=48000:duration=40",
		"-c:v", "libx264", "-preset", "ultrafast", "-g", "120", "-keyint_min", "120", "-sc_threshold", "0",
		"-c:a", "aac", "-b:a", "128k",
		"-f", "mpegts", monoTS,
	).CombinedOutput(); err != nil {
		t.Fatalf("create mono.ts: %v (%s)", err, string(out))
	}

	segDir := filepath.Join(dir, "segs")
	if err := os.MkdirAll(segDir, 0o750); err != nil {
		t.Fatal(err)
	}
	m3u8Path := filepath.Join(segDir, "index.m3u8")
	if out, err := exec.CommandContext(ctx, ffmpegPath,
		"-hide_banner", "-loglevel", "error", "-y",
		"-i", monoTS,
		"-map", "0", "-dn", "-c", "copy",
		"-f", "hls", "-hls_time", "4", "-hls_list_size", "0", "-hls_playlist_type", "vod",
		"-hls_segment_type", "mpegts",
		"-hls_segment_filename", filepath.Join(segDir, "seg_%03d.ts"),
		m3u8Path,
	).CombinedOutput(); err != nil {
		t.Fatalf("segment mono.ts: %v (%s)", err, string(out))
	}

	rawM3U8, err := os.ReadFile(m3u8Path)
	if err != nil {
		t.Fatal(err)
	}
	var chunkMP4s []string
	for _, line := range strings.Split(string(rawM3U8), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		segPath := filepath.Join(segDir, line)
		outMP4 := filepath.Join(dir, fmt.Sprintf("chunk_%03d.mp4", len(chunkMP4s)))
		if out, err := exec.CommandContext(ctx, ffmpegPath,
			"-hide_banner", "-loglevel", "error", "-y",
			"-i", segPath,
			"-map", "0:v:0", "-map", "0:a:0",
			"-c:v", "libx264", "-preset", "ultrafast", "-g", "240",
			"-c:a", "copy", "-bsf:a", "aac_adtstoasc",
			"-movflags", "+faststart", outMP4,
		).CombinedOutput(); err != nil {
			t.Fatalf("encode chunk %d: %v (%s)", len(chunkMP4s), err, string(out))
		}
		chunkMP4s = append(chunkMP4s, outMP4)
	}
	if len(chunkMP4s) < 8 {
		t.Fatalf("expected >=8 chunks, got %d", len(chunkMP4s))
	}

	pkgDir := filepath.Join(dir, "cmaf")
	if err := os.MkdirAll(pkgDir, 0o750); err != nil {
		t.Fatal(err)
	}
	concatPath := filepath.Join(dir, "chunks_concat.txt")
	_, av1Idx, err := packageChunksToCMAF(ctx, ffmpegPath, ffprobePath, concatPath, chunkMP4s, pkgDir, 4, "test-arch", 320, 180, 60.0)
	if err != nil {
		t.Fatalf("packageChunksToCMAF failed: %v", err)
	}

	// Without per-chunk video duration directives, 10 chunks drift +80..+200ms from AAC overhang.
	// With video duration directives, total CMAF duration stays locked within <=50ms of 40000ms.
	diffMS := av1Idx.TotalDurationMS - 40000
	if diffMS < 0 {
		diffMS = -diffMS
	}
	if diffMS > 50 {
		t.Fatalf("packageChunksToCMAF duration drifted across %d chunks: got=%dms want=40000ms diff=%dms", len(chunkMP4s), av1Idx.TotalDurationMS, diffMS)
	}
}

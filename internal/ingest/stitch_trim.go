package ingest

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"

	"github.com/Shiro836/forsen-vods/internal/mediautil"
)

type ffprobeStream struct {
	CodecType  string `json:"codec_type"`
	Width      int    `json:"width"`
	Height     int    `json:"height"`
	Channels   int    `json:"channels"`
	SampleRate string `json:"sample_rate"`
}

type ffprobeFormat struct {
	StartTime string `json:"start_time"`
	Duration  string `json:"duration"`
}

type ffprobePacket struct {
	PTSTime string `json:"pts_time"`
	DTSTime string `json:"dts_time"`
	Flags   string `json:"flags"`
}

type ffprobeOutput struct {
	Streams []ffprobeStream `json:"streams"`
	Format  ffprobeFormat   `json:"format"`
	Packets []ffprobePacket `json:"packets"`
}

// TrimMPEGTSStreamCopy performs a lossless (-c copy) boundary trim of an MPEG-TS segment.
// When startSec > 0, it probes video keyframe PTS timestamps via ffprobe and snaps startSec
// to the nearest keyframe (adjusting durationSec accordingly so the end boundary stays aligned).
// The output segment is verified with ffprobe to contain valid video and audio streams and
// duration >= 1.5s; degenerate slivers < 1.5s return ErrTrimSliverTooShort.
func TrimMPEGTSStreamCopy(
	ctx context.Context,
	ffmpegBin, ffprobeBin, inputPath, outputPath string,
	startSec, durationSec float64,
) (actualDurMS int64, err error) {
	if strings.TrimSpace(ffmpegBin) == "" {
		ffmpegBin = "ffmpeg"
	}
	if strings.TrimSpace(ffprobeBin) == "" {
		ffprobeBin = "ffprobe"
	}
	if startSec < 0 {
		startSec = 0
	}
	if durationSec > 0 && durationSec < minTrimSliverSec {
		return 0, fmt.Errorf("%w: requested duration %.3fs < %.1fs", ErrTrimSliverTooShort, durationSec, minTrimSliverSec)
	}

	effectiveStart := startSec
	effectiveDur := durationSec

	// When trimming from a non-zero offset, snap to an actual video keyframe PTS so the
	// stream-copied MPEG-TS segment begins cleanly on an IDR frame.
	if startSec > 0 {
		kfOffsets, probeErr := probeVideoKeyframeOffsets(ctx, ffprobeBin, inputPath)
		if probeErr == nil && len(kfOffsets) > 0 {
			snapped := snapToNearestKeyframe(kfOffsets, startSec)
			if effectiveDur > 0 {
				effectiveDur -= snapped - startSec
				if effectiveDur < minTrimSliverSec {
					return 0, fmt.Errorf("%w: keyframe-snapped duration %.3fs < %.1fs", ErrTrimSliverTooShort, effectiveDur, minTrimSliverSec)
				}
			}
			effectiveStart = snapped
		}
	}

	args := []string{"-hide_banner", "-loglevel", "error", "-y"}
	if effectiveStart > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.6f", effectiveStart))
	}
	args = append(args, "-i", inputPath)
	if effectiveDur > 0 {
		args = append(args, "-t", fmt.Sprintf("%.6f", effectiveDur))
	}
	// Map all input streams in original input order (excluding timed_id3/data) so
	// trimmed MPEG-TS segments preserve the exact source PID/stream ordering (e.g.
	// Twitch's 0x100=aac, 0x101=h264) when concatenated with untrimmed segments.
	args = append(args, "-map", "0", "-dn", "-c", "copy", "-mpegts_copyts", "0", "-f", "mpegts", outputPath)

	trimCtx, cancel := context.WithTimeout(ctx, ffmpegTrimTimeout)
	defer cancel()

	if err := mediautil.RunFFmpeg(trimCtx, ffmpegBin, args); err != nil {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("ingest: ffmpeg stream-copy trim failed: %w", err)
	}

	// Verify output segment has BOTH a valid video stream AND a valid audio stream,
	// plus duration >= minTrimSliverSec, so a video-only sliver can never crash -map 0:a:0.
	durSec, hasVideo, hasAudio, err := probeSegmentVideoAndDuration(ctx, ffprobeBin, outputPath)
	if err != nil {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("ingest: verify trimmed segment %q: %w", outputPath, err)
	}
	if !hasVideo {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("ingest: trimmed segment %q has no valid video stream", outputPath)
	}
	if !hasAudio {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("ingest: trimmed segment %q has no valid audio stream", outputPath)
	}
	if durSec < minTrimSliverSec {
		_ = os.Remove(outputPath)
		return 0, fmt.Errorf("%w: probed duration %.3fs < %.1fs", ErrTrimSliverTooShort, durSec, minTrimSliverSec)
	}

	return int64(math.Round(durSec * 1000.0)), nil
}

func probeVideoKeyframeOffsets(ctx context.Context, ffprobeBin, inputPath string) ([]float64, error) {
	probeCtx, cancel := context.WithTimeout(ctx, ffprobeTimeout)
	defer cancel()

	var out ffprobeOutput
	args := []string{
		"-v", "error",
		"-select_streams", "v:0",
		"-show_entries", "format=start_time:packet=pts_time,dts_time,flags",
		"-of", "json",
		inputPath,
	}
	if err := mediautil.RunFFprobeJSON(probeCtx, ffprobeBin, args, &out); err != nil {
		return nil, fmt.Errorf("ffprobe keyframes: %w", err)
	}

	baseStart := 0.0
	if s := strings.TrimSpace(out.Format.StartTime); s != "" && s != "N/A" {
		if parsed, err := strconv.ParseFloat(s, 64); err == nil && !math.IsNaN(parsed) && !math.IsInf(parsed, 0) {
			baseStart = parsed
		}
	}

	offsets := make([]float64, 0, 8)
	for _, pkt := range out.Packets {
		if !strings.Contains(pkt.Flags, "K") {
			continue
		}
		rawTS := strings.TrimSpace(pkt.PTSTime)
		if rawTS == "" || rawTS == "N/A" {
			rawTS = strings.TrimSpace(pkt.DTSTime)
		}
		if rawTS == "" || rawTS == "N/A" {
			continue
		}
		ts, err := strconv.ParseFloat(rawTS, 64)
		if err != nil || math.IsNaN(ts) || math.IsInf(ts, 0) {
			continue
		}
		rel := ts - baseStart
		if rel < 0 {
			rel = 0
		}
		offsets = append(offsets, rel)
	}
	sort.Float64s(offsets)
	return offsets, nil
}

func snapToNearestKeyframe(keyframes []float64, targetSec float64) float64 {
	best := keyframes[0]
	bestDist := math.Abs(best - targetSec)
	for _, kf := range keyframes[1:] {
		dist := math.Abs(kf - targetSec)
		if dist < bestDist {
			best = kf
			bestDist = dist
		}
	}
	return best
}

func probeSegmentVideoAndDuration(ctx context.Context, ffprobeBin, filePath string) (durationSec float64, hasVideo bool, hasAudio bool, err error) {
	probeCtx, cancel := context.WithTimeout(ctx, ffprobeTimeout)
	defer cancel()

	var out ffprobeOutput
	args := []string{
		"-v", "error",
		"-show_entries", "format=duration:stream=codec_type,width,height,channels,sample_rate",
		"-of", "json",
		filePath,
	}
	if err := mediautil.RunFFprobeJSON(probeCtx, ffprobeBin, args, &out); err != nil {
		return 0, false, false, fmt.Errorf("ffprobe verify: %w", err)
	}

	for _, st := range out.Streams {
		if st.CodecType == "video" && st.Width > 0 && st.Height > 0 {
			hasVideo = true
		}
		if st.CodecType == "audio" && st.Channels > 0 {
			hasAudio = true
		}
	}

	durStr := strings.TrimSpace(out.Format.Duration)
	if durStr == "" || durStr == "N/A" {
		return 0, hasVideo, hasAudio, errors.New("ffprobe returned missing format duration")
	}
	dur, err := strconv.ParseFloat(durStr, 64)
	if err != nil || math.IsNaN(dur) || math.IsInf(dur, 0) || dur <= 0 {
		return 0, hasVideo, hasAudio, fmt.Errorf("ffprobe returned invalid duration %q", durStr)
	}
	return dur, hasVideo, hasAudio, nil
}

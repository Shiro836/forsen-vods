package cutter

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
)

// buildCopyFFmpegArgs constructs lossless stream-copy FFmpeg arguments reading
// from a local loopback HLS playlist (cut.m3u8). Callers snap Mode A starts to
// segment keyframe boundaries (relStartSec == 0) so FFmpeg copies cleanly from
// packet 0 without dropping up to a full GOP of video before the next IDR.
func buildCopyFFmpegArgs(container, playlistPath, outPath string, relStartSec, durSec float64, streamOut bool) ([]string, error) {
	if relStartSec < 0 {
		relStartSec = 0
	}
	if durSec <= 0 {
		return nil, fmt.Errorf("cutter: duration must be positive, got %.3f", durSec)
	}
	if container != containerFMP4 && container != containerMPEGTS {
		return nil, fmt.Errorf("cutter: unsupported container %q for copy mode", container)
	}
	if !streamOut && strings.TrimSpace(outPath) == "" {
		return nil, errors.New("cutter: output path is required for file copy mode")
	}

	dur := fmt.Sprintf("%.3f", durSec)

	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-protocol_whitelist", "file,http,tcp",
		"-i", playlistPath,
	}
	if relStartSec > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.3f", relStartSec))
	}
	args = append(args,
		"-t", dur,
		"-c", "copy",
	)
	if container == containerMPEGTS {
		args = append(args, "-bsf:a", "aac_adtstoasc")
	}
	if streamOut {
		return append(args,
			"-movflags", "frag_keyframe+empty_moov+default_base_moof",
			"-f", "mp4",
			"pipe:1",
		), nil
	}
	return append(args,
		"-use_editlist", "1",
		"-movflags", "+faststart",
		outPath,
	), nil
}

// buildH264FFmpegArgs constructs Mode B (frame-accurate full-1080p 8-bit H.264)
// FFmpeg arguments reading from a local loopback HLS playlist (cut.m3u8) for
// either "nvenc" (default, zero-copy CUDA decode -> scale_cuda=format=nv12 ->
// h264_nvenc) or software "libx264".
// It never resizes frames, upholding the strict >=1080p invariant.
func buildH264FFmpegArgs(encoder, container, playlistPath, outPath string, relStartSec, durSec float64, streamOut bool) ([]string, error) {
	if relStartSec < 0 {
		relStartSec = 0
	}
	if durSec <= 0 {
		return nil, fmt.Errorf("cutter: duration must be positive, got %.3f", durSec)
	}
	if container != containerFMP4 && container != containerMPEGTS {
		return nil, fmt.Errorf("cutter: unsupported container %q for h264 mode", container)
	}
	if !streamOut && strings.TrimSpace(outPath) == "" {
		return nil, errors.New("cutter: output path is required for file h264 mode")
	}

	enc := strings.ToLower(strings.TrimSpace(encoder))
	if enc == "" {
		enc = "nvenc"
	}

	ss := fmt.Sprintf("%.3f", relStartSec)
	dur := fmt.Sprintf("%.3f", durSec)

	var (
		useCUDA    bool
		encodeArgs []string
	)
	switch enc {
	case "nvenc":
		useCUDA = true
		encodeArgs = []string{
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
		}
	case "libx264":
		encodeArgs = []string{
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
		}
	default:
		return nil, fmt.Errorf("cutter: unsupported cut encoder %q", encoder)
	}

	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}
	if useCUDA {
		args = append(args, "-hwaccel", "cuda", "-hwaccel_output_format", "cuda")
	}
	args = append(args,
		"-protocol_whitelist", "file,http,tcp",
		"-i", playlistPath,
		"-ss", ss,
		"-t", dur,
	)
	args = append(args, encodeArgs...)

	if streamOut {
		return append(args,
			"-movflags", "frag_keyframe+empty_moov+default_base_moof",
			"-f", "mp4",
			"pipe:1",
		), nil
	}
	return append(args, "-movflags", "+faststart+write_colr", outPath), nil
}

// buildH264VideoChunkFFmpegArgs builds zero-copy CUDA h264_nvenc arguments for
// one video-only chunk in a parallel multi-GPU Mode B clip export.
// Pass relStartSec > 0 only for the leading chunk and durSec > 0 only when
// trimming the leading or trailing chunk; interior segment-aligned chunks decode
// their full segment range with zero seek drift.
func buildH264VideoChunkFFmpegArgs(container, playlistPath, outPath string, relStartSec, durSec float64) ([]string, error) {
	if container != containerFMP4 && container != containerMPEGTS {
		return nil, fmt.Errorf("cutter: unsupported container %q for h264 chunk", container)
	}
	if strings.TrimSpace(outPath) == "" {
		return nil, errors.New("cutter: output path is required for h264 video chunk")
	}

	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-hwaccel", "cuda",
		"-hwaccel_output_format", "cuda",
		"-protocol_whitelist", "file,http,tcp",
		"-i", playlistPath,
	}
	if relStartSec > 0 {
		args = append(args, "-ss", fmt.Sprintf("%.3f", relStartSec))
	}
	if durSec > 0 {
		args = append(args, "-t", fmt.Sprintf("%.3f", durSec))
	}
	args = append(args,
		"-map", "0:v:0",
		"-vf", "scale_cuda=format=nv12,setparams=color_primaries=bt709:color_trc=bt709:colorspace=bt709:range=tv",
		"-c:v", "h264_nvenc",
		"-preset", "p5",
		"-tune", "hq",
		"-rc", "vbr",
		"-cq", "20",
		"-b:v", "0",
		"-maxrate", "12M",
		"-bufsize", "24M",
		"-g", "240",
		"-forced-idr", "1",
		"-color_primaries", "bt709",
		"-color_trc", "bt709",
		"-colorspace", "bt709",
		"-color_range", "tv",
		"-an",
		"-movflags", "+faststart+write_colr",
		outPath,
	)
	return args, nil
}

// buildH264AudioOnlyFFmpegArgs encodes one continuous AAC-LC audio track for
// parallel Mode B clip exports so audio never has chunk-boundary priming seams.
func buildH264AudioOnlyFFmpegArgs(playlistPath, outPath string, relStartSec, durSec float64) ([]string, error) {
	if relStartSec < 0 {
		relStartSec = 0
	}
	if durSec <= 0 {
		return nil, fmt.Errorf("cutter: audio duration must be positive, got %.3f", durSec)
	}
	if strings.TrimSpace(outPath) == "" {
		return nil, errors.New("cutter: output path is required for h264 audio track")
	}

	return []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-protocol_whitelist", "file,http,tcp",
		"-i", playlistPath,
		"-ss", fmt.Sprintf("%.3f", relStartSec),
		"-t", fmt.Sprintf("%.3f", durSec),
		"-map", "0:a:0",
		"-vn",
		"-c:a", "aac",
		"-b:a", "192k",
		"-movflags", "+faststart",
		outPath,
	}, nil
}

// buildH264ConcatMuxArgs losslessly muxes concatenated H.264 video chunks with
// the continuous AAC audio track into either a faststart MP4 or a streamed fMP4.
func buildH264ConcatMuxArgs(videoConcatListPath, audioPath, outPath string, streamOut bool) ([]string, error) {
	if strings.TrimSpace(videoConcatListPath) == "" || strings.TrimSpace(audioPath) == "" {
		return nil, errors.New("cutter: video concat list and audio path are required")
	}
	if !streamOut && strings.TrimSpace(outPath) == "" {
		return nil, errors.New("cutter: output path is required for file mux")
	}

	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-f", "concat", "-safe", "0", "-i", videoConcatListPath,
		"-i", audioPath,
		"-map", "0:v:0",
		"-map", "1:a:0",
		"-c", "copy",
	}
	if streamOut {
		return append(args,
			"-movflags", "frag_keyframe+empty_moov+default_base_moof",
			"-f", "mp4",
			"pipe:1",
		), nil
	}
	return append(args, "-movflags", "+faststart+write_colr", outPath), nil
}

type stderrTailBuffer struct {
	limit int
	buf   bytes.Buffer
}

func (t *stderrTailBuffer) Write(p []byte) (int, error) {
	n := len(p)
	if t.limit <= 0 {
		return n, nil
	}
	if len(p) >= t.limit {
		t.buf.Reset()
		_, _ = t.buf.Write(p[len(p)-t.limit:])
		return n, nil
	}
	excess := t.buf.Len() + len(p) - t.limit
	if excess > 0 {
		t.buf.Next(excess)
	}
	_, _ = t.buf.Write(p)
	return n, nil
}

func (t *stderrTailBuffer) String() string {
	return t.buf.String()
}

package cutter

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
)

// buildCopyFFmpegArgs constructs lossless stream-copy FFmpeg arguments reading
// from a local loopback HLS playlist (cut.m3u8). -ss MUST follow -i cut.m3u8 so
// fMP4 tfdt timestamps do not truncate output duration.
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

	ss := fmt.Sprintf("%.3f", relStartSec)
	dur := fmt.Sprintf("%.3f", durSec)

	args := []string{
		"-nostdin", "-hide_banner", "-loglevel", "error", "-y",
		"-protocol_whitelist", "file,http,tcp",
		"-i", playlistPath,
		"-ss", ss,
		"-t", dur,
		"-c", "copy",
	}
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

// buildH264FFmpegArgs constructs Mode B (frame-accurate full-1080p H.264) FFmpeg
// arguments reading from a local loopback HLS playlist (cut.m3u8) for either
// "nvenc" (default, Ada h264_nvenc + CUDA decode) or software "libx264".
// It deliberately omits any scaling filter to uphold the strict >=1080p invariant.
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
		}
	case "libx264":
		encodeArgs = []string{
			"-c:v", "libx264",
			"-preset", "medium",
			"-crf", "20",
			"-pix_fmt", "yuv420p",
			"-c:a", "aac",
			"-b:a", "192k",
		}
	default:
		return nil, fmt.Errorf("cutter: unsupported cut encoder %q", encoder)
	}

	args := []string{"-nostdin", "-hide_banner", "-loglevel", "error", "-y"}
	if useCUDA {
		args = append(args, "-hwaccel", "cuda")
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
	return append(args, "-movflags", "+faststart", outPath), nil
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
